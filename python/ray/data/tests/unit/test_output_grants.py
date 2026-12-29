"""Unit tests of output grants: the window in the actor and the executor's ledger.

Threads stand in for the map tasks of one actor. A waiting task calls
``is_canceled`` each time it wakes up, so the tests use that callback, not sleeps,
to learn that a task is waiting or to end its wait.
"""

import threading
from concurrent.futures import ThreadPoolExecutor

import pytest

from ray.data._internal.experimental.execution import output_grants
from ray.data._internal.experimental.execution.output_grants import (
    ActorOutputWindow,
    ExecutorGrantLedger,
    OutputRoom,
)
from ray.exceptions import TaskCancelledError

NUM_TASKS = 4
BLOCK_BYTES = 10
INF = float("inf")
TIMEOUT_S = 30


@pytest.fixture(autouse=True)
def fast_cancel_poll(monkeypatch):
    monkeypatch.setattr(output_grants, "_CANCEL_POLL_INTERVAL_S", 0.01)


def _yield_until_cancelled(window: ActorOutputWindow, task_id: str) -> int:
    """Yield blocks until the window is full; returns how many."""
    num_yielded = 0
    while True:
        try:
            window.wait_for_room(
                task_id=task_id, block_index=num_yielded, num_bytes=BLOCK_BYTES
            )
        except TaskCancelledError:
            return num_yielded
        num_yielded += 1


@pytest.mark.parametrize(
    "room,expected_blocks",
    [
        (OutputRoom(blocks=INF, num_bytes=1000), 100),
        # The block that crosses the byte limit is yielded: one for the whole
        # actor, not one per task.
        (OutputRoom(blocks=INF, num_bytes=1005), 101),
        (OutputRoom(blocks=7, num_bytes=INF), 7),
        (OutputRoom(blocks=0, num_bytes=0), 0),
    ],
)
def test_concurrent_tasks_share_one_window(room, expected_blocks):
    window = ActorOutputWindow(room, is_canceled=lambda: True)

    with ThreadPoolExecutor(NUM_TASKS) as executor:
        futures = [
            executor.submit(_yield_until_cancelled, window, f"task_{i}")
            for i in range(NUM_TASKS)
        ]
        num_yielded = sum(f.result(timeout=TIMEOUT_S) for f in futures)

    assert num_yielded == expected_blocks


def test_grant_frees_tasks_when_all_are_waiting():
    waiting = set()
    all_waiting = threading.Event()
    give_up = threading.Event()

    def is_canceled() -> bool:
        waiting.add(threading.get_ident())
        if len(waiting) == NUM_TASKS:
            all_waiting.set()
        return give_up.is_set()

    window = ActorOutputWindow(
        OutputRoom(blocks=0, num_bytes=0), is_canceled=is_canceled
    )

    with ThreadPoolExecutor(NUM_TASKS) as executor:
        futures = [
            executor.submit(
                window.wait_for_room,
                task_id=f"task_{i}",
                block_index=0,
                num_bytes=BLOCK_BYTES,
            )
            for i in range(NUM_TASKS)
        ]
        try:
            assert all_waiting.wait(timeout=TIMEOUT_S)
            assert not any(f.done() for f in futures)

            window.grant(OutputRoom(blocks=NUM_TASKS, num_bytes=INF))
            for future in futures:
                future.result(timeout=TIMEOUT_S)
        finally:
            # Lets the executor exit if an assertion failed.
            give_up.set()


def test_retried_task_counts_its_blocks_once():
    window = ActorOutputWindow(
        OutputRoom(blocks=3, num_bytes=INF), is_canceled=lambda: True
    )
    for _ in range(2):  # The first attempt, then a retry under the same task id.
        for block_index in range(2):
            window.wait_for_room(
                task_id="task", block_index=block_index, num_bytes=BLOCK_BYTES
            )

    # 2 of the 3 blocks are used, not 4.
    assert _yield_until_cancelled(window, "other_task") == 1


@pytest.mark.parametrize("num_read", [0, 1, 3])
def test_abort_gives_back_only_unread_room(num_read):
    limit = OutputRoom(blocks=3, num_bytes=3 * BLOCK_BYTES)
    window = ActorOutputWindow(limit, is_canceled=lambda: True)
    ledger = ExecutorGrantLedger(first_room=limit)
    assert _yield_until_cancelled(window, "aborted") == 3
    for _ in range(num_read):
        ledger.on_output_read(
            actor_id="actor", task_id="aborted", num_bytes=BLOCK_BYTES
        )

    read = ledger.on_task_aborted(actor_id="actor", task_id="aborted")
    assert read == OutputRoom(blocks=num_read, num_bytes=num_read * BLOCK_BYTES)
    for _ in range(2):  # Ray Core may retry the call.
        window.abort_task("aborted", read=read)

    with pytest.raises(output_grants._TaskAbortedError):
        window.wait_for_room(task_id="aborted", block_index=3, num_bytes=BLOCK_BYTES)
    assert _yield_until_cancelled(window, "other_task") == 3 - num_read


def test_abort_wakes_a_waiting_task():
    waiting = threading.Event()
    give_up = threading.Event()

    def is_canceled() -> bool:
        waiting.set()
        return give_up.is_set()

    window = ActorOutputWindow(
        OutputRoom(blocks=0, num_bytes=0), is_canceled=is_canceled
    )
    with ThreadPoolExecutor(1) as executor:
        future = executor.submit(
            window.wait_for_room, task_id="task", block_index=0, num_bytes=BLOCK_BYTES
        )
        try:
            assert waiting.wait(timeout=TIMEOUT_S)
            window.abort_task("task", read=OutputRoom(blocks=0, num_bytes=0))
            with pytest.raises(output_grants._TaskAbortedError):
                future.result(timeout=TIMEOUT_S)
        finally:
            # Lets the executor exit if an assertion failed.
            give_up.set()


def test_late_grant_does_not_lower_the_window():
    window = ActorOutputWindow(
        OutputRoom(blocks=0, num_bytes=0), is_canceled=lambda: True
    )
    window.grant(OutputRoom(blocks=5, num_bytes=INF))
    window.grant(OutputRoom(blocks=2, num_bytes=10))

    assert _yield_until_cancelled(window, "task") == 5


@pytest.mark.parametrize(
    "read_blocks,outstanding_blocks,expected_total",
    [
        # Nothing consumed: the actor already has its whole limit.
        (50, 50, None),
        # Too small an increase, and the actor has plenty of room left.
        (10, 0, None),
        # A quarter of the limit was consumed.
        (25, 0, 125),
        # A small increase, but the actor is almost out of room.
        (90, 89, 101),
    ],
)
def test_ledger_sends_a_grant_when_it_is_worth_it(
    read_blocks, outstanding_blocks, expected_total
):
    limit = OutputRoom(blocks=100, num_bytes=INF)
    ledger = ExecutorGrantLedger(first_room=limit)
    for _ in range(read_blocks):
        ledger.on_output_read(actor_id="actor", task_id="task", num_bytes=0)

    grant = ledger.next_grant(
        actor_id="actor",
        limit=limit,
        outstanding=OutputRoom(blocks=outstanding_blocks, num_bytes=0),
    )

    assert (grant and grant.blocks) == expected_total


if __name__ == "__main__":
    import sys

    sys.exit(pytest.main(["-v", __file__]))
