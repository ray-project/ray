import asyncio
import sys
from unittest.mock import AsyncMock

import pytest

from ray.serve._private.common import (
    DeploymentHandleSource,
    DeploymentID,
    RequestMetadata,
)
from ray.serve._private.request_router import PendingRequest, RequestRouter
from ray.serve._private.request_router.request_router import (
    FIFOMixin,
    MultiplexMixin,
)
from ray.serve._private.test_utils import FakeRunningReplica
from ray.serve._private.utils import generate_request_id


def fake_pending_request() -> PendingRequest:
    return PendingRequest(
        args=[],
        kwargs={},
        metadata=RequestMetadata(
            request_id=generate_request_id(),
            internal_request_id=generate_request_id(),
        ),
    )


@pytest.mark.asyncio
async def test_inflight_request_completes():
    """Finishing one request must not strand another task's owned request."""
    second_started = asyncio.Event()
    release_second = asyncio.Event()
    release_idle = asyncio.Event()
    first_request = fake_pending_request()

    # Use exact request matching from RequestRouter; the power-of-two router's
    # FIFO mixin can fulfill requests whose original routing task has exited.
    class Router(RequestRouter):
        async def choose_replicas(self, candidate_replicas, pending_request=None):
            if pending_request is None:
                # Keep an idle selector alive so the second task sees an excess
                # routing task after the first request completes.
                await release_idle.wait()
            elif pending_request is first_request:
                await second_started.wait()
            else:
                second_started.set()
                await release_second.wait()
            return [candidate_replicas]

    s = Router(
        deployment_id=DeploymentID(name="TEST_DEPLOYMENT"),
        handle_source=DeploymentHandleSource.REPLICA,
        self_actor_id="fake-actor-id",
        self_actor_handle=None,
        use_replica_queue_len_cache=True,
    )
    replica = FakeRunningReplica("replica")
    replica.set_queue_len_response(0)
    s.update_replicas([replica])
    first = asyncio.create_task(s._choose_replica_for_request(first_request))
    second = asyncio.create_task(s._choose_replica_for_request(fake_pending_request()))
    try:
        assert await asyncio.wait_for(first, timeout=2) == replica
        release_second.set()
        assert await asyncio.wait_for(second, timeout=2) == replica
    finally:
        release_idle.set()
        release_second.set()
        first.cancel()
        second.cancel()
        await asyncio.gather(first, second, return_exceptions=True)
        tasks = list(s._routing_tasks)
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)


@pytest.mark.asyncio
async def test_downscale_drains_tasks():
    """Finish active requests above a reduced cap before picking up queued work."""
    all_started = asyncio.Event()
    queued_started = asyncio.Event()
    requests = [fake_pending_request() for _ in range(5)]
    releases = {request.metadata.request_id: asyncio.Event() for request in requests}
    started = 0

    class Router(RequestRouter):
        async def choose_replicas(self, candidate_replicas, pending_request=None):
            nonlocal started
            started += 1
            if started == 4:
                all_started.set()
            if pending_request is requests[4]:
                queued_started.set()
            await releases[pending_request.metadata.request_id].wait()
            # Select the surviving replica so replica removal/retry behavior does
            # not mask whether a task abandons its request when the cap drops.
            return [[r1]]

    s = Router(
        deployment_id=DeploymentID(name="TEST_DEPLOYMENT"),
        handle_source=DeploymentHandleSource.REPLICA,
        self_actor_id="fake-actor-id",
        self_actor_handle=None,
        use_replica_queue_len_cache=True,
    )
    r1, r2 = FakeRunningReplica("r1"), FakeRunningReplica("r2")
    r1.set_queue_len_response(0)
    r2.set_queue_len_response(0)
    s.update_replicas([r1, r2])
    tasks = [
        asyncio.create_task(s._choose_replica_for_request(request))
        for request in requests[:4]
    ]
    try:
        await asyncio.wait_for(all_started.wait(), timeout=2)
        s.update_replicas([r1])
        assert s.curr_num_routing_tasks == 4
        assert s.target_num_routing_tasks == 2
        tasks.append(asyncio.create_task(s._choose_replica_for_request(requests[4])))
        await asyncio.sleep(0)
        assert s.curr_num_routing_tasks == 4
        assert not queued_started.is_set()

        # Excess tasks retire as they finish, without picking up queued work.
        for i, expected_tasks in enumerate((3, 2)):
            releases[requests[i].metadata.request_id].set()
            assert await asyncio.wait_for(tasks[i], timeout=2) == r1
            assert s.curr_num_routing_tasks == expected_tasks
            assert not queued_started.is_set()

        # Once within the cap, a finishing task may pick up the queued request.
        releases[requests[2].metadata.request_id].set()
        assert await asyncio.wait_for(tasks[2], timeout=2) == r1
        await asyncio.wait_for(queued_started.wait(), timeout=2)
        assert s.curr_num_routing_tasks == 2
        for release in releases.values():
            release.set()
        assert await asyncio.wait_for(asyncio.gather(*tasks), timeout=2) == [r1] * 5
        assert s.curr_num_routing_tasks == 0
    finally:
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        routing_tasks = list(s._routing_tasks)
        for task in routing_tasks:
            task.cancel()
        await asyncio.gather(*routing_tasks, return_exceptions=True)


@pytest.mark.asyncio
async def test_shared_request_id_cancels_stale_task():
    first_started = asyncio.Event()
    release_first = asyncio.Event()
    first_request = fake_pending_request()
    second_request = fake_pending_request()
    # Dependent handle calls share their parent's internal request ID even though
    # they are separate pending requests.
    second_request.metadata.internal_request_id = (
        first_request.metadata.internal_request_id
    )

    class Router(FIFOMixin, RequestRouter):
        async def choose_replicas(self, candidate_replicas, pending_request=None):
            if pending_request is first_request:
                first_started.set()
                await release_first.wait()
            else:
                await first_started.wait()
            return [candidate_replicas]

    router = Router(
        deployment_id=DeploymentID(name="TEST_DEPLOYMENT"),
        handle_source=DeploymentHandleSource.REPLICA,
        self_actor_id="fake-actor-id",
        self_actor_handle=None,
        use_replica_queue_len_cache=True,
    )
    replica = FakeRunningReplica("replica")
    replica.set_queue_len_response(0)
    router.update_replicas([replica])
    tasks = [
        asyncio.create_task(router._choose_replica_for_request(request))
        for request in (first_request, second_request)
    ]
    try:
        # The second task selects first, but fulfills request 1.
        assert await asyncio.wait_for(tasks[0], timeout=2) == replica
        # Request 2 completes without waiting for request 1's slow selector.
        assert await asyncio.wait_for(tasks[1], timeout=2) == replica
        assert router.curr_num_routing_tasks == 0
    finally:
        release_first.set()
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        routing_tasks = list(router._routing_tasks)
        for task in routing_tasks:
            task.cancel()
        await asyncio.gather(*routing_tasks, return_exceptions=True)


@pytest.mark.asyncio
async def test_cancelled_request_skips_probe(monkeypatch):
    selection_started = asyncio.Event()
    release_selection = asyncio.Event()
    cancelled_request = fake_pending_request()

    class Router(RequestRouter):
        async def choose_replicas(self, candidate_replicas, pending_request=None):
            if pending_request is cancelled_request:
                selection_started.set()
                await release_selection.wait()
            return [candidate_replicas]

    router = Router(
        deployment_id=DeploymentID(name="TEST_DEPLOYMENT"),
        handle_source=DeploymentHandleSource.REPLICA,
        self_actor_id="fake-actor-id",
        self_actor_handle=None,
        use_replica_queue_len_cache=False,
    )
    router.max_num_routing_tasks_cap = 1
    replica = FakeRunningReplica("replica")
    replica.set_queue_len_response(0)
    router.update_replicas([replica])
    select = AsyncMock(wraps=router._select_from_candidate_replicas)
    monkeypatch.setattr(router, "_select_from_candidate_replicas", select)
    tasks = [
        asyncio.create_task(router._choose_replica_for_request(request))
        for request in (cancelled_request, fake_pending_request())
    ]
    try:
        await asyncio.wait_for(selection_started.wait(), timeout=2)
        tasks[0].cancel()
        await asyncio.gather(tasks[0], return_exceptions=True)
        release_selection.set()
        assert await asyncio.wait_for(tasks[1], timeout=2) == replica
        # Only the live request should probe; queued work keeps the task target at 1.
        assert select.await_count == 1
    finally:
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        routing_tasks = list(router._routing_tasks)
        for task in routing_tasks:
            task.cancel()
        await asyncio.gather(*routing_tasks, return_exceptions=True)


@pytest.mark.asyncio
@pytest.mark.parametrize("failures_per_assignment", [0, 2])
async def test_fifo_resets_backoff_after_successful_assignment(
    monkeypatch, failures_per_assignment
):
    """Successful FIFO assignments reset retries while retaining request ownership."""
    selection_started = asyncio.Event()
    release_selection = asyncio.Event()
    requests = [fake_pending_request() for _ in range(3)]
    for i, request in enumerate(requests):
        request.created_at = i
    owned_request = requests[-1]

    class Router(FIFOMixin, RequestRouter):
        async def choose_replicas(self, candidate_replicas, pending_request=None):
            if not selection_started.is_set():
                selection_started.set()
                await release_selection.wait()
            pending_request.routing_context.should_backoff = True
            return [candidate_replicas]

    router = Router(
        deployment_id=DeploymentID(name="TEST_DEPLOYMENT"),
        handle_source=DeploymentHandleSource.REPLICA,
        self_actor_id="fake-actor-id",
        self_actor_handle=None,
        use_replica_queue_len_cache=True,
    )
    router.max_num_routing_tasks_cap = 1
    replica = FakeRunningReplica("replica")
    replica.set_queue_len_response(0)
    router.update_replicas([replica])
    selections = 0
    probe_backoff_indices = []

    async def select(candidates, backoff_index):
        nonlocal selections
        selections += 1
        probe_backoff_indices.append(backoff_index)
        if selections % (failures_per_assignment + 1) == 0:
            return replica
        return None

    monkeypatch.setattr(router, "_select_from_candidate_replicas", select)
    backoff = AsyncMock()
    monkeypatch.setattr(router, "_backoff", backoff)
    tasks = [asyncio.create_task(router._choose_replica_for_request(owned_request))]
    try:
        await asyncio.wait_for(selection_started.wait(), timeout=2)
        # Older requests are retried while the only routing task owns a newer one.
        # Its successful selections will fulfill these older requests first.
        tasks.extend(
            asyncio.create_task(
                router._choose_replica_for_request(request, is_retry=True)
            )
            for request in requests[:-1]
        )
        await asyncio.sleep(0)
        release_selection.set()
        assert (
            await asyncio.wait_for(asyncio.gather(*tasks), timeout=2) == [replica] * 3
        )
        assert selections == 3 * (failures_per_assignment + 1)
        assert probe_backoff_indices == list(range(failures_per_assignment + 1)) * 3
        # Each success starts a new retry cycle; only failed selections back off.
        assert [call.args[0] for call in backoff.await_args_list] == (
            [0] * 3 if failures_per_assignment else []
        )
        assert router.curr_num_routing_tasks == 0
    finally:
        release_selection.set()
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        routing_tasks = list(router._routing_tasks)
        for task in routing_tasks:
            task.cancel()
        await asyncio.gather(*routing_tasks, return_exceptions=True)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "mixins",
    [(), (MultiplexMixin,), (FIFOMixin, MultiplexMixin)],
    ids=["base", "multiplex", "fifo_multiplex"],
)
@pytest.mark.parametrize("cancel", [False, True])
async def test_multiplexed_model_id_index_is_cleared(mixins, cancel):
    """Completed or cancelled requests must not be retained by model ID."""
    release_selection = asyncio.Event()
    # Two requests per model ID, so entries can complete out of order.
    requests = [fake_pending_request() for _ in range(6)]
    for i, request in enumerate(requests):
        request.metadata.multiplexed_model_id = f"model-{i % 3}"

    class Router(*mixins, RequestRouter):
        async def choose_replicas(self, candidate_replicas, pending_request=None):
            if cancel:
                await release_selection.wait()
            return [candidate_replicas]

    router = Router(
        deployment_id=DeploymentID(name="TEST_DEPLOYMENT"),
        handle_source=DeploymentHandleSource.REPLICA,
        self_actor_id="fake-actor-id",
        self_actor_handle=None,
        use_replica_queue_len_cache=True,
    )
    replica = FakeRunningReplica("replica")
    replica.set_queue_len_response(0)
    router.update_replicas([replica])
    tasks = [
        asyncio.create_task(router._choose_replica_for_request(request))
        for request in requests
    ]
    try:
        if cancel:
            await asyncio.sleep(0)
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
        else:
            assert (
                await asyncio.wait_for(asyncio.gather(*tasks), timeout=2)
                == [replica] * 6
            )
        assert router._pending_requests_by_model_id == {}
        assert router._pending_requests_by_id == {}
    finally:
        release_selection.set()
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        routing_tasks = list(router._routing_tasks)
        for task in routing_tasks:
            task.cancel()
        await asyncio.gather(*routing_tasks, return_exceptions=True)


@pytest.mark.asyncio
@pytest.mark.parametrize("cancel", [False, True])
async def test_blocked_head_does_not_retain_finished_requests(cancel):
    """A slow first request must not pin an unbounded tail of request arguments."""
    release = asyncio.Event()
    head = fake_pending_request()
    head.metadata.multiplexed_model_id = "model"

    class Router(RequestRouter):
        async def choose_replicas(self, candidate_replicas, pending_request=None):
            if pending_request is head:
                await release.wait()
            return [candidate_replicas]

    router = Router(
        deployment_id=DeploymentID(name="TEST_DEPLOYMENT"),
        handle_source=DeploymentHandleSource.REPLICA,
        self_actor_id="fake-actor-id",
        self_actor_handle=None,
        use_replica_queue_len_cache=True,
    )
    replica = FakeRunningReplica("replica")
    replica.set_queue_len_response(0)
    if not cancel:
        router.update_replicas([replica])
    first = asyncio.create_task(router._choose_replica_for_request(head))
    try:
        await asyncio.sleep(0)
        for _ in range(3):
            request = fake_pending_request()
            request.metadata.multiplexed_model_id = "model"
            if cancel:
                # No replicas yet. Cancellations also accumulate in the routing queue.
                task = asyncio.create_task(router._choose_replica_for_request(request))
                await asyncio.sleep(0)
                task.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await task
            else:
                assert (
                    await asyncio.wait_for(
                        router._choose_replica_for_request(request), timeout=2
                    )
                    == replica
                )

        assert not first.done()
        assert router.num_pending_requests == 1
        assert len(router._pending_requests_by_model_id["model"]) == 1
        if cancel:
            assert len(router._pending_requests_to_route) == 1
            router.update_replicas([replica])
        release.set()
        assert await asyncio.wait_for(first, timeout=2) == replica
    finally:
        release.set()
        first.cancel()
        await asyncio.gather(first, return_exceptions=True)


@pytest.mark.asyncio
async def test_fifo_retry_drops_previous_routing_task():
    """The next attempt can start before the first selector finishes cleanup."""
    started = asyncio.Event()
    release = asyncio.Event()
    first = fake_pending_request()
    original = first.future

    class Router(FIFOMixin, RequestRouter):
        async def choose_replicas(self, candidate_replicas, pending_request=None):
            if pending_request.future is original:
                started.set()
                try:
                    await asyncio.Event().wait()
                finally:
                    await release.wait()
            return [candidate_replicas]

    router = Router(
        deployment_id=DeploymentID(name="TEST_DEPLOYMENT"),
        handle_source=DeploymentHandleSource.REPLICA,
        self_actor_id="fake-actor-id",
        self_actor_handle=None,
        use_replica_queue_len_cache=True,
    )
    replica = FakeRunningReplica("replica")
    replica.set_queue_len_response(0)
    router.update_replicas([replica])
    task = asyncio.create_task(router._choose_replica_for_request(first))
    try:
        await asyncio.wait_for(started.wait(), timeout=2)
        # The second selector assigns a replica to the first request via FIFO.
        second = router._choose_replica_for_request(fake_pending_request())
        assert await asyncio.wait_for(second, timeout=2) == replica
        assert await asyncio.wait_for(task, timeout=2) == replica

        # Start the retry before allowing the original selector to finish.
        retry = asyncio.create_task(
            router._choose_replica_for_request(first, is_retry=True)
        )
        asyncio.get_running_loop().call_soon(release.set)
        assert await asyncio.wait_for(retry, timeout=2) == replica
        assert first.future is not original
        assert not router._routing_task_by_pending_request_future
    finally:
        release.set()
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)


if __name__ == "__main__":
    sys.exit(pytest.main(["-v", __file__]))
