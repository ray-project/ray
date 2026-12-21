import sys
from types import SimpleNamespace

import pytest

from ray.data._internal.experimental.execution.sizer.min_sizes import MinSizeWatch
from ray.data.tests.actor_only.actor_only_test_utils import FakeClock
from ray.exceptions import GetTimeoutError


class _Op:
    """The parts of an op ``MinSizeWatch`` reads."""

    def __init__(
        self, *, serving=1, min_size=4, deadline_s=300, held=False, done=False
    ):
        self.name = "Map"
        self.serving = serving
        self.held = held
        self.done = done
        self.actor_pool = SimpleNamespace(
            num_serving_actors=lambda: self.serving, min_size=lambda: min_size
        )
        self.data_context = SimpleNamespace(wait_for_min_actors_s=deadline_s)

    def awaiting_first_input(self):
        return self.held

    def will_launch_no_more_tasks(self):
        return self.done


def _check_at(watch, clock, op, t):
    clock.now = t
    watch.check([op])


@pytest.mark.parametrize(
    "op",
    [
        pytest.param(_Op(held=True, deadline_s=10), id="held"),
        pytest.param(_Op(done=True, deadline_s=10), id="no-more-tasks"),
        pytest.param(_Op(serving=4, deadline_s=10), id="at-min-size"),
    ],
)
def test_min_size_watch_ignores_ops_not_waiting(op, caplog, propagate_logs):
    clock = FakeClock()
    watch = MinSizeWatch(clock=clock)
    for t in (0, 100, 1000):
        _check_at(watch, clock, op, t)
    assert "minimum actors" not in caplog.text


def test_min_size_watch_warns_every_minute(caplog, propagate_logs):
    clock = FakeClock()
    watch = MinSizeWatch(clock=clock)
    op = _Op()
    warnings = []
    for t in (0, 59, 60, 119, 120):
        caplog.clear()
        _check_at(watch, clock, op, t)
        warnings.append("1/4 minimum actors started" in caplog.text)
    assert warnings == [False, False, True, False, True]


def test_min_size_watch_fails_past_the_deadline():
    clock = FakeClock()
    watch = MinSizeWatch(clock=clock)
    op = _Op(deadline_s=60)
    _check_at(watch, clock, op, 0)
    _check_at(watch, clock, op, 59)
    with pytest.raises(GetTimeoutError, match="1/4 minimum actors"):
        _check_at(watch, clock, op, 60)


def test_min_size_watch_never_fails_without_a_deadline():
    clock = FakeClock()
    watch = MinSizeWatch(clock=clock)
    op = _Op(deadline_s=-1)
    for t in (0, 300, 10_000):
        _check_at(watch, clock, op, t)


def test_min_size_watch_restarts_the_wait_after_the_op_reaches_min_size():
    """An op that reaches its min size and falls below it again starts a new
    wait, so the time it spent below before does not count."""
    clock = FakeClock()
    watch = MinSizeWatch(clock=clock)
    op = _Op(deadline_s=60)
    _check_at(watch, clock, op, 0)
    op.serving = 4
    _check_at(watch, clock, op, 50)
    op.serving = 1
    _check_at(watch, clock, op, 100)
    _check_at(watch, clock, op, 159)
    with pytest.raises(GetTimeoutError):
        _check_at(watch, clock, op, 160)


if __name__ == "__main__":
    sys.exit(pytest.main(["-v", __file__]))
