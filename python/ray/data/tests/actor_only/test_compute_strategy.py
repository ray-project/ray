import pytest

import ray
from ray.data._internal.compute import ActorPoolStrategy, TaskPoolStrategy
from ray.data._internal.execution.execution_flags import (
    actor_only_backend_enabled,
)
from ray.data._internal.execution.operators.actor_pool_map_operator import (
    _pop_actor_task_remote_args,
)
from ray.data._internal.util import get_compute_strategy
from ray.data.expressions import col


def _identity(batch):
    return batch


class _Identity:
    def __call__(self, batch):
        return batch


def test_plain_function_with_actor_pool_strategy():
    actor_pool = ActorPoolStrategy(min_size=1, max_size=20)
    assert (
        get_compute_strategy(
            _identity,
            compute=actor_pool,
            data_context=ray.data.DataContext.get_current(),
        )
        is actor_pool
    )


def test_plain_function_with_actor_pool_strategy_rejected_without_backend(
    monkeypatch: pytest.MonkeyPatch,
):
    monkeypatch.delenv("RAY_DATA_ACTOR_ONLY_BACKEND", raising=False)
    assert not actor_only_backend_enabled(ray.data.DataContext.get_current())

    with pytest.raises(ValueError, match="regular functions with the actor"):
        get_compute_strategy(
            _identity,
            compute=ActorPoolStrategy(min_size=1, max_size=20),
            data_context=ray.data.DataContext.get_current(),
        )


def test_callable_class_with_task_pool_strategy_still_rejected():
    with pytest.raises(ValueError, match="callable classes with the task"):
        get_compute_strategy(
            _Identity,
            compute=TaskPoolStrategy(),
            data_context=ray.data.DataContext.get_current(),
        )


def test_function_actor_pool_honors_captured_dataset_context(
    ray_start_2_cpus_shared, restore_data_context, monkeypatch
):
    monkeypatch.delenv("RAY_DATA_ACTOR_ONLY_BACKEND", raising=False)
    ctx = ray.data.DataContext.get_current()
    ctx._actor_only_backend_override = True
    ds = ray.data.range(4, override_num_blocks=1)
    ctx._actor_only_backend_override = False
    compute = ActorPoolStrategy(size=1)

    ds = (
        ds.map(lambda row: row, compute=compute)
        .flat_map(lambda row: [row], compute=compute)
        .filter(lambda row: True, compute=compute)
        .filter(expr=col("id") >= 0, compute=compute)
        .map_batches(lambda batch: batch, compute=compute)
    )
    assert ds.take_all() == [{"id": i} for i in range(4)]


def test_function_actor_pool_rejected_when_dataset_disables_backend(
    ray_start_2_cpus_shared, restore_data_context, monkeypatch
):
    monkeypatch.setenv("RAY_DATA_ACTOR_ONLY_BACKEND", "1")
    ctx = ray.data.DataContext.get_current()
    ctx._actor_only_backend_override = False
    ds = ray.data.range(4, override_num_blocks=1)
    ctx._actor_only_backend_override = True

    with pytest.raises(ValueError, match="regular functions with the actor"):
        ds.map_batches(lambda batch: batch, compute=ActorPoolStrategy(size=1))


def test_pop_actor_task_remote_args_translates_task_options():
    remote_args = {
        "num_cpus": 1,
        "retry_exceptions": True,
        "_generator_backpressure_num_objects": 4,
        "max_retries": 0,
        "num_returns": 2,
        "max_calls": 1,
        "_num_objects_per_yield": 8,
    }

    task_args = _pop_actor_task_remote_args(remote_args)

    assert task_args == {
        "retry_exceptions": True,
        "_generator_backpressure_num_objects": 4,
        "max_task_retries": 0,
    }
    assert remote_args == {"num_cpus": 1}


if __name__ == "__main__":
    import sys

    sys.exit(pytest.main(["-v", __file__]))
