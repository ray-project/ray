from typing import cast
from unittest.mock import MagicMock, patch

import pyarrow as pa
import pytest

import ray
from ray.actor import _ActorClassMethodMetadata
from ray.core.generated import common_pb2
from ray.data import TaskPoolStrategy
from ray.data._internal import remote_fn
from ray.data._internal.cluster_autoscaler import (
    get_or_create_autoscaling_coordinator,
)
from ray.data._internal.execution.interfaces import ExecutionResources, RefBundle
from ray.data._internal.execution.interfaces.ref_bundle import BlockEntry, BlockSlice
from ray.data._internal.execution.operators.input_data_buffer import InputDataBuffer
from ray.data._internal.execution.operators.map_operator import (
    get_safe_default_logical_memory,
)
from ray.data._internal.execution.operators.task_pool_map_operator import (
    TaskPoolMapOperator,
)
from ray.data.block import Block, BlockMetadata
from ray.types import ObjectRef
from ray.util.placement_group import PlacementGroup
from ray.util.scheduling_strategies import PlacementGroupSchedulingStrategy


def test_min_max_resource_requirements(ray_start_regular_shared, restore_data_context):
    data_context = ray.data.DataContext.get_current()
    op = TaskPoolMapOperator(
        map_transformer=MagicMock(),
        input_op=InputDataBuffer(data_context, input_data=MagicMock()),
        data_context=data_context,
        ray_remote_args={"num_cpus": 1},
    )
    op._metrics = MagicMock(
        obj_store_mem_max_pending_output_per_task=3, num_tasks_running=0
    )

    (
        min_resource_usage_bound,
        max_resource_usage_bound,
    ) = op.min_max_resource_requirements()

    # At a minimum, you need enough processors to run one task and enough object
    # store memory for a pending task.
    assert min_resource_usage_bound == ExecutionResources(
        cpu=1, gpu=0, object_store_memory=3
    )
    # With no configured limit and no queued work, demand stays unbounded: there
    # is nothing to hoard budget from. Max GPU/memory is 0 (not inf) to prevent
    # hoarding.
    assert max_resource_usage_bound == ExecutionResources.for_limits(gpu=0, memory=0)


def test_max_resource_demand_tracks_runnable_tasks(
    ray_start_regular_shared, restore_data_context
):
    """Demand is bounded by running tasks plus input blocks queued to run."""
    data_context = ray.data.DataContext.get_current()
    op = TaskPoolMapOperator(
        map_transformer=MagicMock(),
        input_op=InputDataBuffer(data_context, input_data=MagicMock()),
        data_context=data_context,
        ray_remote_args={"num_cpus": 1},
    )
    op._metrics = MagicMock(
        obj_store_mem_max_pending_output_per_task=0, num_tasks_running=0
    )

    # One task is running and no other input is queued.
    op._metrics.num_tasks_running = 1
    _, max_bound = op.min_max_resource_requirements(num_queued_input_blocks=0)
    assert max_bound.cpu == 1

    # Two more input blocks are queued and can be dispatched.
    op._metrics.num_tasks_running = 2
    _, max_bound = op.min_max_resource_requirements(num_queued_input_blocks=2)
    assert max_bound.cpu == 4


def test_max_resource_demand_respects_configured_concurrency(
    ray_start_regular_shared, restore_data_context
):
    """An explicit `max_concurrency` is a deliberate bound and is left unchanged."""
    data_context = ray.data.DataContext.get_current()
    op = TaskPoolMapOperator(
        map_transformer=MagicMock(),
        input_op=InputDataBuffer(data_context, input_data=MagicMock()),
        data_context=data_context,
        ray_remote_args={"num_cpus": 1},
        max_concurrency=8,
    )
    op._metrics = MagicMock(
        obj_store_mem_max_pending_output_per_task=0, num_tasks_running=1
    )

    _, max_bound = op.min_max_resource_requirements()
    assert max_bound.cpu == 8


def test_dynamic_remote_args_inject_context_label_selector(
    ray_start_regular_shared, restore_data_context
):
    """ExecutionOptions.label_selector should propagate to ray_remote_args."""
    data_context = ray.data.DataContext.get_current()
    data_context.execution_options.label_selector = {"subcluster": "train"}

    op = TaskPoolMapOperator(
        map_transformer=MagicMock(),
        input_op=InputDataBuffer(data_context, input_data=MagicMock()),
        data_context=data_context,
        ray_remote_args={"num_cpus": 1},
    )
    args = op._get_dynamic_ray_remote_args()
    assert args["label_selector"] == {"subcluster": "train"}


def test_dynamic_remote_args_op_wins_on_collision(
    ray_start_regular_shared, restore_data_context
):
    """Operator-level label_selector wins on key conflict with ExecutionOptions."""
    data_context = ray.data.DataContext.get_current()
    data_context.execution_options.label_selector = {"subcluster": "train"}

    op = TaskPoolMapOperator(
        map_transformer=MagicMock(),
        input_op=InputDataBuffer(data_context, input_data=MagicMock()),
        data_context=data_context,
        ray_remote_args={
            "num_cpus": 1,
            "label_selector": {"subcluster": "val", "node": "X"},
        },
    )
    args = op._get_dynamic_ray_remote_args()
    # Operator's "subcluster" wins; "node" is preserved.
    assert args["label_selector"] == {"subcluster": "val", "node": "X"}


def test_dynamic_remote_args_no_label_when_unset(
    ray_start_regular_shared, restore_data_context
):
    """No label_selector key is added when ExecutionOptions.label_selector is unset."""
    data_context = ray.data.DataContext.get_current()
    # Ensure unset.
    data_context.execution_options.label_selector = None

    op = TaskPoolMapOperator(
        map_transformer=MagicMock(),
        input_op=InputDataBuffer(data_context, input_data=MagicMock()),
        data_context=data_context,
        ray_remote_args={"num_cpus": 1},
    )
    args = op._get_dynamic_ray_remote_args()
    assert "label_selector" not in args


@pytest.mark.parametrize(
    "user_labels",
    [
        None,
        {"team": "ingest"},
        {TaskPoolMapOperator._OPERATOR_ID_LABEL_KEY: "not-this-op"},
    ],
)
def test_dynamic_remote_args_keep_operator_id_label(
    ray_start_regular_shared, restore_data_context, user_labels
):
    """`.options()` replaces `_labels`, so the operator id must be merged back in."""
    data_context = ray.data.DataContext.get_current()
    ray_remote_args = {"num_cpus": 1}
    if user_labels is not None:
        ray_remote_args["_labels"] = user_labels

    op = TaskPoolMapOperator(
        map_transformer=MagicMock(),
        input_op=InputDataBuffer(data_context, input_data=MagicMock()),
        data_context=data_context,
        ray_remote_args=ray_remote_args,
    )
    labels = op._get_dynamic_ray_remote_args()["_labels"]

    # User labels survive; the operator id is always present and always wins.
    assert labels == {
        **(user_labels or {}),
        TaskPoolMapOperator._OPERATOR_ID_LABEL_KEY: op.id,
    }


def test_operators_with_same_remote_args_share_map_task(
    ray_start_regular_shared, restore_data_context
):
    """The operator id must not be part of the `cached_remote_fn` cache key."""
    data_context = ray.data.DataContext.get_current()

    def make_op():
        return TaskPoolMapOperator(
            map_transformer=MagicMock(),
            input_op=InputDataBuffer(data_context, input_data=MagicMock()),
            data_context=data_context,
            ray_remote_args={"num_cpus": 1},
        )

    op1, op2 = make_op(), make_op()
    assert op1.id != op2.id
    assert op1._map_task is op2._map_task


@pytest.mark.parametrize("isolate_workers", [False, True])
def test_isolated_operators_share_map_task(
    ray_start_regular_shared, restore_data_context, isolate_workers
):
    """The isolation `runtime_env` is per operator, so it must not be in the cache key."""
    data_context = ray.data.DataContext.get_current()

    def make_op():
        return TaskPoolMapOperator(
            map_transformer=MagicMock(),
            input_op=InputDataBuffer(data_context, input_data=MagicMock()),
            data_context=data_context,
            ray_remote_args={
                "num_cpus": 1,
                "runtime_env": {"env_vars": {"USER_VAR": "1"}},
            },
            isolate_workers=isolate_workers,
        )

    op1, op2 = make_op(), make_op()
    assert op1._map_task is op2._map_task

    env_vars = op1._get_dynamic_ray_remote_args()["runtime_env"]["env_vars"]
    expected = {"USER_VAR": "1"}
    if isolate_workers:
        expected["__RAY_DATA_OPERATOR_ID"] = op1.id
    assert env_vars == expected


@pytest.mark.parametrize("runtime_env", [None, {"env_vars": None}])
def test_isolate_workers_handles_none_runtime_env(
    ray_start_regular_shared, restore_data_context, runtime_env
):
    """`runtime_env` or `env_vars` set to `None` is treated as empty."""
    data_context = ray.data.DataContext.get_current()
    op = TaskPoolMapOperator(
        map_transformer=MagicMock(),
        input_op=InputDataBuffer(data_context, input_data=MagicMock()),
        data_context=data_context,
        ray_remote_args={"num_cpus": 1, "runtime_env": runtime_env},
        isolate_workers=True,
    )

    env_vars = op._get_dynamic_ray_remote_args()["runtime_env"]["env_vars"]
    assert env_vars == {"__RAY_DATA_OPERATOR_ID": op.id}


@pytest.mark.parametrize("pipeline", ["map_batches", "take", "isolated_read"])
def test_repeated_executions_do_not_grow_driver_caches(
    ray_start_regular_shared, restore_data_context, pipeline
):
    """Running the same pipeline again must not add entries to driver-side caches."""
    ray.data.DataContext.get_current().isolate_read_workers = (
        pipeline == "isolated_read"
    )

    def run():
        ds = ray.data.range(4, override_num_blocks=2).map_batches(
            lambda batch: batch, compute=TaskPoolStrategy(size=1)
        )
        if pipeline == "take":
            # Stops partway through a block, so the limit operator slices it.
            ds.take(3)
        else:
            ds.take_all()

    # The coordinator is created lazily on the first (throttled) resource request, so
    # create it here instead of relying on the warm-up run to reach it.
    get_or_create_autoscaling_coordinator()
    run()
    sizes = (len(remote_fn.CACHED_FUNCTIONS), len(_ActorClassMethodMetadata._cache))
    for _ in range(5):
        run()
    assert (
        len(remote_fn.CACHED_FUNCTIONS),
        len(_ActorClassMethodMetadata._cache),
    ) == sizes


def _lineage_reconstruction_task(operator_id: str):
    task = common_pb2.LineageReconstructionTask()
    task.labels[TaskPoolMapOperator._OPERATOR_ID_LABEL_KEY] = operator_id
    return task


@pytest.mark.parametrize("num_reconstruction_tasks", [0, 1, 3])
def test_extra_resource_usage_counts_lineage_reconstruction_tasks(
    ray_start_regular_shared, restore_data_context, num_reconstruction_tasks
):
    """Lineage reconstruction tasks are charged to the operator that owns them."""
    data_context = ray.data.DataContext.get_current()
    op = TaskPoolMapOperator(
        map_transformer=MagicMock(),
        input_op=InputDataBuffer(data_context, input_data=MagicMock()),
        data_context=data_context,
        ray_remote_args={"num_cpus": 1, "num_gpus": 2},
    )

    task_infos = []
    if num_reconstruction_tasks:
        task_infos.append(
            (_lineage_reconstruction_task(op.id), num_reconstruction_tasks)
        )

    with patch(
        "ray.data._internal.execution.operators.task_pool_map_operator"
        ".get_local_ongoing_lineage_reconstruction_tasks",
        return_value=task_infos,
    ):
        assert op.extra_resource_usage() == ExecutionResources(
            cpu=1 * num_reconstruction_tasks, gpu=2 * num_reconstruction_tasks
        )


def test_extra_resource_usage_respects_context_switch(
    ray_start_regular_shared, restore_data_context
):
    """The switch turns the accounting off without touching anything else."""
    data_context = ray.data.DataContext.get_current()
    data_context.enable_lineage_reconstruction_resource_accounting = False

    op = TaskPoolMapOperator(
        map_transformer=MagicMock(),
        input_op=InputDataBuffer(data_context, input_data=MagicMock()),
        data_context=data_context,
        ray_remote_args={"num_cpus": 1},
    )

    with patch(
        "ray.data._internal.execution.operators.task_pool_map_operator"
        ".get_local_ongoing_lineage_reconstruction_tasks",
        return_value=[(_lineage_reconstruction_task(op.id), 4)],
    ):
        assert op.extra_resource_usage() == ExecutionResources.zero()

        # Flipping it back on re-enables the accounting on the same operator.
        data_context.enable_lineage_reconstruction_resource_accounting = True
        assert op.extra_resource_usage() == ExecutionResources(cpu=4, gpu=0)


def test_extra_resource_usage_ignores_other_operators(
    ray_start_regular_shared, restore_data_context
):
    """Reconstruction tasks belonging to a different operator aren't counted."""
    data_context = ray.data.DataContext.get_current()
    op = TaskPoolMapOperator(
        map_transformer=MagicMock(),
        input_op=InputDataBuffer(data_context, input_data=MagicMock()),
        data_context=data_context,
        ray_remote_args={"num_cpus": 1},
    )

    task_infos = [
        (_lineage_reconstruction_task("some_other_operator_id"), 5),
        (_lineage_reconstruction_task(op.id), 2),
        # A task with no operator label at all, e.g. one submitted outside Data.
        (common_pb2.LineageReconstructionTask(), 7),
    ]

    with patch(
        "ray.data._internal.execution.operators.task_pool_map_operator"
        ".get_local_ongoing_lineage_reconstruction_tasks",
        return_value=task_infos,
    ):
        assert op.extra_resource_usage() == ExecutionResources(cpu=2, gpu=0)


def _bundle(*estimates, num_rows=1, slices=None):
    """A bundle with one block of ``num_rows`` rows per estimate, carrying it."""
    blocks = tuple(
        BlockEntry(
            ref=cast(ObjectRef[Block], ray.put(pa.table({"id": [1] * num_rows}))),
            metadata=BlockMetadata(
                num_rows=num_rows,
                size_bytes=1,
                exec_stats=None,
                consumer_memory_bytes=e,
            ),
        )
        for e in estimates
    )
    return RefBundle(blocks=blocks, owns_blocks=True, schema=None, slices=slices)


def _memory_estimating_op(data_context, ray_remote_args=None, **kwargs):
    return TaskPoolMapOperator(
        map_transformer=MagicMock(),
        input_op=InputDataBuffer(data_context, input_data=MagicMock()),
        data_context=data_context,
        ray_remote_args=ray_remote_args or {"num_cpus": 1},
        memory_from_input_estimate=True,
        **kwargs,
    )


def test_memory_from_input_estimate(ray_start_regular_shared, restore_data_context):
    """A task asks for its input blocks' estimates summed, capped at the safe default
    and at the node's memory, in place of the default memory; a memory the caller
    set wins, and a task in a placement group asks for none."""
    data_context = ray.data.DataContext.get_current()

    def memory(op, *estimates):
        bundle = _bundle(*estimates) if estimates else None
        return op._get_dynamic_ray_remote_args(input_bundle=bundle).get("memory")

    op = _memory_estimating_op(data_context)
    node_memory = int(ray.cluster_resources()["memory"])
    cap = min(get_safe_default_logical_memory(op._ray_remote_args), node_memory)
    assert [memory(op, 100), memory(op, 50, 60)] == [100, 110]
    assert memory(op, 10 * cap) == cap
    # A safe default past the node's memory leaves the node's as the cap.
    many_cpus_op = _memory_estimating_op(
        data_context, ray_remote_args={"num_cpus": 10_000}
    )
    assert memory(many_cpus_op, 10 * node_memory) == node_memory
    # A sliced block asks for its share of the rows.
    sliced = _bundle(
        100, num_rows=4, slices=(BlockSlice(start_offset=0, end_offset=1),)
    )
    assert op._get_dynamic_ray_remote_args(input_bundle=sliced)["memory"] == 25
    # Without an estimate on every block, or without a bundle, the static args stand.
    assert memory(op, 50, None) is None
    assert memory(op) is None
    # The per-task figure the resource manager admits tasks on stays static.
    assert op.per_task_resource_allocation().memory == 0

    # The default logical memory gives way to an estimate and stands without one.
    op = _memory_estimating_op(data_context, default_logical_memory_enabled=True)
    default = get_safe_default_logical_memory(op._ray_remote_args)
    assert [memory(op, 100), memory(op, None)] == [100, default]
    op = _memory_estimating_op(
        data_context, ray_remote_args={"num_cpus": 1, "memory": 7}
    )
    assert memory(op, 100) == 7

    # A placement group's bundles may hold no memory to give.
    in_group = {
        "num_cpus": 1,
        "scheduling_strategy": PlacementGroupSchedulingStrategy(PlacementGroup.empty()),
    }
    op = _memory_estimating_op(data_context, ray_remote_args=in_group)
    assert memory(op, 100) is None


if __name__ == "__main__":
    import sys

    sys.exit(pytest.main(["-v", __file__]))
