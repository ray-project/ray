"""Integration tests of lineage reconstruction with the Ray Data streaming executor.
"""

import collections
from typing import TYPE_CHECKING, Callable, Dict, List, Sequence
from unittest.mock import MagicMock

import pytest

import ray
from ray.data import ActorPoolStrategy, Dataset
from ray.data._internal.datasource.parquet_datasink import ParquetDatasink
from ray.data._internal.execution.interfaces.physical_operator import DataOpTask
from ray.data._internal.execution.interfaces.ref_bundle import ReconstructionStamp
from ray.data._internal.execution.lineage_tracker import (
    LineageTracker,
    parse_lineage_task_id,
)
from ray.data._internal.execution.operators.map_operator import MapOperator
from ray.data._internal.execution.streaming_executor_state import (
    _reconstruct_lost_object,
)
from ray.data.block import BlockAccessor
from ray.data.context import DataContext
from ray.data.exceptions import LineageReconstructionError
from ray.data.tests.conftest import *  # noqa: F401, F403
from ray.data.tests.util import create_map_transformer_from_block_fn
from ray.exceptions import ObjectLostError
from ray.job_config import JobConfig
from ray.tests.conftest import *  # noqa: F401, F403

if TYPE_CHECKING:
    from ray.data._internal.execution.interfaces import RefBundle

# Four CPUs, so seed and child tasks run at the same time and the end-to-end tests see
# more than one ordering.
reconstruction_enabled = pytest.mark.parametrize(
    "ray_start_regular_shared",
    [
        {
            "num_cpus": 4,
            "job_config": JobConfig(_disable_job_level_lineage_reconstruction=True),
        }
    ],
    indirect=True,
    ids=["data_reconstruction_on"],
)

reconstruction_disabled = pytest.mark.parametrize(
    "ray_start_regular_shared",
    [{"job_config": JobConfig(_disable_job_level_lineage_reconstruction=False)}],
    indirect=True,
    ids=["data_reconstruction_off"],
)


def _lost_error() -> ObjectLostError:
    return ObjectLostError(ray.ObjectRef.nil().hex(), None, "injected by test")


def _nodes(tracker):
    return tracker._lineage_task_id_to_task_node


def _produced_bundles(simple_data):
    """``make_ref_bundles`` plus the per-block exec stats a real task output carries.

    ``OpRuntimeMetrics.on_task_output_generated`` asserts on them, so bundles fed
    straight into a task's output callback need them where plain inputs do not.
    """
    import pandas as pd
    import pyarrow as pa

    from ray.data._internal.execution.interfaces import BlockEntry, RefBundle
    from ray.data.block import BlockAccessor, BlockExecStats

    bundles = []
    for rows in simple_data:
        block = pd.DataFrame({"id": rows})
        exec_stats = BlockExecStats.builder().build(block_ser_time_s=0.0)
        bundles.append(
            RefBundle(
                (
                    BlockEntry(
                        ray.put(block),  # pyrefly: ignore[bad-argument-type]
                        BlockAccessor.for_block(block).get_metadata(
                            block_exec_stats=exec_stats
                        ),
                    ),
                ),
                owns_blocks=True,
                schema=pa.Schema.from_pandas(block, preserve_index=False),
            )
        )
    return bundles


def _seed_and_consumer_ops():
    """A started seed operator reading from an ``InputDataBuffer`` and a started
    consumer of its output, sharing one ``LineageTracker``.

    Returns:
        The seed operator, the consumer operator, the seed input and the tracker.
    """
    from ray.data._internal.execution.interfaces import ExecutionOptions
    from ray.data._internal.execution.operators.input_data_buffer import InputDataBuffer
    from ray.data._internal.execution.util import make_ref_bundles

    ctx = DataContext.get_current()
    seed_input = make_ref_bundles([[0]])[0]
    producer = MapOperator.create(
        create_map_transformer_from_block_fn(lambda block, _: block),
        input_op=InputDataBuffer(ctx, [seed_input]),
        data_context=ctx,
        name="Seed",
    )
    consumer = MapOperator.create(
        create_map_transformer_from_block_fn(lambda block, _: block),
        input_op=producer,
        data_context=ctx,
        name="Consumer",
    )
    tracker = LineageTracker()
    producer.start(ExecutionOptions(), noop_counter(), tracker)  # noqa: F405
    consumer.start(ExecutionOptions(), noop_counter(), tracker)  # noqa: F405
    return producer, consumer, seed_input, tracker


def _drain(op):
    """Every bundle in ``op``'s output queue, in order."""
    bundles = []
    while op.has_next():
        bundles.append(op.get_next())
    return bundles


def _lose(topology: Dict, tracker: LineageTracker, lost_task_id: str) -> None:
    """Report that ``lost_task_id``'s output was lost, the way the executor does.

    Args:
        topology: The operator topology to reconstruct in.
        tracker: The lineage tracker the operators share.
        lost_task_id: The lineage task ID of the task whose output was lost.
    """
    _reconstruct_lost_object(
        topology, tracker, lost_task_id, frozenset(), _lost_error()
    )


def test_losses_before_the_seed_is_submitted_share_one_reconstruction_task(
    ray_start_regular_shared,  # noqa: F405
):
    """Two children of one seed lose their output before the seed's re-execution is
    submitted.

    The executor re-injects the seed once and batches the second plan into it. The
    one re-run then serves both plans. It withholds each re-produced output under the
    plan whose child needs it, and releases each child once under its own plan.
    """
    from ray.data._internal.execution.interfaces.physical_operator import (
        TaskExecDriverStats,
    )
    from ray.data._internal.execution.lineage_tracker import ParentBlockOutput
    from ray.data._internal.execution.util import make_ref_bundles

    producer, consumer, seed_input, tracker = _seed_and_consumer_ops()

    # First run: the seed fans two blocks out to two children, then completes.
    seed_task_id = producer._lineage_task_id_for(0)
    child_task_ids = [consumer._lineage_task_id_for(index) for index in range(2)]
    first_run = make_ref_bundles([[1], [2]])
    tracker.register_task_submission(seed_task_id, [])
    tracker.register_seed_input(seed_task_id, seed_input)
    for output_index, (child_task_id, bundle) in enumerate(
        zip(child_task_ids, first_run)
    ):
        block_id = bundle.block_refs[0].hex()  # pyrefly: ignore[missing-attribute]
        tracker.register_block_output(seed_task_id, block_id, output_index)
        tracker.register_block_queued(seed_task_id, output_index)
        tracker.register_task_submission(
            child_task_id, tracker.resolve_dependencies([block_id])
        )
    tracker.register_task_complete(seed_task_id, num_outputs=len(child_task_ids))

    # Both children are lost before the seed's re-execution is submitted. Each plan
    # is keyed by its lost child. The first loss re-injects the seed, and the second
    # is batched into that queued re-execution instead of re-injecting it again.
    plan_ids = child_task_ids
    source_op = producer.input_dependencies[0]
    topology = {source_op: MagicMock(), producer: MagicMock(), consumer: MagicMock()}
    for child_task_id in child_task_ids:
        _lose(topology, tracker, child_task_id)
    (call,) = topology[source_op].add_output.call_args_list
    reinjected = call.args[0]
    assert reinjected.reconstruction_stamp == ReconstructionStamp(
        seed_task_id, frozenset({plan_ids[0]})
    )
    assert producer._batched_plans == {seed_task_id: {plan_ids[1]}}

    # The one re-execution is submitted under both plans.
    producer._submit_data_task(MagicMock(), reinjected)
    (task,) = producer._data_tasks.values()
    assert task.lineage_task_id == seed_task_id
    assert task.reconstruction_plan_ids == frozenset(plan_ids)
    assert producer._batched_plans == {}

    # Each re-produced output is withheld under exactly the plan whose child needs
    # it. Nothing reaches the output queue before the last withheld output.
    second_run = _produced_bundles([[1], [2]])
    task._output_ready_callback(second_run[0])
    assert not producer.has_next()
    assert producer._reconstruction_outputs == {
        plan_ids[0]: {ParentBlockOutput(seed_task_id, 0): second_run[0]},
    }

    # The last withheld output releases each child once, under its own plan, before
    # the task completes.
    task._output_ready_callback(second_run[1])
    released = _drain(producer)
    assert [bundle.block_refs for bundle in released] == [
        second_run[0].block_refs,
        second_run[1].block_refs,
    ]
    assert [bundle.reconstruction_stamp for bundle in released] == [
        ReconstructionStamp(child_task_ids[0], frozenset({plan_ids[0]})),
        ReconstructionStamp(child_task_ids[1], frozenset({plan_ids[1]})),
    ]
    assert producer._reconstruction_outputs == {}

    # Completing releases nothing more.
    task._task_done_callback(
        None, None, TaskExecDriverStats(task_output_backpressure_s=0.0), False
    )
    assert not producer.has_next()


def test_joined_plans_sharing_a_child_release_it_once(
    ray_start_regular_shared,  # noqa: F405
):
    """Two leaves under one child of a seed are lost while the seed's re-execution
    is still queued.

    Both plans need that child, and they share one seed re-run. The re-run
    withholds the child's input under both plans, then releases it once for both,
    and the child is submitted once under both plans.
    """
    from ray.data._internal.execution.interfaces.physical_operator import (
        TaskExecDriverStats,
    )
    from ray.data._internal.execution.util import make_ref_bundles

    producer, consumer, seed_input, tracker = _seed_and_consumer_ops()

    # First run: the seed feeds one child, which fans two blocks out to two leaves.
    seed_task_id = producer._lineage_task_id_for(0)
    child_task_id = consumer._lineage_task_id_for(0)
    leaf_task_ids = ["leaf:0", "leaf:1"]
    seed_block_ref = make_ref_bundles([[1]])[0].block_refs[0]
    seed_block_id = seed_block_ref.hex()  # pyrefly: ignore[missing-attribute]
    tracker.register_task_submission(seed_task_id, [])
    tracker.register_block_output(seed_task_id, seed_block_id, 0)
    tracker.register_block_queued(seed_task_id, 0)
    tracker.register_task_submission(
        child_task_id, tracker.resolve_dependencies([seed_block_id])
    )
    for output_index, leaf_task_id in enumerate(leaf_task_ids):
        child_block_id = f"{child_task_id}/{output_index}"
        tracker.register_block_output(child_task_id, child_block_id, output_index)
        tracker.register_block_queued(child_task_id, output_index)
        tracker.register_task_submission(
            leaf_task_id, tracker.resolve_dependencies([child_block_id])
        )

    # Both leaves are lost. The second plan joins the first plan's queued seed
    # re-execution even though both plans need the same child.
    plan_ids = [
        tracker.register_task_failed(leaf_task_id)[1] for leaf_task_id in leaf_task_ids
    ]
    stamped_seed_input = producer.stamp_seed_reconstruction_task(
        seed_task_id, {plan_ids[0]}, seed_input
    )
    assert producer.join_queued_reconstruction_task(seed_task_id, {plan_ids[1]})

    producer._submit_data_task(MagicMock(), stamped_seed_input)
    (task,) = producer._data_tasks.values()
    assert task.reconstruction_plan_ids == frozenset(plan_ids)

    # The child's input is the last withheld output under both plans, so producing it
    # releases the child once, for both plans, before the task completes.
    (second_run,) = _produced_bundles([[1]])
    task._output_ready_callback(second_run)
    (released,) = _drain(producer)
    assert released.block_refs == second_run.block_refs
    assert released.reconstruction_stamp == ReconstructionStamp(
        child_task_id, frozenset(plan_ids)
    )
    assert producer._reconstruction_outputs == {}

    # Completing releases nothing more.
    task._task_done_callback(
        None, None, TaskExecDriverStats(task_output_backpressure_s=0.0), False
    )
    assert not producer.has_next()

    # The child is submitted once, as a re-execution of both plans.
    consumer._submit_data_task(MagicMock(), released)
    (child_task,) = consumer._data_tasks.values()
    assert child_task.lineage_task_id == child_task_id
    assert child_task.reconstruction_plan_ids == frozenset(plan_ids)


def test_seed_re_execution_is_stamped_only_with_plans_that_traced_to_it(
    ray_start_regular_shared,  # noqa: F405
):
    """A task re-executing for two plans loses its input, and only one plan's trace
    reaches the seed.

    The other plan's trace stops at the child's reconstruction task already queued
    for that plan, which also re-produces the task's input for it. So the seed must
    re-execute for the first plan only.
    """
    from ray.data._internal.execution.interfaces import ExecutionOptions

    producer, consumer, seed_input, tracker = _seed_and_consumer_ops()
    # x and y are two tasks of an operator downstream of the child.
    grandchild_op = MapOperator.create(
        create_map_transformer_from_block_fn(lambda block, _: block),
        input_op=consumer,
        data_context=DataContext.get_current(),
        name="Grandchild",
    )
    grandchild_op.start(ExecutionOptions(), noop_counter(), tracker)  # noqa: F405
    source_op = producer.input_dependencies[0]
    topology = {
        source_op: MagicMock(),
        producer: MagicMock(),
        consumer: MagicMock(),
        grandchild_op: MagicMock(),
    }

    def lose(lost_task_id, plan_ids):
        calls = topology[source_op].add_output.call_args_list
        num_calls = len(calls)
        _reconstruct_lost_object(
            topology,
            tracker,
            lost_task_id,
            frozenset(plan_ids),
            ObjectLostError(ray.ObjectRef.nil().hex(), None, "injected by test"),
        )
        # The seed's re-injected input, or None if the loss joined a queued one.
        return calls[-1].args[0] if len(calls) > num_calls else None

    # First run.
    seed_task_id = producer._lineage_task_id_for(0)
    child_task_id = consumer._lineage_task_id_for(0)
    x, y = (grandchild_op._lineage_task_id_for(index) for index in range(2))
    seed_block_id = "seed/0"
    tracker.register_task_submission(seed_task_id, [])
    tracker.register_seed_input(seed_task_id, seed_input)
    tracker.register_block_output(seed_task_id, seed_block_id, 0)
    tracker.register_block_queued(seed_task_id, 0)
    tracker.register_task_complete(seed_task_id, num_outputs=1)
    tracker.register_task_submission(
        child_task_id, tracker.resolve_dependencies([seed_block_id])
    )
    for output_index, task_id in enumerate([x, y]):
        block_id = f"{child_task_id}/{output_index}"
        tracker.register_block_output(child_task_id, block_id, output_index)
        tracker.register_block_queued(child_task_id, output_index)
        tracker.register_task_submission(
            task_id, tracker.resolve_dependencies([block_id])
        )
    tracker.register_task_complete(child_task_id, num_outputs=2)
    for output_index in range(2):
        tracker.register_block_output(x, f"{x}/{output_index}", output_index)
        tracker.register_block_queued(x, output_index)
    tracker.register_task_complete(x, num_outputs=2)
    tracker.register_block_output(y, f"{y}/0", 0)
    tracker.register_block_queued(y, 0)
    tracker.register_task_complete(y, num_outputs=1)
    tracker.register_task_submission("leaf:0", tracker.resolve_dependencies([f"{x}/0"]))
    tracker.register_task_submission(
        "leaf:1", tracker.resolve_dependencies([f"{x}/1", f"{y}/0"])
    )

    # Both leaves are lost. P2 joins P1's queued seed re-execution.
    p1, p2 = "leaf:0", "leaf:1"
    first_copy = lose(p1, [])
    assert first_copy is not None
    assert lose(p2, []) is None
    assert producer._batched_plans == {seed_task_id: {p2}}

    # The seed, the child, x and y re-execute.
    (seed_output,) = _produced_bundles([[1]])
    _run_to_completion(producer, first_copy, [seed_output])
    (child_input,) = _drain(producer)
    child_outputs = _produced_bundles([[1], [2]])
    child_task = _run_to_completion(consumer, child_input, child_outputs)
    assert child_task.reconstruction_plan_ids == frozenset({p1, p2})
    x_input, y_input = _drain(consumer)
    assert x_input.reconstruction_stamp == ReconstructionStamp(x, frozenset({p1, p2}))
    assert y_input.reconstruction_stamp == ReconstructionStamp(y, frozenset({p2}))
    grandchild_op._submit_data_task(MagicMock(), x_input)
    grandchild_op._submit_data_task(MagicMock(), y_input)

    # y loses its input. The seed re-executes for P2 and queues the child's input,
    # which waits in the child's queue.
    y_copy = lose(y, [p2])
    assert y_copy is not None
    assert y_copy.reconstruction_stamp == ReconstructionStamp(
        seed_task_id, frozenset({p2})
    )
    (seed_output,) = _produced_bundles([[1]])
    _run_to_completion(producer, y_copy, [seed_output])
    (queued_child_input,) = _drain(producer)
    assert queued_child_input.reconstruction_stamp == ReconstructionStamp(
        child_task_id, frozenset({p2})
    )

    # x loses its input while the child's input for P2 is queued. Only P1 traced to
    # the seed, so the seed re-executes for P1 only.
    x_copy = lose(x, [p1, p2])
    assert x_copy is not None
    producer._submit_data_task(MagicMock(), x_copy)
    assert x_copy.reconstruction_stamp == ReconstructionStamp(
        seed_task_id, frozenset({p1})
    )


def _run_to_completion(
    op: MapOperator, inputs: "RefBundle", outputs: List["RefBundle"]
) -> DataOpTask:
    """Submit ``inputs`` on ``op``, emit ``outputs`` from the task and complete it.

    Args:
        op: The operator to submit the task on.
        inputs: The task's input bundle.
        outputs: The bundles the task emits, in order.

    Returns:
        The submitted task.
    """
    from ray.data._internal.execution.interfaces.physical_operator import (
        TaskExecDriverStats,
    )

    submitted = set(op._data_tasks)
    op._submit_data_task(MagicMock(), inputs)
    (task_index,) = set(op._data_tasks) - submitted
    task = op._data_tasks[task_index]
    for bundle in outputs:
        task._output_ready_callback(bundle)
    task._task_done_callback(
        None, None, TaskExecDriverStats(task_output_backpressure_s=0.0), False
    )
    return task


def test_shared_child_is_batched_until_it_is_submitted(
    ray_start_regular_shared, monkeypatch  # noqa: F405
):
    """A child reads from two seeds, and two leaves under it are lost.

    The second plan joins the first plan's queued reconstruction task of one seed,
    but the other seed re-runs once per plan. So the child's input is complete for
    the first plan before the second, and the child is released for the first plan
    alone.

    That reconstruction task of the child is still queued when the second plan's
    input completes, so the second plan is batched into it and the child runs once
    for both plans.

    The first seed's re-run output is shared by both plans and is in the child's
    queued input, so it is never reported dropped: an operator that tracks block
    memory (the actor-only backend) must keep charging it until the child consumes
    it.
    """
    from ray.data._internal.execution.util import make_ref_bundles

    producer, consumer, seed_input, tracker = _seed_and_consumer_ops()
    dropped, released = [], []
    monkeypatch.setattr(producer, "_on_withheld_outputs_dropped", dropped.extend)
    monkeypatch.setattr(producer, "_on_withheld_outputs_released", released.extend)

    # First run: two seeds feed one child, which fans two blocks out to two leaves.
    seed_task_ids = [producer._lineage_task_id_for(index) for index in range(2)]
    child_task_id = consumer._lineage_task_id_for(0)
    leaf_task_ids = ["leaf:0", "leaf:1"]
    seed_block_ids = []
    for seed_task_id in seed_task_ids:
        block_ref = make_ref_bundles([[1]])[0].block_refs[0]
        block_id = block_ref.hex()  # pyrefly: ignore[missing-attribute]
        tracker.register_task_submission(seed_task_id, [])
        tracker.register_block_output(seed_task_id, block_id, 0)
        tracker.register_block_queued(seed_task_id, 0)
        seed_block_ids.append(block_id)
    tracker.register_task_submission(
        child_task_id, tracker.resolve_dependencies(seed_block_ids)
    )
    for output_index, leaf_task_id in enumerate(leaf_task_ids):
        child_block_id = f"{child_task_id}/{output_index}"
        tracker.register_block_output(child_task_id, child_block_id, output_index)
        tracker.register_block_queued(child_task_id, output_index)
        tracker.register_task_submission(
            leaf_task_id, tracker.resolve_dependencies([child_block_id])
        )
    plan_a, plan_b = (
        tracker.register_task_failed(leaf_task_id)[1] for leaf_task_id in leaf_task_ids
    )

    # The second seed re-runs for the first plan alone. The child still waits on the
    # first seed.
    (second_seed_a,) = _produced_bundles([[2]])
    _run_to_completion(
        producer,
        producer.stamp_seed_reconstruction_task(seed_task_ids[1], {plan_a}, seed_input),
        [second_seed_a],
    )
    assert not producer.has_next()

    # Both plans share the first seed's re-run. Its completion completes the child's
    # input for the first plan only.
    stamped = producer.stamp_seed_reconstruction_task(
        seed_task_ids[0], {plan_a}, seed_input
    )
    assert producer.join_queued_reconstruction_task(seed_task_ids[0], {plan_b})
    (first_seed,) = _produced_bundles([[1]])
    _run_to_completion(producer, stamped, [first_seed])
    (released_a,) = _drain(producer)
    assert released_a.block_refs == first_seed.block_refs + second_seed_a.block_refs
    assert released_a.reconstruction_stamp == ReconstructionStamp(
        child_task_id, frozenset({plan_a})
    )

    # The second seed's re-run for the second plan completes the child's input for
    # that plan.
    (second_seed_b,) = _produced_bundles([[2]])
    _run_to_completion(
        producer,
        producer.stamp_seed_reconstruction_task(seed_task_ids[1], {plan_b}, seed_input),
        [second_seed_b],
    )
    assert producer._reconstruction_outputs == {}
    # The child is still queued, so the second plan is batched into it.
    assert not producer.has_next()
    assert consumer._batched_plans == {child_task_id: {plan_b}}
    consumer._submit_data_task(MagicMock(), released_a)
    # The shared block is in the queued input: released, not dropped. The second
    # plan's own re-run of the second seed is unused.
    assert released == first_seed.block_refs
    assert dropped == second_seed_b.block_refs
    assert not set(first_seed.block_refs) & set(dropped)
    # Submission clears the queued task's bookkeeping.
    assert consumer._batched_plans == {}
    assert consumer._queued_input_block_ids == {}
    (child_task,) = consumer._data_tasks.values()
    assert child_task.reconstruction_plan_ids == frozenset({plan_a, plan_b})


def test_seed_targeted_by_one_plan_and_reused_by_another(
    ray_start_regular_shared,  # noqa: F405
):
    """A seed loses an output it had not queued yet, and its child loses its own.

    The seed is the target of the first plan and an intermediate task of the
    second, and one re-run serves both. The output the child consumed is held for
    the second plan only. The output never queued is NEW for the first plan, and
    goes to the output queue unstamped.
    """
    producer, consumer, seed_input, tracker = _seed_and_consumer_ops()

    # First run: the seed queues its first output to the child, then loses the
    # second before queueing it.
    seed_task_id = producer._lineage_task_id_for(0)
    child_task_id = consumer._lineage_task_id_for(0)
    seed_block_id = "seed/0"
    tracker.register_task_submission(seed_task_id, [])
    tracker.register_block_output(seed_task_id, seed_block_id, 0)
    tracker.register_block_queued(seed_task_id, 0)
    tracker.register_task_submission(
        child_task_id, tracker.resolve_dependencies([seed_block_id])
    )
    seed_plan = tracker.register_task_failed(seed_task_id)[1]
    child_plan = tracker.register_task_failed(child_task_id)[1]

    stamped = producer.stamp_seed_reconstruction_task(
        seed_task_id, {seed_plan}, seed_input
    )
    assert producer.join_queued_reconstruction_task(seed_task_id, {child_plan})
    consumed_output, unqueued_output = _produced_bundles([[1], [2]])
    task = _run_to_completion(producer, stamped, [consumed_output, unqueued_output])
    assert task.reconstruction_plan_ids == frozenset({seed_plan, child_plan})

    # The child's input is the last withheld output, so the child is released for its
    # plan as soon as it is produced. The NEW output after it is queued as is.
    released, new_output = _drain(producer)
    assert new_output.block_refs == unqueued_output.block_refs
    assert new_output.reconstruction_stamp is None
    assert released.block_refs == consumed_output.block_refs
    assert released.reconstruction_stamp == ReconstructionStamp(
        child_task_id, frozenset({child_plan})
    )
    assert producer._reconstruction_outputs == {}
    assert _nodes(tracker)[seed_task_id].num_queued_outputs == 2


@pytest.mark.parametrize("has_external_consumer", [True, False])
def test_external_consumer_task_is_released_without_an_owning_operator(
    ray_start_regular_shared, has_external_consumer  # noqa: F405
):
    """The seed's output went to an external consumer task, which lost it.

    No operator owns an external consumer task, so the re-produced block is
    released stamped for it without joining or queueing a reconstruction task in
    a downstream operator. Without the flag the release looks for that operator
    and fails.
    """
    producer, _, seed_input, tracker = _seed_and_consumer_ops()
    if has_external_consumer:
        producer.set_has_external_consumer()

    seed_task_id = producer._lineage_task_id_for(0)
    external_task_id = "consumer:0"
    seed_block_id = "seed/0"
    tracker.register_task_submission(seed_task_id, [])
    tracker.register_block_output(seed_task_id, seed_block_id, 0)
    tracker.register_block_queued(seed_task_id, 0)
    tracker.register_task_submission(
        external_task_id, tracker.resolve_dependencies([seed_block_id])
    )
    seed_task_ids, plan = tracker.register_task_failed(external_task_id)
    assert seed_task_ids == [seed_task_id]

    stamped = producer.stamp_seed_reconstruction_task(seed_task_id, {plan}, seed_input)
    (output,) = _produced_bundles([[1]])
    if not has_external_consumer:
        with pytest.raises(ValueError, match="owns child reconstruction task"):
            _run_to_completion(producer, stamped, [output])
        return
    _run_to_completion(producer, stamped, [output])

    (released,) = _drain(producer)
    assert released.block_refs == output.block_refs
    assert released.reconstruction_stamp == ReconstructionStamp(
        external_task_id, frozenset({plan})
    )
    assert producer._reconstruction_outputs == {}


def _three_seeds_into_one_child(
    producer: MapOperator,
    consumer: MapOperator,
    tracker: LineageTracker,
    num_leaves: int = 0,
):
    """Record a first run in which three seed tasks each feed one block to one
    child task, in seed order, and the child fans ``num_leaves`` blocks out to
    downstream leaf tasks.

    Args:
        producer: The seed operator.
        consumer: The operator that owns the child task.
        tracker: The lineage tracker to record the first run in.
        num_leaves: How many leaf tasks the child feeds, one block each.

    Returns:
        The seed task IDs and the child task ID.
    """
    seed_task_ids = [producer._lineage_task_id_for(index) for index in range(3)]
    child_task_id = consumer._lineage_task_id_for(0)
    seed_block_ids = []
    for seed_task_id in seed_task_ids:
        block_id = f"{seed_task_id}/0"
        tracker.register_task_submission(seed_task_id, [])
        tracker.register_block_output(seed_task_id, block_id, 0)
        tracker.register_block_queued(seed_task_id, 0)
        tracker.register_task_complete(seed_task_id, num_outputs=1)
        seed_block_ids.append(block_id)
    tracker.register_task_submission(
        child_task_id, tracker.resolve_dependencies(seed_block_ids)
    )
    for output_index in range(num_leaves):
        child_block_id = f"{child_task_id}/{output_index}"
        tracker.register_block_output(child_task_id, child_block_id, output_index)
        tracker.register_block_queued(child_task_id, output_index)
        tracker.register_task_submission(
            f"leaf:{output_index}", tracker.resolve_dependencies([child_block_id])
        )
    return seed_task_ids, child_task_id


def test_child_of_three_parents_is_released_once_when_its_last_input_arrives(
    ray_start_regular_shared,  # noqa: F405
):
    """A child of three seed tasks is lost, and the seeds re-run concurrently.

    The re-runs stream the child's inputs out of order, and the first finishes
    before the last input arrives. Nothing is queued until the last input is
    withheld. Then the child is released once, with its inputs in the order of
    its first attempt, and the last seed's completion does not release it again.
    """
    from ray.data._internal.execution.interfaces.physical_operator import (
        TaskExecDriverStats,
    )

    producer, consumer, seed_input, tracker = _seed_and_consumer_ops()
    seed_task_ids, child_task_id = _three_seeds_into_one_child(
        producer, consumer, tracker
    )
    lost_seed_task_ids, plan = tracker.register_task_failed(child_task_id)
    assert lost_seed_task_ids == seed_task_ids

    tasks = []
    for seed_task_id in seed_task_ids:
        submitted = set(producer._data_tasks)
        producer._submit_data_task(
            MagicMock(),
            producer.stamp_seed_reconstruction_task(seed_task_id, {plan}, seed_input),
        )
        (task_index,) = set(producer._data_tasks) - submitted
        tasks.append(producer._data_tasks[task_index])
    a, b, c = _produced_bundles([[1], [2], [3]])
    done = TaskExecDriverStats(task_output_backpressure_s=0.0)

    # The first and last seeds stream their inputs, and the first completes. The
    # completion fallback finds the child's input incomplete and releases nothing.
    tasks[0]._output_ready_callback(a)
    tasks[2]._output_ready_callback(c)
    tasks[0]._task_done_callback(None, None, done, False)
    assert not producer.has_next()

    # The middle seed's input completes the set before its stream ends.
    tasks[1]._output_ready_callback(b)
    (released,) = _drain(producer)
    assert released.block_refs == a.block_refs + b.block_refs + c.block_refs
    assert released.reconstruction_stamp == ReconstructionStamp(
        child_task_id, frozenset({plan})
    )
    assert producer._reconstruction_outputs == {}
    assert consumer._queued_input_block_ids == {
        child_task_id: frozenset(
            ref.hex()  # pyrefly: ignore[missing-attribute]
            for ref in released.block_refs
        )
    }

    # The remaining completions release nothing more.
    tasks[1]._task_done_callback(None, None, done, False)
    tasks[2]._task_done_callback(None, None, done, False)
    assert not producer.has_next()


def test_release_child_batches_ready_plans_and_leaves_incomplete_plans_withheld(
    ray_start_regular_shared, monkeypatch  # noqa: F405
):
    """Three plans each need a child of three seeds. Two hold the child's whole
    input and one is still missing an input.

    One release serves both complete plans: one bundle in the first attempt's
    input order, stamped with both plans. The second complete plan's own copies
    are dropped. The incomplete plan keeps its blocks withheld and its slots owed,
    and a later release completes it.
    """
    from ray.data._internal.execution.lineage_tracker import ParentBlockOutput

    producer, consumer, _, tracker = _seed_and_consumer_ops()
    dropped = []
    monkeypatch.setattr(producer, "_on_withheld_outputs_dropped", dropped.extend)
    seed_task_ids, child_task_id = _three_seeds_into_one_child(
        producer, consumer, tracker, num_leaves=3
    )
    plan_a, plan_b, plan_c = (
        tracker.register_task_failed(f"leaf:{output_index}")[1]
        for output_index in range(3)
    )
    slots = [ParentBlockOutput(seed_task_id, 0) for seed_task_id in seed_task_ids]
    assert tracker.get_pending_children(seed_task_ids[0], plan_a) == {
        child_task_id: slots
    }

    copies = {
        plan_id: _produced_bundles([[1], [2], [3]])
        for plan_id in (plan_a, plan_b, plan_c)
    }
    for plan_id, bundles in copies.items():
        for slot, bundle in zip(slots, bundles):
            if plan_id == plan_c and slot == slots[1]:
                continue
            assert producer._store_withheld_output(plan_id, slot, bundle) is None

    assert producer._release_child_if_ready(
        child_task_id, slots, [plan_a, plan_b, plan_c], task_index=0
    )
    (released,) = _drain(producer)
    assert released.block_refs == [
        ref for bundle in copies[plan_a] for ref in bundle.block_refs
    ]
    assert released.reconstruction_stamp == ReconstructionStamp(
        child_task_id, frozenset({plan_a, plan_b})
    )
    assert dropped == [ref for bundle in copies[plan_b] for ref in bundle.block_refs]
    assert producer._reconstruction_outputs == {
        plan_c: {slots[0]: copies[plan_c][0], slots[2]: copies[plan_c][2]}
    }
    assert tracker.get_pending_children(seed_task_ids[0], plan_c) == {
        child_task_id: slots
    }

    # The incomplete plan is not released until its missing input is withheld.
    assert not producer._release_child_if_ready(
        child_task_id, slots, [plan_c], task_index=0
    )
    assert not producer.has_next()

    # A re-produced copy of a held slot replaces the earlier copy.
    (replacement,) = _produced_bundles([[1]])
    assert (
        producer._store_withheld_output(plan_c, slots[0], replacement)
        is copies[plan_c][0]
    )
    producer._store_withheld_output(plan_c, slots[1], copies[plan_c][1])

    # The child is still queued from the first release, so the last plan joins it.
    assert producer._release_child_if_ready(
        child_task_id, slots, [plan_c], task_index=0
    )
    assert not producer.has_next()
    assert consumer._batched_plans == {child_task_id: {plan_c}}
    assert producer._reconstruction_outputs == {}


def _seeds_feeding_one_child(
    producer: MapOperator,
    consumer: MapOperator,
    tracker: LineageTracker,
    seed_input: "RefBundle",
    outputs_per_seed: List[List[List[int]]],
):
    """Record a first run in which each seed task emits the given outputs and
    one child task consumes all of them, in seed order.

    Args:
        producer: The seed operator.
        consumer: The operator that owns the child task.
        tracker: The lineage tracker to record the first run in.
        seed_input: The retained input of every seed.
        outputs_per_seed: For each seed, the rows of each of its outputs.

    Returns:
        The seed task IDs, the child task ID, the child's input slots and the
        first run's output bundles, flat in input order.
    """
    seed_task_ids = [
        producer._lineage_task_id_for(index) for index in range(len(outputs_per_seed))
    ]
    child_task_id = consumer._lineage_task_id_for(0)
    first_run = []
    for seed_task_id, outputs in zip(seed_task_ids, outputs_per_seed):
        bundles = _produced_bundles(outputs)
        tracker.register_task_submission(seed_task_id, [])
        tracker.register_seed_input(seed_task_id, seed_input)
        for output_index, bundle in enumerate(bundles):
            block_id = bundle.block_refs[0].hex()  # pyrefly: ignore
            tracker.register_block_output(seed_task_id, block_id, output_index)
            tracker.register_block_queued(seed_task_id, output_index)
        tracker.register_task_complete(seed_task_id, num_outputs=len(bundles))
        first_run.extend(bundles)
    slots = tracker.resolve_dependencies(
        b.block_refs[0].hex() for b in first_run  # pyrefly: ignore
    )
    tracker.register_task_submission(child_task_id, slots)
    return seed_task_ids, child_task_id, slots, first_run


def _withhold_reused(producer: MapOperator, plan: str, slots, child_task_id, reused):
    """Withhold a failed child's reused inputs in ``producer`` and release the
    child if they complete its input set, as the actor-only operator's
    ``withhold_reused_inputs`` does through the same release check."""
    for slot, bundle in reused:
        producer._store_withheld_output(plan, slot, bundle)
    # A generic map operator's output queue is keyed by the producing task, so
    # these tests always leave an input to rebuild.
    assert not producer._release_child_if_ready(
        child_task_id, slots, [plan], task_index=0
    )


@pytest.mark.parametrize("reused_index", [0, 1])
def test_reused_input_is_released_with_the_rebuilt_one_in_input_order(
    ray_start_regular_shared,  # noqa: F405
    reused_index,
):
    """A child fans in one block from each of two seeds. One block is lost, the
    other survives and is reused. Only the lost block's seed re-runs, and its
    stream releases the child once, on both blocks in their original order."""
    producer, consumer, seed_input, tracker = _seed_and_consumer_ops()
    seed_task_ids, child_task_id, slots, first_run = _seeds_feeding_one_child(
        producer, consumer, tracker, seed_input, [[[1]], [[2]]]
    )

    reused = slots[reused_index]
    seeds, plan = tracker.register_task_failed(child_task_id, reused_inputs={reused})
    assert seeds == [seed_task_ids[1 - reused_index]]
    _withhold_reused(
        producer, plan, slots, child_task_id, [(reused, first_run[reused_index])]
    )

    stamped = producer.stamp_seed_reconstruction_task(seeds[0], {plan}, seed_input)
    (rebuilt,) = _produced_bundles([[2 - reused_index]])
    _run_to_completion(producer, stamped, [rebuilt])

    (released,) = _drain(producer)
    expected = [rebuilt, rebuilt]
    expected[reused_index] = first_run[reused_index]
    assert released.block_refs == [b.block_refs[0] for b in expected]
    assert released.reconstruction_stamp == ReconstructionStamp(
        child_task_id, frozenset({plan})
    )
    assert producer._reconstruction_outputs == {}
    # The child's re-run is accepted on its whole input, and the plan owes
    # nothing more.
    consumer._submit_data_task(MagicMock(), released)
    for seed_task_id in seed_task_ids:
        assert tracker.get_pending_children(seed_task_id, plan) == {}


def test_rebuilt_copy_replaces_a_reused_input_of_the_same_parent(
    ray_start_regular_shared,  # noqa: F405
):
    """A seed fed the child two blocks and only the first survives. The seed
    re-runs anyway for the second, re-producing both. Its copy of the first
    replaces the reused one, and the child is released once, on the re-run's
    two blocks and the other seed's reused one, in input order."""
    producer, consumer, seed_input, tracker = _seed_and_consumer_ops()
    seed_task_ids, child_task_id, slots, first_run = _seeds_feeding_one_child(
        producer, consumer, tracker, seed_input, [[[1], [2]], [[3]]]
    )

    reused = [(slots[0], first_run[0]), (slots[2], first_run[2])]
    seeds, plan = tracker.register_task_failed(
        child_task_id, reused_inputs={slot for slot, _ in reused}
    )
    assert seeds == [seed_task_ids[0]]
    _withhold_reused(producer, plan, slots, child_task_id, reused)

    stamped = producer.stamp_seed_reconstruction_task(seeds[0], {plan}, seed_input)
    rebuilt = _produced_bundles([[1], [2]])
    _run_to_completion(producer, stamped, rebuilt)

    (released,) = _drain(producer)
    assert released.block_refs == [
        rebuilt[0].block_refs[0],
        rebuilt[1].block_refs[0],
        first_run[2].block_refs[0],
    ]
    assert producer._reconstruction_outputs == {}


def test_retrace_through_a_child_reusing_an_input_does_not_rerun_its_parent(
    ray_start_regular_shared,  # noqa: F405
):
    """A child reuses input A and waits for rebuilt input B. Another failure
    in the same plan traces through the child, here its own child, which read
    an output it yielded before failing. The retrace stops at the child, so A's
    seed is not re-run: when B arrives, the child is released on A and B, and
    nothing is left owed or withheld."""
    producer, consumer, seed_input, tracker = _seed_and_consumer_ops()
    seed_task_ids, child_task_id, slots, first_run = _seeds_feeding_one_child(
        producer, consumer, tracker, seed_input, [[[1]], [[2]]]
    )
    tracker.register_block_output(child_task_id, "child/0", 0)
    tracker.register_block_queued(child_task_id, 0)
    leaf_task_id = "leaf:0"
    tracker.register_task_submission(
        leaf_task_id, tracker.resolve_dependencies(["child/0"])
    )

    seeds, plan = tracker.register_task_failed(child_task_id, reused_inputs={slots[0]})
    assert seeds == [seed_task_ids[1]]
    _withhold_reused(producer, plan, slots, child_task_id, [(slots[0], first_run[0])])

    assert tracker.register_task_failed(leaf_task_id, plan) == ([], plan)

    stamped = producer.stamp_seed_reconstruction_task(seeds[0], {plan}, seed_input)
    (rebuilt,) = _produced_bundles([[2]])
    _run_to_completion(producer, stamped, [rebuilt])
    (released,) = _drain(producer)
    assert released.block_refs == [first_run[0].block_refs[0], rebuilt.block_refs[0]]
    assert producer._reconstruction_outputs == {}
    consumer._submit_data_task(MagicMock(), released)
    for seed_task_id in seed_task_ids:
        assert tracker.get_pending_children(seed_task_id, plan) == {}


def test_reused_input_lost_after_release_is_rebuilt_in_a_second_round(
    ray_start_regular_shared,  # noqa: F405
):
    """A child loses input B and reuses A. Once the rebuilt B' releases the
    child, its re-run finds A lost too. The second round reuses B' and
    rebuilds only A, releases the child again on A' and B', and leaves nothing
    owed or withheld."""
    producer, consumer, seed_input, tracker = _seed_and_consumer_ops()
    seed_task_ids, child_task_id, slots, first_run = _seeds_feeding_one_child(
        producer, consumer, tracker, seed_input, [[[1]], [[2]]]
    )

    # Round 1: B is lost, A is reused. B' is rebuilt and the child is released.
    seeds, plan = tracker.register_task_failed(child_task_id, reused_inputs={slots[0]})
    assert seeds == [seed_task_ids[1]]
    _withhold_reused(producer, plan, slots, child_task_id, [(slots[0], first_run[0])])
    stamped = producer.stamp_seed_reconstruction_task(seeds[0], {plan}, seed_input)
    (rebuilt_b,) = _produced_bundles([[2]])
    _run_to_completion(producer, stamped, [rebuilt_b])
    (released,) = _drain(producer)
    consumer._submit_data_task(MagicMock(), released)

    # Round 2: the re-run fails on A. It reuses B' and only A is rebuilt.
    seeds, second_plan = tracker.register_task_failed(
        child_task_id, plan, reused_inputs={slots[1]}
    )
    assert (seeds, second_plan) == ([seed_task_ids[0]], plan)
    _withhold_reused(producer, plan, slots, child_task_id, [(slots[1], rebuilt_b)])
    stamped = producer.stamp_seed_reconstruction_task(seeds[0], {plan}, seed_input)
    (rebuilt_a,) = _produced_bundles([[1]])
    _run_to_completion(producer, stamped, [rebuilt_a])

    (released,) = _drain(producer)
    assert released.block_refs == [rebuilt_a.block_refs[0], rebuilt_b.block_refs[0]]
    assert released.reconstruction_stamp == ReconstructionStamp(
        child_task_id, frozenset({plan})
    )
    assert producer._reconstruction_outputs == {}
    consumer._submit_data_task(MagicMock(), released)
    for seed_task_id in seed_task_ids:
        assert tracker.get_pending_children(seed_task_id, plan) == {}


def test_lost_reconstruction_task_is_re_traced_under_its_plan(
    ray_start_regular_shared,  # noqa: F405
):
    """A consumer's reconstruction task loses its input too.

    The second loss is traced under the plan the task already serves, so the seed is
    re-injected for that plan rather than for a new plan keyed by the consumer.
    """
    producer, consumer, seed_input, tracker = _seed_and_consumer_ops()

    # First run: the seed feeds the consumer, which feeds a leaf.
    seed_task_id = producer._lineage_task_id_for(0)
    consumer_task_id = consumer._lineage_task_id_for(0)
    leaf_task_id = "leaf:0"
    tracker.register_task_submission(seed_task_id, [])
    tracker.register_seed_input(seed_task_id, seed_input)
    tracker.register_block_output(seed_task_id, "seed/0", 0)
    tracker.register_block_queued(seed_task_id, 0)
    tracker.register_task_submission(
        consumer_task_id, tracker.resolve_dependencies(["seed/0"])
    )
    tracker.register_block_output(consumer_task_id, "consumer/0", 0)
    tracker.register_block_queued(consumer_task_id, 0)
    tracker.register_task_submission(
        leaf_task_id, tracker.resolve_dependencies(["consumer/0"])
    )

    # The leaf is lost. The seed re-runs and releases the consumer's input, and the
    # consumer's reconstruction task is submitted under the leaf's plan.
    source_op = producer.input_dependencies[0]
    topology = {source_op: MagicMock(), producer: MagicMock(), consumer: MagicMock()}
    _lose(topology, tracker, leaf_task_id)
    (first_call,) = topology[source_op].add_output.call_args_list
    _run_to_completion(producer, first_call.args[0], _produced_bundles([[1]]))
    (released,) = _drain(producer)
    consumer._submit_data_task(MagicMock(), released)
    (consumer_task,) = consumer._data_tasks.values()
    assert consumer_task.reconstruction_plan_ids == frozenset({leaf_task_id})

    # The consumer's reconstruction task loses its input as well.
    lost_error = _lost_error()
    _reconstruct_lost_object(
        topology,
        tracker,
        consumer_task_id,
        consumer_task.reconstruction_plan_ids,
        lost_error,
        abort_failed_task=lambda: consumer_task.mark_aborted(
            lost_error, aborted_for_reconstruction=True
        ),
    )

    # The seed is re-injected again, under the leaf's plan.
    _, second_call = topology[source_op].add_output.call_args_list
    assert second_call.args[0].reconstruction_stamp == ReconstructionStamp(
        seed_task_id, frozenset({leaf_task_id})
    )


@reconstruction_enabled
def test_failed_reconstruction_aborts_the_lost_task_once(
    ray_start_regular_shared, restore_data_context, monkeypatch  # noqa: F405
):
    """A loss whose reconstruction fails must abort its task only once.

    With a tracker, ``on_data_ready`` leaves the lost task ACTIVE for the executor
    to abort. A failure path that skips the abort leaves the task polled every
    tick, so the same loss is counted again until ``max_errored_blocks`` runs out.
    """
    # Bounds the run if the task is never aborted: the same loss would be counted
    # again every tick and, with an unlimited budget, spin forever.
    DataContext.get_current().max_errored_blocks = 1
    reconstruction_attempts = []

    def fail_reconstruction(
        topology,
        lineage_tracker,
        lineage_task_id,
        failed_plan_ids,
        lost_error,
        abort_failed_task=None,
        input_reuse=None,
    ):
        _, task_index = parse_lineage_task_id(lineage_task_id)
        reconstruction_attempts.append(task_index)
        raise LineageReconstructionError(lost_error, "failed by test")

    def lost_output(self, max_to_read, metadata_fetcher):
        # A lost output stays lost: every read raises until the executor stops
        # polling the task.
        raise _lost_error()

    monkeypatch.setattr(
        "ray.data._internal.execution.streaming_executor_state."
        "_reconstruct_lost_object",
        fail_reconstruction,
    )
    monkeypatch.setattr(DataOpTask, "on_data_ready", lost_output)

    abort_errors = []
    original_mark_aborted = DataOpTask.mark_aborted

    def recording_mark_aborted(self, exception, aborted_for_reconstruction=False):
        abort_errors.append(exception)
        original_mark_aborted(self, exception, aborted_for_reconstruction)

    monkeypatch.setattr(DataOpTask, "mark_aborted", recording_mark_aborted)

    ray.data.range(1).take_all()

    # The executor aborted the lost task once, with the reconstruction error.
    assert [type(error) for error in abort_errors] == [LineageReconstructionError]
    # The task was re-attempted once.
    assert reconstruction_attempts == [0]


# ---------------------------------------------------------------------------
# End-to-end tests
# ---------------------------------------------------------------------------

NUM_ROWS = 100


@pytest.fixture
def raise_original_map_exception(restore_data_context):
    """Let the ``ObjectLostError`` a UDF raises reach the executor as is.

    By default Ray Data wraps a UDF error in ``UserCodeException``, which the executor
    treats as a user error rather than a lost block.
    """
    restore_data_context.raise_original_map_exception = True


@pytest.fixture
def trackers(monkeypatch):
    """Every ``LineageTracker`` the executor builds during the test."""
    created = []
    original_init = LineageTracker.__init__

    def spy(self, *args, **kwargs):
        original_init(self, *args, **kwargs)
        created.append(self)

    monkeypatch.setattr(LineageTracker, "__init__", spy)
    return created


@pytest.fixture
def submissions(monkeypatch):
    """Record ``(lineage_task_id, parent ids)`` for every task submission.

    An empty graph after a write only means something if tasks were registered in
    the first place.
    """
    recorded = []
    original = LineageTracker.register_task_submission

    def spy(self, lineage_task_id, dependencies, *args, **kwargs):
        recorded.append(
            (
                lineage_task_id,
                {dep.parent_lineage_task_id for dep in dependencies},
            )
        )
        return original(self, lineage_task_id, dependencies, *args, **kwargs)

    monkeypatch.setattr(LineageTracker, "register_task_submission", spy)
    return recorded


@pytest.fixture
def durable_task_ids(monkeypatch):
    """Record the lineage task ID of every ``try_garbage_collect_lineage`` call."""
    recorded = set()
    original = LineageTracker.try_garbage_collect_lineage

    def spy(self, lineage_task_id):
        recorded.add(lineage_task_id)
        return original(self, lineage_task_id)

    monkeypatch.setattr(LineageTracker, "try_garbage_collect_lineage", spy)
    return recorded


@ray.remote(num_cpus=0)
class LossInjector:
    """Fails the first batch that contains each row in ``rows``.

    A row listed twice fails twice, once in its first run and once in its re-run. A
    batch fails for at most one row. If two listed rows share a batch, the second one
    fails the re-run of that batch, so ``fired`` still lists both.
    """

    def __init__(self, rows: Sequence[int]):
        self._losses_left = collections.Counter(rows)
        self._fired: List[int] = []

    def should_lose(self, ids: List[int]) -> bool:
        for row in ids:
            if self._losses_left[row] > 0:
                self._losses_left[row] -= 1
                self._fired.append(row)
                return True
        return False

    def fired(self) -> List[int]:
        return sorted(self._fired)


def lose_on(injector) -> Callable:
    """A ``map_batches`` UDF that fails with ``ObjectLostError`` when ``injector`` says to."""

    def lose(batch):
        if ray.get(injector.should_lose.remote(batch["id"].tolist())):
            # Not `_lost_error()`. This runs on a worker, which can't import this
            # test module.
            raise ObjectLostError(ray.ObjectRef.nil().hex(), None, "injected by test")
        return batch

    return lose


def assert_every_row_once(ids: List[int]):
    counts = collections.Counter(ids)
    duplicated = sorted(row for row, count in counts.items() if count > 1)
    missing = sorted(set(range(NUM_ROWS)) - set(counts))
    assert sorted(ids) == list(
        range(NUM_ROWS)
    ), f"duplicated={duplicated}, missing={missing}"


# Each lossy map asks for a different `num_cpus` than the operator before it, so the two
# stay separate operators instead of fusing into one.


def _linear(injector) -> Dataset:
    """Ten read tasks, each feeding one lossy task."""
    return ray.data.range(NUM_ROWS, override_num_blocks=10).map_batches(
        lose_on(injector), batch_size=10, num_cpus=0.5
    )


def _fan_in(injector) -> Dataset:
    """Ten read tasks, five of them feeding each lossy task."""
    return ray.data.range(NUM_ROWS, override_num_blocks=10).map_batches(
        lose_on(injector), batch_size=50, num_cpus=0.5
    )


def _fan_out(injector) -> Dataset:
    """One read task of one-row blocks, feeding ten lossy tasks.

    Sets ``target_max_block_size=1`` to get one-row blocks.
    """
    DataContext.get_current().target_max_block_size = 1
    return ray.data.range(NUM_ROWS, override_num_blocks=1).map_batches(
        lose_on(injector), batch_size=10, num_cpus=0.5
    )


def _three_operators(injector) -> Dataset:
    """Read tasks feed a middle map, which feeds the lossy map.

    Each middle task reads two 10-row read blocks, and each lossy task reads several
    middle outputs, so rows fan in at both maps.
    """
    return (
        ray.data.range(NUM_ROWS, override_num_blocks=10)
        .map_batches(lambda batch: batch, batch_size=20, num_cpus=0.5)
        .map_batches(lose_on(injector), batch_size=50, num_cpus=0.25)
    )


def _one_row_outputs(injector) -> Dataset:
    """Lossy tasks that each read one 10-row input block and yield one-row blocks.

    So a task fails after it already yielded the rows before the lost one. Sets
    ``target_max_block_size=1`` to get one-row output blocks. The input blocks come
    from ``from_items``, which keeps them at 10 rows.
    """
    DataContext.get_current().target_max_block_size = 1
    items = [{"id": row} for row in range(NUM_ROWS)]
    return ray.data.from_items(items, override_num_blocks=10).map_batches(
        lose_on(injector), batch_size=1
    )


def _actor_pool(injector) -> Dataset:
    """The linear shape with the lossy UDF on a pool of two actors."""
    lose = lose_on(injector)

    class Lose:
        def __call__(self, batch):
            return lose(batch)

    return ray.data.range(NUM_ROWS, override_num_blocks=10).map_batches(
        Lose, batch_size=10, compute=ActorPoolStrategy(size=2), num_cpus=0.5
    )


@pytest.mark.parametrize(
    ("pipeline", "lost_rows"),
    [
        pytest.param(_linear, [45], id="linear"),
        pytest.param(_fan_in, [45], id="fan_in"),
        pytest.param(_fan_out, [45], id="fan_out"),
        pytest.param(_fan_out, [15, 75], id="two_losses_under_one_seed"),
        pytest.param(_linear, [45, 45], id="lost_again_while_reconstructing"),
        pytest.param(_three_operators, [45], id="three_operators"),
        pytest.param(_one_row_outputs, [45], id="lost_after_yielding_outputs"),
        pytest.param(_actor_pool, [45], id="actor_pool"),
    ],
)
@reconstruction_enabled
def test_lineage_reconstruction_delivers_every_row_once(
    ray_start_regular_shared, raise_original_map_exception, pipeline, lost_rows
):
    injector = LossInjector.remote(lost_rows)  # pyrefly: ignore[missing-attribute]

    rows = pipeline(injector).take_all()

    assert ray.get(injector.fired.remote()) == sorted(lost_rows)
    assert_every_row_once([row["id"] for row in rows])


@reconstruction_enabled
def test_write_after_a_lost_block_writes_every_row_once(
    ray_start_regular_shared,
    raise_original_map_exception,
    trackers,
    submissions,
    tmp_path,
):
    """A write operator runs after the reconstructed one, so its files hold the rows.

    The write also makes the output durable, so the whole lineage graph is garbage
    collected, including the re-executed tasks.
    """
    injector = LossInjector.remote([45])  # pyrefly: ignore[missing-attribute]

    _linear(injector).write_parquet(str(tmp_path))

    assert ray.get(injector.fired.remote()) == [45]
    submitted_ids = [lineage_task_id for lineage_task_id, _ in submissions]
    assert len(submitted_ids) > len(set(submitted_ids)), "nothing was re-executed"
    (tracker,) = trackers
    assert _nodes(tracker) == {}
    assert tracker._block_id_to_parent_output == {}
    rows = ray.data.read_parquet(str(tmp_path)).take_all()
    assert_every_row_once([row["id"] for row in rows])


class _LoseAfterWriteSink(ParquetDatasink):
    """Writes its file, then fails as if its node died before the task finished."""

    def __init__(self, path: str, injector):
        super().__init__(path)
        self._injector = injector

    def write(self, blocks, ctx):
        blocks = list(blocks)
        super().write(blocks, ctx)
        ids = [
            row_id
            for block in blocks
            for row_id in BlockAccessor.for_block(block).to_arrow()["id"].to_pylist()
        ]
        if ray.get(self._injector.should_lose.remote(ids)):
            raise ObjectLostError(ray.ObjectRef.nil().hex(), None, "injected by test")


@reconstruction_enabled
def test_re_run_write_overwrites_the_file_of_the_failed_attempt(
    ray_start_regular_shared, raise_original_map_exception, tmp_path
):
    """The failed attempt's file already landed. The re-run writes under the same
    task index, so it replaces that file instead of adding a second copy."""
    injector = LossInjector.remote([45])  # pyrefly: ignore[missing-attribute]

    ray.data.range(NUM_ROWS, override_num_blocks=10).write_datasink(
        _LoseAfterWriteSink(str(tmp_path), injector)
    )

    assert ray.get(injector.fired.remote()) == [45]
    rows = ray.data.read_parquet(str(tmp_path)).take_all()
    assert_every_row_once([row["id"] for row in rows])


@reconstruction_enabled
def test_re_run_draws_the_same_seeded_random_sample(
    ray_start_regular_shared, raise_original_map_exception
):
    """``random_sample(seed=...)`` seeds each task from its task index, so a re-run
    must keep the index to pick the same rows."""

    def sample(lost_rows: List[int]) -> List[int]:
        injector = LossInjector.remote(lost_rows)  # pyrefly: ignore[missing-attribute]
        ds = (
            ray.data.range(NUM_ROWS, override_num_blocks=10)
            .random_sample(0.5, seed=7)
            .map_batches(lose_on(injector), batch_size=10, num_cpus=0.5)
        )
        ids = sorted(row["id"] for row in ds.take_all())
        assert ray.get(injector.fired.remote()) == sorted(lost_rows)
        return ids

    expected = sample([])
    assert sample([expected[len(expected) // 2]]) == expected


@reconstruction_enabled
def test_reconstruction_status_records_the_re_run_task(
    ray_start_regular_shared, raise_original_map_exception, monkeypatch
):
    """After a real reconstruction, the seed operator and the operator that lost the
    block each report one re-run task as finished, with nothing left queued or
    running."""
    started_ops = []
    original_start = MapOperator.start

    def recording_start(self, *args, **kwargs):
        started_ops.append(self)
        return original_start(self, *args, **kwargs)

    monkeypatch.setattr(MapOperator, "start", recording_start)
    injector = LossInjector.remote([45])  # pyrefly: ignore[missing-attribute]

    _linear(injector).take_all()

    assert ray.get(injector.fired.remote()) == [45]
    statuses = [op.lineage_reconstruction_progress_str() for op in started_ops]
    assert statuses == ["Reconstruction: 0 queued, 0 running, 1 finished"] * 2


@pytest.mark.parametrize("actor_stage", [False, True])
@reconstruction_enabled
def test_write_collects_the_whole_lineage_graph(
    ray_start_regular_shared,
    trackers,
    submissions,
    durable_task_ids,
    tmp_path,
    actor_stage,
):
    """Verifies the lineage graph is garbage collected after
    the output is made durable by a write to sink.
    """
    ds = ray.data.range(NUM_ROWS, override_num_blocks=4).map(
        lambda row: {"id": row["id"]}
    )
    if actor_stage:
        ds = ds.map_batches(lambda batch: batch, concurrency=1)
    ds.write_parquet(str(tmp_path))

    assert durable_task_ids, "no write task was garbage collected"
    if actor_stage:
        assert any(
            parents and lineage_task_id in durable_task_ids
            for lineage_task_id, parents in submissions
        ), "no write task recorded a parent, so nothing had to cascade"
    (tracker,) = trackers
    assert _nodes(tracker) == {}
    assert tracker._block_id_to_parent_output == {}

    rows = ray.data.read_parquet(str(tmp_path)).take_all()
    assert_every_row_once([row["id"] for row in rows])


@reconstruction_enabled
def test_without_a_write_nothing_is_collected(
    ray_start_regular_shared, trackers  # noqa: F405
):
    """Rows handed to the driver are not durable, so their lineage stays."""
    ray.data.range(NUM_ROWS, override_num_blocks=4).map(
        lambda row: {"id": row["id"]}
    ).take_all()

    (tracker,) = trackers
    assert len(_nodes(tracker)) == 4


@reconstruction_disabled
def test_flag_off_disables_data_lineage_reconstruction(
    ray_start_regular_shared, raise_original_map_exception
):
    """With the flag off, a lost block takes the normal task error path.

    Ray Data doesn't try to reconstruct it, so the dataset fails with the original
    ``ObjectLostError``.
    """
    assert not DataContext.get_current().enable_ray_data_reconstruction
    injector = LossInjector.remote([45])  # pyrefly: ignore[missing-attribute]

    with pytest.raises(ObjectLostError) as raised:
        _linear(injector).take_all()

    # A `LineageReconstructionError` is an `ObjectLostError` too. It would mean Ray Data
    # tried to reconstruct the block.
    assert not isinstance(raised.value, LineageReconstructionError)
    assert ray.get(injector.fired.remote()) == [45]


# One plan per branch of the gate that decides whether lineage reconstruction runs.


def _strict_repartition(injector):
    """A strict repartition, whose bundler slices blocks across tasks.

    7 doesn't divide the 10-row blocks, so the bundler has to slice them.
    """
    _linear(injector).repartition(target_num_rows_per_block=7, strict=True).take_all()


def _preserve_order(injector):
    """A plan of map operators that must keep its output order."""
    DataContext.get_current().execution_options.preserve_order = True
    _linear(injector).take_all()


def _streaming_split(injector):
    """A ``streaming_split``, the plan Ray Train ingest runs.

    Its ``OutputSplitter`` is not a map operator, so the gate refuses the plan whatever
    the split count. A union, limit or sort is refused the same way.
    """
    (split,) = _linear(injector).streaming_split(1)
    list(split.iter_rows())


@pytest.mark.parametrize(
    "run_plan", [_strict_repartition, _preserve_order, _streaming_split]
)
@reconstruction_enabled
def test_unsupported_plan_fails_on_lost_block(
    ray_start_regular_shared, raise_original_map_exception, run_plan
):
    """A plan lineage reconstruction doesn't support runs without it, so a lost block
    fails the dataset."""
    injector = LossInjector.remote([45])  # pyrefly: ignore[missing-attribute]

    with pytest.raises(ObjectLostError) as raised:
        run_plan(injector)

    # A `LineageReconstructionError` is an `ObjectLostError` too. It would mean the plan
    # was admitted and its reconstruction failed.
    assert not isinstance(raised.value, LineageReconstructionError)
    assert ray.get(injector.fired.remote()) == [45]


if __name__ == "__main__":
    import sys

    sys.exit(pytest.main(["-v", __file__]))
