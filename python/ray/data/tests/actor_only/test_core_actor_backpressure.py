import pickle
from types import SimpleNamespace
from typing import Any, Dict, cast

import pytest

from ray.data._internal.compute import ActorPoolStrategy
from ray.data._internal.execution.execution_flags import (
    actor_only_backend_enabled,
)
from ray.data._internal.execution.operators.actor_pool_map_operator import (
    ActorPoolMapOperator,
)
from ray.data._internal.execution.operators.input_data_buffer import InputDataBuffer
from ray.data._internal.execution.operators.map_operator import MapOperator
from ray.data._internal.execution.operators.map_transformer import (
    BlockMapTransformFn,
    MapTransformer,
)
from ray.data._internal.execution.util import yield_block_with_stats
from ray.data._internal.experimental.execution.operators.actor_pool_map_operator import (
    ExperimentalActorPoolMapOperator,
)
from ray.data.context import DataContext


def _make_actor_op(
    ray_remote_args: Dict[str, Any],
    generator_backpressure_disabled: bool = False,
    op_cls: type = ExperimentalActorPoolMapOperator,
) -> ActorPoolMapOperator:
    """Build a real actor-pool operator the way the planner does. Defaults to
    the actor-only operator."""
    ctx = DataContext.get_current()
    input_op = InputDataBuffer(ctx, input_data=[])
    transformer = MapTransformer(
        [BlockMapTransformFn(lambda blocks, _ctx: iter(blocks))]
    )
    return op_cls(
        map_transformer=transformer,
        input_op=input_op,
        data_context=ctx,
        compute_strategy=ActorPoolStrategy(size=1),
        ray_remote_args=ray_remote_args,
        name="Infer",
        generator_backpressure_disabled=generator_backpressure_disabled,
    )


def test_yield_block_with_stats_yields_block_then_metadata():
    def build_metadata(block_ser_time_s) -> Any:
        # A dict stands in for BlockMetadataWithSchema. The generator only
        # pickles the metadata.
        return {"ser_time": block_ser_time_s}

    gen = yield_block_with_stats(cast(Any, {"id": [1]}), build_metadata)

    assert next(gen) == {"id": [1]}
    # Ray Core sends the stats of the block back into the generator.
    metadata = gen.send(cast(Any, SimpleNamespace(object_creation_dur_s=0.5)))
    assert pickle.loads(cast(bytes, metadata)) == {"ser_time": 0.5}
    with pytest.raises(StopIteration):
        next(gen)


@pytest.mark.parametrize("generator_backpressure_disabled", [False, True])
def test_output_grants_replace_core_backpressure(generator_backpressure_disabled):
    """Output grants limit every actor-only operator, so Ray Core's per-task and
    actor-wide limits are both off."""
    op = _make_actor_op(
        {"num_cpus": 1},
        generator_backpressure_disabled=generator_backpressure_disabled,
    )
    assert "_actor_generator_backpressure_num_objects" not in op._ray_remote_args
    assert op._ray_actor_task_remote_args["_generator_backpressure_num_objects"] == -1


def test_generator_backpressure_disabled_propagates_through_create():
    """``MapOperator.create`` is the seam planners use; the kwarg must reach
    both pool implementations."""
    ctx = DataContext.get_current()
    input_op = InputDataBuffer(ctx, input_data=[])
    transformer = MapTransformer(
        [BlockMapTransformFn(lambda blocks, _ctx: iter(blocks))]
    )

    actor_op = MapOperator.create(
        transformer,
        input_op,
        ctx,
        compute_strategy=ActorPoolStrategy(size=1),
        ray_remote_args={"num_cpus": 1},
        generator_backpressure_disabled=True,
    )
    assert isinstance(actor_op, ActorPoolMapOperator)
    assert actor_op._generator_backpressure_disabled

    task_op = MapOperator.create(
        transformer,
        input_op,
        ctx,
        ray_remote_args={"num_cpus": 1},
        generator_backpressure_disabled=True,
    )
    assert task_op._generator_backpressure_disabled


def test_flag_off_keeps_task_level_backpressure(monkeypatch):
    """The base operator carries no actor-only branch: with the backend off,
    the per-task default and args are byte-identical to the standard backend,
    and the opt-out kwarg still suppresses the per-task default."""
    monkeypatch.setenv("RAY_DATA_ACTOR_ONLY_BACKEND", "0")
    assert not actor_only_backend_enabled(DataContext.get_current())

    ctx = DataContext.get_current()
    op = _make_actor_op({"num_cpus": 1}, op_cls=ActorPoolMapOperator)
    assert "_actor_generator_backpressure_num_objects" not in op._ray_remote_args
    assert op._ray_actor_task_remote_args["_generator_backpressure_num_objects"] == (
        2 * ctx._max_num_blocks_in_streaming_gen_buffer
    )

    op = _make_actor_op(
        {"num_cpus": 1},
        generator_backpressure_disabled=True,
        op_cls=ActorPoolMapOperator,
    )
    assert "_actor_generator_backpressure_num_objects" not in op._ray_remote_args
    assert "_generator_backpressure_num_objects" not in op._ray_actor_task_remote_args


if __name__ == "__main__":
    import sys

    sys.exit(pytest.main(["-v", __file__]))
