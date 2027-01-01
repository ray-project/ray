import asyncio
import collections
import inspect
import logging
import queue
from dataclasses import dataclass
from threading import Thread
from types import GeneratorType
from typing import (
    TYPE_CHECKING,
    Any,
    Callable,
    Dict,
    Iterable,
    Iterator,
    List,
    Optional,
    Tuple,
    TypeVar,
    Union,
)

if TYPE_CHECKING:
    from ray.data.expressions import Expr, _CallableClassSpec

import numpy as np
import pandas as pd
import pyarrow as pa

import ray
from ray._common.utils import env_integer, get_or_create_event_loop
from ray.data._internal.compute import ActorPoolStrategy, ComputeStrategy, get_compute
from ray.data._internal.execution.bundle_queue import ExactMultipleSize, RebundleQueue
from ray.data._internal.execution.interfaces import PhysicalOperator
from ray.data._internal.execution.interfaces.task_context import TaskContext
from ray.data._internal.execution.operators.map_operator import MapOperator
from ray.data._internal.execution.operators.map_transformer import (
    BatchMapTransformFn,
    BlockMapTransformFn,
    MapTransformCallable,
    MapTransformer,
    Row,
    RowMapTransformFn,
)
from ray.data._internal.execution.util import make_callable_class_single_threaded
from ray.data._internal.logical.operators import (
    AbstractUDFMap,
    Filter,
    FlatMap,
    MapBatches,
    MapRows,
    Project,
    StreamingRepartition,
)
from ray.data._internal.numpy_support import _is_valid_column_values
from ray.data._internal.output_buffer import OutputBlockSizeOption
from ray.data._internal.planner.plan_expression.expression_visitors import (
    get_column_references,
)
from ray.data._internal.util import _truncated_repr
from ray.data.block import (
    Block,
    BlockAccessor,
    CallableClass,
    DataBatch,
    Schema,
    UserDefinedFunction,
    _is_cudf_dataframe,
)
from ray.data.context import DataContext
from ray.data.exceptions import UserCodeException
from ray.util.rpdb import _is_ray_debugger_post_mortem_enabled

logger = logging.getLogger(__name__)


# Controls default max-concurrency setting for async row-based UDFs
DEFAULT_ASYNC_ROW_UDF_MAX_CONCURRENCY = env_integer(
    "RAY_DATA_DEFAULT_ASYNC_ROW_UDF_MAX_CONCURRENCY", 16
)

# Controls default max-concurrency setting for async batch-based UDFs
DEFAULT_ASYNC_BATCH_UDF_MAX_CONCURRENCY = env_integer(
    "RAY_DATA_DEFAULT_ASYNC_BATCH_UDF_MAX_CONCURRENCY", 4
)


@dataclass
class UDFSpec:
    """Specification for a callable class UDF to be instantiated in an actor.

    Attributes:
        spec: The callable class specification (contains class and constructor args)
        instantiation_class: The class to instantiate (may be wrapped, e.g., for concurrency)
    """

    spec: "_CallableClassSpec"
    instantiation_class: type


class _MapActorContext:
    def __init__(self):
        """Initialize the map actor context.

        The context starts empty. UDF instances are registered incrementally
        via :meth:`add_udf_specs`, which also lazily sets up the async event
        loop the first time an async UDF is added. This supports fused
        operators (e.g. Actor->Actor fusion), where multiple callable-class
        UDFs — possibly a mix of sync and async — share a single context.
        """
        # ``is_async`` reflects whether the async event loop has been set up,
        # i.e. whether any registered UDF is async. Sync and async UDFs can
        # coexist in the same context when operators are fused.
        self.is_async = False
        self.udf_map_asyncio_loop = None
        self.udf_map_asyncio_thread = None
        self.udf_instances = {}

    def add_udf_specs(self, udf_specs: List["UDFSpec"]):
        """Instantiate and register the given UDF specs into this context.

        Instances are keyed by ``spec.make_key()`` and deduplicated, so calling
        this repeatedly (as happens when fused operators chain their init
        functions) is idempotent per key. If any added UDF is async, the async
        event loop is initialized on demand.
        """
        for spec in udf_specs:
            udf_key = spec.spec.make_key()
            if udf_key not in self.udf_instances:
                # Instantiate using the wrapped/processed class.
                self.udf_instances[udf_key] = spec.instantiation_class(
                    *spec.spec.args, **spec.spec.kwargs
                )
            if not self.is_async and _is_async_udf(spec.instantiation_class.__call__):
                self._init_async()

    def _init_async(self):
        # Only used for callable class with async generator `__call__` method.
        # Idempotent: the loop is set up at most once per context.
        if self.udf_map_asyncio_loop is not None:
            return

        loop = get_or_create_event_loop()

        def run_loop():
            asyncio.set_event_loop(loop)
            loop.run_forever()

        thread = Thread(target=run_loop, daemon=True)
        thread.start()
        self.is_async = True
        self.udf_map_asyncio_loop = loop
        self.udf_map_asyncio_thread = thread


def plan_project_op(
    op: Project,
    physical_children: List[PhysicalOperator],
    data_context: DataContext,
) -> MapOperator:
    assert len(physical_children) == 1
    input_physical_dag = physical_children[0]

    # Extract expressions before defining the closure to prevent cloudpickle from
    # serializing the entire op object (which may contain references to non-serializable
    # datasources with weak references, e.g., PyIceberg tables)
    projection_exprs = op.exprs
    common_sub_exprs = op.get_common_sub_exprs()

    compute = get_compute(op.compute)

    # Create init_fn to initialize all callable class UDFs at actor startup
    from ray.data.util.expression_utils import (
        _create_callable_class_udf_init_fn,
    )

    init_fn = _create_callable_class_udf_init_fn(op.get_all_exprs())

    def _project_block(block: Block) -> Block:
        try:
            from ray.data._internal.planner.plan_expression.expression_evaluator import (
                eval_projection,
            )

            return eval_projection(
                projection_exprs,
                block,
                common_sub_exprs=common_sub_exprs,
            )
        except Exception as e:
            _try_wrap_udf_exception(e)

    map_transformer = MapTransformer(
        [
            BlockMapTransformFn(
                _generate_transform_fn_for_map_block(_project_block),
                disable_block_shaping=(len(op.exprs) == 0),
                output_block_size_option=OutputBlockSizeOption.of(
                    target_max_block_size=data_context.target_max_block_size,
                ),
            )
        ],
        init_fn=init_fn,
    )

    # Keep the partitioning only if its columns pass through unchanged.
    partitioning = input_physical_dag.output_partitioning
    output_partitioning = None
    if partitioning is not None and op.preserves_columns(partitioning.columns):
        output_partitioning = partitioning

    return MapOperator.create(
        map_transformer,
        input_physical_dag,
        data_context,
        name=op.name,
        compute_strategy=compute,
        ray_remote_args=op.ray_remote_args,
        ray_remote_args_fn=op.ray_remote_args_fn,
        output_partitioning=output_partitioning,
    )


def plan_streaming_repartition_op(
    op: StreamingRepartition,
    physical_children: List[PhysicalOperator],
    data_context: DataContext,
) -> MapOperator:
    assert len(physical_children) == 1
    input_physical_dag = physical_children[0]
    compute = get_compute(op.compute)
    transform_fn = BlockMapTransformFn(
        lambda blocks, ctx: blocks,
        output_block_size_option=OutputBlockSizeOption.of(
            target_num_rows_per_block=op.target_num_rows_per_block,  # To split n*target_max_block_size row into n blocks
        ),
    )
    map_transformer = MapTransformer([transform_fn])

    if op.strict:
        ref_bundler = RebundleQueue(ExactMultipleSize(op.target_num_rows_per_block))
    else:
        ref_bundler = None

    operator = MapOperator.create(
        map_transformer,
        input_physical_dag,
        data_context,
        name=op.name,
        compute_strategy=compute,
        ref_bundler=ref_bundler,
        ray_remote_args=op.ray_remote_args,
        ray_remote_args_fn=op.ray_remote_args_fn,
    )

    return operator


def _widen_exactly(
    column: Union[pa.ChunkedArray, pd.Series], declared: pa.DataType
) -> Optional[Union[pa.Array, pa.ChunkedArray]]:
    """Cast ``column`` to ``declared`` if that's a wider number type.

    Returns ``None`` if it isn't, or if a value would change: int64 can't hold the
    largest uint64 values, and float64 rounds integers above 2**53.
    """
    is_pandas = isinstance(column, pd.Series)
    try:
        actual = pa.array(column.iloc[:0]).type if is_pandas else column.type
        if declared == actual or not all(
            pa.types.is_integer(t) or pa.types.is_floating(t)
            for t in (declared, actual)
        ):
            return None
        unified = pa.unify_schemas(
            [pa.schema([("c", actual)]), pa.schema([("c", declared)])],
            promote_options="permissive",
        )
        if unified.field("c").type != declared:
            return None
        return (pa.array(column) if is_pandas else column).cast(declared)
    except (pa.ArrowInvalid, pa.ArrowNotImplementedError):
        # The second one is for NumPy types Arrow lacks, such as float128.
        return None


def _widen_filter_columns(
    block: Block, declared_types: Dict[str, pa.DataType]
) -> Block:
    """Cast columns stored in a narrower number type than the schema declares.

    Otherwise ``x + x`` could wrap in an int8 block but not in an int64 one.
    Never narrows, because a schema can come from the first block only.
    Returns ``block`` itself if there's nothing to cast.
    """
    is_arrow = isinstance(block, pa.Table)
    name_counts = collections.Counter(block.column_names if is_arrow else block.columns)
    widened_columns = {}
    for name, declared in declared_types.items():
        if name_counts[name] != 1:
            # Evaluation reports a duplicated column.
            continue
        column = block[name]
        if not is_arrow and not (
            pd.api.types.is_integer_dtype(column.dtype)
            or pd.api.types.is_float_dtype(column.dtype)
        ):
            continue
        widened = _widen_exactly(column, declared)
        if widened is None:
            continue
        if not is_arrow:
            target = (
                declared.to_pandas_dtype()
                if isinstance(column.dtype, np.dtype)
                else pd.ArrowDtype(declared)
            )
            widened = column.astype(target)
        widened_columns[name] = widened
    if not widened_columns:
        return block
    if is_arrow:
        for name, column in widened_columns.items():
            index = block.schema.get_field_index(name)
            block = block.set_column(index, name, column)
        return block
    # A shallow copy shares the other columns' data with the original block.
    block = block.copy(deep=False)
    for name, column in widened_columns.items():
        block[name] = column
    return block


def _sparse_filter_input(
    block: Block,
    predicate_columns: List[str],
    declared_types: Dict[str, pa.DataType],
) -> pa.Table:
    """Project just the predicate inputs, including any typed nulls, into Arrow."""
    num_rows = len(block)
    if isinstance(block, pd.DataFrame):
        # Use the same tensor and Python object conversion as the join.
        projected = block[[name for name in predicate_columns if name in block]]
        if not projected.columns.is_unique:
            name = projected.columns[projected.columns.duplicated()][0]
            raise KeyError(f"Ambiguous filter column {name!r} in pandas block")
        block = BlockAccessor.for_block(projected).to_arrow()

    present = set(block.column_names)
    columns = {}
    for name in predicate_columns:
        column = block[name] if name in present else None
        # PandasBlockAccessor.to_arrow() also erases the type of all-null columns.
        if column is None or (pa.types.is_null(column.type) and name in declared_types):
            column = pa.nulls(num_rows, type=declared_types[name])
        columns[name] = column
    return pa.table(columns)


def _make_block_filter(
    predicate_expr: "Expr", schema: Optional[Schema]
) -> Callable[[Block], Block]:
    """Build a filter that evaluates blocks with the types the schema declares.

    Declared columns a block lacks count as nulls, and narrower numbers are
    widened. Both only decide which rows pass: output blocks keep their own
    columns and types. Columns the schema doesn't declare still raise.
    """
    predicate_columns = get_column_references(predicate_expr)
    declared_types: Dict[str, pa.DataType] = {}
    if isinstance(schema, pa.Schema):
        declared_types = {
            name: schema.field(name).type
            for name in predicate_columns
            if len(schema.get_all_field_indices(name)) == 1
        }
    if not declared_types:
        return lambda block: BlockAccessor.for_block(block).filter(predicate_expr)

    # Some predicates can't be skipped even if they reject nulls:
    # - ``random(seed=...)`` and ``monotonically_increasing_id()`` count the
    #   task's blocks or rows, so a skip would change the blocks after it.
    # - Null rejection doesn't check types, so a non-boolean predicate would
    #   skip sparse blocks but raise on the others.
    can_skip = (
        predicate_expr.is_idempotent() and predicate_expr.get_type(schema) == pa.bool_()
    )

    from ray.data._internal.planner.plan_expression.expression_evaluator import (
        eval_expr,
    )

    def filter_block(block: Block) -> Block:
        accessor = BlockAccessor.for_block(block)
        # from_arrow also accepts IPC bytes, decoded by the accessor.
        block = accessor.to_block()
        if accessor.num_rows() == 0:
            return block
        column_names = accessor.column_names()
        present = set(column_names)
        absent = [name for name in predicate_columns if name not in present]
        if not absent:
            inputs = _widen_filter_columns(block, declared_types)
            if inputs is block:
                return accessor.filter(predicate_expr)
            mask = eval_expr(predicate_expr, inputs)
            return block.filter(mask) if isinstance(block, pa.Table) else block[mask]
        # Look up every absent column before skipping so a typo still raises.
        for name in absent:
            if name not in declared_types:
                raise KeyError(name)
        if (
            can_skip
            # Evaluating a duplicated column raises, so don't skip over one.
            and len(present) == len(column_names)
            and predicate_expr._is_null_rejecting(absent)
        ):
            # Unlike ``accessor.slice``, ``iloc`` keeps a pandas block's index,
            # as filtering with a mask does.
            return block.slice(0, 0) if isinstance(block, pa.Table) else block.iloc[:0]

        # Evaluate the whole predicate in Arrow, as the join would. Converting
        # even an intermediate null to pandas can make NaN != value pass.
        inputs = _widen_filter_columns(
            _sparse_filter_input(block, predicate_columns, declared_types),
            declared_types,
        )
        mask = eval_expr(predicate_expr, inputs)
        if isinstance(block, pa.Table):
            return block.filter(mask)

        # A non-boolean array would select positions instead of filtering rows.
        if not isinstance(mask, (pa.Array, pa.ChunkedArray)) or not pa.types.is_boolean(
            mask.type
        ):
            raise TypeError("Filter expression must return a boolean array")
        if len(mask) != len(block):
            raise ValueError("Filter expression must return one value per row")
        # Drop nulls only at the final selection. Index by position so duplicate
        # pandas index labels and the original column dtypes survive.
        return block.iloc[mask.fill_null(False).to_numpy(zero_copy_only=False)]

    return filter_block


def plan_filter_op(
    op: Filter,
    physical_children: List[PhysicalOperator],
    data_context: DataContext,
) -> MapOperator:
    assert len(physical_children) == 1
    input_physical_dag = physical_children[0]

    output_block_size_option = OutputBlockSizeOption.of(
        target_max_block_size=data_context.target_max_block_size,
    )

    predicate_expr = op.predicate_expr
    compute = get_compute(op.compute)
    if predicate_expr is not None:
        # Resolve against the final input, after all column substitutions. This
        # avoids carrying stale schemas through logical filter rewrites.
        filter_block = _make_block_filter(
            predicate_expr, op.input_dependencies[0].try_infer_schema()
        )

        def filter_block_fn(
            blocks: Iterable[Block], ctx: TaskContext
        ) -> Iterable[Block]:
            for block in blocks:
                yield filter_block(block)

        init_fn = None
        transform_fn = BlockMapTransformFn(
            filter_block_fn,
            output_block_size_option=output_block_size_option,
        )
    else:
        udf_is_callable_class = isinstance(op.fn, CallableClass)
        filter_fn, init_fn = _get_udf(
            op.fn,
            op.fn_args,
            op.fn_kwargs,
            op.fn_constructor_args if udf_is_callable_class else None,
            op.fn_constructor_kwargs if udf_is_callable_class else None,
            compute=compute,
        )

        def filter_udf_block_fn(
            blocks: Iterable[Block], ctx: TaskContext
        ) -> Iterable[Block]:
            for block in blocks:
                block_accessor = BlockAccessor.for_block(block)
                rows = block_accessor.iter_rows(public_row_format=True)
                matching_indices = [i for i, row in enumerate(rows) if filter_fn(row)]
                # Select the matching rows directly from the original block so
                # column types (e.g. Arrow dictionary encoding) are preserved,
                # rather than rebuilding a block from row values, which loses them.
                if len(matching_indices) == block_accessor.num_rows():
                    yield block
                elif matching_indices:
                    yield block_accessor.take(matching_indices)
                else:
                    # `take([])` breaks because indices with no elements are
                    # inferred as an untyped Arrow array; slicing keeps the
                    # schema without hitting that path.
                    yield block_accessor.slice(0, 0)

        transform_fn = BlockMapTransformFn(
            filter_udf_block_fn,
            output_block_size_option=output_block_size_option,
        )

    map_transformer = MapTransformer([transform_fn], init_fn=init_fn)

    return MapOperator.create(
        map_transformer,
        input_physical_dag,
        data_context,
        name=op.name,
        compute_strategy=compute,
        ray_remote_args=op.ray_remote_args,
        ray_remote_args_fn=op.ray_remote_args_fn,
        # A filter only drops rows, so its input's partitioning still holds.
        output_partitioning=input_physical_dag.output_partitioning,
    )


def plan_udf_map_op(
    op: AbstractUDFMap,
    physical_children: List[PhysicalOperator],
    data_context: DataContext,
) -> MapOperator:
    """Get the corresponding physical operators DAG for AbstractUDFMap operators.

    Note this method only converts the given `op`, but not its input dependencies.
    See Planner.plan() for more details.
    """
    assert len(physical_children) == 1
    input_physical_dag = physical_children[0]

    output_block_size_option = OutputBlockSizeOption.of(
        target_max_block_size=data_context.target_max_block_size,
    )

    compute = get_compute(op.compute)
    udf_is_callable_class = isinstance(op.fn, CallableClass)
    fn, init_fn = _get_udf(
        op.fn,
        op.fn_args,
        op.fn_kwargs,
        op.fn_constructor_args if udf_is_callable_class else None,
        op.fn_constructor_kwargs if udf_is_callable_class else None,
        compute=compute,
    )

    if isinstance(op, MapBatches):
        transform_fn = BatchMapTransformFn(
            _generate_transform_fn_for_map_batches(fn),
            batch_size=op.batch_size,
            batch_format=op.batch_format,
            zero_copy_batch=op.zero_copy_batch,
            output_block_size_option=output_block_size_option,
        )

    else:
        if isinstance(op, MapRows):
            udf_fn = _generate_transform_fn_for_map_rows(fn)
        elif isinstance(op, FlatMap):
            udf_fn = _generate_transform_fn_for_flat_map(fn)
        else:
            raise ValueError(f"Found unknown logical operator during planning: {op}")

        transform_fn = RowMapTransformFn(
            udf_fn,
            output_block_size_option=output_block_size_option,
        )

    map_transformer = MapTransformer([transform_fn], init_fn=init_fn)

    return MapOperator.create(
        map_transformer,
        input_physical_dag,
        data_context,
        name=op.name,
        compute_strategy=compute,
        min_rows_per_bundle=op.min_rows_per_bundled_input,
        ray_remote_args_fn=op.ray_remote_args_fn,
        ray_remote_args=op.ray_remote_args,
        per_block_limit=op.per_block_limit,
    )


def _get_udf(
    op_fn: Callable,
    op_fn_args: Tuple[Any, ...],
    op_fn_kwargs: Dict[str, Any],
    op_fn_constructor_args: Optional[Tuple[Any, ...]],
    op_fn_constructor_kwargs: Optional[Dict[str, Any]],
    compute: Optional[ComputeStrategy],
):
    # Note, it's important to define these standalone variables.
    # So the parsed functions won't need to capture the entire operator, which may not
    # be serializable.
    udf = op_fn
    fn_args = op_fn_args or ()
    fn_kwargs = op_fn_kwargs or {}

    if isinstance(udf, CallableClass):
        from ray.data.expressions import _CallableClassSpec

        fn_constructor_args = op_fn_constructor_args or ()
        fn_constructor_kwargs = op_fn_constructor_kwargs or {}

        is_async_udf = _is_async_udf(udf.__call__)

        # Capture original class BEFORE wrapping for use as dict key
        original_udf_class = udf

        if (
            not is_async_udf
            and isinstance(compute, ActorPoolStrategy)
            and not compute.enable_true_multi_threading
        ):
            # NOTE: By default Actor-based UDFs are restricted to run within a
            # single-thread (when enable_true_multi_threading=False).
            #
            # Historically, this has been done to allow block-fetching, batching, etc to
            # be overlapped with the actual UDF invocation, while avoiding the
            # pitfalls of concurrent GPU access (like OOMs, etc) when specifying
            # max_concurrency > 1.
            udf = make_callable_class_single_threaded(udf)

        # Create the callable class spec for this UDF
        callable_class_spec = _CallableClassSpec(
            cls=original_udf_class,
            args=fn_constructor_args,
            kwargs=fn_constructor_kwargs,
        )

        # Use the shared init function creator (handles both map_batches and expressions)
        init_fn = create_actor_context_init_fn(
            udf_specs=[UDFSpec(spec=callable_class_spec, instantiation_class=udf)]
        )

        # Capture the spec for lookup on the actor
        captured_spec = callable_class_spec

        if inspect.iscoroutinefunction(udf.__call__):
            # Async coroutine UDF: wrapper must be async to work with async transform machinery
            async def _wrapped_udf_map_fn(item: Any) -> Any:
                assert ray.data._map_actor_context is not None
                assert ray.data._map_actor_context.is_async

                try:
                    # Use spec's key for lookup
                    udf_key = captured_spec.make_key()
                    udf_instance = ray.data._map_actor_context.udf_instances[udf_key]
                    # Direct await - already in async context
                    return await udf_instance(
                        item,
                        *fn_args,
                        **fn_kwargs,
                    )
                except Exception as e:
                    _try_wrap_udf_exception(e)

        elif inspect.isasyncgenfunction(udf.__call__):

            async def _wrapped_udf_map_fn(item: Any) -> Any:
                assert ray.data._map_actor_context is not None
                assert ray.data._map_actor_context.is_async

                try:
                    # Use spec's key for lookup
                    udf_key = captured_spec.make_key()
                    udf_instance = ray.data._map_actor_context.udf_instances[udf_key]
                    gen = udf_instance(
                        item,
                        *fn_args,
                        **fn_kwargs,
                    )

                    async for res in gen:
                        yield res
                except Exception as e:
                    _try_wrap_udf_exception(e, item)

        else:
            assert isinstance(
                udf.__call__, Callable
            ), f"Expected Callable, got {udf.__call__} ({type(udf.__call__)})"

            def _wrapped_udf_map_fn(item: Any) -> Any:
                assert ray.data._map_actor_context is not None
                # NOTE: We intentionally do not assert ``not is_async`` here.
                # When this sync UDF is fused with an async UDF (e.g.
                # Actor->Actor fusion), they share a context whose async loop
                # is set up for the async UDF. This sync UDF is still
                # dispatched synchronously and is unaffected by that loop.
                try:
                    # Use spec's key for lookup
                    udf_key = captured_spec.make_key()
                    udf_instance = ray.data._map_actor_context.udf_instances[udf_key]
                    return udf_instance(
                        item,
                        *fn_args,
                        **fn_kwargs,
                    )
                except Exception as e:
                    _try_wrap_udf_exception(e)

    else:

        def _wrapped_udf_map_fn(item: Any) -> Any:
            try:
                return udf(item, *fn_args, **fn_kwargs)
            except Exception as e:
                _try_wrap_udf_exception(e)

        def init_fn():
            pass

    return _wrapped_udf_map_fn, init_fn


def _try_wrap_udf_exception(e: Exception, item: Any = None):
    """If the Ray Debugger is enabled, keep the full stack trace unmodified
    so that the debugger can stop at the initial unhandled exception.
    Otherwise, clear the stack trace to omit noisy internal code path."""
    ctx = ray.data.DataContext.get_current()
    if _is_ray_debugger_post_mortem_enabled() or ctx.raise_original_map_exception:
        raise e
    else:
        raise UserCodeException("UDF failed to process a data block.") from e


# Following are util functions for converting UDFs to `MapTransformCallable`s.


def _validate_batch_output(batch: Block) -> None:
    allowed = isinstance(
        batch,
        (
            list,
            pa.Table,
            np.ndarray,
            collections.abc.Mapping,
            pd.core.frame.DataFrame,
            dict,
        ),
    ) or _is_cudf_dataframe(batch)
    if not allowed:
        raise ValueError(
            "The `fn` you passed to `map_batches` returned a value of type "
            f"{type(batch)}. This isn't allowed -- `map_batches` expects "
            "`fn` to return a `pandas.DataFrame`, `pyarrow.Table`, "
            "`cudf.DataFrame`, `numpy.ndarray`, `list`, or "
            "`dict[str, numpy.ndarray]`."
        )

    if isinstance(batch, list):
        raise ValueError(
            f"Error validating {_truncated_repr(batch)}: "
            "Returning a list of objects from `map_batches` is not "
            "allowed in Ray 2.5. To return Python objects, "
            "wrap them in a named dict field, e.g., "
            "return `{'results': objects}` instead of just `objects`."
        )

    # Handle cudf.DataFrame before the Mapping check, since cudf.DataFrame
    # implements the Mapping protocol. Mirrors the order in batch_to_block.
    if _is_cudf_dataframe(batch):
        return

    if isinstance(batch, collections.abc.Mapping):
        for key, value in list(batch.items()):
            if not _is_valid_column_values(value):
                raise ValueError(
                    f"Error validating {_truncated_repr(batch)}: "
                    "The `fn` you passed to `map_batches` returned a "
                    f"`dict`. `map_batches` expects all `dict` values "
                    f"to be `list` or `np.ndarray` type, but the value "
                    f"corresponding to key {key!r} is of type "
                    f"{type(value)}. To fix this issue, convert "
                    f"the {type(value)} to a `np.ndarray`."
                )


class _TransformingBatchIterator(Iterator[DataBatch]):
    """Iterator that applies a UDF to batches.

    Unlike a generator, local variables in __next__ go out of scope when the method
    returns, avoiding holding references to yielded values.

    Uses a deque with popleft() to actually release references when items are consumed,
    rather than keeping them in an iterator.
    """

    def __init__(self, batches: Iterable[DataBatch], fn: UserDefinedFunction):
        self._input_iter = iter(batches)
        self._fn = fn
        self._cur_output_iter: Optional[Iterator[DataBatch]] = None

    def __iter__(self) -> "_TransformingBatchIterator":
        return self

    def __next__(self) -> DataBatch:
        while True:
            # Check if there's pending output iter we'd continue fetching
            # from
            if self._cur_output_iter is not None:
                try:
                    out_batch = next(self._cur_output_iter)
                except StopIteration:
                    pass
                else:
                    _validate_batch_output(out_batch)
                    return out_batch

            # Fetch the next batch from upstream
            input_batch = next(self._input_iter)

            if (
                not isinstance(input_batch, collections.abc.Mapping)
                and not _is_cudf_dataframe(input_batch)
                and BlockAccessor.for_block(input_batch).num_rows() == 0
            ):
                # For empty input blocks, we directly output them without
                # calling the UDF.
                # TODO(hchen): This workaround is because some all-to-all
                # operators output empty blocks with no schema.
                self._cur_output_iter = _ReleasingIterator(
                    collections.deque([input_batch])
                )
            else:
                try:
                    res = self._fn(input_batch)

                    if not isinstance(res, GeneratorType):
                        # NOTE: It's critical that we're utilizing *releasing* iterator
                        #       to avoid capturing intermediate objects along the whole
                        #       iterator chain
                        self._cur_output_iter = _ReleasingIterator(
                            collections.deque([res])
                        )
                    else:
                        # In cases when UDF returns a generator we iterate over it
                        # as is (given that we can't release intermediate state from
                        # UDF anyway)
                        self._cur_output_iter = res
                except ValueError as e:
                    read_only_msgs = [
                        "assignment destination is read-only",
                        "buffer source array is read-only",
                    ]
                    err_msg = str(e)
                    if any(msg in err_msg for msg in read_only_msgs):
                        raise ValueError(
                            f"Batch mapper function {self._fn.__name__} tried to mutate a "
                            "zero-copy read-only batch. To be able to mutate the "
                            "batch, pass zero_copy_batch=False to map_batches(); "
                            "this will create a writable copy of the batch before "
                            "giving it to fn. To elide this copy, modify your mapper "
                            "function so it doesn't try to mutate its input."
                        ) from e
                    else:
                        raise e from None


def _generate_transform_fn_for_map_batches(
    fn: UserDefinedFunction,
) -> MapTransformCallable[DataBatch, DataBatch]:

    if _is_async_udf(fn):
        transform_fn = _generate_transform_fn_for_async_map(
            fn,
            _validate_batch_output,
            max_concurrency=DEFAULT_ASYNC_BATCH_UDF_MAX_CONCURRENCY,
        )

    else:

        def transform_fn(
            batches: Iterable[DataBatch], _: TaskContext
        ) -> Iterable[DataBatch]:
            return _TransformingBatchIterator(batches, fn)

    return transform_fn


def _is_async_udf(fn: UserDefinedFunction) -> bool:
    return inspect.iscoroutinefunction(fn) or inspect.isasyncgenfunction(fn)


def create_actor_context_init_fn(
    udf_specs: List[UDFSpec],
):
    """Create an init function for registering callable class UDFs in actor context.

    This is the shared core logic between map_batches (single UDF) and expressions (multiple UDFs).

    Args:
        udf_specs: List of UDF specifications

    Returns:
        An init function that sets up all UDFs in the actor context
    """

    def init_fn():
        import ray

        # Lazily create the shared context. When operators are fused (e.g.
        # Actor->Actor fusion), each operator's init_fn is chained, so the
        # context may already exist — in that case we merge our UDFs into it
        # rather than clobbering it (which would drop the other operator's
        # registered UDF instances).
        if ray.data._map_actor_context is None:
            ray.data._map_actor_context = _MapActorContext()

        ray.data._map_actor_context.add_udf_specs(udf_specs)

    return init_fn


def _validate_row_output(item):
    if not isinstance(item, collections.abc.Mapping):
        raise ValueError(
            f"Error validating {_truncated_repr(item)}: "
            "Standalone Python objects are not "
            "allowed in Ray >= 2.5. To return Python objects from map(), "
            "wrap them in a dict, e.g., "
            "return `{'item': item}` instead of just `item`."
        )


def _generate_transform_fn_for_map_rows(
    fn: UserDefinedFunction,
) -> MapTransformCallable[Row, Row]:

    if _is_async_udf(fn):
        transform_fn = _generate_transform_fn_for_async_map(
            fn,
            _validate_row_output,
            # NOTE: UDF concurrency is limited
            max_concurrency=DEFAULT_ASYNC_ROW_UDF_MAX_CONCURRENCY,
        )

    else:

        def transform_fn(rows: Iterable[Row], _: TaskContext) -> Iterable[Row]:
            for row in rows:
                out_row = fn(row)
                _validate_row_output(out_row)
                yield out_row

    return transform_fn


def _generate_transform_fn_for_flat_map(
    fn: UserDefinedFunction,
) -> MapTransformCallable[Row, Iterable[Row]]:
    if _is_async_udf(fn):
        # UDF is a callable class with async generator `__call__` method.
        transform_fn = _generate_transform_fn_for_async_map(
            fn,
            _validate_row_output,
            max_concurrency=DEFAULT_ASYNC_ROW_UDF_MAX_CONCURRENCY,
            is_flat_map=True,
        )

    else:

        def transform_fn(rows: Iterable[Row], _: TaskContext) -> Iterable[Row]:
            for row in rows:
                for out_row in fn(row):
                    _validate_row_output(out_row)
                    yield out_row

    return transform_fn


def _generate_transform_fn_for_map_block(
    fn: UserDefinedFunction,
) -> MapTransformCallable[Block, Block]:
    def transform_fn(blocks: Iterable[Block], _: TaskContext) -> Iterable[Block]:
        for block in blocks:
            out_block = fn(block)
            yield out_block

    return transform_fn


_SENTINEL = object()

T = TypeVar("T")
U = TypeVar("U")


def _generate_transform_fn_for_async_map(
    fn: UserDefinedFunction,
    validate_fn: Callable,
    *,
    max_concurrency: int,
    is_flat_map: bool = False,
) -> MapTransformCallable:
    assert max_concurrency > 0, "Max concurrency must be positive"

    if inspect.isasyncgenfunction(fn):

        async def _apply_udf(item: T) -> List[U]:
            gen = fn(item)
            # NOTE: Async generator is unrolled inside the task to maintain
            #       requested concurrency level (`max_concurrent_batches`)
            return [out async for out in gen]

    elif inspect.iscoroutinefunction(fn):

        async def _apply_udf(item: T) -> List[U]:
            res = await fn(item)
            return res if is_flat_map else [res]

    else:
        raise ValueError(f"Expected a coroutine function, got {fn}")

    # Goals of the algorithm applying async UDF application to the provided iterator
    # are following:
    #
    #   - No more than `max_concurrency` async tasks are running
    #     at any given moment
    #   - Slow consumption from the output queue should result in
    #     the processing to get back-pressured (so that output queue
    #     doesn't grow unbounded)
    #   - Order of the items (rows/batches) produced by this method
    #     *must be* deterministic (though is not guaranteed to be specified
    #     if max_concurrency > 1)
    #
    # To achieve that, algorithm applying async UDF to elements of the provided sequence
    # is structured like following:
    #
    #   - Task scheduling and subsequent results re-ordering are performed as
    #     different stages (inside `_schedule` and `_report` methods respectively)
    #
    #   - Scheduling stage aim to schedule and run no more than `max_concurrency` tasks
    #     at any given moment
    #
    #   - Once task completes it's added into task completion queue for its results to be
    #     subsequently reported with deterministic ordering). Task completion queue is
    #     capped at `maxsize=max_concurrency` elements to make sure scheduling stage is
    #     throttled (and task completion queue isn't growing unbounded) in case when
    #     reporting stage isn't able to keep up.
    #
    #   - Reporting stage dequeues completed tasks from completion queue, reorders
    #     them (to *always* produce deterministic ordering) and adds its results into
    #     output queue.
    #
    #   - Output queue is capped at `maxsize=max_concurrency` elements to make sure that
    #     reporting stage is throttled (and output queue doesn't grow unbounded) in case
    #     when consumer (Ray task itself) isn't able to keep up
    #
    async def _execute_transform(it: Iterator[T], output_queue: queue.Queue) -> None:
        loop = asyncio.get_running_loop()

        # NOTE: Individual tasks could complete in arbitrary order.
        #       To make sure that the ordering produced by this transformation
        #       is deterministic we utilize subsequent reordering stage to
        #       to keep the output ordering the same as that one of the input
        #       iterator.
        completed_tasks_queue = asyncio.Queue(maxsize=max_concurrency)
        # NOTE: This method is nested to support Python 3.9 where we only can
        #       init `asyncio.Queue` inside the async function
        async def _reorder() -> None:
            completed_task_map: Dict[int, asyncio.Task] = dict()
            next_idx = 0
            completed_scheduling = False

            try:
                while not completed_scheduling:
                    task, idx = await completed_tasks_queue.get()

                    if isinstance(task, Exception):
                        raise task
                    elif task is _SENTINEL:
                        completed_scheduling = True
                    else:
                        completed_task_map[idx] = task

                    while next_idx in completed_task_map:
                        next_task = completed_task_map.pop(next_idx)

                        # NOTE: Once output queue fills up, this will block
                        #       therefore serving as back-pressure for scheduling tasks
                        #       preventing it from scheduling new tasks.
                        # NOTE: This will block the whole event-loop not just this task
                        output_queue.put(await next_task)

                        next_idx += 1

                assert (
                    len(completed_task_map) == 0
                ), f"{next_idx=}, {completed_task_map.keys()=}"
                sentinel = _SENTINEL

            except BaseException as e:
                sentinel = e
            finally:
                output_queue.put(sentinel)

        # NOTE: Reordering is an async process. Keep a strong reference to
        # the created task: ``loop.create_task`` only registers a weak
        # reference with the event loop, so without a strong reference the
        # task could be garbage collected mid-execution and the reordering
        # would silently stop.
        reorder_task = loop.create_task(_reorder())

        cur_task_map: Dict[asyncio.Task, int] = dict()
        consumed = False

        sentinel = _SENTINEL
        enumerated_it = enumerate(it)

        try:
            while True:
                while len(cur_task_map) < max_concurrency and not consumed:
                    try:
                        idx, item = next(enumerated_it)
                        # Launch async task while keeping track of its
                        # index in the enumerated sequence
                        task = loop.create_task(_apply_udf(item))
                        cur_task_map[task] = idx
                    except StopIteration:
                        consumed = True
                        break

                # Check if any running tasks remaining
                if not cur_task_map:
                    break

                done, pending = await asyncio.wait(
                    cur_task_map.keys(), return_when=asyncio.FIRST_COMPLETED
                )

                for task in done:
                    # Report completed tasks along w/ its corresponding
                    # index in the input sequence
                    #
                    # NOTE: Once completed tasks queue fills up, this will block
                    #       therefore serving as back-pressure for scheduling tasks
                    #       preventing it from scheduling new tasks
                    await completed_tasks_queue.put((task, cur_task_map[task]))

                    cur_task_map.pop(task)

        except BaseException as e:
            for cur_task in cur_task_map:
                if not cur_task.done():
                    cur_task.cancel()

            sentinel = e
        finally:
            assert len(cur_task_map) == 0, f"{cur_task_map}"
            await completed_tasks_queue.put((sentinel, None))
            # Wait for the reorder task to finish draining ``completed_tasks_queue``
            # and pushing remaining results to the output queue. This both keeps a
            # strong reference to the task alive until completion (preventing GC)
            # and surfaces any unexpected exception raised inside ``_reorder``.
            await reorder_task

    def _transform(batch_iter: Iterable[T], task_context: TaskContext) -> Iterable[U]:
        output_queue = queue.Queue(maxsize=max_concurrency)

        loop = ray.data._map_actor_context.udf_map_asyncio_loop

        asyncio.run_coroutine_threadsafe(
            _execute_transform(iter(batch_iter), output_queue), loop
        )

        while True:
            items = output_queue.get()
            if items is _SENTINEL:
                break
            elif isinstance(items, Exception):
                raise items
            else:
                # NOTE: Sequences from individual UDFs are combined into a single
                #       sequence here, as compared to letting individual UDFs to
                #       add into the output queue to guarantee *deterministic* ordering
                #       (necessary for Ray Data to be able to guarantee task retries
                #       producing the same results)
                for item in items:
                    validate_fn(item)
                    yield item

    return _transform


class _ReleasingIterator(Iterator[T]):
    def __init__(self, d: collections.deque):
        self._d = d

    def __iter__(self):
        return self

    def __next__(self):
        if not self._d:
            raise StopIteration

        return self._d.popleft()
