import warnings
from functools import partial
from typing import (
    TYPE_CHECKING,
    Callable,
    Dict,
    List,
    Optional,
    Set,
    Tuple,
    Type,
    TypeVar,
)

if TYPE_CHECKING:
    import pyarrow.fs

    from ray.data.checkpoint import CheckpointConfig
    from ray.data.checkpoint.generated_id import GeneratedIdCheckpoint

from ray.data._internal.execution.execution_callback import ExecutionCallback
from ray.data._internal.execution.interfaces import PhysicalOperator
from ray.data._internal.execution.operators.aggregate_num_rows import (
    AggregateNumRows,
)
from ray.data._internal.execution.operators.hash_shuffle_v2 import (
    _make_hash_partition_fn,
)
from ray.data._internal.execution.operators.input_data_buffer import (
    InputDataBuffer,
)
from ray.data._internal.execution.operators.join import (
    JoinOperator,
    _JoinInputSchema,
    _make_join_reduce_fn,
    _resolve_join_input_schema,
)
from ray.data._internal.execution.operators.limit_operator import LimitOperator
from ray.data._internal.execution.operators.mix_operator import MixOperator
from ray.data._internal.execution.operators.output_splitter import OutputSplitter
from ray.data._internal.execution.operators.union_operator import UnionOperator
from ray.data._internal.execution.operators.zip_operator import ZipOperator
from ray.data._internal.logical.interfaces import (
    HashPartitioning,
    LogicalOperator,
    LogicalPlan,
    PhysicalPlan,
)
from ray.data._internal.logical.operators import (
    AbstractAllToAll,
    AbstractFrom,
    AbstractUDFMap,
    Count,
    Download,
    Filter,
    InputData,
    Join,
    JoinType,
    Limit,
    ListFiles,
    Mix,
    Project,
    Read,
    ReadFiles,
    ShuffleBatches,
    StreamingRepartition,
    StreamingSplit,
    Union,
    Write,
    Zip,
)
from ray.data._internal.planner.checkpoint import (
    plan_list_files_op_with_done_read_units,
    plan_read_files_op_with_checkpoint_filter,
    plan_read_files_op_with_done_rows,
    plan_read_op_with_checkpoint_filter,
    plan_with_checkpoint_filter_on_input,
    plan_write_op_with_checkpoint_writer,
)
from ray.data._internal.planner.plan_all_to_all_op import (
    LEGACY_HASH_SHUFFLE_PATH,
    _select_shuffle_v2_op_classes,
    plan_all_to_all_op,
    warn_shuffle_v1_deprecated,
)
from ray.data._internal.planner.plan_download_op import plan_download_op
from ray.data._internal.planner.plan_list_files_op import plan_list_files_op
from ray.data._internal.planner.plan_read_files_op import plan_read_files_op
from ray.data._internal.planner.plan_read_op import plan_read_op
from ray.data._internal.planner.plan_shuffle_batches_op import plan_shuffle_batches_op
from ray.data._internal.planner.plan_udf_map_op import (
    plan_filter_op,
    plan_project_op,
    plan_streaming_repartition_op,
    plan_udf_map_op,
)
from ray.data._internal.planner.plan_write_op import plan_write_op
from ray.data._internal.usage import create_usage_callback
from ray.data.checkpoint.load_checkpoint_callback import LoadCheckpointCallback
from ray.data.context import DataContext, ShuffleStrategy
from ray.data.datasource.file_datasink import _FileDatasink

LogicalOperatorType = TypeVar("LogicalOperatorType", bound=LogicalOperator)
PlanLogicalOpFn = Callable[
    [LogicalOperatorType, List[PhysicalOperator], DataContext], PhysicalOperator
]


def plan_input_data_op(
    logical_op: InputData,
    physical_children: List[PhysicalOperator],
    data_context: DataContext,
) -> PhysicalOperator:
    """Get the corresponding DAG of physical operators for InputData."""
    assert len(physical_children) == 0

    return InputDataBuffer(
        data_context,
        input_data=logical_op.input_data,
    )


def plan_from_op(
    op: AbstractFrom,
    physical_children: List[PhysicalOperator],
    data_context: DataContext,
) -> PhysicalOperator:
    assert len(physical_children) == 0
    return InputDataBuffer(data_context, op.input_data)


def plan_zip_op(_, physical_children, data_context):
    assert len(physical_children) >= 2
    return ZipOperator(data_context, *physical_children)


def plan_mix_op(logical_op, physical_children, data_context):
    assert len(physical_children) >= 1
    return MixOperator(
        data_context,
        *physical_children,
        weights=logical_op.weights,
        stopping_condition=logical_op.stopping_condition,
    )


def plan_union_op(_, physical_children, data_context):
    assert len(physical_children) >= 2
    return UnionOperator(data_context, *physical_children)


def plan_limit_op(logical_op, physical_children, data_context):
    assert len(physical_children) == 1
    return LimitOperator(logical_op.limit, physical_children[0], data_context)


def plan_count_op(logical_op, physical_children, data_context):
    assert len(physical_children) == 1
    return AggregateNumRows(
        [physical_children[0]], data_context, column_name=Count.COLUMN_NAME
    )


# A join reduce task holds both sides' shards, the joined output, and Polars'
# working copies, so it needs more than the 2x default
# (SHUFFLE_PEAK_MEMORY_MULTIPLIER). At SF1000 with full-width rows, reduces
# used up to 1.4x a 2x request and 1.2x a 3x request, and the memory monitor
# killed them. At 3x, in-memory reduces stayed under their request, but their
# shards in the object store still pushed nodes over the kill threshold.
_JOIN_REDUCE_PEAK_MEMORY_MULTIPLIER = 4


def _join_output_partitioning(
    join_type: JoinType,
    left_keys: List[str],
    num_partitions: int,
    has_condition_keys: bool = False,
) -> Optional[HashPartitioning]:
    """A SHUFFLE_V2 join's output partitioning: its left key columns.

    The join keeps one column per key pair, named after the left key
    (``on="id", right_on="rid"`` outputs ``id``). Right outer/semi/anti joins
    keep the right key's name and aren't handled, so they get ``None``.

    Condition keys aren't coalesced: a full outer join's unmatched right rows
    were partitioned on their right values but hold nulls in the left
    condition key columns, so that case gets ``None`` too.
    """
    if join_type in (
        JoinType.RIGHT_OUTER,
        JoinType.RIGHT_SEMI,
        JoinType.RIGHT_ANTI,
    ):
        return None
    if has_condition_keys and join_type is JoinType.FULL_OUTER:
        return None
    return HashPartitioning(columns=tuple(left_keys), num_partitions=num_partitions)


def _plan_join_shuffle_v2(
    logical_op: Join,
    physical_children: List[PhysicalOperator],
    data_context: DataContext,
    left_schema: Optional[_JoinInputSchema],
    right_schema: Optional[_JoinInputSchema],
) -> PhysicalOperator:
    # Hash on the condition keys too; only the reduce tells them apart.
    left_keys = list(
        logical_op.left_key_columns + logical_op.left_condition_key_columns
    )
    right_keys = list(
        logical_op.right_key_columns + logical_op.right_condition_key_columns
    )
    num_partitions = logical_op.num_partitions
    join_type = JoinType(logical_op.join_type)

    map_cls, reduce_cls, prefix = _select_shuffle_v2_op_classes(data_context)

    left_map = map_cls(
        physical_children[0],
        data_context,
        num_partitions=num_partitions,
        partition_fn=_make_hash_partition_fn(left_keys, num_partitions),
        name=(
            f"{prefix}JoinShuffleMapLeft(keys={tuple(left_keys)}, "
            f"parts={num_partitions})"
        ),
    )
    right_map = map_cls(
        physical_children[1],
        data_context,
        num_partitions=num_partitions,
        partition_fn=_make_hash_partition_fn(right_keys, num_partitions),
        name=(
            f"{prefix}JoinShuffleMapRight(keys={tuple(right_keys)}, "
            f"parts={num_partitions})"
        ),
    )

    reduce_fn = _make_join_reduce_fn(
        join_type=join_type,
        left_key_col_names=logical_op.left_key_columns,
        right_key_col_names=logical_op.right_key_columns,
        left_columns_suffix=logical_op.left_columns_suffix,
        right_columns_suffix=logical_op.right_columns_suffix,
        left_condition_key_col_names=logical_op.left_condition_key_columns,
        right_condition_key_col_names=logical_op.right_condition_key_columns,
        left_schema=left_schema,
        right_schema=right_schema,
    )
    return reduce_cls(
        [left_map, right_map],
        data_context,
        num_partitions=num_partitions,
        reduce_fn=reduce_fn,
        disallow_block_splitting=False,
        reduce_ray_remote_args=logical_op.aggregator_ray_remote_args,
        name=f"{prefix}JoinShuffleReduce(num_partitions={num_partitions})",
        output_partitioning=_join_output_partitioning(
            join_type,
            left_keys,
            num_partitions,
            has_condition_keys=bool(logical_op.left_condition_key_columns),
        ),
        peak_memory_multiplier=_JOIN_REDUCE_PEAK_MEMORY_MULTIPLIER,
    )


def _unsupported_join_condition_error(logical_op: Join) -> Exception:
    """``ExtractEquiJoinKeys`` turns the equality conjuncts of a join
    ``condition`` into condition keys; a condition still on the operator at
    planning time is either unresolvable (unknown input schemas) or a residual
    nothing can execute yet."""
    if logical_op.resolve_condition() is None:
        return ValueError(
            "Cannot resolve the columns of the join `condition` "
            f"{logical_op.condition} because the schema of at least one join "
            "input could not be inferred. Pass the equality keys through "
            "`on`/`right_on` instead."
        )
    return NotImplementedError(
        "Only equalities between a column of the left input and a column of "
        "the right input are supported in a join `condition`; the remainder "
        f"{logical_op.condition} is not. Apply it with `filter()` after the "
        "join instead."
    )


def plan_join_op(
    logical_op: Join,
    physical_children: List[PhysicalOperator],
    data_context: DataContext,
) -> PhysicalOperator:
    assert len(physical_children) == 2
    if logical_op.condition is not None:
        raise _unsupported_join_condition_error(logical_op)
    left_schema = _resolve_join_input_schema(
        logical_op.input_dependencies[0].infer_schema(),
        logical_op.left_key_columns + logical_op.left_condition_key_columns,
    )
    right_schema = _resolve_join_input_schema(
        logical_op.input_dependencies[1].infer_schema(),
        logical_op.right_key_columns + logical_op.right_condition_key_columns,
    )
    if data_context.shuffle_strategy in (
        ShuffleStrategy.SHUFFLE_V2,
        ShuffleStrategy.GPU_SHUFFLE,
    ):
        return _plan_join_shuffle_v2(
            logical_op, physical_children, data_context, left_schema, right_schema
        )
    warn_shuffle_v1_deprecated(data_context, LEGACY_HASH_SHUFFLE_PATH)
    return JoinOperator(
        data_context=data_context,
        left_input_op=physical_children[0],
        right_input_op=physical_children[1],
        join_type=logical_op.join_type,
        left_key_columns=logical_op.left_key_columns,
        right_key_columns=logical_op.right_key_columns,
        left_condition_key_columns=logical_op.left_condition_key_columns,
        right_condition_key_columns=logical_op.right_condition_key_columns,
        left_columns_suffix=logical_op.left_columns_suffix,
        right_columns_suffix=logical_op.right_columns_suffix,
        num_partitions=logical_op.num_outputs,
        partition_size_hint=logical_op.partition_size_hint,
        aggregator_ray_remote_args_override=logical_op.aggregator_ray_remote_args,
        left_schema=left_schema,
        right_schema=right_schema,
    )


def plan_streaming_split_op(
    logical_op: StreamingSplit,
    physical_children: List[PhysicalOperator],
    data_context: DataContext,
):
    assert len(physical_children) == 1
    return OutputSplitter(
        physical_children[0],
        n=logical_op.num_splits,
        equal=logical_op.equal,
        data_context=data_context,
        locality_hints=logical_op.locality_hints,
    )


class Planner:
    """The planner to convert optimized logical to physical operators.

    Note that planner is only doing operators conversion. Physical optimization work is
    done by physical optimizer.
    """

    _DEFAULT_PLAN_FNS = {
        Read: plan_read_op,
        ReadFiles: plan_read_files_op,
        ListFiles: plan_list_files_op,
        InputData: plan_input_data_op,
        Write: plan_write_op,
        AbstractFrom: plan_from_op,
        Filter: plan_filter_op,
        AbstractUDFMap: plan_udf_map_op,
        AbstractAllToAll: plan_all_to_all_op,
        Mix: plan_mix_op,
        Union: plan_union_op,
        Zip: plan_zip_op,
        Limit: plan_limit_op,
        Count: plan_count_op,
        Project: plan_project_op,
        StreamingRepartition: plan_streaming_repartition_op,
        ShuffleBatches: plan_shuffle_batches_op,
        Join: plan_join_op,
        StreamingSplit: plan_streaming_split_op,
        Download: plan_download_op,
    }
    # Operators that support checkpoint filtering. Subclasses can override.
    _CHECKPOINT_FILTER_OPS = (Read, ReadFiles)

    def __init__(self):
        self._supports_checkpointing = False
        self._plan_fns_for_checkpointing = {}
        # The ops that get a checkpoint filter, by ``id``: on each path from
        # the sink, the first read or the rebundle of its input
        # (``_find_checkpoint_filter_sites``). A read further up, such as one
        # that lists the inputs of another read, has rows without the id column.
        self._checkpoint_filter_sites: Set[int] = set()

    def plan(
        self, logical_plan: LogicalPlan
    ) -> Tuple[PhysicalPlan, List["ExecutionCallback"]]:
        """Convert logical to physical operators recursively in post-order."""
        checkpoint_config = logical_plan.context.checkpoint_config

        callbacks = [cls() for cls in logical_plan.context.execution_callback_classes]
        callbacks.append(create_usage_callback(logical_plan))

        if checkpoint_config is not None and self._check_supports_checkpointing(
            logical_plan
        ):
            if checkpoint_config.has_generated_id_column:
                self._validate_generated_id_plan(
                    logical_plan, checkpoint_config.generated_id_column
                )
            self._supports_checkpointing = True
            self._checkpoint_filter_sites = self._find_checkpoint_filter_sites(
                logical_plan.dag
            )
            data_file_dir, data_file_fs = self._get_data_file_info(logical_plan)

            checkpoint_callback = self._create_checkpoint_callback(
                checkpoint_config,
            )

            callbacks.append(checkpoint_callback)

            if not checkpoint_config._should_restore:
                # Skip loading checkpoint data and filtering rows,
                # but still enable the checkpoint writer.
                self._plan_fns_for_checkpointing = {
                    Write: plan_write_op_with_checkpoint_writer,
                }
            elif checkpoint_config.has_generated_id_column:
                # Clean up a crashed run's pending checkpoints before the
                # checkpoint is loaded at execution start. The ``id_column``
                # path does this while loading its checkpoint during planning.
                if data_file_dir is not None:
                    self._clean_pending_checkpoints(
                        checkpoint_config,
                        logical_plan.context,
                        data_file_dir,
                        data_file_fs,
                    )
                self._plan_fns_for_checkpointing = self._get_plan_fns_for_generated_id(
                    checkpoint_callback.load_checkpoint
                )
            else:
                # Dynamically set the plan functions for checkpointing because they
                # need to a reference to the checkpoint ref.
                self._plan_fns_for_checkpointing = self._get_plan_fns_for_checkpointing(
                    data_file_dir, data_file_fs
                )

        elif checkpoint_config is not None:
            assert not self._check_supports_checkpointing(logical_plan)
            warnings.warn(
                "You've enabled checkpointing, but the logical plan doesn't support "
                "checkpointing. Checkpointing will be disabled."
            )
        physical_dag, op_map = self._plan_recursively(
            logical_plan.dag, logical_plan.context
        )
        physical_plan = PhysicalPlan(physical_dag, op_map, logical_plan.context)
        return physical_plan, callbacks

    def get_plan_fn(self, logical_op: LogicalOperator) -> PlanLogicalOpFn:
        if self._supports_checkpointing and self._gets_checkpoint_plan(logical_op):
            assert self._plan_fns_for_checkpointing
            plan_fn = find_plan_fn(logical_op, self._plan_fns_for_checkpointing)
            if plan_fn is not None:
                return plan_fn

        plan_fn = find_plan_fn(logical_op, self._DEFAULT_PLAN_FNS)
        if plan_fn is not None:
            return plan_fn

        raise ValueError(
            f"Found unknown logical operator during planning: {logical_op}"
        )

    def _plan_recursively(
        self, logical_op: LogicalOperator, data_context: DataContext
    ) -> Tuple[PhysicalOperator, Dict[PhysicalOperator, LogicalOperator]]:
        """Plan a logical operator and its input dependencies recursively.

        Args:
            logical_op: The logical operator to plan.
            data_context: The data context.

        Returns:
            A tuple of the physical operator corresponding to the logical operator, and
            a mapping from physical operators to logical operators.
        """
        op_map: Dict[PhysicalOperator, LogicalOperator] = {}

        # Plan the input dependencies first.
        physical_children = []
        for child in logical_op.input_dependencies:
            physical_child, child_op_map = self._plan_recursively(child, data_context)
            physical_children.append(physical_child)
            op_map.update(child_op_map)

        plan_fn = self.get_plan_fn(logical_op)
        # We will call `set_logical_operators()` in the following for-loop,
        # no need to do it here.
        physical_op = plan_fn(logical_op, physical_children, data_context)

        # Traverse up the DAG, and set the mapping from physical to logical operators.
        # At this point, all physical operators without logical operators set
        # must have been created by the current logical operator.
        queue = [physical_op]
        while queue:
            curr_physical_op = queue.pop()
            if curr_physical_op in op_map:
                continue

            # A plan fn may tag an op it created with its own logical op (e.g. the
            # disk-shuffle writer); we should keep their tag.
            if not curr_physical_op._logical_operators:
                curr_physical_op.set_logical_operators(logical_op)
            # Add this operator to the op_map so optimizer can find it
            op_map[curr_physical_op] = curr_physical_op._logical_operators[0]
            queue.extend(curr_physical_op.input_dependencies)

        # Also add the final operator (in case the loop didn't catch it)
        op_map[physical_op] = logical_op
        return physical_op, op_map

    def _create_checkpoint_callback(
        self,
        checkpoint_config,
    ) -> LoadCheckpointCallback:
        """Factory method to create the LoadCheckpointCallback.

        Subclasses can override this to use a different callback implementation.
        """
        return LoadCheckpointCallback(
            checkpoint_config,
        )

    @staticmethod
    def _get_data_file_info(logical_plan: LogicalPlan):
        """Extract the data file directory and filesystem from the Write op's datasink.

        Returns (path, filesystem) for file-based datasinks, or (None, None)
        for non-file datasinks.
        """
        last_op = logical_plan.dag
        if isinstance(last_op, Write):
            datasink = last_op.datasink_or_legacy_datasource
            if isinstance(datasink, _FileDatasink):
                return datasink.unresolved_path, datasink.filesystem
        return None, None

    @staticmethod
    def _clean_pending_checkpoints(
        checkpoint_config: "CheckpointConfig",
        data_context: DataContext,
        data_file_dir: str,
        data_file_filesystem: Optional["pyarrow.fs.FileSystem"],
    ) -> None:
        """Delete pending checkpoints and their partially written data files."""
        # Lazy import: ``checkpoint_filter`` imports ``ray.data.context``.
        from ray.data.checkpoint.checkpoint_filter import IdColumnCheckpointManager

        manager = IdColumnCheckpointManager(checkpoint_config, data_context)
        manager._clean_pending_checkpoints(data_file_dir, data_file_filesystem)

    def _get_plan_fns_for_generated_id(
        self,
        load_checkpoint: Callable[[], "GeneratedIdCheckpoint"],
    ) -> Dict[Type[LogicalOperator], PlanLogicalOpFn]:
        """Plan functions for resuming a ``generated_id_column`` job.

        Committed work is skipped without the actor-pool ``CheckpointFilter``:
        ``ListFiles`` leaves out done files and row groups, and a step fused
        into the ``ReadFiles`` task drops the done rows of partly done row
        groups by their generated IDs. The checkpoint write is shared with
        the ``id_column`` path, which keys off ``CheckpointConfig.id_column``.
        """
        return {
            ListFiles: partial(
                plan_list_files_op_with_done_read_units,
                load_checkpoint=load_checkpoint,
            ),
            ReadFiles: partial(
                plan_read_files_op_with_done_rows,
                load_checkpoint=load_checkpoint,
            ),
            Write: plan_write_op_with_checkpoint_writer,
        }

    @staticmethod
    def _validate_generated_id_plan(
        logical_plan: LogicalPlan, generated_id_column: str
    ) -> None:
        """Require every source of a generated-ID plan to be a V2 Parquet read
        that produces the generated ID column.

        Generated row IDs come from Parquet row groups, so only ``ReadFiles``
        over a ``ParquetScanner`` can produce them. ``BindGeneratedIdColumn``
        adds the column to those reads while the plan is optimized. Only
        plans that already support checkpointing (ending in a write or a
        streaming split) get here, so ``schema()`` or ``count()`` on such a
        dataset never trips this.
        """
        from ray.data._internal.datasource_v2.formats.parquet.parquet_scanner import (
            ParquetScanner,
        )
        from ray.data.checkpoint.generated_id import GeneratedIdColumn
        from ray.data.checkpoint.interfaces import InvalidCheckpointingConfig

        def _validate(op: LogicalOperator) -> None:
            if isinstance(op, ReadFiles):
                if not isinstance(op.scanner, ParquetScanner):
                    raise InvalidCheckpointingConfig(
                        "`generated_id_column` supports only Parquet inputs, but "
                        f"this dataset reads {op.datasource_name!r} data. Use "
                        "`id_column` with a unique ID column instead."
                    )
                if (
                    GeneratedIdColumn(generated_id_column)
                    not in op.scanner.synthesized_columns
                    or generated_id_column not in op.scanner.read_schema().names
                ):
                    raise InvalidCheckpointingConfig(
                        "This dataset's Parquet read doesn't produce the generated "
                        f"ID column {generated_id_column!r}. Ray Data adds it "
                        "while optimizing the plan, unless the read keeps no "
                        "columns."
                    )
                return
            if isinstance(op, Read):
                raise InvalidCheckpointingConfig(
                    "`generated_id_column` supports only Parquet reads on the "
                    "V2 datasource path (`ray.data.read_parquet` or "
                    "`ray.data.read_delta` with `DataContext.use_datasource_v2` "
                    "enabled), but this dataset "
                    f"reads from {op.datasource.get_name()!r}. Use `id_column` "
                    "with a unique ID column instead."
                )
            if not op.input_dependencies:
                # Any other source, e.g. in-memory data from ``from_items``,
                # has no Parquet row groups to build IDs from.
                raise InvalidCheckpointingConfig(
                    "`generated_id_column` supports only Parquet inputs, but "
                    f"this dataset reads from {op.name!r}. Use `id_column` with a "
                    "unique ID column instead."
                )
            for input_dependency in op.input_dependencies:
                _validate(input_dependency)

        _validate(logical_plan.dag)

    def _get_plan_fns_for_checkpointing(
        self,
        data_file_dir: Optional[str] = None,
        data_file_filesystem: Optional["pyarrow.fs.FileSystem"] = None,
    ) -> Dict[Type[LogicalOperator], PlanLogicalOpFn]:
        plan_fns = {
            Read: partial(
                plan_read_op_with_checkpoint_filter, data_file_dir, data_file_filesystem
            ),
            ReadFiles: partial(
                plan_read_files_op_with_checkpoint_filter,
                data_file_dir,
                data_file_filesystem,
            ),
            StreamingRepartition: partial(
                plan_with_checkpoint_filter_on_input,
                plan_streaming_repartition_op,
                data_file_dir,
                data_file_filesystem,
            ),
            Write: plan_write_op_with_checkpoint_writer,
        }
        return plan_fns

    def _gets_checkpoint_plan(self, logical_op: LogicalOperator) -> bool:
        """Whether ``logical_op`` is planned with its checkpointing plan function.

        A read or a ``StreamingRepartition`` is, but only where the checkpoint
        filter goes (``_find_checkpoint_filter_sites``).
        """
        if isinstance(logical_op, (*self._CHECKPOINT_FILTER_OPS, StreamingRepartition)):
            return id(logical_op) in self._checkpoint_filter_sites
        return True

    def _find_checkpoint_filter_sites(self, root: LogicalOperator) -> Set[int]:
        """The ``id`` of each op that gets the checkpoint filter.

        On each path from ``root`` it is the first read. A read that filters its
        input (``ReadFiles.checkpoint_on_input``) hands the filter down past the
        ``StreamingRepartition`` ops that cut that input into read tasks, so they
        cut only unfinished rows.
        """
        found: Set[int] = set()
        pending = [root]
        while pending:
            op = pending.pop()
            if not isinstance(op, self._CHECKPOINT_FILTER_OPS):
                pending.extend(op.input_dependencies)
                continue
            site = op
            while (
                isinstance(op, ReadFiles)
                and op.checkpoint_on_input
                and len(site.input_dependencies) == 1
                and isinstance(site.input_dependencies[0], StreamingRepartition)
            ):
                site = site.input_dependencies[0]
            found.add(id(site))
        return found

    def _check_supports_checkpointing(self, logical_plan: LogicalPlan) -> bool:
        """Check if the logical plan supports checkpointing.

        Subclasses can override _CHECKPOINT_FILTER_OPS to support more operators.
        """
        if not isinstance(logical_plan.dag, (Write, StreamingSplit)):
            return False

        def _all_paths_contain_checkpoint_filter(op: LogicalOperator) -> bool:
            if isinstance(op, self._CHECKPOINT_FILTER_OPS):
                return True
            return all(
                _all_paths_contain_checkpoint_filter(input_dep)
                for input_dep in op.input_dependencies
            )

        return _all_paths_contain_checkpoint_filter(logical_plan.dag)


def find_plan_fn(
    logical_op: LogicalOperator, plan_fns: Dict[Type[LogicalOperator], PlanLogicalOpFn]
) -> Optional[PlanLogicalOpFn]:
    """Find the plan function for a logical operator.

    This function goes through the plan functions in order and returns the first one
    that is an instance of the logical operator type.

    Args:
        logical_op: The logical operator to find the plan function for.
        plan_fns: The dictionary of plan functions.

    Returns:
        The plan function for the logical operator, or None if no plan function is
        found.
    """
    # TODO: This implementation doesn't account for type hierarchies conflicts or
    # multiple inheritance.
    for op_type, plan_fn in plan_fns.items():
        if isinstance(logical_op, op_type):
            return plan_fn
    return None
