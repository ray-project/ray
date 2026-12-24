import functools
import math
from dataclasses import dataclass, field, replace
from typing import TYPE_CHECKING, Any, Callable, Dict, List, Optional, Set, Union

from ray.data._internal.compute import ComputeStrategy
from ray.data._internal.datasource_v2.common.pushdown_utils import (
    _split_predicate_by_columns,
    combine_predicates,
    derive_implied_predicate,
)
from ray.data._internal.datasource_v2.interfaces.pushdown import (
    SupportsFilterPushdown,
    SupportsPartitionPruning,
)
from ray.data._internal.logical.determinism import (
    is_deterministic_expr,
    is_known_filesystem,
    is_plain_arrow_schema,
)
from ray.data._internal.logical.interfaces import (
    LogicalOperator,
    LogicalOperatorSupportsPredicatePushdown,
    LogicalOperatorSupportsProjectionPushdown,
    SourceOperator,
)
from ray.data._internal.logical.operators.map_operator import AbstractMap, Filter
from ray.data._internal.planner.plan_expression.expression_visitors import (
    get_column_references,
)
from ray.data._internal.utils.transform_pyarrow import _create_empty_table
from ray.data.block import (
    Block,
    BlockMetadata,
    BlockMetadataWithSchema,
)
from ray.data.context import DataContext
from ray.data.datasource.datasource import Datasource, Reader
from ray.data.expressions import Expr

if TYPE_CHECKING:
    import pyarrow as pa
    from pyarrow.fs import FileSystem

    from ray.data._internal.datasource_v2.interfaces.file_indexer import FileIndexer
    from ray.data._internal.datasource_v2.interfaces.file_partitioner import (
        FilePartitioner,
    )
    from ray.data._internal.datasource_v2.interfaces.file_pruner import FilePruner
    from ray.data._internal.datasource_v2.interfaces.scanner import Scanner
    from ray.data.datasource.file_based_datasource import FileShuffleConfig
    from ray.data.datasource.partitioning import PathPartitionFilter

__all__ = [
    "ListFiles",
    "Read",
    "ReadFiles",
]


@dataclass(frozen=True, repr=False, eq=False)
class Read(
    AbstractMap,
    SourceOperator,
    LogicalOperatorSupportsProjectionPushdown,
    LogicalOperatorSupportsPredicatePushdown,
):
    """Logical operator for read."""

    datasource: Datasource
    datasource_or_legacy_reader: Union[Datasource, Reader]
    parallelism: int
    num_outputs: Optional[int] = None
    ray_remote_args: Dict[str, Any] = field(default_factory=dict)
    compute: Optional[ComputeStrategy] = None
    detected_parallelism: Optional[int] = None
    can_modify_num_rows: bool = field(init=False, default=True)
    min_rows_per_bundled_input: Optional[int] = field(init=False, default=None)
    ray_remote_args_fn: None = field(init=False, default=None)
    per_block_limit: Optional[int] = None
    _input_dependencies: list = field(init=False, repr=False, default_factory=list)

    def __post_init__(self):
        if self.compute is None:
            from ray.data._internal.compute import TaskPoolStrategy

            object.__setattr__(self, "compute", TaskPoolStrategy())
        if self.ray_remote_args is None:
            object.__setattr__(self, "ray_remote_args", {})
        object.__setattr__(self, "_name", f"Read{self.datasource.get_name()}")
        object.__setattr__(self, "_input_dependencies", [])

    def output_data(self):
        return None

    def set_detected_parallelism(self, parallelism: int) -> "Read":
        """Set the true parallelism that should be used during execution. This
        should be specified by the user or detected by the optimizer.
        """
        object.__setattr__(self, "detected_parallelism", parallelism)
        return self

    def get_detected_parallelism(self) -> int:
        """Get the true parallelism that should be used during execution."""
        return self.detected_parallelism

    def estimated_num_outputs(self) -> Optional[int]:
        return self.num_outputs or self._estimate_num_outputs()

    def infer_metadata(self) -> BlockMetadata:
        """A ``BlockMetadata`` that represents the aggregate metadata of the outputs.

        This method gets metadata from the read tasks. It doesn't trigger any actual
        execution.
        """
        return self._cached_output_metadata.metadata

    def infer_schema(self):
        return self._cached_output_metadata.schema

    def _estimate_num_outputs(self) -> Optional[int]:
        metadata = self._cached_output_metadata.metadata

        # Handle edge-case of empty dataset
        if metadata.size_bytes == 0:
            return 0

        target_max_block_size = DataContext.get_current().target_max_block_size

        # In either case of
        #   - Total byte-size estimate not available
        #   - Target max-block-size not being configured
        #
        # We fallback to estimating number of outputs to be equivalent to the
        # number of input files being read (if any)
        if metadata.size_bytes is None or target_max_block_size is None:
            # NOTE: If there's no input files specified, return the count (could be 0)
            return (
                len(metadata.input_files) if metadata.input_files is not None else None
            )

        # Otherwise, estimate total number of blocks from estimated total
        # byte size
        return math.ceil(metadata.size_bytes / target_max_block_size)

    @functools.cached_property
    def _cached_output_metadata(self) -> "BlockMetadataWithSchema":
        # Legacy datasources might not implement `get_read_tasks`.
        if self.datasource.should_create_reader:
            empty_meta = BlockMetadata(None, None, None, None)
            return BlockMetadataWithSchema.from_metadata(empty_meta, schema=None)

        # HACK: Try to get a single read task to get the metadata.
        read_tasks = self.datasource.guarded_get_read_tasks(1)
        if len(read_tasks) == 0:
            # If there are no read tasks, the dataset is probably empty.
            empty_meta = BlockMetadata(
                num_rows=0,
                size_bytes=0,
                input_files=None,
                exec_stats=None,
            )
            return BlockMetadataWithSchema.from_metadata(empty_meta, schema=None)

        # `get_read_tasks` isn't guaranteed to return exactly one read task.
        metadata = [read_task.metadata for read_task in read_tasks]

        if all(meta.num_rows is not None for meta in metadata):
            num_rows = sum(meta.num_rows for meta in metadata)
            original_num_rows = num_rows
            # Apply per-block limit if set
            if self.per_block_limit is not None:
                num_rows = min(num_rows, self.per_block_limit)
        else:
            num_rows = None
            original_num_rows = None

        if all(meta.size_bytes is not None for meta in metadata):
            size_bytes = sum(meta.size_bytes for meta in metadata)
            # Pro-rate the byte size if we applied a row limit
            if (
                self.per_block_limit is not None
                and original_num_rows is not None
                and original_num_rows > 0
            ):
                size_bytes = int(size_bytes * (num_rows / original_num_rows))
        else:
            size_bytes = None

        input_files = []
        for meta in metadata:
            if meta.input_files is not None:
                input_files.extend(meta.input_files)

        meta = BlockMetadata(
            num_rows=num_rows,
            size_bytes=size_bytes,
            input_files=input_files,
            exec_stats=None,
        )
        schemas = [
            read_task.schema for read_task in read_tasks if read_task.schema is not None
        ]
        from ray.data._internal.util import unify_schemas_with_validation

        schema = None
        if schemas:
            schema = unify_schemas_with_validation(schemas)
        return BlockMetadataWithSchema.from_metadata(meta, schema=schema)

    def supports_projection_pushdown(self) -> bool:
        return self.datasource.supports_projection_pushdown()

    def get_projection_map(self) -> Optional[Dict[str, str]]:
        return self.datasource.get_projection_map()

    def apply_projection(
        self,
        projection_map: Optional[Dict[str, str]],
    ) -> "Read":
        projected_datasource = self.datasource.apply_projection(projection_map)
        return replace(
            self,
            datasource=projected_datasource,
            datasource_or_legacy_reader=projected_datasource,
            num_outputs=self.num_outputs,
        )

    def supports_predicate_pushdown(self) -> bool:
        return self.datasource.supports_predicate_pushdown()

    def get_current_predicate(self) -> Optional[Expr]:
        return self.datasource.get_current_predicate()

    def apply_predicate(self, predicate_expr: Expr) -> "Read":
        predicated_datasource = self.datasource.apply_predicate(predicate_expr)

        # A datasource returns its own instance to signal "no pushdown applied"
        # (e.g. ``ParquetDatasource`` does this when a mixed-column conjunct
        # leaves a residual). Preserve identity here so ``PredicatePushdown``'s
        # ``result_op is input_op`` no-op check keeps the ``Filter`` above.
        if self.datasource is predicated_datasource:
            return self

        return replace(
            self,
            datasource=predicated_datasource,
            datasource_or_legacy_reader=predicated_datasource,
            num_outputs=self.num_outputs,
        )


@dataclass(frozen=True, repr=False, eq=False)
class ReadFiles(
    AbstractMap,
    LogicalOperatorSupportsProjectionPushdown,
    LogicalOperatorSupportsPredicatePushdown,
):
    """Logical operator for DataSourceV2 reads.

    Consumes ``FileManifest`` blocks produced by a :class:`ListFiles`
    source operator upstream. Owns the :class:`Scanner` (with any pushed
    column/predicate/limit state) and the post-pushdown schema. Listing,
    shuffling, and size-balanced bucketing happen in the upstream op;
    this op's physical planner just reads each manifest bucket via
    ``scanner.create_reader().read(manifest)``.

    V2 reads never rename columns at the read stage — column renaming
    is always handled by a ``Project`` operator above ``ReadFiles``.
    This simplifies projection and predicate pushdown by eliminating
    the "predicate above uses new names, predicate below uses old
    names" rebinding dance.
    """

    datasource_name: str
    scanner: "Scanner"
    schema: "pa.Schema"
    parallelism: int
    # Complete input count from schema planning, or None when unavailable.
    planned_num_rows: Optional[int] = field(default=None, kw_only=True)
    ray_remote_args: Dict[str, Any] = field(default_factory=dict)
    compute: Optional[ComputeStrategy] = None
    # Optional post-read block transform. Used by ``read_parquet``'s
    # ``_block_udf`` and ``tensor_column_schema`` (the latter is folded
    # into a ``_block_udf`` by ``_resolve_parquet_args`` before it gets
    # here). Applied in ``plan_read_files_op.do_read`` after each
    # table is read.
    block_udf: Optional[Callable[[Block], Block]] = None
    # Columns that a known post-read transform may modify. ``None`` means
    # that the transform's effects are unknown, so predicate pushdown must
    # stay disabled. Currently populated only for tensor-column decoding.
    block_udf_modified_columns: Optional[Set[str]] = field(default=None, kw_only=True)
    input_dependencies: List[LogicalOperator] = field(repr=False, kw_only=True)
    can_modify_num_rows: bool = field(init=False, default=True)
    min_rows_per_bundled_input: Optional[int] = field(init=False, default=None)
    ray_remote_args_fn: None = field(init=False, default=None)
    # Declared so the inherited ``AbstractMap._get_args`` can resolve it; V2
    # limit pushdown is applied via ``scanner.push_limit`` (see
    # ``LimitPushdownRule._apply_per_block_limit_if_supported``), not this field.
    per_block_limit: Optional[int] = field(init=False, default=None)
    num_outputs: Optional[int] = None
    _name: str = field(init=False, repr=False)

    def __post_init__(self):
        assert len(self.input_dependencies) == 1, len(self.input_dependencies)
        assert isinstance(
            self.input_dependencies[0], LogicalOperator
        ), self.input_dependencies[0]
        if self.compute is None:
            from ray.data._internal.compute import TaskPoolStrategy

            object.__setattr__(self, "compute", TaskPoolStrategy())
        if self.ray_remote_args is None:
            object.__setattr__(self, "ray_remote_args", {})
        object.__setattr__(self, "_name", f"ReadFiles{self.datasource_name}")

    def infer_schema(self) -> Optional["pa.Schema"]:
        # Scanner schema reflects any applied projection pushdown
        # (``scanner.prune_columns`` / empty projection from
        # ``select_columns([])``); the stored ``self.schema`` is the
        # unprojected one and only used for construction.
        schema = self.scanner.read_schema()
        # When a ``block_udf`` is attached (e.g. ``read_parquet`` was
        # called with ``tensor_column_schema`` or ``_block_udf``), probe
        # its effect on the schema so downstream consumers see the
        # post-transform column types. Mirrors V1 ``ParquetDatasource``'s
        # dummy-table trick. Falls back to the scanner schema if the
        # probe fails — the UDF may require a non-empty input.
        if self.block_udf is not None and schema is not None:
            try:
                transformed = self.block_udf(_create_empty_table(schema)).schema
                schema = transformed.with_metadata(schema.metadata)
            except Exception:
                pass
        return schema

    def infer_metadata(self) -> BlockMetadata:
        """Return the row count if the scanner knows it; nothing else.

        Prior ``ReadFiles`` versions reached into a driver-side file cache to
        compute size hints. With listing owned by an upstream
        ``ListFiles`` op, metadata-for-sizing is computed from the
        materialized manifest at execution time — the logical op doesn't
        try to pre-estimate. The row count comes from
        ``Scanner.exact_row_count``; a ``block_udf`` could change it, so it is
        dropped then.
        """
        num_rows = None if self.block_udf else self.scanner.exact_row_count()
        return BlockMetadata(
            num_rows=num_rows, size_bytes=None, input_files=None, exec_stats=None
        )

    def supports_projection_pushdown(self) -> bool:
        from ray.data._internal.datasource_v2.interfaces.pushdown import (
            SupportsColumnPruning,
        )

        return isinstance(self.scanner, SupportsColumnPruning)

    def get_projection_map(self) -> Optional[Dict[str, str]]:
        if not self.supports_projection_pushdown():
            return None
        columns = self.scanner.pruned_column_names()
        if columns is None:
            return None
        # The read stage never renames at the read layer; the projection
        # map is always an identity (original name -> original name).
        # Renaming is always carried by an ``AliasExpr`` in a ``Project``
        # operator above the read.
        return {name: name for name in columns}

    def apply_projection(
        self,
        projection_map: Optional[Dict[str, str]],
    ) -> "ReadFiles":
        if projection_map is None:
            return self
        from ray.data._internal.datasource_v2.interfaces.pushdown import (
            SupportsColumnPruning,
        )

        assert isinstance(self.scanner, SupportsColumnPruning)

        # V2 reads only prune columns at the read stage. Any rename info
        # in ``projection_map`` is dropped here; the optimizer rule keeps
        # a ``Project`` op on top of ``ReadFiles`` to carry rename
        # ``AliasExpr`` instances. Only the keys (column names to keep)
        # are used.
        new_scanner = self.scanner.prune_columns(list(projection_map.keys()))
        return replace(self, scanner=new_scanner)

    def supports_predicate_pushdown(self) -> bool:
        if self.block_udf is not None and self.block_udf_modified_columns is None:
            # An arbitrary post-read transform can change any field's values.
            return False

        # Either mixin is enough: a scanner that only prunes partitions still
        # takes the partition-column conjuncts, and ``apply_predicate`` keeps
        # the rest in a ``Filter``.
        return isinstance(
            self.scanner, (SupportsFilterPushdown, SupportsPartitionPruning)
        )

    def is_deterministic(self, context: DataContext) -> bool:
        from ray.data._internal.datasource_v2.formats.parquet.parquet_scanner import (
            ParquetScanner,
        )
        from ray.data.datasource.partitioning import Partitioning

        scanner = self.scanner
        if (
            # Files can change between runs, unless the user says they don't.
            not context._plan_dag_cse_assume_immutable_inputs
            or type(scanner) is not ParquetScanner
            or self.block_udf is not None
            or scanner.synthesized_columns
            or not is_known_filesystem(scanner.filesystem)
            or not is_plain_arrow_schema(scanner.schema)
        ):
            return False
        partitioning = scanner.partitioning
        if partitioning is not None and (
            type(partitioning) is not Partitioning
            or any(
                field_type not in (int, float, str, bool)
                for field_type in (partitioning.field_types or {}).values()
            )
        ):
            return False
        return all(
            predicate is None or is_deterministic_expr(predicate)
            for predicate in (scanner.predicate, scanner.partition_predicate)
        )

    def supports_arithmetic_pushdown(self) -> bool:
        # Readers type it with the read schema; partition pruning uses Ray's evaluator.
        return True

    def get_current_predicate(self) -> Optional[Expr]:
        # Scanner predicate plus partition pruning: all this read enforces.
        predicate = (
            self.scanner.pushed_predicate()
            if isinstance(self.scanner, SupportsFilterPushdown)
            else None
        )
        partition_predicate = (
            self.scanner.pushed_partition_predicate()
            if isinstance(self.scanner, SupportsPartitionPruning)
            else None
        )
        return combine_predicates(predicate, partition_predicate)

    def apply_predicate(self, predicate_expr: Expr) -> LogicalOperator:
        if self.block_udf is not None:
            if self.block_udf_modified_columns is None:
                # The transform's effects are unknown; keep every predicate
                # above it, including callers that skip the capability check.
                return self

            if (
                set(get_column_references(predicate_expr))
                & self.block_udf_modified_columns
            ):
                # Predicates on transformed fields must observe post-UDF values.
                # Keep mixed predicates intact too; splitting them could change
                # the result when the expression contains OR or other nesting.
                return self

        pushes_filters = isinstance(self.scanner, SupportsFilterPushdown)
        partition_cols: Set[str] = (
            self.scanner.partition_columns
            if isinstance(self.scanner, SupportsPartitionPruning)
            else set()
        )

        if not partition_cols:
            if not pushes_filters:
                # Prunes partitions but has no partition columns to prune on
                # (no ``Partitioning`` spec): nothing to push. Returning
                # ``self`` keeps the ``Filter`` above us.
                return self
            new_scanner, residual_unpushed = self.scanner.push_filters(predicate_expr)
            new_op = replace(self, scanner=new_scanner)
            if residual_unpushed is None:
                return new_op
            # Our caller replaces the whole ``Filter`` -> ``ReadFiles`` subtree
            # with what we return, so the leftover needs a ``Filter`` of its own
            # or it never runs.
            return Filter(predicate_expr=residual_unpushed, input_dependencies=[new_op])

        # Cuts the top-level ``AND`` chain into three buckets by referenced
        # columns: partition-only, data-only, and mixed. Only an ``AND`` chain
        # is splittable: each conjunct must hold on its own, so where each one
        # is applied doesn't change the result.
        split = _split_predicate_by_columns(predicate_expr, partition_cols)

        def on_partition_columns(conjunct: Expr) -> bool:
            columns = set(get_column_references(conjunct))
            return bool(columns) and columns <= partition_cols

        # A mixed ``OR`` whose every branch names a partition column also prunes
        # partitions: ``((p == "a") & (x > 1)) | (p == "b")`` keeps ``p=a``
        # and ``p=b`` only.
        implied = (
            None
            if split.residual_predicate is None
            else derive_implied_predicate(
                split.residual_predicate, on_partition_columns
            )
        )
        partition_predicate = combine_predicates(split.partition_predicate, implied)

        new_scanner = self.scanner
        residual_unpushed = None
        if partition_predicate is not None:
            new_scanner = new_scanner.prune_partitions(partition_predicate)
        # Mixed conjuncts (e.g. an ``OR`` over partition and data columns) are
        # pushed only to a scanner whose reader adds partition values first.
        filter_predicate = split.data_predicate
        if pushes_filters and self.scanner.reader_filters_partition_columns:
            filter_predicate = combine_predicates(
                filter_predicate, split.residual_predicate
            )
        else:
            residual_unpushed = split.residual_predicate
        if filter_predicate is not None:
            if pushes_filters:
                # ``push_filters`` may decline part of what it was offered; that
                # leftover is another conjunct of the same chain, so it goes back
                # into the residual.
                new_scanner, declined = new_scanner.push_filters(filter_predicate)
            else:
                # No filter pushdown: these conjuncts stay in a ``Filter`` above
                # the read, and only the partition ones move.
                declined = filter_predicate
            residual_unpushed = combine_predicates(residual_unpushed, declined)

        if new_scanner is self.scanner:
            # Nothing was pushed (e.g. a data-only predicate on a scanner that
            # only prunes partitions); keep the original ``Filter``.
            return self

        new_op = replace(self, scanner=new_scanner)

        if residual_unpushed is None:
            return new_op

        # Conjuncts the scanner declined still have to run, so re-emit them
        # as a ``Filter`` above the new ``ReadFiles``. Without this, we'd keep
        # the splittable parts and silently drop the residual — letting
        # rows through that the original predicate would have rejected.
        return Filter(predicate_expr=residual_unpushed, input_dependencies=[new_op])


def _no_file_shuffle():
    return None


@dataclass(frozen=True, repr=False, eq=False)
class ListFiles(LogicalOperator, SourceOperator):
    """Logical source op that lists files and yields ``FileManifest`` blocks.

    Extracted from the prior monolithic ``ReadFiles`` so listing, file shuffle
    (applied by the ``FileIndexer`` after path discovery and before metadata
    fetch), and size-balanced bucketing live in one place (see
    :func:`ray.data._internal.planner.plan_list_files_op.plan_list_files_op`).
    Downstream, ``ReadFiles`` consumes the manifest blocks produced here.
    """

    paths: List[str]
    file_indexer: "FileIndexer"
    filesystem: Optional["FileSystem"]
    # Original user-supplied paths. Lineage-tracking pins this to the
    # caller's intent rather than the resolved absolute paths.
    source_paths: List[str]
    # Path and size blocks discovered during full schema inference. When set,
    # execution processes this candidate set instead of walking ``paths`` again.
    prelisted_file_infos: Optional[List["pa.Table"]] = None
    file_partitioner: Optional["FilePartitioner"] = None
    file_extensions: Optional[List[str]] = None
    partition_filter: Optional["PathPartitionFilter"] = None
    # A factory (not a stored config) so the shuffle seed is re-sampled
    # per execution when the config asks for it.
    shuffle_config_factory: Callable[[], Optional["FileShuffleConfig"]] = field(
        default=_no_file_shuffle
    )
    # None means that the listing's shuffle behavior is unknown.
    has_file_shuffle: Optional[bool] = None
    # Pushed-down read constraints, populated by the optimizer rules
    # (``predicate_pushdown`` / ``projection_pushdown`` / ``limit_pushdown``).
    # A metadata-aware indexer (the Parquet ``FooterFileIndexer``) uses them to
    # prune row groups, size only projected columns, and stop listing early;
    # the per-file listing path ignores them. Whether footer reads happen is
    # decided by the indexer type, not a flag here -- this op stays
    # format-agnostic.
    predicate: Optional[Expr] = None
    projected_columns: Optional[List[str]] = None
    limit: Optional[int] = None
    # Drops whole files by path. Unlike ``predicate`` above (row-group stats,
    # blind to partition columns), this is what makes ``limit`` safe here.
    partition_pruner: Optional["FilePruner"] = None
    # Set by a rule that has already fixed the constraints above and knows its
    # consumer applies them, even though that consumer is not a ``ReadFiles``.
    # ``DeriveListFilesPushdown`` then leaves this node alone instead of
    # clearing it. Only ``PushdownCountFiles`` sets it today.
    pushdown_is_final: bool = False
    _name: str = field(init=False, repr=False)
    _input_dependencies: List[LogicalOperator] = field(
        init=False, repr=False, default_factory=list
    )

    def __post_init__(self):
        object.__setattr__(self, "_name", self.__class__.__name__)

    def output_data(self) -> Optional[list]:
        return None

    def is_deterministic(self, context: DataContext) -> bool:
        from ray.data._internal.datasource_v2.common.non_sampling_file_indexer import (
            NonSamplingFileIndexer,
        )
        from ray.data._internal.datasource_v2.common.online_bin_packer import (
            OnlineBinPacker,
        )
        from ray.data._internal.datasource_v2.common.round_robin_partitioner import (
            RoundRobinPartitioner,
        )
        from ray.data._internal.datasource_v2.formats.parquet.footer_file_indexer import (
            FooterFileIndexer,
        )
        from ray.data._internal.datasource_v2.formats.parquet.parquet_size_estimator import (
            ParquetInMemorySizeEstimator,
        )

        partitioner = self.file_partitioner
        if (
            # Files can change between runs, unless the user says they don't.
            not context._plan_dag_cse_assume_immutable_inputs
            or self.partition_filter is not None
            or self.partition_pruner is not None
            or self.has_file_shuffle is not False
            or self.shuffle_config_factory is not _no_file_shuffle
            or not is_known_filesystem(self.filesystem)
            or type(self.file_indexer)
            not in (NonSamplingFileIndexer, FooterFileIndexer)
            or type(partitioner)
            not in (type(None), OnlineBinPacker, RoundRobinPartitioner)
        ):
            return False
        if type(partitioner) is RoundRobinPartitioner:
            size_estimator = partitioner._in_memory_size_estimator
            if type(size_estimator) is not ParquetInMemorySizeEstimator or type(
                size_estimator._encoding_ratio
            ) not in (int, float):
                return False
        return self.predicate is None or is_deterministic_expr(self.predicate)

    def infer_schema(self) -> Optional["pa.Schema"]:
        # ``FileManifest`` columns are fixed: __path, __file_size.
        import pyarrow as pa

        from ray.data._internal.datasource_v2.interfaces.file_manifest import (
            FILE_SIZE_COLUMN_NAME,
            PATH_COLUMN_NAME,
        )

        if self.prelisted_file_infos is not None:
            # Listing output depends on the indexer, not the prelisted input.
            return None
        return pa.schema(
            [
                pa.field(PATH_COLUMN_NAME, pa.string()),
                pa.field(FILE_SIZE_COLUMN_NAME, pa.int64()),
            ]
        )
