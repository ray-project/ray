import collections
import functools
import inspect
import logging
import warnings
from dataclasses import replace
from datetime import datetime
from typing import (
    TYPE_CHECKING,
    Any,
    Callable,
    Dict,
    List,
    Literal,
    Optional,
    Set,
    Tuple,
    TypeVar,
    Union,
)

import numpy as np

import ray
from ray._private.auto_init_hook import wrap_auto_init
from ray.data._internal.compute import ComputeStrategy
from ray.data._internal.datasource.audio_datasource import AudioDatasource
from ray.data._internal.datasource.avro_datasource import AvroDatasource
from ray.data._internal.datasource.bigquery_datasource import BigQueryDatasource
from ray.data._internal.datasource.binary_datasource import BinaryDatasource
from ray.data._internal.datasource.clickhouse_datasource import ClickHouseDatasource
from ray.data._internal.datasource.csv_datasource import CSVDatasource
from ray.data._internal.datasource.databricks_credentials import (
    DatabricksCredentialProvider,
)
from ray.data._internal.datasource.delta_sharing_datasource import (
    DeltaSharingDatasource,
)
from ray.data._internal.datasource.hudi_datasource import HudiDatasource
from ray.data._internal.datasource.image_datasource import (
    ImageDatasource,
    ImageFileMetadataProvider,
)
from ray.data._internal.datasource.json_datasource import (
    JSON_FILE_EXTENSIONS,
    ArrowJSONDatasource,
    PandasJSONDatasource,
)
from ray.data._internal.datasource.kafka_datasource import (
    KafkaAuthConfig,
    KafkaDatasource,
    PerPartitionOffsets,
)
from ray.data._internal.datasource.lance_datasource import LanceDatasource
from ray.data._internal.datasource.lerobot_datasource import (
    LeRobotDatasource,
    LeRobotPerDatasetDatasource,
)
from ray.data._internal.datasource.mcap_datasource import MCAPDatasource, TimeRange
from ray.data._internal.datasource.mongo_datasource import MongoDatasource
from ray.data._internal.datasource.numpy_datasource import NumpyDatasource
from ray.data._internal.datasource.orc_datasource import ORCDatasource
from ray.data._internal.datasource.parquet_datasource import (
    ParquetDatasource,
    TensorColumnSchema,
)
from ray.data._internal.datasource.range_datasource import RangeDatasource
from ray.data._internal.datasource.snowflake_datasource import SnowflakeDatasource
from ray.data._internal.datasource.sql_datasource import SQLDatasource
from ray.data._internal.datasource.text_datasource import TextDatasource
from ray.data._internal.datasource.tfrecords_datasource import TFRecordDatasource
from ray.data._internal.datasource.torch_datasource import TorchDatasource
from ray.data._internal.datasource.video_datasource import VideoDatasource
from ray.data._internal.datasource.webdataset_datasource import WebDatasetDatasource
from ray.data._internal.datasource.zarrv2_datasource import ZarrV2Datasource
from ray.data._internal.datasource_v2.common.schema_inference import (
    _FULL_SCHEMA_INFERENCE_WARNING_FILE_COUNT,
)
from ray.data._internal.datasource_v2.formats.hive.hive_contract import (
    HiveReadSpec,
)
from ray.data._internal.datasource_v2.formats.mcap.mcap_options import VideoOptions
from ray.data._internal.datasource_v2.formats.mcap.mcap_topic_spec import TopicSpec
from ray.data._internal.delegating_block_builder import DelegatingBlockBuilder
from ray.data._internal.execution.execution_flags import actor_only_backend_enabled
from ray.data._internal.logical.interfaces import LogicalPlan
from ray.data._internal.logical.operators import (
    FromArrow,
    FromBlocks,
    FromItems,
    FromNumpy,
    FromPandas,
    ListFiles,
    Read,
    ReadFiles,
    StreamingRepartition,
)
from ray.data._internal.remote_fn import cached_remote_fn
from ray.data._internal.stats import DatasetStats
from ray.data._internal.tensor_extensions.utils import _create_possibly_ragged_ndarray
from ray.data._internal.untrusted_unpickling import forbid_untrusted_unpickling
from ray.data._internal.util import (
    _autodetect_parallelism,
    _is_local_scheme,
    _normalize_paths_to_strings,
    get_compute_strategy_for_read_api,
    get_table_block_metadata_schema,
    merge_resources_to_ray_remote_args,
    ndarray_to_block,
    pandas_df_to_arrow_block,
)
from ray.data.block import (
    Block,
    BlockExecStats,
    BlockMetadataWithSchema,
)
from ray.data.context import DataContext
from ray.data.dataset import (
    Dataset,
    MaterializedDataset,
    _merge_named_ray_remote_args,
)
from ray.data.datasource import (
    Connection,
    Datasource,
    PathPartitionFilter,
)
from ray.data.datasource.datasource import Reader, _DuckTypedReader
from ray.data.datasource.file_based_datasource import (
    FileShuffleConfig,
    _validate_shuffle_arg,
)
from ray.data.datasource.file_meta_provider import (
    DefaultFileMetadataProvider,
)
from ray.data.datasource.partitioning import Partitioning
from ray.data.datasource.util import (
    _validate_head_node_resources_for_local_scheduling,
)
from ray.types import ObjectRef
from ray.util.annotations import (
    Deprecated,
    DeveloperAPI,
    PublicAPI,
    RayDeprecationWarning,
)

if TYPE_CHECKING:
    import daft
    import dask
    import datasets
    import fsspec.spec
    import mars
    import modin
    import pandas
    import pyarrow
    import pymongoarrow.api
    import pyspark
    import tensorflow as tf
    import torch
    from deltalake import DeltaTable
    from pyiceberg.expressions import BooleanExpression
    from tensorflow_metadata.proto.v0 import schema_pb2

    from ray.data._internal.datasource_v2.interfaces.datasource_v2 import DataSourceV2
    from ray.data.catalog import Catalog
    from ray.data.checkpoint import CheckpointConfig

T = TypeVar("T")

logger = logging.getLogger(__name__)

INT32_MAX = 2**31 - 1


def _warn_on_read_ray_remote_args(
    ray_remote_args: Optional[Dict[str, Any]],
) -> None:
    if not ray_remote_args:
        return

    # Find the outermost read API and count the frames between this helper and the
    # user. Include the automatic Ray initialization wrapper in that count.
    stacklevel = 1
    frame = inspect.currentframe()
    outermost_ray_remote_args = None
    while frame is not None:
        module_name = frame.f_globals.get("__name__", "")
        if module_name == __name__:
            outermost_ray_remote_args = frame.f_locals.get("ray_remote_args")
        elif module_name != "ray._private.auto_init_hook":
            break
        stacklevel += 1
        frame = frame.f_back

    # Internal calls such as from_huggingface don't receive this dictionary from
    # the user, so don't warn for them.
    if outermost_ray_remote_args is not ray_remote_args:
        return

    warnings.warn(
        "`ray_remote_args` is deprecated and will be removed in Ray 2.64. "
        "Use the named remote parameters instead.",
        RayDeprecationWarning,
        stacklevel=stacklevel,
    )


@DeveloperAPI
def from_blocks(blocks: List[Block]):
    """Create a :class:`~ray.data.Dataset` from a list of blocks.

    This method is primarily used for testing. Unlike other methods like
    :func:`~ray.data.from_pandas` and :func:`~ray.data.from_arrow`, this method
    gaurentees that it won't modify the number of blocks.

    Args:
        blocks: List of blocks to create the dataset from.

    Returns:
        A :class:`~ray.data.Dataset` holding the blocks.
    """
    block_refs = [ray.put(block) for block in blocks]
    meta_with_schema = [BlockMetadataWithSchema.from_block(block) for block in blocks]

    from_blocks_op = FromBlocks(block_refs, meta_with_schema)
    stats = DatasetStats(metadata={"FromBlocks": meta_with_schema}, parent=None)
    context = DataContext.get_current().copy()
    logical_plan = LogicalPlan(from_blocks_op, context)
    return MaterializedDataset(logical_plan, context, stats)


@PublicAPI
def from_items(
    items: List[Any],
    *,
    parallelism: int = -1,
    override_num_blocks: Optional[int] = None,
) -> MaterializedDataset:
    """Create a :class:`~ray.data.Dataset` from a list of local Python objects.

    Use this method to create small datasets from data that fits in memory. The column
    name defaults to "item".

    Examples:

        >>> import ray
        >>> ds = ray.data.from_items([1, 2, 3, 4, 5])
        >>> ds  # doctest: +ELLIPSIS
        shape: (5, 1)
        ╭───────╮
        │ item  │
        │ ---   │
        │ int64 │
        ╞═══════╡
        │ 1     │
        │ 2     │
        │ 3     │
        │ 4     │
        │ 5     │
        ╰───────╯
        (Showing 5 of 5 rows)
        >>> ds.schema()
        Column  Type
        ------  ----
        item    int64

    Args:
        items: List of local Python objects.
        parallelism: This argument is deprecated. Use ``override_num_blocks`` argument.
        override_num_blocks: Override the number of output blocks from all read tasks.
            By default, the number of output blocks is dynamically decided based on
            input data size and available resources. You shouldn't manually set this
            value in most cases.

    Returns:
        A :class:`~ray.data.Dataset` holding the items.
    """
    import builtins

    parallelism = _get_num_output_blocks(parallelism, override_num_blocks)
    if parallelism == 0:
        raise ValueError(f"parallelism must be -1 or > 0, got: {parallelism}")

    detected_parallelism, _, _ = _autodetect_parallelism(
        parallelism,
        ray.util.get_current_placement_group(),
        DataContext.get_current(),
    )
    # Truncate parallelism to number of items to avoid empty blocks.
    detected_parallelism = min(len(items), detected_parallelism)

    if detected_parallelism > 0:
        block_size, remainder = divmod(len(items), detected_parallelism)
    else:
        block_size, remainder = 0, 0
    # NOTE: We need to explicitly use the builtins range since we override range below,
    # with the definition of ray.data.range.
    blocks: List[ObjectRef[Block]] = []
    meta_with_schema: List[BlockMetadataWithSchema] = []
    for i in builtins.range(detected_parallelism):
        stats = BlockExecStats.builder()
        builder = DelegatingBlockBuilder()
        # Evenly distribute remainder across block slices while preserving record order.
        block_start = i * block_size + min(i, remainder)
        block_end = (i + 1) * block_size + min(i + 1, remainder)
        for j in builtins.range(block_start, block_end):
            item = items[j]
            if not isinstance(item, collections.abc.Mapping):
                item = {"item": item}
            builder.add(item)
        block = builder.build()
        blocks.append(ray.put(block))
        meta_with_schema.append(
            BlockMetadataWithSchema.from_block(block, block_exec_stats=stats.build())
        )

    from_items_op = FromItems(blocks, meta_with_schema)
    stats = DatasetStats(metadata={"FromItems": meta_with_schema}, parent=None)
    context = DataContext.get_current().copy()
    logical_plan = LogicalPlan(from_items_op, context)
    return MaterializedDataset(logical_plan, context, stats)


@PublicAPI
def range(
    n: int,
    *,
    parallelism: int = -1,
    concurrency: Optional[int] = None,
    override_num_blocks: Optional[int] = None,
) -> Dataset:
    """Creates a :class:`~ray.data.Dataset` from a range of integers [0..n).

    This function allows for easy creation of synthetic datasets for testing or
    benchmarking :ref:`Ray Data <data>`. The column name defaults to "id".

    Examples:

        >>> import ray
        >>> ds = ray.data.range(10000)
        >>> ds  # doctest: +ELLIPSIS
        shape: (10000, 1)
        ╭───────╮
        │ id    │
        │ ---   │
        │ int64 │
        ╰───────╯
        (Dataset isn't materialized)
        >>> ds.map(lambda row: {"id": row["id"] * 2}).take(4)
        [{'id': 0}, {'id': 2}, {'id': 4}, {'id': 6}]

    Args:
        n: The upper bound of the range of integers.
        parallelism: This argument is deprecated. Use ``override_num_blocks`` argument.
        concurrency: The maximum number of Ray tasks to run concurrently. Set this
            to control number of tasks to run concurrently. This doesn't change the
            total number of tasks run or the total number of output blocks. By default,
            concurrency is dynamically decided based on the available resources.
        override_num_blocks: Override the number of output blocks from all read tasks.
            By default, the number of output blocks is dynamically decided based on
            input data size and available resources. You shouldn't manually set this
            value in most cases.

    Returns:
        A :class:`~ray.data.Dataset` producing the integers from the range 0 to n.

    .. seealso::

        :meth:`~ray.data.range_tensor`
                    Call this method for creating synthetic datasets of tensor data.

    """
    datasource = RangeDatasource(n=n, block_format="arrow", column_name="id")
    return read_datasource(
        datasource,
        parallelism=parallelism,
        concurrency=concurrency,
        override_num_blocks=override_num_blocks,
    )


@PublicAPI
def range_tensor(
    n: int,
    *,
    shape: Tuple = (1,),
    parallelism: int = -1,
    concurrency: Optional[int] = None,
    override_num_blocks: Optional[int] = None,
) -> Dataset:
    """Creates a :class:`~ray.data.Dataset` tensors of the provided shape from range
    [0...n].

    This function allows for easy creation of synthetic tensor datasets for testing or
    benchmarking :ref:`Ray Data <data>`. The column name defaults to "data".

    Examples:

        >>> import ray
        >>> ds = ray.data.range_tensor(1000, shape=(2, 2))
        >>> ds  # doctest: +ELLIPSIS
        shape: (1000, 1)
        ╭──────────────────────────────────────────╮
        │ data                                     │
        │ ---                                      │
        │ ArrowTensorTypeV2(shape=(2, 2), dtype=i… │
        ╰──────────────────────────────────────────╯
        (Dataset isn't materialized)
        >>> ds.map_batches(lambda row: {"data": row["data"] * 2}).take(2)
        [{'data': array([[0, 0],
               [0, 0]])}, {'data': array([[2, 2],
               [2, 2]])}]

    Args:
        n: The upper bound of the range of tensor records.
        shape: The shape of each tensor in the dataset.
        parallelism: This argument is deprecated. Use ``override_num_blocks`` argument.
        concurrency: The maximum number of Ray tasks to run concurrently. Set this
            to control number of tasks to run concurrently. This doesn't change the
            total number of tasks run or the total number of output blocks. By default,
            concurrency is dynamically decided based on the available resources.
        override_num_blocks: Override the number of output blocks from all read tasks.
            By default, the number of output blocks is dynamically decided based on
            input data size and available resources. You shouldn't manually set this
            value in most cases.

    Returns:
        A :class:`~ray.data.Dataset` producing the tensor data from range 0 to n.

    .. seealso::

        :meth:`~ray.data.range`
                    Call this method to create synthetic datasets of integer data.

    """
    datasource = RangeDatasource(
        n=n, block_format="tensor", column_name="data", tensor_shape=tuple(shape)
    )
    return read_datasource(
        datasource,
        parallelism=parallelism,
        concurrency=concurrency,
        override_num_blocks=override_num_blocks,
    )


def _resolve_read_remote_args(
    datasource: Datasource,
    *,
    ray_remote_args: Optional[Dict[str, Any]],
    num_cpus: Optional[float],
    num_gpus: Optional[float],
    memory: Optional[float],
    label_selector: Optional[Dict[str, str]],
    fallback_strategy: Optional[List[Dict[str, Any]]],
    max_calls: Optional[int],
    resources: Optional[Dict[str, float]],
    accelerator_type: Optional[str],
    runtime_env: Optional[Dict[str, Any]],
    ctx: DataContext,
) -> Dict[str, Any]:
    """Common ``ray_remote_args`` setup shared between ``read_datasource`` and
    ``_read_datasource_v2``.

    Named remote parameters override matching values in the deprecated
    ``ray_remote_args`` dictionary.

    Local-scheme reads (``local://...``) must run on the driver so tasks can
    see the driver's filesystem. We use the ``ray.io/node-id`` label selector
    rather than ``NodeAffinitySchedulingStrategy(soft=False)`` — matches the
    Ray-wide migration in PR #54940. ``supports_distributed_reads`` is
    captured on the datasource against the original (pre-resolution) paths,
    so the check survives the scheme-stripping done by
    ``_resolve_paths_and_filesystem``.

    Callers handle datasource-specific guards (Ray Client rejection,
    ``_validate_head_node_resources_for_local_scheduling``) themselves since
    they sit in different positions in the V1 and V2 flows.
    """
    _warn_on_read_ray_remote_args(ray_remote_args)

    ray_remote_args = _merge_named_ray_remote_args(
        ray_remote_args or {},
        label_selector=label_selector,
        fallback_strategy=fallback_strategy,
        max_calls=max_calls,
        resources=resources,
        accelerator_type=accelerator_type,
        runtime_env=runtime_env,
    )
    if not datasource.supports_distributed_reads:
        label_selector = (ray_remote_args.get("label_selector") or {}).copy()
        label_selector[
            ray._raylet.RAY_NODE_ID_KEY
        ] = ray.get_runtime_context().get_node_id()
        ray_remote_args["label_selector"] = label_selector
        ray_remote_args.pop("scheduling_strategy", None)
    if (
        "scheduling_strategy" not in ray_remote_args
        and "label_selector" not in ray_remote_args
        # The actor-only backend places actors itself and ignores this default.
        # Rules that copy the read's args, such as the count pushdown, would
        # carry it to operators that reject a string strategy.
        and not actor_only_backend_enabled(ctx)
    ):
        ray_remote_args["scheduling_strategy"] = ctx.scheduling_strategy
    return merge_resources_to_ray_remote_args(
        num_cpus,
        num_gpus,
        memory,
        ray_remote_args,
    )


@wrap_auto_init
def _read_datasource_v2(
    datasource: "DataSourceV2",
    *,
    parallelism: int = -1,
    num_cpus: Optional[float] = None,
    num_gpus: Optional[float] = None,
    memory: Optional[float] = None,
    concurrency: Optional[int] = None,
    compute: Optional[ComputeStrategy] = None,
    partition_filter: Optional[PathPartitionFilter] = None,
    block_udf: Optional[Callable[[Any], Any]] = None,
    block_udf_modified_columns: Optional[Set[str]] = None,
    sample_all_files_for_schema: bool = False,
    # Advanced Ray remote parameters
    label_selector: Optional[Dict[str, str]] = None,
    fallback_strategy: Optional[List[Dict[str, Any]]] = None,
    max_calls: Optional[int] = None,
    resources: Optional[Dict[str, float]] = None,
    accelerator_type: Optional[str] = None,
    runtime_env: Optional[Dict[str, Any]] = None,
    ray_remote_args: Optional[Dict[str, Any]] = None,
) -> Dataset:
    """Internal entry point for ``DataSourceV2`` reads.

    Wires a ``ListFiles → ReadFiles`` logical chain:

    - :class:`ListFiles` owns listing (via the datasource's ``FileIndexer``),
      optional file shuffle (``FileShuffleConfig``, applied after path
      discovery and before metadata fetch), and size-balanced
      bucketing (``RoundRobinPartitioner``). Its physical planner
      parallelizes listing across path shards and emits manifest blocks.
    - :class:`ReadFiles` consumes the manifest blocks and reads each bucket
      via ``scanner.create_reader().read(manifest)``.

    Schema inference samples up to 16 files by default. The opt-in full-schema
    path retains the discovered file infos so ``ListFiles`` reads that same set.

    This function is the whole framework <-> datasource contract: every
    attribute it reads is declared on ``DataSourceV2`` or, behind the one
    ``isinstance`` check below, on ``FileDataSourceV2``. The object is not
    referenced after it returns (``ReadFiles`` keeps only ``datasource.name``).
    """
    import builtins
    import time

    from ray.data._internal.datasource_v2.common.listing_utils import (
        DEFAULT_SCHEMA_FILE_INFO_BLOCK_SIZE,
        _build_pruners,
        sample_files,
    )
    from ray.data._internal.datasource_v2.interfaces.datasource_v2 import (
        DataSourceWithMetadata,
        FileDataSourceV2,
    )
    from ray.data._internal.datasource_v2.interfaces.file_manifest import (
        FILE_SIZE_COLUMN_NAME,
        PATH_COLUMN_NAME,
    )
    from ray.data._internal.datasource_v2.interfaces.file_partitioner import (
        PartitionHints,
    )
    from ray.data.datasource.file_based_datasource import FileShuffleConfig

    ctx = DataContext.get_current()

    _refuse_local_files_under_ray_client(datasource)

    ray_remote_args = _resolve_read_remote_args(
        datasource,
        ray_remote_args=ray_remote_args,
        num_cpus=num_cpus,
        num_gpus=num_gpus,
        memory=memory,
        label_selector=label_selector,
        fallback_strategy=fallback_strategy,
        max_calls=max_calls,
        resources=resources,
        accelerator_type=accelerator_type,
        runtime_env=runtime_env,
        ctx=ctx,
    )

    if isinstance(datasource, FileDataSourceV2):
        filesystem = datasource.filesystem
        file_extensions = datasource.file_extensions
        shuffle = datasource.shuffle
        source_paths = datasource.source_paths
    elif isinstance(datasource, DataSourceWithMetadata):
        # The source's own indexer finds the data: nothing to walk, nothing to
        # filter by extension, no file shuffle.
        filesystem = None
        file_extensions = None
        shuffle = None
        source_paths = datasource.paths
    else:
        raise TypeError(
            f"{type(datasource).__name__} extends DataSourceV2 directly. Extend "
            "FileDataSourceV2 when Ray should list files through a filesystem, "
            "or DataSourceWithMetadata when the source finds its own data."
        )

    pruners = _build_pruners(file_extensions, partition_filter)

    indexer = datasource._get_file_indexer()

    # Stays ``None`` when the schema doesn't come from the files: then nothing is
    # listed or opened here, so an empty table still reads and no partitioning is
    # derived from paths.
    sample = None
    listing_started = time.perf_counter() if sample_all_files_for_schema else None
    if datasource.schema_needs_file_sample:
        # Full-schema mode retains the discovered files for execution. The
        # default bounded sample is listed again by ListFiles as before.
        # Sampling, schema inference and partition discovery parse file bytes
        # on the driver, so they run with the forbid flag set.
        with forbid_untrusted_unpickling():
            sample = sample_files(
                indexer,
                datasource.paths,
                filesystem,
                pruners,
                max_files=None if sample_all_files_for_schema else 16,
            )
        if len(sample) == 0:
            raise ValueError(
                f"no files found under {datasource.paths!r}. Check the path and any "
                "configured `partition_filter` or `file_extensions` filters."
            )
        if (
            sample_all_files_for_schema
            and len(sample) > _FULL_SCHEMA_INFERENCE_WARNING_FILE_COUNT
        ):
            logger.warning(
                "Full schema inference discovered %d candidate files, exceeding "
                "the %d-file warning threshold. Reading every file's schema "
                "before returning the Dataset may make planning slow.",
                len(sample),
                _FULL_SCHEMA_INFERENCE_WARNING_FILE_COUNT,
            )

    listing_elapsed = (
        time.perf_counter() - listing_started if listing_started is not None else None
    )
    schema_started = time.perf_counter() if sample_all_files_for_schema else None
    planning_num_rows = None
    with forbid_untrusted_unpickling():
        if sample_all_files_for_schema and isinstance(datasource, FileDataSourceV2):
            assert sample is not None
            inference = datasource.infer_full_schema_with_metadata(
                sample, ray_remote_args=ray_remote_args
            )
            schema = inference.schema
            planning_num_rows = inference.num_rows
        else:
            schema = datasource.infer_schema(sample)
    schema_elapsed = (
        time.perf_counter() - schema_started if schema_started is not None else None
    )
    # The listing op's indexer sizes files as they will decode, which can depend on
    # the schema; until here it only listed the sample's paths.
    indexer = indexer.with_read_schema(schema)
    prelisted_file_infos = None
    if sample_all_files_for_schema:
        assert sample is not None
        import pyarrow as pa

        sample_block = sample.as_block()
        assert isinstance(sample_block, pa.Table)
        file_infos = sample_block.select([PATH_COLUMN_NAME, FILE_SIZE_COLUMN_NAME])
        prelisted_file_infos = []
        for i in builtins.range(
            0, file_infos.num_rows, DEFAULT_SCHEMA_FILE_INFO_BLOCK_SIZE
        ):
            stop = min(i + DEFAULT_SCHEMA_FILE_INFO_BLOCK_SIZE, file_infos.num_rows)
            indices = pa.array(builtins.range(i, stop), type=pa.int64())
            # Keep the chunking in Arrow to avoid converting every path to
            # Python objects.
            prelisted_file_infos.append(file_infos.take(indices))
        assert listing_elapsed is not None and schema_elapsed is not None
        logger.info(
            "Full schema inference for %s: %d candidate files, %.2fs listing, "
            "%.2fs schema merge, %d retained Arrow file-info bytes",
            datasource.name,
            len(sample),
            listing_elapsed,
            schema_elapsed,
            sum(block.nbytes for block in prelisted_file_infos),
        )
    # NOTE: ``block_udf``'s schema effect (e.g. a
    # ``tensor_column_schema``-derived cast) is probed lazily in
    # ``ReadFiles.infer_schema``, not here. We keep the *pre-UDF* schema
    # on the scanner so ``FileReader`` hands pyarrow the raw on-disk
    # types; the UDF runs post-read to produce the transformed types.
    # Resolve any path-discovered partitioning field names from the sample
    # and pass the result through to the scanner. Keeping the discovery
    # here (rather than mutating ``datasource._partitioning`` inside
    # ``infer_schema``) leaves the datasource instance immutable across
    # reads.
    with forbid_untrusted_unpickling():
        resolved_partitioning = datasource.resolve_partitioning(sample)
    scanner = datasource.create_scanner(
        schema=schema,
        filesystem=filesystem,
        partitioning=resolved_partitioning,
    )

    # Sizing hints for the datasource's partitioner. ``num_buckets`` is a
    # hint; ``RoundRobinPartitioner`` honors the ``[min, max]`` block-size
    # limits first, so the actual bucket count scales with total data size.
    # ``target_*_block_size`` can be ``None`` (block sizing disabled); fall
    # back to sentinel bounds so the partitioner just rolls every file
    # into a single bucket.
    import sys

    min_bucket_size = ctx.target_min_block_size or 0
    max_bucket_size = (
        ctx.target_max_block_size
        if ctx.target_max_block_size is not None
        else sys.maxsize
    )
    # ``parallelism`` is the caller-resolved ``override_num_blocks`` value
    # (``-1`` when unset). Honoring it here per-read avoids mutating the
    # process-global ``DataContext.read_op_min_num_blocks``.
    num_buckets = parallelism if parallelism != -1 else ctx.read_op_min_num_blocks
    # The datasource chooses how listing rows are grouped into read units and
    # which size estimator, if any, its partitioner uses.
    partitioner = datasource.get_file_partitioner(
        hints=PartitionHints(
            min_bucket_size=min_bucket_size,
            max_bucket_size=max_bucket_size,
            num_buckets=num_buckets,
            unknown_file_size_estimate_bytes=ctx.unknown_file_size_estimate_bytes,
        )
    )

    # NOTE: We're using shuffle config factory to fix the seed at the planning
    #       time, rather than at the composition time (for backward-compatibility)
    def _shuffle_config_factory() -> Optional[FileShuffleConfig]:
        return (
            FileShuffleConfig(seed=time.time_ns() % INT32_MAX)
            if shuffle == "files"
            else shuffle
        )

    list_files_op = ListFiles(
        paths=list(datasource.paths),
        file_indexer=indexer,
        filesystem=filesystem,
        source_paths=list(source_paths),
        prelisted_file_infos=prelisted_file_infos,
        file_partitioner=partitioner,
        file_extensions=file_extensions,
        partition_filter=partition_filter,
        shuffle_config_factory=_shuffle_config_factory,
    )

    compute_strategy = get_compute_strategy_for_read_api(compute, concurrency)

    read_op = ReadFiles(
        datasource_name=datasource.name,
        scanner=scanner,
        schema=schema,
        parallelism=parallelism,
        planned_num_rows=planning_num_rows,
        ray_remote_args=ray_remote_args,
        compute=compute_strategy,
        block_udf=block_udf,
        block_udf_modified_columns=block_udf_modified_columns,
        input_dependencies=[list_files_op],
    )

    stats = DatasetStats(metadata={"ReadFiles": []}, parent=None)
    context = DataContext.get_current().copy()
    logical_plan = LogicalPlan(read_op, context)

    return Dataset(
        logical_plan=logical_plan,
        context=context,
        in_stats=stats,
    )


@PublicAPI
@wrap_auto_init
def read_datasource(
    datasource: Datasource,
    *,
    parallelism: int = -1,
    num_cpus: Optional[float] = None,
    num_gpus: Optional[float] = None,
    memory: Optional[float] = None,
    concurrency: Optional[int] = None,
    compute: Optional[ComputeStrategy] = None,
    override_num_blocks: Optional[int] = None,
    # Advanced Ray remote parameters
    label_selector: Optional[Dict[str, str]] = None,
    fallback_strategy: Optional[List[Dict[str, Any]]] = None,
    max_calls: Optional[int] = None,
    resources: Optional[Dict[str, float]] = None,
    accelerator_type: Optional[str] = None,
    runtime_env: Optional[Dict[str, Any]] = None,
    ray_remote_args: Optional[Dict[str, Any]] = None,
    **read_args,
) -> Dataset:
    """Read a stream from a custom :class:`~ray.data.Datasource`.

    Args:
        datasource: The :class:`~ray.data.Datasource` to read data from.
        parallelism: This argument is deprecated. Use ``override_num_blocks`` argument.
        num_cpus: The number of CPUs to reserve for each parallel read worker.
        num_gpus: The number of GPUs to reserve for each parallel read worker. For
            example, specify `num_gpus=1` to request 1 GPU for each parallel read
            worker.
        memory: The heap memory in bytes to reserve for each parallel read worker.
        concurrency: The maximum number of Ray tasks to run concurrently. Set this
            to control number of tasks to run concurrently. This doesn't change the
            total number of tasks run or the total number of output blocks. By default,
            concurrency is dynamically decided based on the available resources.
        compute: The compute strategy to use for reading. Pass an
            :class:`~ray.data.ActorPoolStrategy` instance to use an actor pool,
            or a :class:`~ray.data.TaskPoolStrategy` instance (default) to use Ray tasks.
            If not specified, defaults to ``TaskPoolStrategy(concurrency)``. If both
            ``compute`` and ``concurrency`` are specified, ``concurrency`` takes precedence.
        override_num_blocks: Override the number of output blocks from all read tasks.
            By default, the number of output blocks is dynamically decided based on
            input data size and available resources. You shouldn't manually set this
            value in most cases.
        label_selector: Labels required on the node where each read task runs.
        fallback_strategy: Alternative label requirements that Ray tries in order if
            ``label_selector`` can't be satisfied.
        max_calls: The maximum number of read tasks a worker runs before exiting.
        resources: Custom resources to reserve for each read task, expressed as a
            mapping from resource name to quantity.
        accelerator_type: The accelerator type required for each read task.
        runtime_env: The runtime environment to use for each read task.
        ray_remote_args: Additional options passed to :func:`ray.remote` for each read
            task. This argument is deprecated and will be removed in Ray 2.64. Use the
            named remote parameters instead.
        **read_args: Additional kwargs to pass to the :class:`~ray.data.Datasource`
            implementation.

    Returns:
        :class:`~ray.data.Dataset` that reads data from the :class:`~ray.data.Datasource`.

    Examples:
        Read using default task-based execution:

        >>> import ray
        >>> from ray.data._internal.datasource.range_datasource import RangeDatasource
        >>> datasource = RangeDatasource(n=1000, block_format="arrow")
        >>> ds = ray.data.read_datasource(datasource) # doctest: +SKIP

        Read using actors for stateful operations:

        >>> from ray.data import ActorPoolStrategy
        >>> ds = ray.data.read_datasource( # doctest: +SKIP
        ...     datasource,
        ...     compute=ActorPoolStrategy(size=4)  # Use 4 actors
        ... )

    .. note::
        The use of `ActorPoolStrategy` is currently experimental and comes with caveats, such
        as additional overhead due to limited operator fusion opportunities.

    """  # noqa: E501
    parallelism = _get_num_output_blocks(parallelism, override_num_blocks)

    ctx = DataContext.get_current()

    ray_remote_args = _resolve_read_remote_args(
        datasource,
        ray_remote_args=ray_remote_args,
        num_cpus=num_cpus,
        num_gpus=num_gpus,
        memory=memory,
        label_selector=label_selector,
        fallback_strategy=fallback_strategy,
        max_calls=max_calls,
        resources=resources,
        accelerator_type=accelerator_type,
        runtime_env=runtime_env,
        ctx=ctx,
    )

    if not datasource.supports_distributed_reads:
        _validate_head_node_resources_for_local_scheduling(
            ray_remote_args,
            op_description="Reading from a local:// path",
        )

    datasource_or_legacy_reader = _get_datasource_or_legacy_reader(
        datasource,
        ctx,
        read_args,
    )

    cur_pg = ray.util.get_current_placement_group()
    requested_parallelism, _, _ = _autodetect_parallelism(
        parallelism,
        ctx.target_max_block_size,
        DataContext.get_current(),
        datasource_or_legacy_reader,
        placement_group=cur_pg,
    )

    # TODO(hchen/chengsu): Remove the duplicated get_read_tasks call here
    read_tasks = datasource_or_legacy_reader.guarded_get_read_tasks(
        requested_parallelism
    )

    stats = DatasetStats(
        metadata={
            "Read": [
                # NOTE: We're truncating `input_files` from metadata as it could
                #       be carrying 1000s of input files (for `ImageDatasource` for ex)
                #       and isn't useful inside `DatasetStats`
                replace(read_task.metadata, input_files=None)
                for read_task in read_tasks
            ]
        },
        parent=None,
    )

    compute_strategy = get_compute_strategy_for_read_api(compute, concurrency)

    read_op = Read(
        datasource,
        datasource_or_legacy_reader,
        parallelism=parallelism,
        num_outputs=len(read_tasks) if read_tasks else 0,
        ray_remote_args=ray_remote_args,
        compute=compute_strategy,
    )
    context = DataContext.get_current().copy()
    logical_plan = LogicalPlan(read_op, context)
    return Dataset(logical_plan, context, stats)


@PublicAPI(stability="alpha")
def read_audio(
    paths: Union[str, List[str]],
    *,
    filesystem: Optional["pyarrow.fs.FileSystem"] = None,
    arrow_open_stream_args: Optional[Dict[str, Any]] = None,
    partition_filter: Optional[PathPartitionFilter] = None,
    partitioning: Optional[Partitioning] = None,
    include_paths: bool = False,
    ignore_missing_paths: bool = False,
    file_extensions: Optional[List[str]] = AudioDatasource._FILE_EXTENSIONS,
    shuffle: Union[Literal["files"], None] = None,
    dtype: Optional[Union[str, np.dtype]] = None,
    concurrency: Optional[int] = None,
    override_num_blocks: Optional[int] = None,
    num_cpus: Optional[float] = None,
    num_gpus: Optional[float] = None,
    memory: Optional[float] = None,
    # Advanced Ray remote parameters
    label_selector: Optional[Dict[str, str]] = None,
    fallback_strategy: Optional[List[Dict[str, Any]]] = None,
    max_calls: Optional[int] = None,
    resources: Optional[Dict[str, float]] = None,
    accelerator_type: Optional[str] = None,
    runtime_env: Optional[Dict[str, Any]] = None,
    ray_remote_args: Optional[Dict[str, Any]] = None,
):
    """Creates a :class:`~ray.data.Dataset` from audio files.

    The column names default to "amplitude" and "sample_rate".

    Note:
        The DataSourceV2 reader is selected through the ``use_datasource_v2``
        setting of :class:`~ray.data.context.DataContext`. It types
        ``amplitude`` as a variable-shaped tensor, because files differ in
        length, and decodes the samples to the type the files store, such as
        ``int16`` for 16-bit PCM, where the V1 reader converts them all to
        ``float32`` in the range -1 to 1. To use the V1 reader, set
        ``ray.data.DataContext.get_current().use_datasource_v2 = False``, or
        ``RAY_DATA_USE_DATASOURCE_V2=0`` in the environment before importing
        Ray.

    Examples:
        >>> import ray
        >>> path = "s3://anonymous@air-example-data-2/6G-audio-data-LibriSpeech-train-clean-100-flac/train-clean-100/5022/29411/5022-29411-0000.flac"
        >>> ds = ray.data.read_audio(path)
        >>> ds.schema()
        Column       Type
        ------       ----
        amplitude    ArrowVariableShapedTensorType(ndim=2, dtype=int16)
        sample_rate  int64

    Args:
        paths: A single file or directory, or a list of file or directory paths.
            A list of paths can contain both files and directories.
        filesystem: The pyarrow filesystem
            implementation to read from. These filesystems are specified in the
            `pyarrow docs <https://arrow.apache.org/docs/python/api/\
            filesystems.html#filesystem-implementations>`_. Specify this parameter if
            you need to provide specific configurations to the filesystem. By default,
            the filesystem is automatically selected based on the scheme of the paths.
            For example, if the path begins with ``s3://``, the `S3FileSystem` is used.
        arrow_open_stream_args: kwargs passed to
            `pyarrow.fs.FileSystem.open_input_file <https://arrow.apache.org/docs/\
                python/generated/pyarrow.fs.FileSystem.html\
                    #pyarrow.fs.FileSystem.open_input_file>`_.
            when opening input files to read.
        partition_filter:  A
            :class:`~ray.data.datasource.partitioning.PathPartitionFilter`. Use
            with a custom callback to read only selected partitions of a dataset.
        partitioning: A :class:`~ray.data.datasource.partitioning.Partitioning` object
            that describes how paths are organized. Defaults to ``None``.
        include_paths: If ``True``, include the path to each audio file. File paths are
            stored in the ``'path'`` column.
        ignore_missing_paths: If True, ignores any file/directory paths in ``paths``
            that are not found. Defaults to False.
        file_extensions: A list of file extensions to filter files by.
        shuffle: If ``"files"``, randomly shuffle input files order before read.
            Defaults to ``None``.
        dtype: The type to decode the samples of ``amplitude`` to: ``"float64"``,
            ``"float32"``, ``"int32"`` or ``"int16"``. Integer types scale samples to the full range of
            the type, so a 16-bit file read as ``"int32"`` is 65536 times larger than
            its stored values, and float types scale them to the range -1 to 1.
            By default, Ray reads the headers of a sample of the uncompressed files
            and uses the widest type among them, or ``"float32"`` if there is none.
            A file outside the sample that stores a wider type raises an error; pass
            ``dtype`` to read it. Only the DataSourceV2 reader supports this
            argument.
        concurrency: The maximum number of Ray tasks to run concurrently. Set this
            to control number of tasks to run concurrently. This doesn't change the
            total number of tasks run or the total number of output blocks. By default,
            concurrency is dynamically decided based on the available resources.
        override_num_blocks: Override the number of output blocks from all read tasks.
            By default, the number of output blocks is dynamically decided based on
            input data size and available resources. You shouldn't manually set this
            value in most cases.
        num_cpus: The number of CPUs to reserve for each parallel read worker.
        num_gpus: The number of GPUs to reserve for each parallel read worker. For
            example, specify `num_gpus=1` to request 1 GPU for each parallel read
            worker.
        memory: The heap memory in bytes to reserve for each parallel read worker.
        label_selector: Labels required on the node where each read task runs.
        fallback_strategy: Alternative label requirements that Ray tries in order if
            ``label_selector`` can't be satisfied.
        max_calls: The maximum number of read tasks a worker runs before exiting.
        resources: Custom resources to reserve for each read task, expressed as a
            mapping from resource name to quantity.
        accelerator_type: The accelerator type required for each read task.
        runtime_env: The runtime environment to use for each read task.
        ray_remote_args: Additional options passed to :func:`ray.remote` for each read
            task. This argument is deprecated and will be removed in Ray 2.64. Use the
            named remote parameters instead.

    Returns:
        A :class:`~ray.data.Dataset` containing audio amplitudes and associated
        metadata.
    """  # noqa: E501
    if DataContext.get_current().use_datasource_v2:
        from ray.data._internal.datasource_v2.formats.audio.audio_datasource_v2 import (
            AudioDatasourceV2,
        )

        datasource_v2 = AudioDatasourceV2(
            paths=_normalize_paths_to_strings(paths),
            filesystem=filesystem,
            open_stream_args=arrow_open_stream_args,
            partitioning=partitioning,
            file_extensions=file_extensions,
            ignore_missing_paths=ignore_missing_paths,
            include_paths=include_paths,
            shuffle=shuffle,
            dtype=dtype,
        )
        return _read_datasource_v2(
            datasource_v2,
            parallelism=_get_num_output_blocks(override_num_blocks=override_num_blocks),
            num_cpus=num_cpus,
            num_gpus=num_gpus,
            memory=memory,
            ray_remote_args=ray_remote_args,
            label_selector=label_selector,
            fallback_strategy=fallback_strategy,
            max_calls=max_calls,
            resources=resources,
            accelerator_type=accelerator_type,
            runtime_env=runtime_env,
            concurrency=concurrency,
            partition_filter=partition_filter,
        )

    if dtype is not None:
        raise ValueError(
            "`dtype` requires the DataSourceV2 reader. Set "
            "`ray.data.DataContext.get_current().use_datasource_v2 = True`."
        )
    datasource = AudioDatasource(
        paths,
        filesystem=filesystem,
        open_stream_args=arrow_open_stream_args,
        partition_filter=partition_filter,
        partitioning=partitioning,
        ignore_missing_paths=ignore_missing_paths,
        shuffle=shuffle,
        include_paths=include_paths,
        file_extensions=file_extensions,
    )
    return read_datasource(
        datasource,
        ray_remote_args=ray_remote_args,
        label_selector=label_selector,
        fallback_strategy=fallback_strategy,
        max_calls=max_calls,
        resources=resources,
        accelerator_type=accelerator_type,
        runtime_env=runtime_env,
        num_cpus=num_cpus,
        num_gpus=num_gpus,
        memory=memory,
        concurrency=concurrency,
        override_num_blocks=override_num_blocks,
    )


@PublicAPI(stability="alpha")
def read_videos(
    paths: Union[str, List[str]],
    *,
    filesystem: Optional["pyarrow.fs.FileSystem"] = None,
    arrow_open_stream_args: Optional[Dict[str, Any]] = None,
    partition_filter: Optional[PathPartitionFilter] = None,
    partitioning: Optional[Partitioning] = None,
    include_paths: bool = False,
    include_timestamps: bool = False,
    fps: Optional[int] = None,
    resize: Optional[Tuple[int, int]] = None,
    ignore_missing_paths: bool = False,
    file_extensions: Optional[List[str]] = VideoDatasource._FILE_EXTENSIONS,
    shuffle: Union[Literal["files"], None] = None,
    concurrency: Optional[int] = None,
    override_num_blocks: Optional[int] = None,
    num_cpus: Optional[float] = None,
    num_gpus: Optional[float] = None,
    memory: Optional[float] = None,
    # Advanced Ray remote parameters
    label_selector: Optional[Dict[str, str]] = None,
    fallback_strategy: Optional[List[Dict[str, Any]]] = None,
    max_calls: Optional[int] = None,
    resources: Optional[Dict[str, float]] = None,
    accelerator_type: Optional[str] = None,
    runtime_env: Optional[Dict[str, Any]] = None,
    ray_remote_args: Optional[Dict[str, Any]] = None,
):
    """Creates a :class:`~ray.data.Dataset` from video files.

    Each row in the resulting dataset represents a video frame. The column names default
    to "frame", "frame_index" and "frame_timestamp".

    Examples:
        >>> import ray
        >>> path = "s3://anonymous@ray-example-data/basketball.mp4"
        >>> ds = ray.data.read_videos(path)
        >>> ds.schema()
        Column       Type
        ------       ----
        frame        ArrowTensorTypeV2(shape=(720, 1280, 3), dtype=uint8)
        frame_index  int64

        Subsample frames to a target frame rate or resize frames to
        ``(height, width)``:

        >>> ds = ray.data.read_videos(path, fps=5)  # doctest: +SKIP
        >>> ds = ray.data.read_videos(path, resize=(240, 320))  # doctest: +SKIP

    Args:
        paths: A single file or directory, or a list of file or directory paths.
            A list of paths can contain both files and directories.
        filesystem: The pyarrow filesystem
            implementation to read from. These filesystems are specified in the
            `pyarrow docs <https://arrow.apache.org/docs/python/api/\
            filesystems.html#filesystem-implementations>`_. Specify this parameter if
            you need to provide specific configurations to the filesystem. By default,
            the filesystem is automatically selected based on the scheme of the paths.
            For example, if the path begins with ``s3://``, the `S3FileSystem` is used.
        arrow_open_stream_args: kwargs passed to
            `pyarrow.fs.FileSystem.open_input_file <https://arrow.apache.org/docs/\
                python/generated/pyarrow.fs.FileSystem.html\
                    #pyarrow.fs.FileSystem.open_input_file>`_.
            when opening input files to read.
        partition_filter:  A
            :class:`~ray.data.datasource.partitioning.PathPartitionFilter`. Use
            with a custom callback to read only selected partitions of a dataset.
        partitioning: A :class:`~ray.data.datasource.partitioning.Partitioning` object
            that describes how paths are organized. Defaults to ``None``.
        include_paths: If ``True``, include the path to each image. File paths are
            stored in the ``'path'`` column.
        include_timestamps: If ``True``, include the frame timestamps from the video
            as a ``'frame_timestamp'`` column.
        fps: If specified, subsample frames to approximately this target frame rate
            instead of decoding every frame. Frames are kept at a fixed stride of
            ``max(1, round(source_fps / fps))``, so the effective rate may differ
            slightly from ``fps``. ``frame_index`` remains the index of the frame in
            the original video. If ``fps`` is greater than or equal to the source
            frame rate, all frames are kept.
        resize: If specified, resize each frame to ``(height, width)`` at decode
            time. This ordering mirrors the ``size`` parameter of
            :func:`~ray.data.read_images`. If unspecified, frames retain their
            original shape.
        ignore_missing_paths: If True, ignores any file/directory paths in ``paths``
            that are not found. Defaults to False.
        file_extensions: A list of file extensions to filter files by.
        shuffle: If ``"files"``, randomly shuffle input files order before read.
            Defaults to ``None``.
        concurrency: The maximum number of Ray tasks to run concurrently. Set this
            to control number of tasks to run concurrently. This doesn't change the
            total number of tasks run or the total number of output blocks. By default,
            concurrency is dynamically decided based on the available resources.
        override_num_blocks: Override the number of output blocks from all read tasks.
            By default, the number of output blocks is dynamically decided based on
            input data size and available resources. You shouldn't manually set this
            value in most cases.
        num_cpus: The number of CPUs to reserve for each parallel read worker.
        num_gpus: The number of GPUs to reserve for each parallel read worker. For
            example, specify `num_gpus=1` to request 1 GPU for each parallel read
            worker.
        memory: The heap memory in bytes to reserve for each parallel read worker.
        label_selector: Labels required on the node where each read task runs.
        fallback_strategy: Alternative label requirements that Ray tries in order if
            ``label_selector`` can't be satisfied.
        max_calls: The maximum number of read tasks a worker runs before exiting.
        resources: Custom resources to reserve for each read task, expressed as a
            mapping from resource name to quantity.
        accelerator_type: The accelerator type required for each read task.
        runtime_env: The runtime environment to use for each read task.
        ray_remote_args: Additional options passed to :func:`ray.remote` for each read
            task. This argument is deprecated and will be removed in Ray 2.64. Use the
            named remote parameters instead.
    Returns:
        A :class:`~ray.data.Dataset` containing video frames from the video files.
    """
    datasource = VideoDatasource(
        paths,
        filesystem=filesystem,
        open_stream_args=arrow_open_stream_args,
        partition_filter=partition_filter,
        partitioning=partitioning,
        ignore_missing_paths=ignore_missing_paths,
        shuffle=shuffle,
        include_paths=include_paths,
        include_timestamps=include_timestamps,
        fps=fps,
        resize=resize,
        file_extensions=file_extensions,
    )
    return read_datasource(
        datasource,
        ray_remote_args=ray_remote_args,
        label_selector=label_selector,
        fallback_strategy=fallback_strategy,
        max_calls=max_calls,
        resources=resources,
        accelerator_type=accelerator_type,
        runtime_env=runtime_env,
        num_cpus=num_cpus,
        num_gpus=num_gpus,
        memory=memory,
        concurrency=concurrency,
        override_num_blocks=override_num_blocks,
    )


@PublicAPI(stability="alpha")
def read_zarr(
    path: str,
    *,
    filesystem: "pyarrow.fs.FileSystem | fsspec.spec.AbstractFileSystem | None" = None,
    chunk_shapes: dict[str, list] | list | None = None,
    array_paths: list[str] | None = None,
    allow_full_metadata_scan: bool = False,
    align_axis_0: bool = False,
    overlap: int = 0,
    concurrency: Optional[int] = None,
    override_num_blocks: Optional[int] = None,
    num_cpus: Optional[float] = None,
    num_gpus: Optional[float] = None,
    memory: Optional[float] = None,
    # Advanced Ray remote parameters
    label_selector: Optional[Dict[str, str]] = None,
    fallback_strategy: Optional[List[Dict[str, Any]]] = None,
    max_calls: Optional[int] = None,
    resources: Optional[Dict[str, float]] = None,
    accelerator_type: Optional[str] = None,
    runtime_env: Optional[Dict[str, Any]] = None,
    ray_remote_args: Optional[Dict[str, Any]] = None,
):
    """Creates a :class:`~ray.data.Dataset` from a Zarr v2 store.

    .. warning::

        Arrays whose metadata declares the numcodecs ``pickle`` codec are
        refused, because decoding them unpickles chunk bytes from the store,
        which can execute arbitrary code. Set
        ``RAY_DATA_AUTOLOAD_PICKLE_OBJECT_SCALAR=1`` on all nodes only for
        stores you trust.

    **Output schemas.** ``read_zarr`` produces one of two schemas, selected by
    ``align_axis_0``: long-form or wide-form.

    *Long-form* (default) -- each output row is one chunk of one array, with
    columns:

    * ``array`` -- the array's path in the store.
    * ``chunk_index`` -- the N-D index of the chunk in its array's chunk grid.
    * ``chunk_slices`` -- per-axis ``(start, stop)`` of the chunk in the
      array's coordinate space.
    * ``chunk`` -- the chunk's data at its natural shape.

    Arrays read in the same call need not share any dimension -- different
    ranks, shapes, dtypes, and native chunk sizes coexist as separate rows.

    .. note::

        In long-form the ``chunk`` column is a tensor, and tensors of different
        rank or dtype can't be combined into one batch. Consume long-form per
        array (filter on the ``array`` column first), or -- when arrays are
        row-aligned (share ``shape[0]``) -- use ``align_axis_0=True`` so each
        array becomes its own column, which is batch-safe.

    *Aligned wide-form* (``align_axis_0=True``) -- each row is one axis-0 chunk
    shared across the selected arrays, with columns:

    * ``t_start``, ``t_stop`` (the global axis-0 range of the row).
    * one column per selected array, holding that array's
      ``[t_start:t_stop, ...]`` slice.

    All selected arrays must share ``shape[0]`` and resolve to the same axis-0
    chunk size (after any ``chunk_shapes`` override). Use ``array_paths`` to
    choose which arrays participate -- ``align_axis_0`` itself doesn't filter.

    **Selecting arrays and metadata discovery.** By default ``read_zarr`` reads
    every array it discovers. Pass ``array_paths`` to read a subset. Discovery
    follows these rules:

    * If the store has consolidated ``.zmetadata``, it's the canonical array
      list (filtered by ``array_paths`` if given). This is the fast path.
    * Otherwise, if ``array_paths`` is given, each requested array's metadata
      is read directly -- no ``.zmetadata`` required.
    * Otherwise, if ``allow_full_metadata_scan=True``, the store is recursively
      scanned for arrays. This can be slow or costly on large remote stores, so
      it's off by default; prefer consolidating metadata with
      ``zarr.consolidate_metadata`` ahead of time.

    **Controlling chunk size.** Zarr stores are often chunked finely (for
    example one image per chunk). Use ``chunk_shapes`` to re-tile the leading
    axes at read time, coarsening (or refining) the granularity at which
    reading happens. This doesn't affect downstream batch sizes and is internal
    to the read; finely chunked reading can hurt performance. A sequence
    applies as a shared prefix across all selected arrays, overriding the
    leading axes and keeping trailing axes native (``chunk_shapes=[16]`` turns
    native chunks ``(1, 224, 224, 3)`` into ``(16, 224, 224, 3)`` and ``(50,)``
    into ``(16,)``); a dict overrides per array, and arrays absent from it keep
    native chunks.

    **Reading row-aligned arrays.** When arrays share an axis-0 (for example a
    timestep axis), ``align_axis_0=True`` co-iterates them as the wide-form
    schema -- one row per axis-0 chunk, one column per array. For
    sliding-window pipelines, ``overlap`` extends each row's per-array data
    forward by ``N`` timesteps from the next row's range (clipped at the end of
    the store). With ``overlap=K-1``, any window of length ``K`` that starts in
    a row's owned ``[t_start, t_stop)`` fits entirely within that row's slice.

    **Custom codecs.** Stores compressed with non-stdlib codecs (for example
    ``imagecodecs`` JPEG-XL) need the codec package imported and registered
    *in every Ray worker*, not just the driver process. Register it with a
    ``worker_process_setup_hook`` -- pass an importable callable or its dotted
    path (a string is interpreted as an import path, not as a string of code)::

        ray.init(runtime_env={
            "worker_process_setup_hook": "imagecodecs.numcodecs.register_codecs",
        })

    **Array attributes (.zattrs).** ``read_zarr`` doesn't surface each array's
    ``.zattrs`` (Zarr user attributes) in the row schema -- they're invariant
    per array, so repeating them on every row would just bloat the output. Read
    them separately (for example with the ``zarr`` package) if your job needs
    them.

    Examples:
        Read every array at its native chunking (long-form, one row per chunk):

        >>> import ray
        >>> ds = ray.data.read_zarr(  # doctest: +SKIP
        ...     "s3://anonymous@ray-example-data/mnist-tiny.zarr",
        ... )

        Aligned read -- paired ``(images, labels)`` per row; ``align_axis_0``
        requires all selected arrays to share ``shape[0]``:

        >>> ds = ray.data.read_zarr(  # doctest: +SKIP
        ...     "s3://anonymous@ray-example-data/mnist-tiny.zarr",
        ...     align_axis_0=True,
        ...     chunk_shapes=[50],
        ... )

        Coarsen every array's leading axis to 16-element chunks:

        >>> ds = ray.data.read_zarr(  # doctest: +SKIP
        ...     "s3://anonymous@ray-example-data/mnist-tiny.zarr",
        ...     chunk_shapes=[16],
        ... )

        Per-array chunk overrides -- re-tile only the selected arrays:

        >>> ds = ray.data.read_zarr(  # doctest: +SKIP
        ...     "s3://anonymous@ray-example-data/mnist-tiny.zarr",
        ...     chunk_shapes={"images": [50], "labels": [50]},
        ... )

    Args:
        path: Path to the Zarr v2 store.
        filesystem: The filesystem
            implementation to read from. PyArrow filesystems are specified in the
            `pyarrow docs <https://arrow.apache.org/docs/python/api/\
            filesystems.html#filesystem-implementations>`_. Specify this parameter if
            you need to provide specific configurations to the filesystem. By default,
            the filesystem is automatically selected based on the scheme of the paths.
            For example, if the path begins with ``s3://``, the `S3FileSystem` is used.
            Also acceptsan :class:`fsspec.spec.AbstractFileSystem`.
            pyarrow filesystems are wrapped internally with
            :class:`fsspec.implementations.arrow.ArrowFSWrapper`
        chunk_shapes: Optional re-tiling of the leading chunk axes at read
            time. Either a sequence applied as a shared prefix across all
            selected arrays (trailing axes keep native chunks), or a dict of
            per-array prefixes (arrays absent from it keep native chunks). An
            override may not exceed its target array's rank. Defaults to native
            chunks.
        array_paths: Optional list of array paths within the Zarr store to
            read. If unspecified, all arrays discovered in the store are
            included.
        allow_full_metadata_scan: If ``True``, recursively scan the store for
            ``.zarray`` files when ``array_paths`` is unspecified and
            ``.zmetadata`` is missing. This may be slow or expensive for large
            remote stores, so it is disabled by default.
        align_axis_0: If ``True``, emit the wide-form schema: one row per
            axis-0 chunk with one column per selected array, plus ``t_start``
            and ``t_stop`` columns naming the global axis-0 range. All selected
            arrays must share ``shape[0]`` and resolve to the same effective
            axis-0 chunk size after ``chunk_shapes`` resolution. Defaults to
            ``False`` (long-form, one chunk per row).
        overlap: The number of additional axis-0 timesteps to extend each
            row's per-array data forward by, clipped at the store end, for
            sliding-window pipelines. Only valid with ``align_axis_0=True``.
            Defaults to ``0``.
        concurrency: The maximum number of Ray tasks to run concurrently. Set this
            to control number of tasks to run concurrently. This doesn't change the
            total number of tasks run or the total number of output blocks. By default,
            concurrency is dynamically decided based on the available resources.
        override_num_blocks: Override the number of output blocks from all read tasks.
            By default, the number of output blocks is dynamically decided based on
            input data size and available resources. You shouldn't manually set this
            value in most cases.
        num_cpus: The number of CPUs to reserve for each parallel read worker.
        num_gpus: The number of GPUs to reserve for each parallel read worker. For
            example, specify `num_gpus=1` to request 1 GPU for each parallel read
            worker.
        memory: The heap memory in bytes to reserve for each parallel read worker.
        label_selector: Labels required on the node where each read task runs.
        fallback_strategy: Alternative label requirements that Ray tries in order if
            ``label_selector`` can't be satisfied.
        max_calls: The maximum number of read tasks a worker runs before exiting.
        resources: Custom resources to reserve for each read task, expressed as a
            mapping from resource name to quantity.
        accelerator_type: The accelerator type required for each read task.
        runtime_env: The runtime environment to use for each read task.
        ray_remote_args: Additional options passed to :func:`ray.remote` for each read
            task. This argument is deprecated and will be removed in Ray 2.64. Use the
            named remote parameters instead.

    Returns:
        A :class:`~ray.data.Dataset` of long-form chunk rows by default
        (``array``, ``chunk_index``, ``chunk_slices``, ``chunk``), or
        wide-form aligned rows (``t_start``, ``t_stop``, plus one column
        per aligned array) when ``align_axis_0`` is set.
    """
    datasource = ZarrV2Datasource(
        path=path,
        filesystem=filesystem,
        chunk_shapes=chunk_shapes,
        array_paths=array_paths,
        allow_full_metadata_scan=allow_full_metadata_scan,
        align_axis_0=align_axis_0,
        overlap=overlap,
    )
    return read_datasource(
        datasource,
        ray_remote_args=ray_remote_args,
        label_selector=label_selector,
        fallback_strategy=fallback_strategy,
        max_calls=max_calls,
        resources=resources,
        accelerator_type=accelerator_type,
        runtime_env=runtime_env,
        num_cpus=num_cpus,
        num_gpus=num_gpus,
        memory=memory,
        concurrency=concurrency,
        override_num_blocks=override_num_blocks,
    )


@PublicAPI(stability="alpha")
def read_mongo(
    uri: str,
    database: str,
    collection: str,
    *,
    pipeline: Optional[List[Dict]] = None,
    schema: Optional["pymongoarrow.api.Schema"] = None,
    parallelism: int = -1,
    num_cpus: Optional[float] = None,
    num_gpus: Optional[float] = None,
    memory: Optional[float] = None,
    concurrency: Optional[int] = None,
    override_num_blocks: Optional[int] = None,
    # Advanced Ray remote parameters
    label_selector: Optional[Dict[str, str]] = None,
    fallback_strategy: Optional[List[Dict[str, Any]]] = None,
    max_calls: Optional[int] = None,
    resources: Optional[Dict[str, float]] = None,
    accelerator_type: Optional[str] = None,
    runtime_env: Optional[Dict[str, Any]] = None,
    ray_remote_args: Dict[str, Any] = None,
    **mongo_args,
) -> Dataset:
    """Create a :class:`~ray.data.Dataset` from a MongoDB database.

    The data to read from is specified via the ``uri``, ``database`` and ``collection``
    of the MongoDB. The dataset is created from the results of executing
    ``pipeline`` against the ``collection``. If ``pipeline`` is None, the entire
    ``collection`` is read.

    .. tip::

        For more details about these MongoDB concepts, see the following:
        - URI: https://www.mongodb.com/docs/manual/reference/connection-string/
        - Database and Collection: https://www.mongodb.com/docs/manual/core/databases-and-collections/
        - Pipeline: https://www.mongodb.com/docs/manual/core/aggregation-pipeline/

    To read the MongoDB in parallel, the execution of the pipeline is run on partitions
    of the collection, with a Ray read task to handle a partition. Partitions are
    created in an attempt to evenly distribute the documents into the specified number
    of partitions. The number of partitions is determined by ``parallelism`` which can
    be requested from this interface or automatically chosen if unspecified (see the
    ``parallelism`` arg below).

    Examples:
        >>> import ray
        >>> from pymongoarrow.api import Schema # doctest: +SKIP
        >>> ds = ray.data.read_mongo( # doctest: +SKIP
        ...     uri="mongodb://username:password@mongodb0.example.com:27017/?authSource=admin", # noqa: E501
        ...     database="my_db",
        ...     collection="my_collection",
        ...     pipeline=[{"$match": {"col2": {"$gte": 0, "$lt": 100}}}, {"$sort": "sort_field"}], # noqa: E501
        ...     schema=Schema({"col1": pa.string(), "col2": pa.int64()}),
        ...     override_num_blocks=10,
        ... )

    Args:
        uri: The URI of the source MongoDB where the dataset is
            read from. For the URI format, see details in the `MongoDB docs <https:/\
                /www.mongodb.com/docs/manual/reference/connection-string/>`_.
        database: The name of the database hosted in the MongoDB. This database
            must exist otherwise ValueError is raised.
        collection: The name of the collection in the database. This collection
            must exist otherwise ValueError is raised.
        pipeline: A `MongoDB pipeline <https://www.mongodb.com/docs/manual/core\
            /aggregation-pipeline/>`_, which is executed on the given collection
            with results used to create Dataset. If None, the entire collection will
            be read.
        schema: The schema used to read the collection. If None, it'll be inferred from
            the results of pipeline.
        parallelism: This argument is deprecated. Use ``override_num_blocks`` argument.
        num_cpus: The number of CPUs to reserve for each parallel read worker.
        num_gpus: The number of GPUs to reserve for each parallel read worker. For
            example, specify `num_gpus=1` to request 1 GPU for each parallel read
            worker.
        memory: The heap memory in bytes to reserve for each parallel read worker.
        concurrency: The maximum number of Ray tasks to run concurrently. Set this
            to control number of tasks to run concurrently. This doesn't change the
            total number of tasks run or the total number of output blocks. By default,
            concurrency is dynamically decided based on the available resources.
        override_num_blocks: Override the number of output blocks from all read tasks.
            By default, the number of output blocks is dynamically decided based on
            input data size and available resources. You shouldn't manually set this
            value in most cases.
        label_selector: Labels required on the node where each read task runs.
        fallback_strategy: Alternative label requirements that Ray tries in order if
            ``label_selector`` can't be satisfied.
        max_calls: The maximum number of read tasks a worker runs before exiting.
        resources: Custom resources to reserve for each read task, expressed as a
            mapping from resource name to quantity.
        accelerator_type: The accelerator type required for each read task.
        runtime_env: The runtime environment to use for each read task.
        ray_remote_args: Additional options passed to :func:`ray.remote` for each read
            task. This argument is deprecated and will be removed in Ray 2.64. Use the
            named remote parameters instead.
        **mongo_args: kwargs passed to `aggregate_arrow_all() <https://mongo-arrow\
            .readthedocs.io/en/latest/api/api.html#pymongoarrow.api\
            aggregate_arrow_all>`_ in pymongoarrow in producing
            Arrow-formatted results.

    Returns:
        :class:`~ray.data.Dataset` producing rows from the results of executing the pipeline on the specified MongoDB collection.

    Raises:
        ValueError: if ``database`` doesn't exist.
        ValueError: if ``collection`` doesn't exist.
    """
    datasource = MongoDatasource(
        uri=uri,
        database=database,
        collection=collection,
        pipeline=pipeline,
        schema=schema,
        **mongo_args,
    )
    return read_datasource(
        datasource,
        num_cpus=num_cpus,
        num_gpus=num_gpus,
        memory=memory,
        parallelism=parallelism,
        ray_remote_args=ray_remote_args,
        label_selector=label_selector,
        fallback_strategy=fallback_strategy,
        max_calls=max_calls,
        resources=resources,
        accelerator_type=accelerator_type,
        runtime_env=runtime_env,
        concurrency=concurrency,
        override_num_blocks=override_num_blocks,
    )


@PublicAPI(stability="alpha")
def read_bigquery(
    project_id: str,
    dataset: Optional[str] = None,
    query: Optional[str] = None,
    *,
    parallelism: int = -1,
    num_cpus: Optional[float] = None,
    num_gpus: Optional[float] = None,
    memory: Optional[float] = None,
    concurrency: Optional[int] = None,
    override_num_blocks: Optional[int] = None,
    # Advanced Ray remote parameters
    label_selector: Optional[Dict[str, str]] = None,
    fallback_strategy: Optional[List[Dict[str, Any]]] = None,
    max_calls: Optional[int] = None,
    resources: Optional[Dict[str, float]] = None,
    accelerator_type: Optional[str] = None,
    runtime_env: Optional[Dict[str, Any]] = None,
    ray_remote_args: Dict[str, Any] = None,
) -> Dataset:
    """Create a dataset from BigQuery.

    The data to read from is specified via the ``project_id``, ``dataset``
    and/or ``query`` parameters. The dataset is created from the results of
    executing ``query`` if a query is provided. Otherwise, the entire
    ``dataset`` is read.

    For more information about BigQuery, see the following concepts:

    - Project id: `Creating and Managing Projects <https://cloud.google.com/resource-manager/docs/creating-managing-projects>`_

    - Dataset: `Datasets Intro <https://cloud.google.com/bigquery/docs/datasets-intro>`_

    - Query: `Query Syntax <https://cloud.google.com/bigquery/docs/reference/standard-sql/query-syntax>`_

    This method uses the BigQuery Storage Read API which reads in parallel,
    with a Ray read task to handle each stream. The number of streams is
    determined by ``parallelism`` which can be requested from this interface
    or automatically chosen if unspecified (see the ``parallelism`` arg below).

    .. warning::
        The maximum query response size is 10GB.

    Examples:
        >>> import ray  # doctest: +SKIP_EXAMPLE
        >>> # Users will need to authenticate beforehand (https://cloud.google.com/sdk/gcloud/reference/auth/login)
        >>> ds = ray.data.read_bigquery(
        ...     project_id="my_project",
        ...     query="SELECT * FROM `bigquery-public-data.samples.gsod` LIMIT 1000",
        ... )

    Args:
        project_id: The name of the associated Google Cloud Project that hosts the dataset to read.
            For more information, see `Creating and Managing Projects <https://cloud.google.com/resource-manager/docs/creating-managing-projects>`_.
        dataset: The name of the dataset hosted in BigQuery in the format of ``dataset_id.table_id``.
            Both the dataset_id and table_id must exist otherwise an exception will be raised.
        query: The SQL query to execute. `query` and `dataset` are mutually exclusive.
            If `query` is provided, the query result is read as the dataset.
        parallelism: This argument is deprecated. Use ``override_num_blocks`` argument.
        num_cpus: The number of CPUs to reserve for each parallel read worker.
        num_gpus: The number of GPUs to reserve for each parallel read worker. For
            example, specify `num_gpus=1` to request 1 GPU for each parallel read
            worker.
        memory: The heap memory in bytes to reserve for each parallel read worker.
        concurrency: The maximum number of Ray tasks to run concurrently. Set this
            to control number of tasks to run concurrently. This doesn't change the
            total number of tasks run or the total number of output blocks. By default,
            concurrency is dynamically decided based on the available resources.
        override_num_blocks: Override the number of output blocks from all read tasks.
            By default, the number of output blocks is dynamically decided based on
            input data size and available resources. You shouldn't manually set this
            value in most cases.

        label_selector: Labels required on the node where each read task runs.
        fallback_strategy: Alternative label requirements that Ray tries in order if
            ``label_selector`` can't be satisfied.
        max_calls: The maximum number of read tasks a worker runs before exiting.
        resources: Custom resources to reserve for each read task, expressed as a
            mapping from resource name to quantity.
        accelerator_type: The accelerator type required for each read task.
        runtime_env: The runtime environment to use for each read task.
        ray_remote_args: Additional options passed to :func:`ray.remote` for each read
            task. This argument is deprecated and will be removed in Ray 2.64. Use the
            named remote parameters instead.
    Returns:
        Dataset producing rows from the results of executing the query (or reading the entire dataset)
        on the specified BigQuery dataset.
    """  # noqa: E501
    datasource = BigQueryDatasource(project_id=project_id, dataset=dataset, query=query)
    return read_datasource(
        datasource,
        num_cpus=num_cpus,
        num_gpus=num_gpus,
        memory=memory,
        parallelism=parallelism,
        ray_remote_args=ray_remote_args,
        label_selector=label_selector,
        fallback_strategy=fallback_strategy,
        max_calls=max_calls,
        resources=resources,
        accelerator_type=accelerator_type,
        runtime_env=runtime_env,
        concurrency=concurrency,
        override_num_blocks=override_num_blocks,
    )


@PublicAPI
def read_parquet(
    paths: Union[str, List[str]],
    *,
    filesystem: Optional["pyarrow.fs.FileSystem"] = None,
    catalog: Optional["Catalog"] = None,
    columns: Optional[List[str]] = None,
    parallelism: int = -1,
    num_cpus: Optional[float] = None,
    num_gpus: Optional[float] = None,
    memory: Optional[float] = None,
    tensor_column_schema: Optional[TensorColumnSchema] = None,
    partition_filter: Optional[PathPartitionFilter] = None,
    partitioning: Optional[Partitioning] = Partitioning("hive"),
    merge_schema: bool = False,
    shuffle: Optional[Union[Literal["files"], FileShuffleConfig]] = None,
    include_paths: Union[bool, str] = False,
    include_row_hash: bool = False,
    file_extensions: Optional[List[str]] = ParquetDatasource._FILE_EXTENSIONS,
    ignore_missing_paths: bool = False,
    skip_paths: Optional[Union[str, List[str]]] = None,
    concurrency: Optional[int] = None,
    override_num_blocks: Optional[int] = None,
    # Advanced Ray remote parameters
    label_selector: Optional[Dict[str, str]] = None,
    fallback_strategy: Optional[List[Dict[str, Any]]] = None,
    max_calls: Optional[int] = None,
    resources: Optional[Dict[str, float]] = None,
    accelerator_type: Optional[str] = None,
    runtime_env: Optional[Dict[str, Any]] = None,
    ray_remote_args: Dict[str, Any] = None,
    **arrow_parquet_args,
) -> Dataset:
    """Creates a :class:`~ray.data.Dataset` from parquet files.


    Examples:
        Read a file in remote storage.

        >>> import ray
        >>> ds = ray.data.read_parquet("s3://anonymous@ray-example-data/iris.parquet")
        >>> ds.schema()
        Column        Type
        ------        ----
        sepal.length  double
        sepal.width   double
        petal.length  double
        petal.width   double
        variety       string

        Read a directory in remote storage.

        >>> ds = ray.data.read_parquet("s3://anonymous@ray-example-data/iris-parquet/")

        Read multiple local files.

        >>> ray.data.read_parquet(
        ...    ["local:///path/to/file1", "local:///path/to/file2"]) # doctest: +SKIP

        Specify a schema for the parquet file.

        >>> import pyarrow as pa
        >>> fields = [("sepal.length", pa.float32()),
        ...           ("sepal.width", pa.float32()),
        ...           ("petal.length", pa.float32()),
        ...           ("petal.width", pa.float32()),
        ...           ("variety", pa.string())]
        >>> ds = ray.data.read_parquet("s3://anonymous@ray-example-data/iris.parquet",
        ...     schema=pa.schema(fields))
        >>> ds.schema()
        Column        Type
        ------        ----
        sepal.length  float
        sepal.width   float
        petal.length  float
        petal.width   float
        variety       string

        The Parquet reader also supports projection and filter pushdown, allowing column
        selection and row filtering to be pushed down to the file scan.

        >>> from ray.data.expressions import col, lit
        >>> # Create a Dataset by reading a Parquet file, with column selection and
        >>> # row filtering pushed down to the file scan.
        >>> ds = (
        ...     ray.data.read_parquet(
        ...         "s3://anonymous@ray-example-data/iris.parquet",
        ...     )
        ...     .filter(expr=col("sepal.length") > lit(5.0))
        ...     .select_columns(["sepal.length", "variety"])
        ... )
        >>> ds.show(2)
        {'sepal.length': 5.1, 'variety': 'Setosa'}
        {'sepal.length': 5.4, 'variety': 'Setosa'}

        For further arguments you can pass to PyArrow as a keyword argument, see the
        `PyArrow API reference <https://arrow.apache.org/docs/python/generated/\
        pyarrow.dataset.Scanner.html#pyarrow.dataset.Scanner.from_fragment>`_.

    Args:
        paths: A single file path, directory, a list of file paths, or a table name
            (when used with ``catalog``). Multiple directories/tables are not supported.
        filesystem: The PyArrow filesystem
            implementation to read from. These filesystems are specified in the
            `pyarrow docs <https://arrow.apache.org/docs/python/api/\
            filesystems.html#filesystem-implementations>`_. Specify this parameter if
            you need to provide specific configurations to the filesystem. By default,
            the filesystem is automatically selected based on the scheme of the paths.
            For example, if the path begins with ``s3://``, the ``S3FileSystem`` is
            used. If ``None``, this function uses a system-chosen implementation.
        catalog: An optional :class:`~ray.data.Catalog` (e.g.
            :class:`~ray.data.DatabricksUnityCatalog`) used to authenticate access.
            When provided, ``paths`` is interpreted as a catalog table identifier
            (e.g. ``"catalog.schema.table"``) rather than a filesystem path, and
            the catalog resolves the physical location and credentials.
        columns: A list of column names to read. Only the specified columns are
            read during the file scan. Deprecated — use
            :meth:`~ray.data.Dataset.select_columns` on the returned dataset
            instead. To downselect when ``include_paths`` or
            ``include_row_hash`` is enabled, list the synthetic path column
            (``'path'`` by default) and/or ``'row_hash'`` explicitly in your
            ``select_columns([...])`` call to retain them.
        parallelism: This argument is deprecated. Use ``override_num_blocks`` argument.
        num_cpus: The number of CPUs to reserve for each parallel read worker.
        num_gpus: The number of GPUs to reserve for each parallel read worker. For
            example, specify `num_gpus=1` to request 1 GPU for each parallel read
            worker.
        memory: The heap memory in bytes to reserve for each parallel read worker.
        tensor_column_schema: A dict of column name to PyArrow dtype and shape
            mappings for converting a Parquet column containing serialized
            tensors (ndarrays) as their elements to PyArrow tensors. This function
            assumes that the tensors are serialized in the raw
            NumPy array format in C-contiguous order (e.g., via
            `arr.tobytes()`).
        partition_filter: A
            :class:`~ray.data.datasource.partitioning.PathPartitionFilter`. Use
            with a custom callback to read only selected partitions of a dataset.
        partitioning: A :class:`~ray.data.datasource.partitioning.Partitioning` object
            that describes how paths are organized. Defaults to HIVE partitioning.
        merge_schema: If ``True``, infer the schema from every eligible Parquet
            file before returning the Dataset. Defaults to ``False``, which
            infers from up to 16 files. Requires the V2 datasource and cannot be
            combined with an explicit ``schema``. See the notes below for cost
            and file-discovery behavior.
        shuffle: If setting to "files", randomly shuffle input files order before read.
            If setting to :class:`~ray.data.FileShuffleConfig`, you can pass a seed to
            shuffle the input files. Defaults to not shuffle with ``None``.
        include_paths: If ``True``, include each file's path in the ``'path'``
            column. With DataSourceV2, pass a nonempty string to use it as the
            column name instead. Empty and reserved names raise ``ValueError``; a
            nonempty string with DataSourceV1 raises ``NotImplementedError``.
            ``False`` omits the path column. The path column overwrites a
            same-named file column. For an unpartitioned
            file, ``include_paths="source_file"`` preserves an existing
            ``'path'`` column and stores file paths in ``'source_file'``. A
            custom name other than ``'path'`` raises ``ValueError`` if it
            matches a path-derived partition column or ``'row_hash'`` when
            ``include_row_hash=True``. An enabled checkpoint generated ID
            column must have a distinct name; a collision raises
            ``InvalidCheckpointingConfig`` when the execution plan is built.
            To downselect to fewer columns, use
            :meth:`~ray.data.Dataset.select_columns` and
            include the chosen path column name explicitly to retain it.
        include_row_hash: If ``True``, include a deterministic hash for each row.
            The hash is a uint64 computed from the source file path and the row's
            output position, making it reproducible across repeated reads of the
            same data with the same pipeline configuration. Stored in the
            ``'row_hash'`` column. If a column named ``'row_hash'`` already
            exists in the file, it will be overwritten. To downselect to fewer
            columns, use :meth:`~ray.data.Dataset.select_columns` on the
            returned dataset and include ``'row_hash'`` explicitly in the list
            to retain it.
        file_extensions: A list of file extensions to filter files by.
        ignore_missing_paths: If "True", ignores any file/directory paths in "paths"
            that are not found. This only tolerates paths that are already missing
            when the files are listed.
        skip_paths: A path, or list of paths, to exclude from the read. Any
            listed or expanded file whose path matches an entry is skipped,
            whether or not it exists. Use this to deterministically drop
            known-bad paths (e.g. from a manifest diff) without paying to read
            them. Composes with ``ignore_missing_paths``.
        concurrency: The maximum number of Ray tasks to run concurrently. Set this
            to control number of tasks to run concurrently. This doesn't change the
            total number of tasks run or the total number of output blocks. By default,
            concurrency is dynamically decided based on the available resources.
        override_num_blocks: Override the number of output blocks from all read tasks.
            By default, the number of output blocks is dynamically decided based on
            input data size and available resources. You shouldn't manually set this
            value in most cases.
        label_selector: Labels required on the node where each read task runs.
        fallback_strategy: Alternative label requirements that Ray tries in order if
            ``label_selector`` can't be satisfied.
        max_calls: The maximum number of read tasks a worker runs before exiting.
        resources: Custom resources to reserve for each read task, expressed as a
            mapping from resource name to quantity.
        accelerator_type: The accelerator type required for each read task.
        runtime_env: The runtime environment to use for each read task.
        ray_remote_args: Additional options passed to :func:`ray.remote` for each read
            task. This argument is deprecated and will be removed in Ray 2.64. Use the
            named remote parameters instead.
        **arrow_parquet_args: Other parquet read options to pass to PyArrow. For the full
            set of arguments, see the `PyArrow API <https://arrow.apache.org/docs/\
                python/generated/pyarrow.dataset.Scanner.html\
                    #pyarrow.dataset.Scanner.from_fragment>`_

    Returns:
        :class:`~ray.data.Dataset` producing records read from the specified parquet
        files.

    .. note::

        ``merge_schema=True`` lists all eligible files and reads every footer during
        planning, which can be expensive for large or remote datasets. Larger
        eligible reads distribute schema I/O across Ray tasks. A plain count may
        use row counts recorded during planning. Input files must remain stable:
        files changed or removed after planning may not be reflected in count.
        Other counts and row-group indexing read footer metadata during execution.
        With more than 10,000 candidate files, the reader warns before schema
        merging. Retained path and size metadata adds O(files) data to serialized
        lineage.

        The Dataset retains those candidate paths across actions. Files appended
        after discovery aren't included. Concurrent directory traversal isn't an
        atomic snapshot, and replacing a file at the same path is outside this
        guarantee.

    .. tip::

        If you're reading large Parquet files and getting out-of-memory errors, try
        setting ``ray.data.DataContext.get_current().isolate_read_workers = True``.

        Parquet reads can allocate lots of heap memory because of issues like
        https://github.com/apache/arrow/issues/39808. Since Ray Data re-uses workers
        for different operators, downstream tasks can look like they're using too much
        memory when they're not. By setting ``isolate_read_workers``, Ray Data ensures
        downstream tasks run on distinct workers without memory bloat.

        The tradeoff is that you might see a performance regression if Ray needs to
        restart more workers.
    """
    _validate_shuffle_arg(shuffle)

    if catalog is not None:
        if not isinstance(paths, str):
            raise ValueError("Specifying multiple table identifiers is not supported.")

        from ray.data.catalog import ReaderFormat

        resolved = catalog.resolve(paths, reader=ReaderFormat.PARQUET)
        paths = resolved.path
        if resolved.filesystem is not None:
            if filesystem is not None:
                logger.warning(
                    "Both `filesystem` and `catalog` were specified. Overriding "
                    "the provided `filesystem` with the catalog-resolved "
                    "credentials."
                )
            filesystem = resolved.filesystem

    # Check for deprecated filter parameter
    if "filter" in arrow_parquet_args:
        warnings.warn(
            "The `filter` argument is deprecated and will not be supported in a future release. "
            "Use `dataset.filter(expr=expr)` instead to filter rows.",
            DeprecationWarning,
            stacklevel=2,
        )

    # Tensor decoding is a known transform of just the declared tensor
    # columns. If a caller also supplies a custom block UDF, its effects are
    # unknown and the read operator must retain the full predicate barrier.
    block_udf_modified_columns = (
        set(tensor_column_schema)
        if tensor_column_schema is not None
        and arrow_parquet_args.get("_block_udf") is None
        else None
    )
    arrow_parquet_args = _resolve_parquet_args(
        tensor_column_schema,
        **arrow_parquet_args,
    )

    dataset_kwargs = arrow_parquet_args.pop("dataset_kwargs", None)
    _block_udf = arrow_parquet_args.pop("_block_udf", None)
    schema = arrow_parquet_args.pop("schema", None)

    ctx = DataContext.get_current()
    if isinstance(include_paths, str):
        if not include_paths:
            raise ValueError("`include_paths` column name must be nonempty.")
        if not ctx.use_datasource_v2:
            raise NotImplementedError(
                "A string `include_paths` column name requires DataSourceV2. "
                "Enable `DataContext.get_current().use_datasource_v2` or set "
                "`RAY_DATA_USE_DATASOURCE_V2=1` before importing Ray."
            )
        path_column_name = include_paths
    else:
        path_column_name = "path"

    if merge_schema and schema is not None:
        raise ValueError("`merge_schema=True` cannot be combined with `schema`.")
    if merge_schema and not ctx.use_datasource_v2:
        raise NotImplementedError(
            "`merge_schema=True` on `read_parquet` requires the V2 datasource. "
            "Enable it with `ray.data.DataContext.get_current().use_datasource_v2 = True` "
            "(or set RAY_DATA_USE_DATASOURCE_V2=1)."
        )
    if ctx.use_datasource_v2:
        # ``tensor_column_schema`` is folded into ``_block_udf`` by
        # ``_resolve_parquet_args`` above; passing that transform through
        # ``ReadFiles.block_udf`` covers both features.
        parquet_format_kwargs: dict = {}
        if dataset_kwargs:
            # V1 spread ``dataset_kwargs`` into ``pq.ParquetDataset(...)``;
            # V2 reads via ``pds.dataset`` per worker, so route the same
            # options through ``pds.ParquetFileFormat`` in
            # ``ParquetFileReader``. ``partitioning`` is set by Ray. Row
            # predicates belong in Ray (``Dataset.filter``): PyArrow's
            # ``pq.ParquetDataset`` uses ``filters``; ``pds.Scanner`` uses
            # ``filter`` — neither is accepted via ``dataset_kwargs``.
            warnings.warn(
                "`dataset_kwargs` on `read_parquet` is deprecated. Pass "
                "PyArrow Parquet options as top-level keyword arguments "
                "to `read_parquet` instead.",
                DeprecationWarning,
                stacklevel=2,
            )
            parquet_format_kwargs = dict(dataset_kwargs)
            if "partitioning" in parquet_format_kwargs:
                raise ValueError(
                    "The 'partitioning' parameter isn't supported in "
                    "'dataset_kwargs'. Use the top-level 'partitioning' "
                    "parameter instead."
                )
            if "filters" in parquet_format_kwargs or "filter" in parquet_format_kwargs:
                raise ValueError(
                    "Row filtering via 'filters' (pyarrow.parquet.ParquetDataset) "
                    "or 'filter' (pyarrow.dataset.Scanner) isn't supported in "
                    "'dataset_kwargs'. Use `.filter(expr=...)` on the returned "
                    "dataset instead."
                )
            # ``pq.ParquetDataset(read_dictionary=[...])`` maps to
            # ``pds.ParquetFileFormat(dictionary_columns=[...])``.
            if "read_dictionary" in parquet_format_kwargs:
                parquet_format_kwargs["dictionary_columns"] = parquet_format_kwargs.pop(
                    "read_dictionary"
                )
        select_columns_after_read: Optional[List[str]] = None
        if columns is not None:
            # ``list()`` below would split a bare string into characters.
            if isinstance(columns, str):
                raise TypeError("`columns` must be a list of strings.")
            # The deprecated ``columns=`` retains synthesized columns
            # implicitly, while ``select_columns([...])`` is literal. Append
            # their configured names to keep that behavior for the default
            # and custom path column names.
            select_columns_after_read = list(columns)
            if include_paths and path_column_name not in select_columns_after_read:
                select_columns_after_read.append(path_column_name)
            if include_row_hash and "row_hash" not in select_columns_after_read:
                select_columns_after_read.append("row_hash")
            warnings.warn(
                "`columns=` on `read_parquet` is deprecated. Use "
                "`ray.data.read_parquet(path).select_columns([...])` instead.",
                DeprecationWarning,
                stacklevel=2,
            )
        if "filter" in arrow_parquet_args:
            raise ValueError(
                "`filter=` on `read_parquet` is not supported. "
                "Use `ray.data.read_parquet(path).filter(expr=expr)` instead."
            )

        from ray.data._internal.datasource_v2.formats.parquet.parquet_datasource_v2 import (
            ParquetDatasourceV2,
        )

        datasource_v2 = ParquetDatasourceV2(
            paths=paths if isinstance(paths, list) else [paths],
            filesystem=filesystem,
            partitioning=partitioning,
            file_extensions=file_extensions,
            ignore_missing_paths=ignore_missing_paths,
            skip_paths=skip_paths,
            include_paths=include_paths,
            include_row_hash=include_row_hash,
            shuffle=shuffle,
            arrow_parquet_args=arrow_parquet_args,
            schema=schema,
            parquet_format_kwargs=parquet_format_kwargs,
        )
        ds = _read_datasource_v2(
            datasource_v2,
            parallelism=_get_num_output_blocks(parallelism, override_num_blocks),
            num_cpus=num_cpus,
            num_gpus=num_gpus,
            memory=memory,
            ray_remote_args=ray_remote_args,
            label_selector=label_selector,
            fallback_strategy=fallback_strategy,
            max_calls=max_calls,
            resources=resources,
            accelerator_type=accelerator_type,
            runtime_env=runtime_env,
            concurrency=concurrency,
            partition_filter=partition_filter,
            block_udf=_block_udf,
            block_udf_modified_columns=block_udf_modified_columns,
            sample_all_files_for_schema=merge_schema,
        )
        if select_columns_after_read is not None:
            ds = ds.select_columns(select_columns_after_read)
        return ds

    # ``ignore_missing_paths`` / ``skip_paths`` are only implemented on the V2
    # datasource path. Fail loudly rather than silently ignoring them on V1.
    # An empty ``skip_paths`` (``[]``) is a no-op, so only raise when the caller
    # actually requested one of these behaviors.
    if ignore_missing_paths or skip_paths:
        raise NotImplementedError(
            "`ignore_missing_paths` and `skip_paths` on `read_parquet` require "
            "the V2 datasource. Enable it with "
            "`ray.data.DataContext.get_current().use_datasource_v2 = True` "
            "(or set RAY_DATA_USE_DATASOURCE_V2=1)."
        )

    datasource = ParquetDatasource(
        paths,
        columns=columns,
        dataset_kwargs=dataset_kwargs,
        to_batch_kwargs=arrow_parquet_args,
        _block_udf=_block_udf,
        filesystem=filesystem,
        schema=schema,
        partition_filter=partition_filter,
        partitioning=partitioning,
        shuffle=shuffle,
        include_paths=include_paths,
        include_row_hash=include_row_hash,
        file_extensions=file_extensions,
    )
    return read_datasource(
        datasource,
        num_cpus=num_cpus,
        num_gpus=num_gpus,
        memory=memory,
        parallelism=parallelism,
        ray_remote_args=ray_remote_args,
        label_selector=label_selector,
        fallback_strategy=fallback_strategy,
        max_calls=max_calls,
        resources=resources,
        accelerator_type=accelerator_type,
        runtime_env=runtime_env,
        concurrency=concurrency,
        override_num_blocks=override_num_blocks,
    )


@PublicAPI(stability="beta")
def read_images(
    paths: Union[str, List[str]],
    *,
    filesystem: Optional["pyarrow.fs.FileSystem"] = None,
    parallelism: int = -1,
    num_cpus: Optional[float] = None,
    num_gpus: Optional[float] = None,
    memory: Optional[float] = None,
    arrow_open_file_args: Optional[Dict[str, Any]] = None,
    partition_filter: Optional[PathPartitionFilter] = None,
    partitioning: Partitioning = None,
    size: Optional[Tuple[int, int]] = None,
    mode: Optional[str] = None,
    include_paths: bool = False,
    ignore_missing_paths: bool = False,
    shuffle: Optional[Union[Literal["files"], FileShuffleConfig]] = None,
    file_extensions: Optional[List[str]] = ImageDatasource._FILE_EXTENSIONS,
    concurrency: Optional[int] = None,
    override_num_blocks: Optional[int] = None,
    # Advanced Ray remote parameters
    label_selector: Optional[Dict[str, str]] = None,
    fallback_strategy: Optional[List[Dict[str, Any]]] = None,
    max_calls: Optional[int] = None,
    resources: Optional[Dict[str, float]] = None,
    accelerator_type: Optional[str] = None,
    runtime_env: Optional[Dict[str, Any]] = None,
    ray_remote_args: Dict[str, Any] = None,
) -> Dataset:
    """Creates a :class:`~ray.data.Dataset` from image files.

    The column name defaults to "image".

    Examples:
        >>> import ray
        >>> path = "s3://anonymous@ray-example-data/batoidea/JPEGImages/"
        >>> ds = ray.data.read_images(path)
        >>> ds.schema()
        Column  Type
        ------  ----
        image   ArrowTensorTypeV2(shape=(32, 32, 3), dtype=uint8)

        If you need image file paths, set ``include_paths=True``.

        >>> ds = ray.data.read_images(path, include_paths=True)
        >>> ds.schema()
        Column  Type
        ------  ----
        image   ArrowTensorTypeV2(shape=(32, 32, 3), dtype=uint8)
        path    string
        >>> ds.take(1)[0]["path"]
        'ray-example-data/batoidea/JPEGImages/1.jpeg'

        If your images are arranged like:

        .. code::

            root/dog/xxx.png
            root/dog/xxy.png

            root/cat/123.png
            root/cat/nsdf3.png

        Then you can include the labels by specifying a
        :class:`~ray.data.datasource.partitioning.Partitioning`.

        >>> import ray
        >>> from ray.data.datasource.partitioning import Partitioning
        >>> root = "s3://anonymous@ray-example-data/image-datasets/dir-partitioned"
        >>> partitioning = Partitioning("dir", field_names=["class"], base_dir=root)
        >>> ds = ray.data.read_images(root, size=(224, 224), partitioning=partitioning)
        >>> ds.schema()
        Column  Type
        ------  ----
        image   ArrowTensorTypeV2(shape=(224, 224, 3), dtype=uint8)
        class   string

    Args:
        paths: A single file or directory, or a list of file or directory paths.
            A list of paths can contain both files and directories.
        filesystem: The pyarrow filesystem
            implementation to read from. These filesystems are specified in the
            `pyarrow docs <https://arrow.apache.org/docs/python/api/\
            filesystems.html#filesystem-implementations>`_. Specify this parameter if
            you need to provide specific configurations to the filesystem. By default,
            the filesystem is automatically selected based on the scheme of the paths.
            For example, if the path begins with ``s3://``, the `S3FileSystem` is used.
        parallelism: This argument is deprecated. Use ``override_num_blocks`` argument.
        num_cpus: The number of CPUs to reserve for each parallel read worker.
        num_gpus: The number of GPUs to reserve for each parallel read worker. For
            example, specify `num_gpus=1` to request 1 GPU for each parallel read
            worker.
        memory: The heap memory in bytes to reserve for each parallel read worker.
        arrow_open_file_args: kwargs passed to
            `pyarrow.fs.FileSystem.open_input_file <https://arrow.apache.org/docs/\
                python/generated/pyarrow.fs.FileSystem.html\
                    #pyarrow.fs.FileSystem.open_input_file>`_.
            when opening input files to read.
        partition_filter:  A
            :class:`~ray.data.datasource.partitioning.PathPartitionFilter`. Use
            with a custom callback to read only selected partitions of a dataset.
            By default, this filters out any file paths whose file extension does not
            match ``*.png``, ``*.jpg``, ``*.jpeg``, ``*.tiff``, ``*.bmp``, or ``*.gif``.
        partitioning: A :class:`~ray.data.datasource.partitioning.Partitioning` object
            that describes how paths are organized. Defaults to ``None``.
        size: The desired height and width of loaded images. If unspecified, images
            retain their original shape.
        mode: A `Pillow mode <https://pillow.readthedocs.io/en/stable/handbook/concepts\
            .html#modes>`_
            describing the desired type and depth of pixels. If unspecified, image
            modes are inferred by
            `Pillow <https://pillow.readthedocs.io/en/stable/index.html>`_.
        include_paths: If ``True``, include the path to each image. File paths are
            stored in the ``'path'`` column.
        ignore_missing_paths: If True, ignores any file/directory paths in ``paths``
            that are not found. Defaults to False.
        shuffle: If setting to "files", randomly shuffle input files order before read.
            If setting to :class:`~ray.data.FileShuffleConfig`, you can pass a seed to
            shuffle the input files. Defaults to not shuffle with ``None``.
        file_extensions: A list of file extensions to filter files by.
        concurrency: The maximum number of Ray tasks to run concurrently. Set this
            to control number of tasks to run concurrently. This doesn't change the
            total number of tasks run or the total number of output blocks. By default,
            concurrency is dynamically decided based on the available resources.
        override_num_blocks: Override the number of output blocks from all read tasks.
            By default, the number of output blocks is dynamically decided based on
            input data size and available resources. You shouldn't manually set this
            value in most cases.

        label_selector: Labels required on the node where each read task runs.
        fallback_strategy: Alternative label requirements that Ray tries in order if
            ``label_selector`` can't be satisfied.
        max_calls: The maximum number of read tasks a worker runs before exiting.
        resources: Custom resources to reserve for each read task, expressed as a
            mapping from resource name to quantity.
        accelerator_type: The accelerator type required for each read task.
        runtime_env: The runtime environment to use for each read task.
        ray_remote_args: Additional options passed to :func:`ray.remote` for each read
            task. This argument is deprecated and will be removed in Ray 2.64. Use the
            named remote parameters instead.
    Returns:
        A :class:`~ray.data.Dataset` producing tensors that represent the images at
        the specified paths. For information on working with tensors, read the
        :ref:`tensor data guide <working_with_tensors>`.

    Raises:
        ValueError: if ``size`` contains non-positive numbers.
        ValueError: if ``mode`` is unsupported.
    """

    datasource = ImageDatasource(
        paths,
        size=size,
        mode=mode,
        include_paths=include_paths,
        filesystem=filesystem,
        meta_provider=ImageFileMetadataProvider(),
        open_stream_args=arrow_open_file_args,
        partition_filter=partition_filter,
        partitioning=partitioning,
        ignore_missing_paths=ignore_missing_paths,
        shuffle=shuffle,
        file_extensions=file_extensions,
    )
    return read_datasource(
        datasource,
        num_cpus=num_cpus,
        num_gpus=num_gpus,
        memory=memory,
        parallelism=parallelism,
        ray_remote_args=ray_remote_args,
        label_selector=label_selector,
        fallback_strategy=fallback_strategy,
        max_calls=max_calls,
        resources=resources,
        accelerator_type=accelerator_type,
        runtime_env=runtime_env,
        concurrency=concurrency,
        override_num_blocks=override_num_blocks,
    )


@PublicAPI
def read_json(
    paths: Union[str, List[str]],
    *,
    lines: bool = False,
    filesystem: Optional["pyarrow.fs.FileSystem"] = None,
    parallelism: int = -1,
    num_cpus: Optional[float] = None,
    num_gpus: Optional[float] = None,
    memory: Optional[float] = None,
    arrow_open_stream_args: Optional[Dict[str, Any]] = None,
    partition_filter: Optional[PathPartitionFilter] = None,
    partitioning: Partitioning = Partitioning("hive"),
    include_paths: bool = False,
    ignore_missing_paths: bool = False,
    shuffle: Optional[Union[Literal["files"], FileShuffleConfig]] = None,
    file_extensions: Optional[List[str]] = JSON_FILE_EXTENSIONS,
    concurrency: Optional[int] = None,
    override_num_blocks: Optional[int] = None,
    # Advanced Ray remote parameters
    label_selector: Optional[Dict[str, str]] = None,
    fallback_strategy: Optional[List[Dict[str, Any]]] = None,
    max_calls: Optional[int] = None,
    resources: Optional[Dict[str, float]] = None,
    accelerator_type: Optional[str] = None,
    runtime_env: Optional[Dict[str, Any]] = None,
    ray_remote_args: Dict[str, Any] = None,
    **arrow_json_args,
) -> Dataset:
    """Creates a :class:`~ray.data.Dataset` from JSON and JSONL files.

    For JSON file, the whole file is read as one row.
    For JSONL file, each line of file is read as separate row.

    Note:
        The DataSourceV2 reader is selected through the ``use_datasource_v2``
        setting of :class:`~ray.data.context.DataContext`. It splits each large
        uncompressed JSON Lines file into byte ranges read by separate tasks:
        every such file when ``lines=True``, else only ``.jsonl`` files.

        With ``lines=False`` it parses with ``pyarrow.json``, inferring column
        types per piece, so a column of whole numbers early in a file and
        decimals later is int64 in some blocks and double in others. Pieces
        parse in parallel and each infers its own types, as V1 infers per file,
        so no piece waits on another to agree on a type. Pass
        ``parse_options=pyarrow.json.ParseOptions(explicit_schema=...)`` to pin
        the types. A ``.jsonl`` file is expected to hold newline-delimited JSON
        objects, one per line. A top-level JSON array, where the whole file is
        one array instead of one object per line, is read only from a small
        uncompressed ``.jsonl`` file; a compressed, unknown-size or split one
        raises.

        With ``lines=True`` it parses with ``pandas.read_json``, as V1 does,
        and produces pandas blocks, so the schema is known only once a block is
        read. Each pandas block infers its own types. Strings become timestamps
        only in columns named like dates, numeric strings become numbers, and
        integer columns with nulls become floats. Nested objects stay Python
        objects, and a line that is an array becomes a row with columns ``"0"``,
        ``"1"``, and so on.

        Files are listed once, before the read, and a large file is split by
        the sizes from that listing. Don't update or replace files while the
        dataset executes: a split file that grows is read only up to its listed
        size, and fails the read if that cuts its last line, a split file that
        shrinks fails the read, and a replacement of the same size goes
        unnoticed.

        It supports only ``compression`` and ``buffer_size`` in
        ``arrow_open_stream_args``, and only ``read_options`` and
        ``parse_options`` in ``**arrow_json_args``. Any other key raises a
        ``ValueError`` that lists the supported ones.

    Examples:
        Read a JSON file in remote storage.

        >>> import ray
        >>> ds = ray.data.read_json("s3://anonymous@ray-example-data/log.json")
        >>> ds.schema()
        Column     Type
        ------     ----
        timestamp  timestamp[...]
        size       int64

        Read a JSONL file in remote storage.

        >>> ds = ray.data.read_json("s3://anonymous@ray-example-data/train.jsonl", lines=True)
        >>> ds.schema()
        Column  Type
        ------  ----
        input   <class 'object'>

        Read multiple local files.

        >>> ray.data.read_json( # doctest: +SKIP
        ...    ["local:///path/to/file1", "local:///path/to/file2"])

        Read multiple directories.

        >>> ray.data.read_json( # doctest: +SKIP
        ...     ["s3://bucket/path1", "s3://bucket/path2"])

        By default, :meth:`~ray.data.read_json` parses
        `Hive-style partitions <https://athena.guide/articles/\
        hive-style-partitioning/>`_
        from file paths. If your data adheres to a different partitioning scheme, set
        the ``partitioning`` parameter.

        >>> ds = ray.data.read_json("s3://anonymous@ray-example-data/year=2022/month=09/sales.json")
        >>> ds.take(1)
        [{'order_number': 10107, 'quantity': 30, 'year': '2022', 'month': '09'}]

    Args:
        paths: A single file or directory, or a list of file or directory paths.
            A list of paths can contain both files and directories.
        lines: [Experimental] If ``True``, read files assuming line-delimited JSON.
            This mode doesn't support the ``filesystem``, ``arrow_open_stream_args``,
            or ``arrow_json_args`` parameters.
        filesystem: The PyArrow filesystem
            implementation to read from. These filesystems are specified in the
            `PyArrow docs <https://arrow.apache.org/docs/python/api/\
            filesystems.html#filesystem-implementations>`_. Specify this parameter if
            you need to provide specific configurations to the filesystem. By default,
            the filesystem is automatically selected based on the scheme of the paths.
            For example, if the path begins with ``s3://``, the `S3FileSystem` is used.
        parallelism: This argument is deprecated. Use ``override_num_blocks`` argument.
        num_cpus: The number of CPUs to reserve for each parallel read worker.
        num_gpus: The number of GPUs to reserve for each parallel read worker. For
            example, specify `num_gpus=1` to request 1 GPU for each parallel read
            worker.
        memory: The heap memory in bytes to reserve for each parallel read worker.
        arrow_open_stream_args: kwargs passed to
            `pyarrow.fs.FileSystem.open_input_file <https://arrow.apache.org/docs/\
                python/generated/pyarrow.fs.FileSystem.html\
                    #pyarrow.fs.FileSystem.open_input_stream>`_.
            when opening input files to read. The DataSourceV2 reader supports
            only ``compression``, the codec of every file, which overrides the
            codec inferred from the file extension, and ``buffer_size``, which
            applies to files read as a stream rather than in byte ranges.
            Other keys raise a
            ``ValueError``. Not supported with ``lines=True``.
        partition_filter: A
            :class:`~ray.data.datasource.partitioning.PathPartitionFilter`.
            Use with a custom callback to read only selected partitions of a
            dataset.
            By default, this filters out any file paths whose file extension does not
            match "*.json" or "*.jsonl".
        partitioning: A :class:`~ray.data.datasource.partitioning.Partitioning` object
            that describes how paths are organized. By default, this function parses
            `Hive-style partitions <https://athena.guide/articles/\
                hive-style-partitioning/>`_. The partition values from a file's path
            become columns. If the file also has a column with the same name, the
            path value must equal the file's values, or reading raises a
            ``ValueError``: ``country=US/a.jsonl`` with rows containing
            ``country=CA`` fails.
        include_paths: If ``True``, include the path to each file. File paths are
            stored in the ``'path'`` column.
        ignore_missing_paths: If True, ignores any file paths in ``paths`` that are not
            found. Defaults to False.
        shuffle: If setting to "files", randomly shuffle input files order before read.
            If setting to ``FileShuffleConfig``, you can pass a random seed to shuffle
            the input files, e.g. ``FileShuffleConfig(seed=42)``.
            Defaults to not shuffle with ``None``.
        file_extensions: A list of file extensions to filter files by.
        concurrency: The maximum number of Ray tasks to run concurrently. Set this
            to control number of tasks to run concurrently. This doesn't change the
            total number of tasks run or the total number of output blocks. By default,
            concurrency is dynamically decided based on the available resources.
        override_num_blocks: Override the number of output blocks from all read tasks.
            By default, the number of output blocks is dynamically decided based on
            input data size and available resources. You shouldn't manually set this
            value in most cases.
        label_selector: Labels required on the node where each read task runs.
        fallback_strategy: Alternative label requirements that Ray tries in order if
            ``label_selector`` can't be satisfied.
        max_calls: The maximum number of read tasks a worker runs before exiting.
        resources: Custom resources to reserve for each read task, expressed as a
            mapping from resource name to quantity.
        accelerator_type: The accelerator type required for each read task.
        runtime_env: The runtime environment to use for each read task.
        ray_remote_args: Additional options passed to :func:`ray.remote` for each read
            task. This argument is deprecated and will be removed in Ray 2.64. Use the
            named remote parameters instead.
        **arrow_json_args: JSON read options to pass to `pyarrow.json.read_json <https://\
            arrow.apache.org/docs/python/generated/pyarrow.json.read_json.html#pyarrow.\
            json.read_json>`_. The DataSourceV2 reader supports only
            ``read_options`` and ``parse_options``. Other keys raise a
            ``ValueError``.
    Returns:
        :class:`~ray.data.Dataset` producing records read from the specified paths.
    """  # noqa: E501

    if lines:
        incompatible_params = {
            "filesystem": filesystem,
            "arrow_open_stream_args": arrow_open_stream_args,
            "arrow_json_args": arrow_json_args,
        }
        for param, value in incompatible_params.items():
            if value:
                raise ValueError(f"`{param}` is not supported when `lines=True`.")

    from ray.data._internal.datasource_v2.formats.json.json_datasource_v2 import (
        JsonDatasourceV2,
    )

    if DataContext.get_current().use_datasource_v2:
        datasource_v2 = JsonDatasourceV2(
            paths=paths if isinstance(paths, list) else [paths],
            lines=lines,
            arrow_json_args=arrow_json_args,
            arrow_open_stream_args=arrow_open_stream_args,
            filesystem=filesystem,
            partitioning=partitioning,
            file_extensions=file_extensions,
            ignore_missing_paths=ignore_missing_paths,
            include_paths=include_paths,
            shuffle=shuffle,
        )
        return _read_datasource_v2(
            datasource_v2,
            parallelism=_get_num_output_blocks(parallelism, override_num_blocks),
            num_cpus=num_cpus,
            num_gpus=num_gpus,
            memory=memory,
            ray_remote_args=ray_remote_args,
            label_selector=label_selector,
            fallback_strategy=fallback_strategy,
            max_calls=max_calls,
            resources=resources,
            accelerator_type=accelerator_type,
            runtime_env=runtime_env,
            concurrency=concurrency,
            partition_filter=partition_filter,
        )

    file_based_datasource_kwargs = dict(
        filesystem=filesystem,
        open_stream_args=arrow_open_stream_args,
        meta_provider=DefaultFileMetadataProvider(),
        partition_filter=partition_filter,
        partitioning=partitioning,
        ignore_missing_paths=ignore_missing_paths,
        shuffle=shuffle,
        include_paths=include_paths,
        file_extensions=file_extensions,
    )
    if lines:
        target_output_size_bytes = (
            ray.data.context.DataContext.get_current().target_max_block_size
        )
        datasource = PandasJSONDatasource(
            paths,
            target_output_size_bytes=target_output_size_bytes,
            **file_based_datasource_kwargs,
        )
    else:
        datasource = ArrowJSONDatasource(
            paths,
            arrow_json_args=arrow_json_args,
            **file_based_datasource_kwargs,
        )

    return read_datasource(
        datasource,
        num_cpus=num_cpus,
        num_gpus=num_gpus,
        memory=memory,
        parallelism=parallelism,
        ray_remote_args=ray_remote_args,
        label_selector=label_selector,
        fallback_strategy=fallback_strategy,
        max_calls=max_calls,
        resources=resources,
        accelerator_type=accelerator_type,
        runtime_env=runtime_env,
        concurrency=concurrency,
        override_num_blocks=override_num_blocks,
    )


@PublicAPI
def read_csv(
    paths: Union[str, List[str]],
    *,
    filesystem: Optional["pyarrow.fs.FileSystem"] = None,
    parallelism: int = -1,
    num_cpus: Optional[float] = None,
    num_gpus: Optional[float] = None,
    memory: Optional[float] = None,
    arrow_open_stream_args: Optional[Dict[str, Any]] = None,
    partition_filter: Optional[PathPartitionFilter] = None,
    partitioning: Partitioning = Partitioning("hive"),
    include_paths: bool = False,
    ignore_missing_paths: bool = False,
    shuffle: Optional[Union[Literal["files"], FileShuffleConfig]] = None,
    file_extensions: Optional[List[str]] = None,
    validate_chunk_boundaries: bool = True,
    concurrency: Optional[int] = None,
    override_num_blocks: Optional[int] = None,
    # Advanced Ray remote parameters
    label_selector: Optional[Dict[str, str]] = None,
    fallback_strategy: Optional[List[Dict[str, Any]]] = None,
    max_calls: Optional[int] = None,
    resources: Optional[Dict[str, float]] = None,
    accelerator_type: Optional[str] = None,
    runtime_env: Optional[Dict[str, Any]] = None,
    ray_remote_args: Dict[str, Any] = None,
    **arrow_csv_args,
) -> Dataset:
    """Creates a :class:`~ray.data.Dataset` from CSV files.

    Note:
        The DataSourceV2 reader is selected through the ``use_datasource_v2``
        setting of :class:`~ray.data.context.DataContext`. It splits each large
        uncompressed file into byte ranges read by separate tasks, unless
        ``parse_options.newlines_in_values`` or ``parse_options.escape_char``
        is set, ``read_options`` skips rows, or the encoding isn't UTF-8.
        Each piece of a split file parses with its own file's header line.
        Column types are inferred per piece, so :meth:`Dataset.schema` before
        execution is a guess from the first about 1 MiB of up to 16 sampled
        files, and one file's pieces can produce different types for the same
        column. Pieces parse in parallel and each infers its own types, as V1
        infers per file, so no piece waits on another to agree on a type. By
        default, a boundary between pieces that falls inside a quoted value
        raises ``ValueError``. PyArrow handles the final record at EOF.
        Pass ``parse_options=pyarrow.csv.ParseOptions(newlines_in_values=True)``
        to read files containing quoted newlines without splitting them.

        Files are listed once, before the read, and a large file is split by
        the sizes from that listing. Don't update or replace files while the
        dataset executes: a split file that grows is read only up to its listed
        size, and fails the read if that cuts its last line, a split file that
        shrinks fails the read, and a replacement of the same size goes
        unnoticed.

        It supports only ``compression`` and ``buffer_size`` in
        ``arrow_open_stream_args``, and only ``read_options``,
        ``parse_options`` and ``convert_options`` in ``**arrow_csv_args``. Any
        other key raises a ``ValueError`` that lists the supported ones.

    Examples:
        Read a file in remote storage.

        >>> import ray
        >>> ds = ray.data.read_csv("s3://anonymous@ray-example-data/iris.csv")
        >>> ds.schema()
        Column             Type
        ------             ----
        sepal length (cm)  double
        sepal width (cm)   double
        petal length (cm)  double
        petal width (cm)   double
        target             int64

        Read multiple local files.

        >>> ray.data.read_csv( # doctest: +SKIP
        ...    ["local:///path/to/file1", "local:///path/to/file2"])

        Read a directory from remote storage.

        >>> ds = ray.data.read_csv("s3://anonymous@ray-example-data/iris-csv/")

        Read files that use a different delimiter. For more uses of ParseOptions see
        https://arrow.apache.org/docs/python/generated/pyarrow.csv.ParseOptions.html  # noqa: #501

        >>> from pyarrow import csv
        >>> parse_options = csv.ParseOptions(delimiter="\\t")
        >>> ds = ray.data.read_csv(
        ...     "s3://anonymous@ray-example-data/iris.tsv",
        ...     parse_options=parse_options)
        >>> ds.schema()
        Column        Type
        ------        ----
        sepal.length  double
        sepal.width   double
        petal.length  double
        petal.width   double
        variety       string

        Convert a date column with a custom format from a CSV file. For more uses of ConvertOptions see https://arrow.apache.org/docs/python/generated/pyarrow.csv.ConvertOptions.html  # noqa: #501

        >>> from pyarrow import csv
        >>> convert_options = csv.ConvertOptions(
        ...     timestamp_parsers=["%m/%d/%Y"])
        >>> ds = ray.data.read_csv(
        ...     "s3://anonymous@ray-example-data/dow_jones.csv",
        ...     convert_options=convert_options)

        By default, :meth:`~ray.data.read_csv` parses
        `Hive-style partitions <https://athena.guide/\
        articles/hive-style-partitioning/>`_
        from file paths. If your data adheres to a different partitioning scheme, set
        the ``partitioning`` parameter.

        >>> ds = ray.data.read_csv("s3://anonymous@ray-example-data/year=2022/month=09/sales.csv")
        >>> ds.take(1)
        [{'order_number': 10107, 'quantity': 30, 'year': '2022', 'month': '09'}]

        By default, :meth:`~ray.data.read_csv` reads all files from file paths. If you want to filter
        files by file extensions, set the ``file_extensions`` parameter.

        Read only ``*.csv`` files from a directory.

        >>> ray.data.read_csv("s3://anonymous@ray-example-data/different-extensions/",
        ...     file_extensions=["csv"])
        shape: (?, 2)
        ╭───────┬───────╮
        │ a     ┆ b     │
        │ ---   ┆ ---   │
        │ int64 ┆ int64 │
        ╰───────┴───────╯
        (Dataset isn't materialized)

    Args:
        paths: A single file or directory, or a list of file or directory paths.
            A list of paths can contain both files and directories.
        filesystem: The PyArrow filesystem
            implementation to read from. These filesystems are specified in the
            `pyarrow docs <https://arrow.apache.org/docs/python/api/\
            filesystems.html#filesystem-implementations>`_. Specify this parameter if
            you need to provide specific configurations to the filesystem. By default,
            the filesystem is automatically selected based on the scheme of the paths.
            For example, if the path begins with ``s3://``, the `S3FileSystem` is used.
        parallelism: This argument is deprecated. Use ``override_num_blocks`` argument.
        num_cpus: The number of CPUs to reserve for each parallel read worker.
        num_gpus: The number of GPUs to reserve for each parallel read worker. For
            example, specify `num_gpus=1` to request 1 GPU for each parallel read
            worker.
        memory: The heap memory in bytes to reserve for each parallel read worker.
        arrow_open_stream_args: kwargs passed to
            `pyarrow.fs.FileSystem.open_input_file <https://arrow.apache.org/docs/\
                python/generated/pyarrow.fs.FileSystem.html\
                    #pyarrow.fs.FileSystem.open_input_stream>`_.
            when opening input files to read. The DataSourceV2 reader supports
            only ``compression``, the codec of every file, which overrides the
            codec inferred from the file extension, and ``buffer_size``, which
            applies to files read as a stream rather than in byte ranges.
            Other keys raise a
            ``ValueError``.
        partition_filter: A
            :class:`~ray.data.datasource.partitioning.PathPartitionFilter`.
            Use with a custom callback to read only selected partitions of a
            dataset. By default, no files are filtered.
        partitioning: A :class:`~ray.data.datasource.partitioning.Partitioning` object
            that describes how paths are organized. By default, this function parses
            `Hive-style partitions <https://athena.guide/articles/\
                hive-style-partitioning/>`_. The partition values from a file's path
            become columns. If the file also has a column with the same name, the
            path value must equal the file's values, or reading raises a
            ``ValueError``: ``country=US/a.csv`` with rows containing
            ``country=CA`` fails.
        include_paths: If ``True``, include the path to each file. File paths are
            stored in the ``'path'`` column.
        ignore_missing_paths: If True, ignores any file paths in ``paths`` that are not
            found. Defaults to False.
        shuffle: If setting to "files", randomly shuffle input files order before read.
            If setting to :class:`~ray.data.FileShuffleConfig`, you can pass a seed to
            shuffle the input files. Defaults to not shuffle with ``None``.
        file_extensions: A list of file extensions to filter files by.
        validate_chunk_boundaries: Check whether a boundary between byte-range
            chunks falls inside a quoted field. Defaults to True. Set to False
            to skip this check when the producer guarantees one physical line
            per record. If a quoted field spans a chunk boundary, disabling the
            check can silently produce incorrect rows. Applies only to DataSourceV2
            split reads.
        concurrency: The maximum number of Ray tasks to run concurrently. Set this
            to control number of tasks to run concurrently. This doesn't change the
            total number of tasks run or the total number of output blocks. By default,
            concurrency is dynamically decided based on the available resources.
        override_num_blocks: Override the number of output blocks from all read tasks.
            By default, the number of output blocks is dynamically decided based on
            input data size and available resources. You shouldn't manually set this
            value in most cases.
        label_selector: Labels required on the node where each read task runs.
        fallback_strategy: Alternative label requirements that Ray tries in order if
            ``label_selector`` can't be satisfied.
        max_calls: The maximum number of read tasks a worker runs before exiting.
        resources: Custom resources to reserve for each read task, expressed as a
            mapping from resource name to quantity.
        accelerator_type: The accelerator type required for each read task.
        runtime_env: The runtime environment to use for each read task.
        ray_remote_args: Additional options passed to :func:`ray.remote` for each read
            task. This argument is deprecated and will be removed in Ray 2.64. Use the
            named remote parameters instead.
        **arrow_csv_args: CSV read options to pass to
            `pyarrow.csv.open_csv <https://arrow.apache.org/docs/python/generated/\
            pyarrow.csv.open_csv.html#pyarrow.csv.open_csv>`_
            when opening CSV files. The DataSourceV2 reader supports only
            ``read_options``, ``parse_options`` and ``convert_options``. Other
            keys raise a ``ValueError``.
    Returns:
        :class:`~ray.data.Dataset` producing records read from the specified paths.
    """
    from ray.data._internal.datasource_v2.formats.csv.csv_datasource_v2 import (
        CsvDatasourceV2,
    )

    if not isinstance(validate_chunk_boundaries, bool):
        raise TypeError("validate_chunk_boundaries must be a bool")

    if DataContext.get_current().use_datasource_v2:
        datasource_v2 = CsvDatasourceV2(
            paths=paths if isinstance(paths, list) else [paths],
            arrow_csv_args=arrow_csv_args,
            arrow_open_stream_args=arrow_open_stream_args,
            validate_chunk_boundaries=validate_chunk_boundaries,
            filesystem=filesystem,
            partitioning=partitioning,
            file_extensions=file_extensions,
            ignore_missing_paths=ignore_missing_paths,
            include_paths=include_paths,
            shuffle=shuffle,
        )
        return _read_datasource_v2(
            datasource_v2,
            parallelism=_get_num_output_blocks(parallelism, override_num_blocks),
            num_cpus=num_cpus,
            num_gpus=num_gpus,
            memory=memory,
            ray_remote_args=ray_remote_args,
            label_selector=label_selector,
            fallback_strategy=fallback_strategy,
            max_calls=max_calls,
            resources=resources,
            accelerator_type=accelerator_type,
            runtime_env=runtime_env,
            concurrency=concurrency,
            partition_filter=partition_filter,
        )

    datasource = CSVDatasource(
        paths,
        arrow_csv_args=arrow_csv_args,
        filesystem=filesystem,
        open_stream_args=arrow_open_stream_args,
        meta_provider=DefaultFileMetadataProvider(),
        partition_filter=partition_filter,
        partitioning=partitioning,
        ignore_missing_paths=ignore_missing_paths,
        shuffle=shuffle,
        include_paths=include_paths,
        file_extensions=file_extensions,
    )
    return read_datasource(
        datasource,
        num_cpus=num_cpus,
        num_gpus=num_gpus,
        memory=memory,
        parallelism=parallelism,
        ray_remote_args=ray_remote_args,
        label_selector=label_selector,
        fallback_strategy=fallback_strategy,
        max_calls=max_calls,
        resources=resources,
        accelerator_type=accelerator_type,
        runtime_env=runtime_env,
        concurrency=concurrency,
        override_num_blocks=override_num_blocks,
    )


@PublicAPI
def read_text(
    paths: Union[str, List[str]],
    *,
    encoding: str = "utf-8",
    drop_empty_lines: bool = True,
    filesystem: Optional["pyarrow.fs.FileSystem"] = None,
    parallelism: int = -1,
    num_cpus: Optional[float] = None,
    num_gpus: Optional[float] = None,
    memory: Optional[float] = None,
    arrow_open_stream_args: Optional[Dict[str, Any]] = None,
    partition_filter: Optional[PathPartitionFilter] = None,
    partitioning: Partitioning = None,
    include_paths: bool = False,
    ignore_missing_paths: bool = False,
    shuffle: Optional[Union[Literal["files"], FileShuffleConfig]] = None,
    file_extensions: Optional[List[str]] = None,
    concurrency: Optional[int] = None,
    override_num_blocks: Optional[int] = None,
    # Advanced Ray remote parameters
    label_selector: Optional[Dict[str, str]] = None,
    fallback_strategy: Optional[List[Dict[str, Any]]] = None,
    max_calls: Optional[int] = None,
    resources: Optional[Dict[str, float]] = None,
    accelerator_type: Optional[str] = None,
    runtime_env: Optional[Dict[str, Any]] = None,
    ray_remote_args: Optional[Dict[str, Any]] = None,
) -> Dataset:
    """Create a :class:`~ray.data.Dataset` from lines stored in text files.

    The column name default to "text".

    Note:
        The DataSourceV2 reader is selected through the ``use_datasource_v2``
        setting of :class:`~ray.data.context.DataContext`. If you encounter a
        DataSourceV2 limitation, use the V1 reader by setting
        ``ray.data.DataContext.get_current().use_datasource_v2 = False``, or
        ``RAY_DATA_USE_DATASOURCE_V2=0`` in the environment before importing
        Ray. This shared setting also affects ``read_parquet()`` and
        ``read_orc()``.

    Examples:
        Read a file in remote storage.

        >>> import ray
        >>> ds = ray.data.read_text("s3://anonymous@ray-example-data/this.txt")
        >>> ds.schema()
        Column  Type
        ------  ----
        text    string

        Read multiple local files.

        >>> ray.data.read_text( # doctest: +SKIP
        ...    ["local:///path/to/file1", "local:///path/to/file2"])

    Args:
        paths: A single file or directory, or a list of file or directory paths.
            A list of paths can contain both files and directories.
        encoding: The encoding of the files (e.g., "utf-8" or "ascii").
        drop_empty_lines: If ``True``, drop empty lines from the dataset.
            Defaults to ``True``.
        filesystem: The PyArrow filesystem
            implementation to read from. These filesystems are specified in the
            `PyArrow docs <https://arrow.apache.org/docs/python/api/\
            filesystems.html#filesystem-implementations>`_. Specify this parameter if
            you need to provide specific configurations to the filesystem. By default,
            the filesystem is automatically selected based on the scheme of the paths.
            For example, if the path begins with ``s3://``, the `S3FileSystem` is used.
        parallelism: This argument is deprecated. Use ``override_num_blocks`` argument.
        num_cpus: The number of CPUs to reserve for each parallel read worker.
        num_gpus: The number of GPUs to reserve for each parallel read worker. For
            example, specify `num_gpus=1` to request 1 GPU for each parallel read
            worker.
        memory: The heap memory in bytes to reserve for each parallel read worker.
        arrow_open_stream_args: kwargs passed to
            `pyarrow.fs.FileSystem.open_input_file <https://arrow.apache.org/docs/\
                python/generated/pyarrow.fs.FileSystem.html\
                    #pyarrow.fs.FileSystem.open_input_stream>`_.
            when opening input files to read.
        partition_filter: A
            :class:`~ray.data.datasource.partitioning.PathPartitionFilter`.
            Use with a custom callback to read only selected partitions of a
            dataset. By default, no files are filtered.
        partitioning: A :class:`~ray.data.datasource.partitioning.Partitioning` object
            that describes how paths are organized. Defaults to ``None``.
        include_paths: If ``True``, include the path to each file. File paths are
            stored in the ``'path'`` column.
        ignore_missing_paths: If True, ignores any file paths in ``paths`` that are not
            found. Defaults to False.
        shuffle: If setting to "files", randomly shuffle input files order before read.
            If setting to :class:`~ray.data.FileShuffleConfig`, you can pass a seed to
            shuffle the input files. Defaults to not shuffle with ``None``.
        file_extensions: A list of file extensions to filter files by.
        concurrency: The maximum number of Ray tasks to run concurrently. Set this
            to control number of tasks to run concurrently. This doesn't change the
            total number of tasks run or the total number of output blocks. By default,
            concurrency is dynamically decided based on the available resources.
        override_num_blocks: Override the number of output blocks from all read tasks.
            By default, the number of output blocks is dynamically decided based on
            input data size and available resources. You shouldn't manually set this
            value in most cases.

        label_selector: Labels required on the node where each read task runs.
        fallback_strategy: Alternative label requirements that Ray tries in order if
            ``label_selector`` can't be satisfied.
        max_calls: The maximum number of read tasks a worker runs before exiting.
        resources: Custom resources to reserve for each read task, expressed as a
            mapping from resource name to quantity.
        accelerator_type: The accelerator type required for each read task.
        runtime_env: The runtime environment to use for each read task.
        ray_remote_args: Additional options passed to :func:`ray.remote` for each read
            task. This argument is deprecated and will be removed in Ray 2.64. Use the
            named remote parameters instead.
    Returns:
        :class:`~ray.data.Dataset` producing lines of text read from the specified
        paths.
    """
    if DataContext.get_current().use_datasource_v2:
        from ray.data._internal.datasource_v2.formats.text.text_datasource_v2 import (
            TextDatasourceV2,
        )

        datasource_v2 = TextDatasourceV2(
            paths=_normalize_paths_to_strings(paths),
            encoding=encoding,
            drop_empty_lines=drop_empty_lines,
            filesystem=filesystem,
            partitioning=partitioning,
            file_extensions=file_extensions,
            ignore_missing_paths=ignore_missing_paths,
            include_paths=include_paths,
            shuffle=shuffle,
            open_stream_args=arrow_open_stream_args,
        )
        return _read_datasource_v2(
            datasource_v2,
            parallelism=_get_num_output_blocks(parallelism, override_num_blocks),
            num_cpus=num_cpus,
            num_gpus=num_gpus,
            memory=memory,
            ray_remote_args=ray_remote_args,
            label_selector=label_selector,
            fallback_strategy=fallback_strategy,
            max_calls=max_calls,
            resources=resources,
            accelerator_type=accelerator_type,
            runtime_env=runtime_env,
            concurrency=concurrency,
            partition_filter=partition_filter,
        )

    datasource = TextDatasource(
        paths,
        drop_empty_lines=drop_empty_lines,
        encoding=encoding,
        filesystem=filesystem,
        open_stream_args=arrow_open_stream_args,
        meta_provider=DefaultFileMetadataProvider(),
        partition_filter=partition_filter,
        partitioning=partitioning,
        ignore_missing_paths=ignore_missing_paths,
        shuffle=shuffle,
        include_paths=include_paths,
        file_extensions=file_extensions,
    )
    return read_datasource(
        datasource,
        num_cpus=num_cpus,
        num_gpus=num_gpus,
        memory=memory,
        parallelism=parallelism,
        ray_remote_args=ray_remote_args,
        label_selector=label_selector,
        fallback_strategy=fallback_strategy,
        max_calls=max_calls,
        resources=resources,
        accelerator_type=accelerator_type,
        runtime_env=runtime_env,
        concurrency=concurrency,
        override_num_blocks=override_num_blocks,
    )


@PublicAPI
def read_avro(
    paths: Union[str, List[str]],
    *,
    filesystem: Optional["pyarrow.fs.FileSystem"] = None,
    parallelism: int = -1,
    num_cpus: Optional[float] = None,
    num_gpus: Optional[float] = None,
    memory: Optional[float] = None,
    arrow_open_stream_args: Optional[Dict[str, Any]] = None,
    partition_filter: Optional[PathPartitionFilter] = None,
    partitioning: Partitioning = None,
    include_paths: bool = False,
    ignore_missing_paths: bool = False,
    shuffle: Optional[Union[Literal["files"], FileShuffleConfig]] = None,
    file_extensions: Optional[List[str]] = None,
    concurrency: Optional[int] = None,
    override_num_blocks: Optional[int] = None,
    # Advanced Ray remote parameters
    label_selector: Optional[Dict[str, str]] = None,
    fallback_strategy: Optional[List[Dict[str, Any]]] = None,
    max_calls: Optional[int] = None,
    resources: Optional[Dict[str, float]] = None,
    accelerator_type: Optional[str] = None,
    runtime_env: Optional[Dict[str, Any]] = None,
    ray_remote_args: Optional[Dict[str, Any]] = None,
) -> Dataset:
    """Create a :class:`~ray.data.Dataset` from records stored in Avro files.

    Examples:
        Read an Avro file in remote storage or local storage.

        >>> import ray
        >>> ds = ray.data.read_avro("s3://anonymous@ray-example-data/mnist.avro")
        >>> ds.schema()
        Column    Type
        ------    ----
        features  list<item: int64>
        label     int64
        dataType  string

        >>> ray.data.read_avro( # doctest: +SKIP
        ...    ["local:///path/to/file1", "local:///path/to/file2"])

    Args:
        paths: A single file or directory, or a list of file or directory paths.
            A list of paths can contain both files and directories.
        filesystem: The PyArrow filesystem
            implementation to read from. These filesystems are specified in the
            `PyArrow docs <https://arrow.apache.org/docs/python/api/\
            filesystems.html#filesystem-implementations>`_. Specify this parameter if
            you need to provide specific configurations to the filesystem. By default,
            the filesystem is automatically selected based on the scheme of the paths.
            For example, if the path begins with ``s3://``, the `S3FileSystem` is used.
        parallelism: This argument is deprecated. Use ``override_num_blocks`` argument.
        num_cpus: The number of CPUs to reserve for each parallel read worker.
        num_gpus: The number of GPUs to reserve for each parallel read worker. For
            example, specify `num_gpus=1` to request 1 GPU for each parallel read
            worker.
        memory: The heap memory in bytes to reserve for each parallel read worker.
        arrow_open_stream_args: kwargs passed to
            `pyarrow.fs.FileSystem.open_input_file <https://arrow.apache.org/docs/\
                python/generated/pyarrow.fs.FileSystem.html\
                    #pyarrow.fs.FileSystem.open_input_stream>`_.
            when opening input files to read.
        partition_filter: A
            :class:`~ray.data.datasource.partitioning.PathPartitionFilter`.
            Use with a custom callback to read only selected partitions of a
            dataset. By default, no files are filtered.
        partitioning: A :class:`~ray.data.datasource.partitioning.Partitioning` object
            that describes how paths are organized. Defaults to ``None``.
        include_paths: If ``True``, include the path to each file. File paths are
            stored in the ``'path'`` column.
        ignore_missing_paths: If True, ignores any file paths in ``paths`` that are not
            found. Defaults to False.
        shuffle: If setting to "files", randomly shuffle input files order before read.
            If setting to :class:`~ray.data.FileShuffleConfig`, you can pass a seed to
            shuffle the input files. Defaults to not shuffle with ``None``.
        file_extensions: A list of file extensions to filter files by.
        concurrency: The maximum number of Ray tasks to run concurrently. Set this
            to control number of tasks to run concurrently. This doesn't change the
            total number of tasks run or the total number of output blocks. By default,
            concurrency is dynamically decided based on the available resources.
        override_num_blocks: Override the number of output blocks from all read tasks.
            By default, the number of output blocks is dynamically decided based on
            input data size and available resources. You shouldn't manually set this
            value in most cases.

        label_selector: Labels required on the node where each read task runs.
        fallback_strategy: Alternative label requirements that Ray tries in order if
            ``label_selector`` can't be satisfied.
        max_calls: The maximum number of read tasks a worker runs before exiting.
        resources: Custom resources to reserve for each read task, expressed as a
            mapping from resource name to quantity.
        accelerator_type: The accelerator type required for each read task.
        runtime_env: The runtime environment to use for each read task.
        ray_remote_args: Additional options passed to :func:`ray.remote` for each read
            task. This argument is deprecated and will be removed in Ray 2.64. Use the
            named remote parameters instead.
    Returns:
        :class:`~ray.data.Dataset` holding records from the Avro files.
    """

    datasource = AvroDatasource(
        paths,
        filesystem=filesystem,
        open_stream_args=arrow_open_stream_args,
        meta_provider=DefaultFileMetadataProvider(),
        partition_filter=partition_filter,
        partitioning=partitioning,
        ignore_missing_paths=ignore_missing_paths,
        shuffle=shuffle,
        include_paths=include_paths,
        file_extensions=file_extensions,
    )
    return read_datasource(
        datasource,
        num_cpus=num_cpus,
        num_gpus=num_gpus,
        memory=memory,
        parallelism=parallelism,
        ray_remote_args=ray_remote_args,
        label_selector=label_selector,
        fallback_strategy=fallback_strategy,
        max_calls=max_calls,
        resources=resources,
        accelerator_type=accelerator_type,
        runtime_env=runtime_env,
        concurrency=concurrency,
        override_num_blocks=override_num_blocks,
    )


@PublicAPI(stability="alpha")
def read_orc(
    paths: Union[str, List[str]],
    *,
    filesystem: Optional["pyarrow.fs.FileSystem"] = None,
    parallelism: int = -1,
    num_cpus: Optional[float] = None,
    num_gpus: Optional[float] = None,
    memory: Optional[float] = None,
    partition_filter: Optional[PathPartitionFilter] = None,
    partitioning: Partitioning = None,
    include_paths: bool = False,
    ignore_missing_paths: bool = False,
    shuffle: Optional[Union[Literal["files"], FileShuffleConfig]] = None,
    file_extensions: Optional[List[str]] = ORCDatasource._FILE_EXTENSIONS,
    concurrency: Optional[int] = None,
    override_num_blocks: Optional[int] = None,
    merge_schema: bool = False,
    # Advanced Ray remote parameters
    label_selector: Optional[Dict[str, str]] = None,
    fallback_strategy: Optional[List[Dict[str, Any]]] = None,
    max_calls: Optional[int] = None,
    resources: Optional[Dict[str, float]] = None,
    accelerator_type: Optional[str] = None,
    runtime_env: Optional[Dict[str, Any]] = None,
    ray_remote_args: Optional[Dict[str, Any]] = None,
) -> Dataset:
    """Create a :class:`~ray.data.Dataset` from records stored in ORC files.

    Note:
        The DataSourceV2 reader is selected through the ``use_datasource_v2``
        setting of :class:`~ray.data.context.DataContext`.
        By default, it samples file schemas and may omit columns absent from the
        sample. Use ``merge_schema=True`` to infer from all eligible files.
        If you encounter a DataSourceV2 limitation, use the V1 reader by
        setting ``ray.data.DataContext.get_current().use_datasource_v2 = False``,
        or ``RAY_DATA_USE_DATASOURCE_V2=0`` in the environment before importing
        Ray. This shared setting also affects ``read_parquet()`` and
        ``read_delta()``.

    Examples:
        Read an ORC file in remote storage or local storage.

        >>> import ray
        >>> ds = ray.data.read_orc("s3://bucket/path") # doctest: +SKIP
        >>> ds.schema() # doctest: +SKIP

        Read multiple local files.

        >>> ray.data.read_orc( # doctest: +SKIP
        ...    ["local:///path/to/file1", "local:///path/to/file2"])

    Args:
        paths: A single file or directory, or a list of file or directory paths.
            A list of paths can contain both files and directories.
        filesystem: The PyArrow filesystem
            implementation to read from. These filesystems are specified in the
            `PyArrow docs <https://arrow.apache.org/docs/python/api/\
            filesystems.html#filesystem-implementations>`_. Specify this parameter if
            you need to provide specific configurations to the filesystem. By default,
            the filesystem is automatically selected based on the scheme of the paths.
            For example, if the path begins with ``s3://``, the `S3FileSystem` is used.
        parallelism: This argument is deprecated. Use ``override_num_blocks`` argument.
        num_cpus: The number of CPUs to reserve for each parallel read worker.
        num_gpus: The number of GPUs to reserve for each parallel read worker. For
            example, specify `num_gpus=1` to request 1 GPU for each parallel read
            worker.
        memory: The heap memory in bytes to reserve for each parallel read worker.
        partition_filter: A
            :class:`~ray.data.datasource.partitioning.PathPartitionFilter`.
            Use with a custom callback to read only selected partitions of a
            dataset. By default, this filters out any file paths whose file
            extension does not match ``"*.orc*"``.
        partitioning: A :class:`~ray.data.datasource.partitioning.Partitioning` object
            that describes how paths are organized. Defaults to ``None``.
        include_paths: If ``True``, include the path to each file. File paths are
            stored in the ``'path'`` column.
        ignore_missing_paths: If True, ignores any file paths in ``paths`` that are not
            found. Defaults to False.
        shuffle: If setting to "files", randomly shuffle input files order before read.
            If setting to :class:`~ray.data.FileShuffleConfig`, you can pass a seed to
            shuffle the input files. Defaults to not shuffle with ``None``.
        file_extensions: A list of file extensions to filter files by. Defaults to
            ``["orc"]``. Pass ``None`` to disable extension-based filtering.
        concurrency: The maximum number of Ray tasks to run concurrently. Set this
            to control number of tasks to run concurrently. This doesn't change the
            total number of tasks run or the total number of output blocks. By default,
            concurrency is dynamically decided based on the available resources.
        override_num_blocks: Override the number of output blocks from all read tasks.
            By default, the number of output blocks is dynamically decided based on
            input data size and available resources. You shouldn't manually set this
            value in most cases.
        merge_schema: If ``True``, infer the schema from every eligible ORC file
            before returning the Dataset. Defaults to ``False``, which infers from
            up to 16 files. Requires the V2 datasource. See the notes below for cost
            and file-discovery behavior.

        label_selector: Labels required on the node where each read task runs.
        fallback_strategy: Alternative label requirements that Ray tries in order if
            ``label_selector`` can't be satisfied.
        max_calls: The maximum number of read tasks a worker runs before exiting.
        resources: Custom resources to reserve for each read task, expressed as a
            mapping from resource name to quantity.
        accelerator_type: The accelerator type required for each read task.
        runtime_env: The runtime environment to use for each read task.
        ray_remote_args: Additional options passed to :func:`ray.remote` for each read
            task. This argument is deprecated and will be removed in Ray 2.64. Use the
            named remote parameters instead.
    Returns:
        :class:`~ray.data.Dataset` holding records from the ORC files.

    .. note::

        ``merge_schema=True`` lists all eligible files and reads their schemas
        during planning, which can be expensive for large or remote datasets.
        Larger eligible reads distribute schema I/O across bounded Ray tasks.
        Execution reads ORC metadata again.
        With more than 10,000 candidate files, Ray warns before schema merging.
        Retained path and size metadata adds O(files) data to serialized lineage.

        The Dataset retains those candidate paths across actions. Files appended
        after discovery aren't included. Concurrent directory traversal isn't an
        atomic snapshot, and replacing a file at the same path is outside this
        guarantee. This option uses the existing schema unifier and reader; it
        doesn't add support for otherwise unsupported schema changes. In particular,
        evolved nested struct fields can fail at read time on PyArrow 17 (see
        https://github.com/ray-project/ray/issues/67064).
    """

    ctx = DataContext.get_current()
    if merge_schema and not ctx.use_datasource_v2:
        raise NotImplementedError(
            "`merge_schema=True` on `read_orc` requires the V2 datasource. "
            "Enable it with `ray.data.DataContext.get_current().use_datasource_v2 = True` "
            "(or set RAY_DATA_USE_DATASOURCE_V2=1)."
        )

    if ctx.use_datasource_v2:
        from ray.data._internal.datasource_v2.formats.orc.orc_datasource_v2 import (
            OrcDatasourceV2,
        )

        datasource = OrcDatasourceV2(
            paths=paths if isinstance(paths, list) else [paths],
            filesystem=filesystem,
            partitioning=partitioning,
            file_extensions=file_extensions,
            ignore_missing_paths=ignore_missing_paths,
            include_paths=include_paths,
            shuffle=shuffle,
        )
        return _read_datasource_v2(
            datasource,
            parallelism=_get_num_output_blocks(parallelism, override_num_blocks),
            num_cpus=num_cpus,
            num_gpus=num_gpus,
            memory=memory,
            ray_remote_args=ray_remote_args,
            label_selector=label_selector,
            fallback_strategy=fallback_strategy,
            max_calls=max_calls,
            resources=resources,
            accelerator_type=accelerator_type,
            runtime_env=runtime_env,
            concurrency=concurrency,
            partition_filter=partition_filter,
            sample_all_files_for_schema=merge_schema,
        )

    datasource = ORCDatasource(
        paths,
        filesystem=filesystem,
        meta_provider=DefaultFileMetadataProvider(),
        partition_filter=partition_filter,
        partitioning=partitioning,
        ignore_missing_paths=ignore_missing_paths,
        shuffle=shuffle,
        include_paths=include_paths,
        file_extensions=file_extensions,
    )
    return read_datasource(
        datasource,
        num_cpus=num_cpus,
        num_gpus=num_gpus,
        memory=memory,
        parallelism=parallelism,
        ray_remote_args=ray_remote_args,
        label_selector=label_selector,
        fallback_strategy=fallback_strategy,
        max_calls=max_calls,
        resources=resources,
        accelerator_type=accelerator_type,
        runtime_env=runtime_env,
        concurrency=concurrency,
        override_num_blocks=override_num_blocks,
    )


@PublicAPI
def read_numpy(
    paths: Union[str, List[str]],
    *,
    filesystem: Optional["pyarrow.fs.FileSystem"] = None,
    parallelism: int = -1,
    arrow_open_stream_args: Optional[Dict[str, Any]] = None,
    partition_filter: Optional[PathPartitionFilter] = None,
    partitioning: Partitioning = None,
    include_paths: bool = False,
    ignore_missing_paths: bool = False,
    shuffle: Optional[Union[Literal["files"], FileShuffleConfig]] = None,
    file_extensions: Optional[List[str]] = NumpyDatasource._FILE_EXTENSIONS,
    concurrency: Optional[int] = None,
    override_num_blocks: Optional[int] = None,
    allow_pickle: bool = False,
    **numpy_load_args,
) -> Dataset:
    """Create an Arrow dataset from numpy files.

    The column name defaults to "data".

    .. warning::

        By default, ``allow_pickle`` is ``False`` and object-dtype ``.npy``
        files that contain pickled Python objects will raise an error. Loading
        pickled data can execute arbitrary code and is unsafe with untrusted
        files. Only set ``allow_pickle=True`` if you trust the source of the
        data.

    Examples:
        Read a directory of files in remote storage.

        >>> import ray
        >>> ray.data.read_numpy("s3://bucket/path") # doctest: +SKIP

        Read multiple local files.

        >>> ray.data.read_numpy(["/path/to/file1", "/path/to/file2"]) # doctest: +SKIP

        Read multiple directories.

        >>> ray.data.read_numpy( # doctest: +SKIP
        ...     ["s3://bucket/path1", "s3://bucket/path2"])

    Args:
        paths: A single file/directory path or a list of file/directory paths.
            A list of paths can contain both files and directories.
        filesystem: The filesystem implementation to read from.
        parallelism: This argument is deprecated. Use ``override_num_blocks`` argument.
        arrow_open_stream_args: kwargs passed to
            `pyarrow.fs.FileSystem.open_input_stream <https://arrow.apache.org/docs/python/generated/pyarrow.fs.FileSystem.html>`_.
        partition_filter: Path-based partition filter, if any. Can be used
            with a custom callback to read only selected partitions of a dataset.
            By default, this filters out any file paths whose file extension does not
            match "*.npy*".
        partitioning: A :class:`~ray.data.datasource.partitioning.Partitioning` object
            that describes how paths are organized. Defaults to ``None``.
        include_paths: If ``True``, include the path to each file. File paths are
            stored in the ``'path'`` column.
        ignore_missing_paths: If True, ignores any file paths in ``paths`` that are not
            found. Defaults to False.
        shuffle: If setting to "files", randomly shuffle input files order before read.
            if setting to ``FileShuffleConfig``, the random seed can be passed toshuffle the
            input files, i.e. ``FileShuffleConfig(seed = 42)``.
            Defaults to not shuffle with ``None``.
        file_extensions: A list of file extensions to filter files by.
        concurrency: The maximum number of Ray tasks to run concurrently. Set this
            to control number of tasks to run concurrently. This doesn't change the
            total number of tasks run or the total number of output blocks. By default,
            concurrency is dynamically decided based on the available resources.
        override_num_blocks: Override the number of output blocks from all read tasks.
            By default, the number of output blocks is dynamically decided based on
            input data size and available resources. You shouldn't manually set this
            value in most cases.
        allow_pickle: If ``True``, allow loading object-dtype ``.npy`` files
            that use Python pickle. Defaults to ``False`` because unpickling
            untrusted data can execute arbitrary code.
        **numpy_load_args: Other options to pass to np.load.
    Returns:
        Dataset holding Tensor records read from the specified paths.
    """  # noqa: E501

    datasource = NumpyDatasource(
        paths,
        numpy_load_args=numpy_load_args,
        allow_pickle=allow_pickle,
        filesystem=filesystem,
        open_stream_args=arrow_open_stream_args,
        meta_provider=DefaultFileMetadataProvider(),
        partition_filter=partition_filter,
        partitioning=partitioning,
        ignore_missing_paths=ignore_missing_paths,
        shuffle=shuffle,
        include_paths=include_paths,
        file_extensions=file_extensions,
    )
    return read_datasource(
        datasource,
        parallelism=parallelism,
        concurrency=concurrency,
        override_num_blocks=override_num_blocks,
    )


@PublicAPI(stability="alpha")
def read_tfrecords(
    paths: Union[str, List[str]],
    *,
    filesystem: Optional["pyarrow.fs.FileSystem"] = None,
    parallelism: int = -1,
    num_cpus: Optional[float] = None,
    num_gpus: Optional[float] = None,
    memory: Optional[float] = None,
    arrow_open_stream_args: Optional[Dict[str, Any]] = None,
    partition_filter: Optional[PathPartitionFilter] = None,
    include_paths: bool = False,
    ignore_missing_paths: bool = False,
    tf_schema: Optional["schema_pb2.Schema"] = None,
    shuffle: Optional[Union[Literal["files"], FileShuffleConfig]] = None,
    file_extensions: Optional[List[str]] = None,
    concurrency: Optional[int] = None,
    override_num_blocks: Optional[int] = None,
    # Advanced Ray remote parameters
    label_selector: Optional[Dict[str, str]] = None,
    fallback_strategy: Optional[List[Dict[str, Any]]] = None,
    max_calls: Optional[int] = None,
    resources: Optional[Dict[str, float]] = None,
    accelerator_type: Optional[str] = None,
    runtime_env: Optional[Dict[str, Any]] = None,
    ray_remote_args: Dict[str, Any] = None,
) -> Dataset:
    """Create a :class:`~ray.data.Dataset` from TFRecord files that contain
    `tf.train.Example <https://www.tensorflow.org/api_docs/python/tf/train/Example>`_
    messages.

    .. warning::
        This function exclusively supports ``tf.train.Example`` messages. If a file
        contains a message that isn't of type ``tf.train.Example``, then this function
        fails.

    Examples:
        >>> import ray
        >>> ray.data.read_tfrecords("s3://anonymous@ray-example-data/iris.tfrecords")
        Dataset(num_rows=?, schema=Unknown schema)

        We can also read compressed TFRecord files, which use one of the
        `compression types supported by Arrow <https://arrow.apache.org/docs/python/\
            generated/pyarrow.CompressedInputStream.html>`_:

        >>> ray.data.read_tfrecords(
        ...     "s3://anonymous@ray-example-data/iris.tfrecords.gz",
        ...     arrow_open_stream_args={"compression": "gzip"},
        ... )
        Dataset(num_rows=?, schema=Unknown schema)

    Args:
        paths: A single file or directory, or a list of file or directory paths.
            A list of paths can contain both files and directories.
        filesystem: The PyArrow filesystem
            implementation to read from. These filesystems are specified in the
            `PyArrow docs <https://arrow.apache.org/docs/python/api/\
            filesystems.html#filesystem-implementations>`_. Specify this parameter if
            you need to provide specific configurations to the filesystem. By default,
            the filesystem is automatically selected based on the scheme of the paths.
            For example, if the path begins with ``s3://``, the `S3FileSystem` is used.
        parallelism: This argument is deprecated. Use ``override_num_blocks`` argument.
        num_cpus: The number of CPUs to reserve for each parallel read worker.
        num_gpus: The number of GPUs to reserve for each parallel read worker. For
            example, specify `num_gpus=1` to request 1 GPU for each parallel read
            worker.
        memory: The heap memory in bytes to reserve for each parallel read worker.
        arrow_open_stream_args: kwargs passed to
            `pyarrow.fs.FileSystem.open_input_file <https://arrow.apache.org/docs/\
                python/generated/pyarrow.fs.FileSystem.html\
                    #pyarrow.fs.FileSystem.open_input_stream>`_.
            when opening input files to read. To read a compressed TFRecord file,
            pass the corresponding compression type (e.g., for ``GZIP`` or ``ZLIB``),
            use ``arrow_open_stream_args={'compression': 'gzip'}``).
        partition_filter: A
            :class:`~ray.data.datasource.partitioning.PathPartitionFilter`.
            Use with a custom callback to read only selected partitions of a
            dataset.
        include_paths: If ``True``, include the path to each file. File paths are
            stored in the ``'path'`` column.
        ignore_missing_paths:  If True, ignores any file paths in ``paths`` that are not
            found. Defaults to False.
        tf_schema: Optional TensorFlow Schema which is used to explicitly set the schema
            of the underlying Dataset.
        shuffle: If setting to "files", randomly shuffle input files order before read.
            If setting to :class:`~ray.data.FileShuffleConfig`, you can pass a seed to
            shuffle the input files. Defaults to not shuffle with ``None``.
        file_extensions: A list of file extensions to filter files by.
        concurrency: The maximum number of Ray tasks to run concurrently. Set this
            to control number of tasks to run concurrently. This doesn't change the
            total number of tasks run or the total number of output blocks. By default,
            concurrency is dynamically decided based on the available resources.
        override_num_blocks: Override the number of output blocks from all read tasks.
            By default, the number of output blocks is dynamically decided based on
            input data size and available resources. You shouldn't manually set this
            value in most cases.
        label_selector: Labels required on the node where each read task runs.
        fallback_strategy: Alternative label requirements that Ray tries in order if
            ``label_selector`` can't be satisfied.
        max_calls: The maximum number of read tasks a worker runs before exiting.
        resources: Custom resources to reserve for each read task, expressed as a
            mapping from resource name to quantity.
        accelerator_type: The accelerator type required for each read task.
        runtime_env: The runtime environment to use for each read task.
        ray_remote_args: Additional options passed to :func:`ray.remote` for each read
            task. This argument is deprecated and will be removed in Ray 2.64. Use the
            named remote parameters instead.
    Returns:
        A :class:`~ray.data.Dataset` that contains the example features.

    Raises:
        ValueError: If a file contains a message that isn't a ``tf.train.Example``.
    """
    datasource = TFRecordDatasource(
        paths,
        tf_schema=tf_schema,
        filesystem=filesystem,
        open_stream_args=arrow_open_stream_args,
        meta_provider=DefaultFileMetadataProvider(),
        partition_filter=partition_filter,
        ignore_missing_paths=ignore_missing_paths,
        shuffle=shuffle,
        include_paths=include_paths,
        file_extensions=file_extensions,
    )
    return read_datasource(
        datasource,
        parallelism=parallelism,
        ray_remote_args=ray_remote_args,
        label_selector=label_selector,
        fallback_strategy=fallback_strategy,
        max_calls=max_calls,
        resources=resources,
        accelerator_type=accelerator_type,
        runtime_env=runtime_env,
        num_cpus=num_cpus,
        num_gpus=num_gpus,
        memory=memory,
        concurrency=concurrency,
        override_num_blocks=override_num_blocks,
    )


def _reject_options_of_listed_reads(**options: Any) -> None:
    """Fail when a sample read is given an option that only a read of paths has.

    An option counts as given when it differs from ``read_mcap``'s default.
    """
    parameters = inspect.signature(read_mcap).parameters
    given = sorted(
        name for name, value in options.items() if value != parameters[name].default
    )
    if given:
        raise ValueError(
            "A sample read (samples=...) takes its files and times from the "
            "samples and sizes its own read tasks, so it does not take "
            f"{given}."
        )


def _read_mcap_samples(
    samples: Dataset,
    *,
    topics: Any,
    time_source: str,
    video: Optional[VideoOptions],
    video_topics: Optional[Union[List[str], Set[str]]],
    filesystem: Optional["pyarrow.fs.FileSystem"],
    num_cpus: Optional[float],
    num_gpus: Optional[float],
    memory: Optional[float],
    concurrency: Optional[int],
    label_selector: Optional[Dict[str, str]],
    fallback_strategy: Optional[List[Dict[str, Any]]],
    max_calls: Optional[int],
    resources: Optional[Dict[str, float]],
    accelerator_type: Optional[str],
    runtime_env: Optional[Dict[str, Any]],
    ray_remote_args: Optional[Dict[str, Any]],
) -> Dataset:
    """Read one row per sample of ``samples``, as ``read_mcap(samples=...)``.

    The samples dataset feeds the read tasks in place of a listing. A map turns
    each sample into a manifest row that names its file
    (``mcap_samples.sample_manifest``), and the rows are cut into blocks of N
    samples, one read task each::

        samples -> map to manifest rows -> blocks of N samples -> ReadFiles

    N sizes a task by the bytes its samples read (``mcap_sample_tasks``).
    Planning reads the first samples for that estimate, and with ``video`` opens
    their files to settle which topics are decoded.
    """
    from ray.data._internal.datasource_v2.formats.mcap.mcap_datasource_v2 import (
        MCAPDatasourceV2,
    )
    from ray.data._internal.datasource_v2.formats.mcap.mcap_sample_tasks import (
        PROBE_SAMPLES,
    )
    from ray.data._internal.datasource_v2.formats.mcap.mcap_samples import (
        check_samples_schema,
        sample_manifest,
    )

    ctx = DataContext.get_current()
    if not ctx.use_datasource_v2:
        raise NotImplementedError(
            "read_mcap(samples=...) requires the V2 datasource. Enable it with "
            "`ray.data.DataContext.get_current().use_datasource_v2 = True` "
            "(or set RAY_DATA_USE_DATASOURCE_V2=1)."
        )
    if time_source == "header":
        raise NotImplementedError(
            "time_source='header' is not supported yet: give the clips and "
            "anchors in log time."
        )
    if time_source != "log":
        raise ValueError(f"time_source must be 'log' or 'header', got {time_source!r}")
    if not isinstance(topics, collections.abc.Mapping) or not topics:
        raise ValueError(
            "A sample read needs topics={topic: TopicSpec(...)}: where each "
            "topic's steps fall around a sample's anchor."
        )
    not_specs = sorted(
        t for t, spec in topics.items() if not isinstance(spec, TopicSpec)
    )
    if not_specs:
        raise ValueError(f"topics must map each topic to a TopicSpec: {not_specs}")
    probe = _first_samples(samples, PROBE_SAMPLES)
    samples_schema = _samples_schema(samples, probe)
    anchor_topics = [topic for topic, spec in topics.items() if spec.needs_anchor]
    check_samples_schema(samples_schema, list(topics), anchor_topics)
    _check_checkpoint_id_in_samples(samples_schema, ctx.checkpoint_config)

    datasource = MCAPDatasourceV2(
        [],
        topics=dict(topics),
        filesystem=filesystem,
        samples_schema=samples_schema,
        local_sample_files=_names_local_files(probe),
        video=video,
        video_topics=video_topics,
        sample_files=_first_files(probe) if video is not None else (),
    )
    _refuse_local_files_under_ray_client(datasource)
    row_schema = datasource.infer_schema(None)
    scanner = datasource.create_scanner(schema=row_schema, filesystem=filesystem)
    samples_per_task = _estimate_samples_per_task(probe, datasource, filesystem)
    # Cutting the manifest into tasks is cheap, so it runs without generator
    # backpressure: otherwise a big samples block is cut only as fast as reads
    # finish, and few read tasks run at once (as ``ListFiles`` does). It also
    # keeps the samples map from fusing into the task that reads the samples,
    # where a bad sample's error would cost the rest of that task's samples
    # rather than its own row (``sample_manifest``).
    unthrottled = {"_generator_backpressure_num_objects": -1}
    rows = samples.map_batches_internal(
        functools.partial(sample_manifest, needs_anchor=bool(anchor_topics)),
        batch_format="pyarrow",
        zero_copy_batch=True,
        **unthrottled,
    )
    manifest = Dataset._from_parent(
        rows,
        LogicalPlan(
            StreamingRepartition(
                target_num_rows_per_block=samples_per_task,
                strict=True,
                ray_remote_args=unthrottled,
                input_dependencies=[rows._logical_plan.dag],
            ),
            rows.context,
        ),
    )
    read_op = ReadFiles(
        datasource_name=datasource.name,
        scanner=scanner,
        schema=row_schema,
        parallelism=-1,
        ray_remote_args=_resolve_read_remote_args(
            datasource,
            ray_remote_args=ray_remote_args,
            num_cpus=num_cpus,
            num_gpus=num_gpus,
            memory=_sample_read_task_memory(video, memory, ray_remote_args, ctx),
            label_selector=label_selector,
            fallback_strategy=fallback_strategy,
            max_calls=max_calls,
            resources=resources,
            accelerator_type=accelerator_type,
            runtime_env=runtime_env,
            ctx=ctx,
        ),
        compute=get_compute_strategy_for_read_api(None, concurrency),
        # Each row comes from one sample and keeps its columns, so a checkpoint
        # skips finished samples before they are cut into read tasks.
        checkpoint_on_input=True,
        input_dependencies=[manifest._logical_plan.dag],
    )
    return Dataset._from_parent(manifest, LogicalPlan(read_op, manifest.context))


def _sample_read_task_memory(
    video: Optional[VideoOptions],
    memory: Optional[float],
    ray_remote_args: Optional[Dict[str, Any]],
    ctx: DataContext,
) -> Optional[float]:
    """The memory each read task of a sample read reserves.

    The caller's ``memory`` wins. Otherwise, video decoded at its coded size
    reserves the frames one group of samples may hold
    (``mcap_sample_rows.FRAME_BUDGET_BLOCKS`` blocks).
    """
    from ray.data._internal.datasource_v2.formats.mcap.mcap_sample_rows import (
        FRAME_BUDGET_BLOCKS,
    )

    if memory is not None or "memory" in (ray_remote_args or {}):
        return memory
    if video is None or video.resize is not None:
        return None
    if ctx.target_max_block_size is None:
        return None
    return FRAME_BUDGET_BLOCKS * ctx.target_max_block_size


def _check_checkpoint_id_in_samples(
    samples_schema: "pyarrow.Schema", checkpoint_config: Optional["CheckpointConfig"]
) -> None:
    """Fail a sample read whose checkpoint is keyed on a column the samples
    lack: the checkpoint filters the samples, and every row keeps their
    columns."""
    if checkpoint_config is None or checkpoint_config.id_column is None:
        return
    if checkpoint_config.id_column in samples_schema.names:
        return
    from ray.data.checkpoint.interfaces import InvalidCheckpointingConfig

    raise InvalidCheckpointingConfig(
        f"The checkpoint's id_column {checkpoint_config.id_column!r} is not a "
        f"column of the samples, whose columns are {samples_schema.names}. Key the "
        "checkpoint on a column that names each sample, such as "
        '`id_column="sample_id"`, or add that column to the samples.'
    )


def _without_checkpoint(dataset: Dataset) -> Dataset:
    """``dataset`` without the checkpoint config, for planning to inspect.

    Planning's reads of the samples are no write, so under the checkpoint
    config their plans would only warn that they cannot checkpoint.
    """
    context = dataset.context.copy()
    context.checkpoint_config = None
    return Dataset(
        LogicalPlan(dataset._logical_plan.dag, context), context, dataset._in_stats
    )


def _samples_schema(
    samples: Dataset, probe: Optional["pyarrow.Table"]
) -> "pyarrow.Schema":
    """The samples' Arrow schema, from their plan when it is known without
    running them, else from the probed first samples.

    Running the samples for their schema would run them a second time, after
    the probe: all of them when they end in a sort.
    """
    import pyarrow as pa

    planned = _without_checkpoint(samples).schema(fetch_if_missing=False)
    if planned is not None and isinstance(planned.base_schema, pa.Schema):
        return planned.base_schema
    if probe is not None:
        return probe.schema
    # Only an empty samples dataset gets here.
    schema = _without_checkpoint(samples).schema()
    if schema is None:
        raise ValueError("The samples dataset has no schema: is it empty?")
    if not isinstance(schema.base_schema, pa.Schema):
        raise ValueError(
            "The samples dataset is empty and its blocks are not Arrow "
            "tables, so its column types are unknown."
        )
    return schema.base_schema


def _first_samples(samples: Dataset, num_samples: int) -> Optional["pyarrow.Table"]:
    """The first ``num_samples`` samples as one Arrow table, or None if there
    are none."""
    probe = _without_checkpoint(samples.limit(num_samples))
    batches = probe.iter_batches(batch_size=num_samples, batch_format="pyarrow")
    return next(iter(batches), None)


def _refuse_local_files_under_ray_client(datasource: Any) -> None:
    """Fail a read of local files through Ray Client, whose read tasks run on
    the cluster and can't see the client's disk."""
    if datasource.supports_distributed_reads:
        return
    import ray.util.client

    if ray.util.client.ray.is_connected():
        raise ValueError(
            "Because you're using Ray Client, read tasks scheduled on the "
            "Ray cluster can't access your local files. To fix this issue, "
            "store files in cloud storage or a distributed filesystem like "
            "NFS."
        )


def _names_local_files(probe: Optional["pyarrow.Table"]) -> bool:
    """Whether the probed samples name files with the ``local://`` scheme, which
    only the driver's node can read."""
    from ray.data._internal.datasource_v2.formats.mcap.mcap_samples import (
        FILES_COLUMN,
    )

    if probe is None:
        return False
    # A null path is left to the read, which reports the sample.
    files = [
        path
        for paths in probe.column(FILES_COLUMN).to_pylist()
        for path in paths or ()
        if path is not None
    ]
    return bool(files) and _is_local_scheme(files)


def _first_files(probe: Optional["pyarrow.Table"]) -> List[str]:
    """The distinct files the probed samples name, in order, from which
    planning settles the decoded topics of a sample read
    (``VideoPlanner.decoded_topics``). A null path is left to the read, which
    reports the sample."""
    from ray.data._internal.datasource_v2.formats.mcap.mcap_samples import (
        FILES_COLUMN,
    )

    files: List[str] = []
    if probe is None:
        return files
    for paths in probe.column(FILES_COLUMN).to_pylist():
        for path in paths or ():
            if path is not None and path not in files:
                files.append(path)
    return files


def _estimate_samples_per_task(
    probe: Optional["pyarrow.Table"],
    datasource: Any,
    filesystem: Optional["pyarrow.fs.FileSystem"],
) -> int:
    """Samples per read task, so a task reads about the read-task budget,
    estimated from the probed samples (``mcap_sample_tasks``)."""
    from ray.data._internal.datasource_v2.formats.mcap.mcap_datasource_v2 import (
        _BIN_PACKING_BYTES,
    )
    from ray.data._internal.datasource_v2.formats.mcap.mcap_sample_rows import (
        SamplePaths,
    )
    from ray.data._internal.datasource_v2.formats.mcap.mcap_sample_tasks import (
        DEFAULT_SAMPLES_PER_TASK,
        samples_per_task,
    )

    if probe is None:
        return DEFAULT_SAMPLES_PER_TASK
    return samples_per_task(
        probe,
        datasource.topic_plans,
        SamplePaths(filesystem),
        _BIN_PACKING_BYTES,
        datasource.sample_summaries,
    )


@PublicAPI(stability="alpha")
def read_mcap(
    paths: Optional[Union[str, List[str]]] = None,
    *,
    samples: Optional[Dataset] = None,
    topics: Optional[Union[List[str], Set[str], Dict[str, TopicSpec]]] = None,
    time_source: Literal["log", "header"] = "log",
    time_range: Optional[Union[Tuple[int, int], TimeRange]] = None,
    message_types: Optional[Union[List[str], Set[str]]] = None,
    include_metadata: bool = True,
    log_time_order: bool = True,
    include_row_id: bool = False,
    video: Optional[VideoOptions] = None,
    video_topics: Optional[Union[List[str], Set[str]]] = None,
    read_granularity: Literal["message", "attachment", "metadata"] = "message",
    filesystem: Optional["pyarrow.fs.FileSystem"] = None,
    parallelism: int = -1,
    num_cpus: Optional[float] = None,
    num_gpus: Optional[float] = None,
    memory: Optional[float] = None,
    partition_filter: Optional[PathPartitionFilter] = None,
    partitioning: Partitioning = None,
    include_paths: bool = False,
    ignore_missing_paths: bool = False,
    shuffle: Optional[Union[Literal["files"], FileShuffleConfig]] = None,
    file_extensions: Optional[List[str]] = None,
    concurrency: Optional[int] = None,
    override_num_blocks: Optional[int] = None,
    # Advanced Ray remote parameters
    label_selector: Optional[Dict[str, str]] = None,
    fallback_strategy: Optional[List[Dict[str, Any]]] = None,
    max_calls: Optional[int] = None,
    resources: Optional[Dict[str, float]] = None,
    accelerator_type: Optional[str] = None,
    runtime_env: Optional[Dict[str, Any]] = None,
    ray_remote_args: Optional[Dict[str, Any]] = None,
) -> Dataset:
    """Create a :class:`~ray.data.Dataset` from MCAP (Message Capture) files.

    MCAP is a format commonly used in robotics and autonomous systems for storing
    ROS2 messages and other time-series data. This reader provides predicate pushdown
    optimization for efficient filtering by topics, time ranges, and message types.

    Each row is one message. The ``data`` column holds decoded JSON values when
    every selected topic is JSON-encoded, and the raw payload bytes otherwise.
    To decode the JSON topics of a recording that also has other encodings,
    select them with ``topics`` or ``message_types``. JSON values are typed from
    the values each read task holds: a field that only some files have is null
    in the other rows, and a field whose type differs between files, such as a
    number in one and a string in another, fails where their rows are combined.
    On the V2 datasource, ``Dataset.schema()`` types them before reading, from
    the selected messages of the first chunk that holds one. A field that first
    appears in a later chunk or file is missing from that schema.

    By default, ``read_mcap`` reads through the V2 datasource
    (``DataContext.use_datasource_v2``). Its rows differ from the legacy reader's
    in three ways:

    - ``schema_data`` and the new ``channel_metadata`` column are
      dictionary-encoded, so a block stores each channel's values once. pandas
      shows them as category columns. Cast them to ``binary`` and ``string``
      before you group by them or write blocks from several read tasks into one
      Arrow IPC file. Cast ``schema_data`` before you mix this output with the
      legacy reader's in one Parquet folder.
    - A large file is split across read tasks. Its messages keep ``log_time``
      order across the whole file, and files come out in the order they were
      listed, only with ``DataContext.execution_options.preserve_order``.
    - ``override_num_blocks`` has no effect.

    To use the legacy reader, set ``DataContext.get_current().use_datasource_v2``
    to ``False`` or set ``RAY_DATA_USE_DATASOURCE_V2=0``. This also moves
    ``read_parquet`` back to its legacy reader.

    Examples:
        :noindex:

        Read all MCAP files in a directory.

        >>> import ray
        >>> ds = ray.data.read_mcap("s3://bucket/mcap-data/") # doctest: +SKIP
        >>> ds.schema() # doctest: +SKIP

        Read with filtering for specific topics and time range.

        >>> from ray.data.datasource import TimeRange  # doctest: +SKIP
        >>> ds = ray.data.read_mcap( # doctest: +SKIP
        ...     "s3://bucket/mcap-data/", # doctest: +SKIP
        ...     topics={"/camera/image_raw", "/lidar/points"}, # doctest: +SKIP
        ...     time_range=TimeRange(start_time=1000000000, end_time=5000000000), # doctest: +SKIP
        ...     message_types={"sensor_msgs/Image", "sensor_msgs/PointCloud2"} # doctest: +SKIP
        ... ) # doctest: +SKIP

        Alternatively, use a tuple for time range (backwards compatible).

        >>> ds = ray.data.read_mcap( # doctest: +SKIP
        ...     "s3://bucket/mcap-data/", # doctest: +SKIP
        ...     topics={"/camera/image_raw", "/lidar/points"}, # doctest: +SKIP
        ...     time_range=(1000000000, 5000000000), # doctest: +SKIP
        ... ) # doctest: +SKIP

        Read multiple local files with include_paths.

        >>> ray.data.read_mcap( # doctest: +SKIP
        ...     ["local:///path/to/file1.mcap", "local:///path/to/file2.mcap"], # doctest: +SKIP
        ...     include_paths=True # doctest: +SKIP
        ... ) # doctest: +SKIP

        Read with topic filtering and metadata inclusion.

        >>> ds = ray.data.read_mcap( # doctest: +SKIP
        ...     "data.mcap", # doctest: +SKIP
        ...     topics={"/camera/image_raw", "/lidar/points"}, # doctest: +SKIP
        ...     include_metadata=True, # doctest: +SKIP
        ...     include_paths=True # doctest: +SKIP
        ... ) # doctest: +SKIP

        Read one training sample per row: each topic's steps around the
        sample's anchor, with the samples' own columns passed through.

        >>> from ray.data.datasource.mcap import TopicSpec, steps  # doctest: +SKIP
        >>> samples = ray.data.read_parquet("s3://bucket/samples/")  # doctest: +SKIP
        >>> ds = ray.data.read_mcap(  # doctest: +SKIP
        ...     samples=samples,  # doctest: +SKIP
        ...     topics={  # doctest: +SKIP
        ...         "/cam/head": TopicSpec(steps.before(0.5, fps=10)),  # doctest: +SKIP
        ...         "/joint_states": TopicSpec(steps.before(1, fps=50), pad="zeros"),  # doctest: +SKIP
        ...         "/action": TopicSpec(steps.after(1, fps=5), pad="raise"),  # doctest: +SKIP
        ...     },  # doctest: +SKIP
        ... )  # doctest: +SKIP

        Store ``schema_data`` as plain bytes, as the legacy reader does.

        >>> import pyarrow as pa # doctest: +SKIP
        >>> def plain_schema_data(t: pa.Table) -> pa.Table: # doctest: +SKIP
        ...     i = t.schema.get_field_index("schema_data") # doctest: +SKIP
        ...     return t.set_column(i, "schema_data", t["schema_data"].cast(pa.binary())) # doctest: +SKIP
        >>> ds = ds.map_batches(plain_schema_data, batch_format="pyarrow") # doctest: +SKIP

    Args:
        paths: A single file or directory, or a list of file or directory paths.
            A list of paths can contain both files and directories. Leave it out
            when ``samples`` names the files.
        samples: A :class:`~ray.data.Dataset` of training samples to read, one
            output row each, in place of ``paths``. Each sample has ``files``, a
            list of one MCAP path, and its clip ``clip_start`` and ``clip_end``:
            integer nanoseconds of log time, the clip's end exclusive. A sample
            also needs an ``anchor`` inside its clip when a topic measures from
            it. ``topics`` then maps each topic to a
            :class:`~ray.data.datasource.mcap.TopicSpec`: where the topic's steps
            fall, around the anchor or inside the clip, and which message fills
            each. A row keeps the sample's columns and adds, per topic,
            ``data:<topic>`` with each step's payload, ``times:<topic>`` with each
            step's log time and ``is_pad:<topic>``, which is ``True`` for a padded
            step, as ``read_lerobot``'s ``{key}_is_pad`` is. With ``video``, a
            video topic has ``frames:<topic>`` in place of ``data:<topic>``. A
            ``sample_id`` column names a sample in errors. A read task takes as
            many samples as read about ``RAY_DATA_MCAP_BIN_PACKING_BYTES`` of
            chunks (128 MiB by default), estimated from the first samples. It
            reads each file's samples in anchor order, so samples sorted by
            file and anchor share chunks. Sort them, then call
            ``.materialize()``: planning reads the first samples to size the
            read tasks, so an unmaterialized sort runs twice. Rows don't
            keep the samples' order, even with ``preserve_order``: a task's rows
            come file by file, in the order the task first meets each file, and
            by anchor within a file, and where tasks start depends on the
            estimate. To match rows to samples, join on a sample column such as
            ``sample_id``, not on position. Requires the V2 datasource.
        topics: Optional list or set of topic names to include. If specified, only
            messages from these topics will be read. With ``samples``, a dict from
            each topic to its :class:`~ray.data.datasource.mcap.TopicSpec`, in the
            order the row's columns take.
        time_source: The clock of a sample's clip and anchor. Only ``"log"``, the
            messages' ``log_time``, is supported so far.
        time_range: Optional time range for filtering messages by timestamp. Can be either
            a tuple of (start_time, end_time) in nanoseconds (for backwards compatibility)
            or a TimeRange object. Both values must be non-negative and start_time < end_time.
        message_types: Optional list or set of message type names (schema names) to
            include. Only messages with matching schema names will be read.
        include_metadata: Whether to include MCAP metadata fields in the output.
            Defaults to True. When True, includes schema, channel, and message metadata.
            On the V2 datasource, ``channel_metadata`` holds each channel's
            metadata map as JSON text with sorted keys, such as ROS 2's
            ``offered_qos_profiles``; read it with ``json.loads``. It and
            ``schema_data`` are dictionary-encoded, so a block stores each of a
            channel's values once.
        log_time_order: Whether each file's messages come out in ascending
            ``log_time`` order. Defaults to True. Messages with equal log times
            keep the order they were written in. If False, messages come in the
            order they were written. ``False`` requires the V2 datasource. On
            the V2 datasource (``DataContext.use_datasource_v2``), a read task
            holds about ``RAY_DATA_MCAP_BIN_PACKING_BYTES`` of estimated read
            memory (128 MiB by default). A large file is split across several
            tasks, and small files can share one. Each task returns each of its
            files in order, but tasks finish in any order, so a split file is in
            order only within each task. With
            ``DataContext.execution_options.preserve_order``, files come out in
            the order they were listed, and with ``log_time_order`` they are not
            split: each file is read by one task, so it comes out in order from
            start to end. That task holds the chunks that overlap in time
            together, so a file whose chunks all overlap is held whole. A file
            without a chunk index is always read by one task, which holds its
            selected messages in memory to sort them.
        include_row_id: If ``True``, add a ``row_id`` column with a deterministic
            id per message, built from the file path and the message's position
            in the file. A message gets the same id on every run, however the
            read is split into tasks, so the column can serve as the
            ``id_column`` of a :class:`~ray.data.checkpoint.CheckpointConfig`.
            Turned on automatically when the current checkpoint config's
            ``id_column`` is ``row_id``. Requires the V2 datasource
            (``DataContext.use_datasource_v2``). ``read_mcap`` refuses
            ``CheckpointConfig(generated_id_column=...)``, which only
            ``read_parquet`` supports.
        read_granularity: What one row is. ``"message"`` (the default) is one
            message per row. ``"attachment"`` and ``"metadata"`` return the files'
            Attachment or Metadata records, one per row. An attachment row has
            ``path``, ``name``, ``media_type``, ``log_time``, ``create_time`` and
            ``data``. A metadata row has ``path``, ``name`` and ``metadata``, a
            ``map<string, string>``. ``topics``, ``message_types``,
            ``include_paths`` and ``include_metadata=False`` do not apply to
            these two, and ``time_range`` applies only to attachments. Records
            are read by byte offset from the summary's index. A read task takes
            records up to the read-task budget, counting each at three times its
            size for the memory reading it takes, from at most 16 files
            (``RAY_DATA_MCAP_RECORD_FILES_PER_READ_TASK``). Requires the V2
            datasource.
        video: A :class:`~ray.data.datasource.mcap.VideoOptions` that decodes the
            video topics inside the read task. In a read of paths every selected
            topic must be video (see ``video_topics``), and each row is one RGB
            frame in a ``frame`` column, ``uint8`` of shape ``(height, width,
            3)``, in place of ``data``. Each topic's frames come in ``log_time``
            order, but a frame can come after a later frame of another topic: a
            decoder may hold frames back, as the AV1 one does. Every message's
            frame is kept; for frames at a lower rate, use a sample read with
            ``steps.across(fps=...)`` over clips of each recording. In a sample
            read, each video topic's steps become a ``frames:<topic>`` tensor of
            shape ``(steps, height, width, 3)`` in place of ``data:<topic>``.
            ``resize`` scales frames to exactly ``(height, width)``, stretching them
            when the aspect ratio differs. A sample row whose frames exceed
            ``RAY_DATA_MCAP_MAX_ROW_BYTES`` fails the read. In a sample read without
            ``resize``, each read task reserves the frames it may hold as
            ``memory``, twice ``DataContext.target_max_block_size`` (256 MiB by
            default). Requires the V2 datasource, ``av`` for H.264, H.265, VP9 and
            AV1, and ``Pillow`` for JPEG and PNG.
        video_topics: Topics that carry compressed video or images under a
            schema name ``read_mcap`` does not know, for ``video``. Topics with
            a known video schema need no entry: Foxglove's ``CompressedVideo``
            and ``CompressedImage`` in their ROS 1, ROS 2 and protobuf names, and
            ROS's ``sensor_msgs`` ``CompressedImage``. A listed topic's codec is
            read from its payloads. With ``topics``, every entry must be one of
            them. Requires the V2 datasource.
        filesystem: The PyArrow filesystem implementation to read from.
        parallelism: This argument is deprecated. Use ``override_num_blocks`` argument.
        num_cpus: The number of CPUs to reserve for each parallel read worker.
        num_gpus: The number of GPUs to reserve for each parallel read worker. For
            example, specify `num_gpus=1` to request 1 GPU for each parallel read worker.
        memory: The heap memory in bytes to reserve for each parallel read worker.
            A sample read with ``video`` and no ``resize`` reserves its decoded
            frames unless this is given (see ``video``).
        partition_filter: A :class:`~ray.data.datasource.partitioning.PathPartitionFilter`.
            Use with a custom callback to read only selected partitions of a dataset.
        partitioning: A :class:`~ray.data.datasource.partitioning.Partitioning` object
            that describes how paths are organized. Defaults to ``None``.
        include_paths: If ``True``, include the path to each file. File paths are
            stored in the ``'path'`` column.
        ignore_missing_paths: If True, ignores any file paths in ``paths`` that are not
            found. Defaults to False.
        shuffle: If setting to "files", randomly shuffle input files order before read.
            If setting to :class:`~ray.data.FileShuffleConfig`, you can pass a seed to
            shuffle the input files. Defaults to not shuffle with ``None``.
        file_extensions: A list of file extensions to filter files by.
            Defaults to ``["mcap"]``.
        concurrency: The maximum number of Ray tasks to run concurrently. Set this
            to control number of tasks to run concurrently. This doesn't change the
            total number of tasks run or the total number of output blocks. By default,
            concurrency is dynamically decided based on the available resources.
        override_num_blocks: Override the number of output blocks from all read tasks.
            By default, the number of output blocks is dynamically decided based on
            input data size and available resources. You shouldn't manually set this
            value in most cases. The V2 datasource ignores it and logs a warning: it
            sizes each read task by bytes instead, about 128 MiB by default
            (``RAY_DATA_MCAP_BIN_PACKING_BYTES``).

        label_selector: Labels required on the node where each read task runs.
        fallback_strategy: Alternative label requirements that Ray tries in order if
            ``label_selector`` can't be satisfied.
        max_calls: The maximum number of read tasks a worker runs before exiting.
        resources: Custom resources to reserve for each read task, expressed as a
            mapping from resource name to quantity.
        accelerator_type: The accelerator type required for each read task.
        runtime_env: The runtime environment to use for each read task.
        ray_remote_args: Additional options passed to :func:`ray.remote` for each read
            task. This argument is deprecated and will be removed in Ray 2.64. Use the
            named remote parameters instead.
    Returns:
        :class:`~ray.data.Dataset` producing records read from the specified MCAP files.
    """
    _validate_shuffle_arg(shuffle)
    checkpoint_config = DataContext.get_current().checkpoint_config
    if checkpoint_config is not None and checkpoint_config.has_generated_id_column:
        from ray.data.checkpoint.interfaces import InvalidCheckpointingConfig

        raise InvalidCheckpointingConfig(
            "`CheckpointConfig(generated_id_column=...)` works only with "
            "`read_parquet`. For `read_mcap`, use "
            '`CheckpointConfig(id_column="row_id")`. Its `row_id` column gives '
            "each message an id that stays the same on every run."
        )
    if samples is not None:
        _reject_options_of_listed_reads(
            paths=paths,
            time_range=time_range,
            message_types=message_types,
            log_time_order=log_time_order,
            include_row_id=include_row_id,
            read_granularity=read_granularity,
            partition_filter=partition_filter,
            partitioning=partitioning,
            include_paths=include_paths,
            ignore_missing_paths=ignore_missing_paths,
            shuffle=shuffle,
            file_extensions=file_extensions,
            include_metadata=include_metadata,
            parallelism=parallelism,
            override_num_blocks=override_num_blocks,
        )
        return _read_mcap_samples(
            samples,
            topics=topics,
            time_source=time_source,
            video=video,
            video_topics=video_topics,
            filesystem=filesystem,
            num_cpus=num_cpus,
            num_gpus=num_gpus,
            memory=memory,
            concurrency=concurrency,
            label_selector=label_selector,
            fallback_strategy=fallback_strategy,
            max_calls=max_calls,
            resources=resources,
            accelerator_type=accelerator_type,
            runtime_env=runtime_env,
            ray_remote_args=ray_remote_args,
        )
    if paths is None:
        raise ValueError(
            "read_mcap needs the paths to read, or a dataset of samples to read "
            "(samples=...)."
        )
    if isinstance(topics, collections.abc.Mapping):
        raise ValueError(
            "topics maps each topic to a TopicSpec only in a sample read: pass "
            "samples=... too, or list the topics to read."
        )
    if time_source != "log":
        raise ValueError(
            f"time_source={time_source!r} applies only to a sample read "
            "(samples=...)."
        )

    if file_extensions is None:
        file_extensions = ["mcap"]

    # Convert tuple time_range to TimeRange for backwards compatibility
    if time_range is not None and isinstance(time_range, tuple):
        if len(time_range) != 2:
            raise ValueError(
                "Time range must be a tuple of (start_time, end_time): got "
                f"{time_range}"
            )
        time_range = TimeRange(start_time=time_range[0], end_time=time_range[1])

    from ray.data._internal.datasource_v2.formats.mcap.mcap_options import (
        ROW_ID_COLUMN,
    )

    ctx = DataContext.get_current()
    if checkpoint_config is not None and checkpoint_config.id_column == ROW_ID_COLUMN:
        # A checkpoint keyed on ``row_id`` needs the column in the read output.
        include_row_id = True
    if ctx.use_datasource_v2:
        from ray.data._internal.datasource_v2.formats.mcap.mcap_datasource_v2 import (
            _BIN_PACKING_BYTES,
            MCAPDatasourceV2,
        )

        num_blocks = _get_num_output_blocks(parallelism, override_num_blocks)
        if num_blocks != -1:
            given = (
                "parallelism" if override_num_blocks is None else "override_num_blocks"
            )
            logger.warning(
                f"`read_mcap` ignores `{given}` with the V2 datasource. It sizes "
                f"each read task by bytes instead, about "
                f"{_BIN_PACKING_BYTES / 2**20:g} MiB "
                "(RAY_DATA_MCAP_BIN_PACKING_BYTES)."
            )
        datasource_v2 = MCAPDatasourceV2(
            paths=paths if isinstance(paths, list) else [paths],
            topics=topics,
            time_range=time_range,
            message_types=message_types,
            include_metadata=include_metadata,
            log_time_order=log_time_order,
            include_row_id=include_row_id,
            include_paths=include_paths,
            read_granularity=read_granularity,
            video=video,
            video_topics=video_topics,
            filesystem=filesystem,
            partitioning=partitioning,
            partition_filter=partition_filter,
            file_extensions=file_extensions,
            ignore_missing_paths=ignore_missing_paths,
            shuffle=shuffle,
        )
        return _read_datasource_v2(
            datasource_v2,
            parallelism=num_blocks,
            num_cpus=num_cpus,
            num_gpus=num_gpus,
            memory=memory,
            ray_remote_args=ray_remote_args,
            label_selector=label_selector,
            fallback_strategy=fallback_strategy,
            max_calls=max_calls,
            resources=resources,
            accelerator_type=accelerator_type,
            runtime_env=runtime_env,
            concurrency=concurrency,
            partition_filter=partition_filter,
        )

    if (
        not log_time_order
        or include_row_id
        or read_granularity != "message"
        or video is not None
        or video_topics
    ):
        raise NotImplementedError(
            "`log_time_order=False`, `include_row_id`, a checkpoint keyed on "
            "`row_id`, `read_granularity`, `video` and `video_topics` on "
            "`read_mcap` require the V2 datasource. Enable it with "
            "`ray.data.DataContext.get_current().use_datasource_v2 = True` "
            "(or set RAY_DATA_USE_DATASOURCE_V2=1)."
        )

    datasource = MCAPDatasource(
        paths,
        topics=topics,
        time_range=time_range,
        message_types=message_types,
        include_metadata=include_metadata,
        filesystem=filesystem,
        meta_provider=DefaultFileMetadataProvider(),
        partition_filter=partition_filter,
        partitioning=partitioning,
        ignore_missing_paths=ignore_missing_paths,
        shuffle=shuffle,
        include_paths=include_paths,
        file_extensions=file_extensions,
    )
    return read_datasource(
        datasource,
        parallelism=parallelism,
        num_cpus=num_cpus,
        num_gpus=num_gpus,
        memory=memory,
        ray_remote_args=ray_remote_args,
        label_selector=label_selector,
        fallback_strategy=fallback_strategy,
        max_calls=max_calls,
        resources=resources,
        accelerator_type=accelerator_type,
        runtime_env=runtime_env,
        concurrency=concurrency,
        override_num_blocks=override_num_blocks,
    )


@PublicAPI(stability="alpha")
def read_lerobot(
    root: Union[str, List[str]],
    *,
    episodes: Optional[List[int]] = None,
    read_granularity: Literal["file", "episode", "dataset"] = "file",
    filesystem: Optional[
        "pyarrow.fs.FileSystem | fsspec.spec.AbstractFileSystem"
    ] = None,
    frame_tolerance_s: Optional[float] = None,
    delta_timestamps: Optional[Dict[str, List[float]]] = None,
    delta_tolerance_s: float = 1e-4,
    storage_options: Optional[Dict[str, Any]] = None,
    num_cpus: Optional[float] = None,
    num_gpus: Optional[float] = None,
    memory: Optional[float] = None,
    concurrency: Optional[int] = None,
    override_num_blocks: Optional[int] = None,
    # Advanced Ray remote parameters
    label_selector: Optional[Dict[str, str]] = None,
    fallback_strategy: Optional[List[Dict[str, Any]]] = None,
    max_calls: Optional[int] = None,
    resources: Optional[Dict[str, float]] = None,
    accelerator_type: Optional[str] = None,
    runtime_env: Optional[Dict[str, Any]] = None,
    ray_remote_args: Optional[Dict[str, Any]] = None,
) -> Dataset:
    """Creates a :class:`~ray.data.Dataset` from a LeRobot v3 dataset.

    `LeRobot <https://huggingface.co/lerobot>`_ is a platform for sharing datasets
    and pretrained models for real-world robotics. A LeRobot v3 dataset stores
    low-dimensional data (state, action, timestamps) in chunked Parquet files and
    camera observations either as chunked MP4 video files or as encoded images
    stored inline in the Parquet rows.  This reader decodes camera frames (video
    via torchcodec, images via Pillow) and aligns them with the parquet data
    using episode metadata.

    Output columns include ``index``, ``episode_index``, ``frame_index``,
    ``timestamp``, state/action vectors, decoded camera frames (as variable-shaped
    uint8 tensors), ``task`` (string), ``dataset_index`` (int32, identifies the
    source root when reading multiple datasets), and ``stats``. ``stats`` is a
    JSON string of the source dataset's per-feature normalization statistics,
    keyed by feature name (e.g. ``{"action": {"mean": [...], "std": [...]}}``),
    for downstream normalization of state/action vectors. It is a per-dataset
    constant: the same value on every row, dictionary-encoded so it is stored
    once per block rather than duplicated. It is ``"{}"`` when the dataset has
    no stats.

    Examples:
        Read a LeRobot v3 dataset from a public S3 bucket (anonymous access):

        >>> import ray
        >>> ds = ray.data.read_lerobot(  # doctest: +SKIP
        ...     "s3://anonymous@ray-example-data/lerobot/libero-mini",
        ... )
        >>> ds.schema()  # doctest: +SKIP

        One read task per episode (instead of per file group):

        >>> ds = ray.data.read_lerobot(  # doctest: +SKIP
        ...     "s3://anonymous@ray-example-data/lerobot/libero-mini",
        ...     read_granularity="episode",
        ... )

        Read multiple datasets as one (paths may be local or cloud URIs):

        >>> ds = ray.data.read_lerobot(  # doctest: +SKIP
        ...     ["/path/to/ds1", "/path/to/ds2"],
        ... )

        Return a temporal window per frame -- here the last 3 image frames and the
        next 2 actions, each stacked along a new leading time axis with a
        companion ``*_is_pad`` mask:

        >>> ds = ray.data.read_lerobot(  # doctest: +SKIP
        ...     "s3://anonymous@ray-example-data/lerobot/libero-mini",
        ...     delta_timestamps={
        ...         "observation.images.image": [-0.2, -0.1, 0.0],
        ...         "action": [0.0, 0.1],
        ...     },
        ... )

    Args:
        root: Path or URI to the dataset root (local, ``gs://``, ``s3://``),
            or a list of such paths to read multiple datasets as one.
            All roots must share the same ``video_keys``, ``image_keys``,
            ``fps``, and non-video feature names.
        episodes: If given, read only these ``episode_index`` values. This is a
            read-time pushdown -- other episodes' parquet rows and video files
            are never opened -- so it is cheaper than reading everything and
            ``filter``-ing afterward. Row values are preserved, not renumbered:
            ``index``, ``episode_index``, ``frame_index`` and ``timestamp`` keep
            their original values, so ``index`` becomes non-contiguous (gaps
            where episodes were skipped). Applied per root when reading multiple
            roots; requesting an ``episode_index`` absent from every root
            raises. ``None`` (the default) reads all episodes.
        read_granularity: How rows are grouped into the base read tasks. A *file
            group* is the set of consecutive episodes whose frames share one
            physical file (an mp4 per camera for video datasets, or the data
            parquet for image datasets). ``"file"`` (the default) emits one task
            per file group, so each file is opened once; ``"episode"`` emits one
            task per episode. Use ``override_num_blocks`` to tune the final
            number of output blocks.

            ``"dataset"`` reads at the granularity of entire LeRobot datasets
            and is intended for reading a very large number of them. It defers
            all per-dataset metadata resolution to the read tasks -- only the
            first root is resolved on the driver, for a representative schema --
            so planning stays cheap as the root count grows. A dataset is the
            atomic read unit and is never split across tasks, so this mode emits
            at most one task per dataset and ``override_num_blocks`` may not
            exceed the number of datasets. All roots must be homogeneous with
            the first (same ``video_keys`` / ``image_keys`` / ``fps`` /
            non-camera features); unlike the other granularities this is not
            pre-checked on the driver.
        filesystem: Filesystem for reading metadata and parquet. A pyarrow
            ``FileSystem`` (wrapped internally with ``ArrowFSWrapper``) or an
            fsspec ``AbstractFileSystem``. By default it is selected from the URI
            scheme, including the ``s3://anonymous@bucket/…`` convention for
            public buckets. For credentialed cloud datasets the recommended setup
            is a pyarrow ``filesystem`` together with ``storage_options`` (see
            below): the filesystem covers metadata and parquet, and
            ``storage_options`` supplies the credentials for the by-URI video
            decode path.
        frame_tolerance_s: Max seconds a decoded video frame's timestamp may
            differ from a row's timestamp before it is rejected. ``None`` (the
            default) uses ``0.5 / fps`` — half a frame interval, e.g. ~0.05s at
            10fps. Increase to tolerate timestamp jitter; decrease for stricter
            alignment.
        delta_timestamps: Optional ``{feature_key: [offsets_in_seconds]}`` mapping
            requesting a temporal window per frame. For each frame, the listed
            feature is returned stacked over the offsets -- a new leading time
            dimension (e.g. a camera frame becomes ``(T, H, W, C)``, an ``action``
            vector becomes ``(T, action_dim)``) and a boolean ``{key}_is_pad``
            column of shape ``(T,)``. Offsets are converted to frame steps via the
            dataset ``fps`` (each must align to the frame grid, i.e. be a multiple
            of ``1 / fps``) and clamped to the anchor frame's episode: an
            offset falling before the episode's first frame or after its last
            returns the nearest in-episode frame and sets ``is_pad`` ``True`` for
            that slot. Features not listed keep their single-frame output. ``None``
            (the default) disables temporal windows.

            .. note::
               When ``delta_timestamps`` is set, reads are **episode-aligned**:
               each read task always covers whole episodes, so
               ``override_num_blocks`` cannot split an episode across tasks. It
               must not exceed the number of episodes (with
               ``read_granularity="episode"``) or file groups (with ``"file"``) --
               a larger value raises ``ValueError``. Leaving it unset reads one
               task per episode / file group.
        delta_tolerance_s: Frame-grid tolerance in seconds for ``delta_timestamps``
            offsets. Each offset must be a multiple of ``1 / fps`` within this
            tolerance. Defaults to ``1e-4`` (matching lerobot's ``LeRobotDataset``).
            Ignored when ``delta_timestamps`` is ``None``.
        storage_options: fsspec storage options (e.g. credentials or a custom
            ``endpoint_url``). They supply the credentials for the by-URI video
            decode path -- videos are streamed directly through torchcodec /
            fsspec, not through ``filesystem`` -- so pass them alongside a pyarrow
            ``filesystem`` for credentialed cloud video. When ``filesystem`` is
            not given, they also resolve the metadata / parquet filesystem.
        num_cpus: The number of CPUs to reserve for each parallel read worker.
            Video decoding is CPU-intensive, so raising this (and lowering
            ``concurrency``) can prevent oversubscription.
        num_gpus: The number of GPUs to reserve for each parallel read worker.
            Video frames are decoded on CPU (torchcodec), so this does not
            accelerate decoding -- it only reserves GPUs for the read tasks.
        memory: The heap memory in bytes to reserve for each parallel read
            worker.
        concurrency: The maximum number of Ray tasks to run concurrently. Set
            this to control number of tasks to run concurrently. This doesn't
            change the total number of tasks run or the total number of output
            blocks. By default, concurrency is dynamically decided based on the
            available resources. Use it to cap the number of simultaneous video
            decoders.
        override_num_blocks: Override the number of output blocks from all read
            tasks. By default this follows ``read_granularity``: one read task
            per file group (per video file for video datasets, per data-parquet
            file for image/tabular ones), or per episode, so each file is opened
            once; raise it (e.g. to your cluster's CPU count) to
            parallelize a monolithic dataset across more workers. Splitting a
            file group re-opens its file(s) once per sub-task, so higher
            parallelism trades amortized file opens for more concurrency;
            lowering it merges groups.

        label_selector: Labels required on the node where each read task runs.
        fallback_strategy: Alternative label requirements that Ray tries in order if
            ``label_selector`` can't be satisfied.
        max_calls: The maximum number of read tasks a worker runs before exiting.
        resources: Custom resources to reserve for each read task, expressed as a
            mapping from resource name to quantity.
        accelerator_type: The accelerator type required for each read task.
        runtime_env: The runtime environment to use for each read task.
        ray_remote_args: Additional options passed to :func:`ray.remote` for each read
            task. This argument is deprecated and will be removed in Ray 2.64. Use the
            named remote parameters instead.
    Returns:
        A :class:`~ray.data.Dataset` of fully-decoded frames with state, action,
        camera, task, and metadata columns.
    """
    # Validated here rather than only in ``LeRobotDatasource`` so the message
    # lists every granularity this API accepts -- the datasource proper never
    # sees ``"dataset"``, and keeps its own (narrower) check for direct use.
    valid_granularities = ("file", "episode", "dataset")
    if read_granularity not in valid_granularities:
        raise ValueError(
            f"read_granularity must be one of {list(valid_granularities)}, got "
            f"{read_granularity!r}."
        )

    if read_granularity == "dataset":
        # A dataset is the atomic read unit here and is never split across
        # tasks, so per-dataset metadata resolution is deferred to the read
        # tasks and at most ``num_datasets`` tasks are produced.
        datasource = LeRobotPerDatasetDatasource(
            root,
            episodes=episodes,
            filesystem=filesystem,
            storage_options=storage_options,
            frame_tolerance_s=frame_tolerance_s,
            delta_timestamps=delta_timestamps,
            delta_tolerance_s=delta_tolerance_s,
        )
        if (
            override_num_blocks is not None
            and override_num_blocks > datasource.num_datasets
        ):
            # Fail loudly rather than silently delivering fewer blocks than
            # requested.
            raise ValueError(
                f"override_num_blocks={override_num_blocks} is greater than the "
                f"number of datasets ({datasource.num_datasets}). "
                f"read_granularity='dataset' produces at most one read task per "
                f"dataset, so it cannot deliver {override_num_blocks} blocks. Set "
                f"override_num_blocks <= {datasource.num_datasets}, or use "
                f"read_granularity='episode' or 'file' to split within a dataset."
            )
        # Do NOT default override_num_blocks to a per-dataset count here: with a
        # very large number of datasets that would create as many blocks.
        # Leaving it None lets Ray pick a bounded parallelism (the datasource
        # reports a None size estimate; see estimate_inmemory_data_size).
    else:
        datasource = LeRobotDatasource(
            root=root,
            episodes=episodes,
            read_granularity=read_granularity,
            filesystem=filesystem,
            storage_options=storage_options,
            frame_tolerance_s=frame_tolerance_s,
            delta_timestamps=delta_timestamps,
            delta_tolerance_s=delta_tolerance_s,
        )
        if override_num_blocks is None:
            # Default to one read task per video-file group. Ray's generic
            # block-count floor would over-split a video read, where each split
            # re-opens a file and re-inits a torchcodec decoder -- a cost a small
            # dataset can't amortize. An explicit override_num_blocks still
            # splits/merges from this base (e.g. to parallelize a monolithic mp4).
            override_num_blocks = datasource.default_num_blocks()
    return read_datasource(
        datasource,
        num_cpus=num_cpus,
        num_gpus=num_gpus,
        memory=memory,
        ray_remote_args=ray_remote_args,
        label_selector=label_selector,
        fallback_strategy=fallback_strategy,
        max_calls=max_calls,
        resources=resources,
        accelerator_type=accelerator_type,
        runtime_env=runtime_env,
        concurrency=concurrency,
        override_num_blocks=override_num_blocks,
    )


@PublicAPI(stability="alpha")
def read_webdataset(
    paths: Union[str, List[str]],
    *,
    filesystem: Optional["pyarrow.fs.FileSystem"] = None,
    parallelism: int = -1,
    num_cpus: Optional[float] = None,
    num_gpus: Optional[float] = None,
    memory: Optional[float] = None,
    arrow_open_stream_args: Optional[Dict[str, Any]] = None,
    partition_filter: Optional[PathPartitionFilter] = None,
    decoder: Optional[Union[bool, str, callable, list]] = True,
    fileselect: Optional[Union[list, callable]] = None,
    filerename: Optional[Union[list, callable]] = None,
    suffixes: Optional[Union[list, callable]] = None,
    verbose_open: bool = False,
    shuffle: Optional[Union[Literal["files"], FileShuffleConfig]] = None,
    include_paths: bool = False,
    file_extensions: Optional[List[str]] = None,
    concurrency: Optional[int] = None,
    override_num_blocks: Optional[int] = None,
    expand_json: bool = False,
    # Advanced Ray remote parameters
    label_selector: Optional[Dict[str, str]] = None,
    fallback_strategy: Optional[List[Dict[str, Any]]] = None,
    max_calls: Optional[int] = None,
    resources: Optional[Dict[str, float]] = None,
    accelerator_type: Optional[str] = None,
    runtime_env: Optional[Dict[str, Any]] = None,
    ray_remote_args: Optional[Dict[str, Any]] = None,
) -> Dataset:
    """Create a :class:`~ray.data.Dataset` from
    `WebDataset <https://github.com/webdataset/webdataset>`_ files.

    Note:
        With ``DataContext.use_datasource_v2`` enabled:

        - A field whose dtype differs between samples can fail the read.
        - The default decoder returns grayscale images as ``(H, W, 1)``.
        - Arrays in one field whose number of dimensions differs between
          samples, such as ``.npy`` members, can get a leading axis of size 1.

    Args:
        paths: A single file/directory path or a list of file/directory paths.
            A list of paths can contain both files and directories.
        filesystem: The filesystem implementation to read from.
        parallelism: This argument is deprecated. Use ``override_num_blocks`` argument.
        num_cpus: The number of CPUs to reserve for each parallel read worker.
        num_gpus: The number of GPUs to reserve for each parallel read worker. For
            example, specify `num_gpus=1` to request 1 GPU for each parallel read
            worker.
        memory: The heap memory in bytes to reserve for each parallel read worker.
        arrow_open_stream_args: Key-word arguments passed to
            `pyarrow.fs.FileSystem.open_input_stream <https://arrow.apache.org/docs/python/generated/pyarrow.fs.FileSystem.html>`_.
            To read a compressed TFRecord file,
            pass the corresponding compression type (e.g. for ``GZIP`` or ``ZLIB``, use
            ``arrow_open_stream_args={'compression': 'gzip'}``).
        partition_filter: Path-based partition filter, if any. Can be used
            with a custom callback to read only selected partitions of a dataset.
        decoder: A function or list of functions to decode the data.
        fileselect: A callable or list of glob patterns to select files.
        filerename: A function or list of tuples to rename files prior to grouping.
        suffixes: A function or list of suffixes to select for creating samples.
        verbose_open: Whether to print the file names as they are opened.
        shuffle: If setting to "files", randomly shuffle input files order before read.
            if setting to ``FileShuffleConfig``, the random seed can be passed toshuffle the
            input files, i.e. ``FileShuffleConfig(seed = 42)``.
            Defaults to not shuffle with ``None``.
        include_paths: If ``True``, include the path to each file. File paths are
            stored in the ``'path'`` column.
        file_extensions: A list of file extensions to filter files by.
        concurrency: The maximum number of Ray tasks to run concurrently. Set this
            to control number of tasks to run concurrently. This doesn't change the
            total number of tasks run or the total number of output blocks. By default,
            concurrency is dynamically decided based on the available resources.
        override_num_blocks: Override the number of output blocks from all read tasks.
            By default, the number of output blocks is dynamically decided based on
            input data size and available resources. You shouldn't manually set this
            value in most cases.
        expand_json: If ``True``, expand JSON objects into individual samples.
            Defaults to ``False``.

        label_selector: Labels required on the node where each read task runs.
        fallback_strategy: Alternative label requirements that Ray tries in order if
            ``label_selector`` can't be satisfied.
        max_calls: The maximum number of read tasks a worker runs before exiting.
        resources: Custom resources to reserve for each read task, expressed as a
            mapping from resource name to quantity.
        accelerator_type: The accelerator type required for each read task.
        runtime_env: The runtime environment to use for each read task.
        ray_remote_args: Additional options passed to :func:`ray.remote` for each read
            task. This argument is deprecated and will be removed in Ray 2.64. Use the
            named remote parameters instead.

    Returns:
        A :class:`~ray.data.Dataset` that contains the example features.

    Raises:
        ValueError: If a file contains a message that isn't a `tf.train.Example`_.

    .. _tf.train.Example: https://www.tensorflow.org/api_docs/python/tf/train/Example
    """  # noqa: E501

    ctx = DataContext.get_current()
    if ctx.use_datasource_v2:
        from ray.data._internal.datasource_v2.formats.webdataset.webdataset_datasource_v2 import (
            WebDatasetDatasourceV2,
        )

        datasource_v2 = WebDatasetDatasourceV2(
            paths=paths if isinstance(paths, list) else [paths],
            filesystem=filesystem,
            decoder=decoder,
            fileselect=fileselect,
            filerename=filerename,
            suffixes=suffixes,
            verbose_open=verbose_open,
            expand_json=expand_json,
            include_paths=include_paths,
            file_extensions=file_extensions,
            shuffle=shuffle,
            open_stream_args=arrow_open_stream_args,
        )
        return _read_datasource_v2(
            datasource_v2,
            parallelism=_get_num_output_blocks(parallelism, override_num_blocks),
            num_cpus=num_cpus,
            num_gpus=num_gpus,
            memory=memory,
            ray_remote_args=ray_remote_args,
            label_selector=label_selector,
            fallback_strategy=fallback_strategy,
            max_calls=max_calls,
            resources=resources,
            accelerator_type=accelerator_type,
            runtime_env=runtime_env,
            concurrency=concurrency,
            partition_filter=partition_filter,
        )

    datasource = WebDatasetDatasource(
        paths,
        decoder=decoder,
        fileselect=fileselect,
        filerename=filerename,
        suffixes=suffixes,
        verbose_open=verbose_open,
        filesystem=filesystem,
        open_stream_args=arrow_open_stream_args,
        meta_provider=DefaultFileMetadataProvider(),
        partition_filter=partition_filter,
        shuffle=shuffle,
        include_paths=include_paths,
        file_extensions=file_extensions,
        expand_json=expand_json,
    )
    return read_datasource(
        datasource,
        parallelism=parallelism,
        num_cpus=num_cpus,
        num_gpus=num_gpus,
        memory=memory,
        ray_remote_args=ray_remote_args,
        label_selector=label_selector,
        fallback_strategy=fallback_strategy,
        max_calls=max_calls,
        resources=resources,
        accelerator_type=accelerator_type,
        runtime_env=runtime_env,
        concurrency=concurrency,
        override_num_blocks=override_num_blocks,
    )


@PublicAPI
def read_binary_files(
    paths: Union[str, List[str]],
    *,
    include_paths: bool = False,
    filesystem: Optional["pyarrow.fs.FileSystem"] = None,
    parallelism: int = -1,
    num_cpus: Optional[float] = None,
    num_gpus: Optional[float] = None,
    memory: Optional[float] = None,
    arrow_open_stream_args: Optional[Dict[str, Any]] = None,
    partition_filter: Optional[PathPartitionFilter] = None,
    partitioning: Partitioning = None,
    ignore_missing_paths: bool = False,
    shuffle: Optional[Union[Literal["files"], FileShuffleConfig]] = None,
    file_extensions: Optional[List[str]] = None,
    concurrency: Optional[int] = None,
    override_num_blocks: Optional[int] = None,
    # Advanced Ray remote parameters
    label_selector: Optional[Dict[str, str]] = None,
    fallback_strategy: Optional[List[Dict[str, Any]]] = None,
    max_calls: Optional[int] = None,
    resources: Optional[Dict[str, float]] = None,
    accelerator_type: Optional[str] = None,
    runtime_env: Optional[Dict[str, Any]] = None,
    ray_remote_args: Dict[str, Any] = None,
) -> Dataset:
    """Create a :class:`~ray.data.Dataset` from binary files of arbitrary contents.

    Examples:
        Read a file in remote storage.

        >>> import ray
        >>> path = "s3://anonymous@ray-example-data/pdf-sample_0.pdf"
        >>> ds = ray.data.read_binary_files(path)
        >>> ds.schema()
        Column  Type
        ------  ----
        bytes   binary

        Read multiple local files.

        >>> ray.data.read_binary_files( # doctest: +SKIP
        ...     ["local:///path/to/file1", "local:///path/to/file2"])

        Read a file with the filepaths included as a column in the dataset.

        >>> path = "s3://anonymous@ray-example-data/pdf-sample_0.pdf"
        >>> ds = ray.data.read_binary_files(path, include_paths=True)
        >>> ds.take(1)[0]["path"]
        'ray-example-data/pdf-sample_0.pdf'


    Args:
        paths: A single file or directory, or a list of file or directory paths.
            A list of paths can contain both files and directories.
        include_paths: If ``True``, include the path to each file. File paths are
            stored in the ``'path'`` column.
        filesystem: The PyArrow filesystem
            implementation to read from. These filesystems are specified in the
            `PyArrow docs <https://arrow.apache.org/docs/python/api/\
            filesystems.html#filesystem-implementations>`_. Specify this parameter if
            you need to provide specific configurations to the filesystem. By default,
            the filesystem is automatically selected based on the scheme of the paths.
            For example, if the path begins with ``s3://``, the `S3FileSystem` is used.
        parallelism: This argument is deprecated. Use ``override_num_blocks`` argument.
        num_cpus: The number of CPUs to reserve for each parallel read worker.
        num_gpus: The number of GPUs to reserve for each parallel read worker. For
            example, specify `num_gpus=1` to request 1 GPU for each parallel read
            worker.
        memory: The heap memory in bytes to reserve for each parallel read worker.
        arrow_open_stream_args: kwargs passed to
            `pyarrow.fs.FileSystem.open_input_file <https://arrow.apache.org/docs/\
                python/generated/pyarrow.fs.FileSystem.html\
                    #pyarrow.fs.FileSystem.open_input_stream>`_.
        partition_filter: A
            :class:`~ray.data.datasource.partitioning.PathPartitionFilter`.
            Use with a custom callback to read only selected partitions of a
            dataset. By default, no files are filtered.
            By default, this does not filter out any files.
        partitioning: A :class:`~ray.data.datasource.partitioning.Partitioning` object
            that describes how paths are organized. Defaults to ``None``.
        ignore_missing_paths: If True, ignores any file paths in ``paths`` that are not
            found. Defaults to False.
        shuffle: If setting to "files", randomly shuffle input files order before read.
            If setting to :class:`~ray.data.FileShuffleConfig`, you can pass a seed to
            shuffle the input files. Defaults to not shuffle with ``None``.
        file_extensions: A list of file extensions to filter files by.
        concurrency: The maximum number of Ray tasks to run concurrently. Set this
            to control number of tasks to run concurrently. This doesn't change the
            total number of tasks run or the total number of output blocks. By default,
            concurrency is dynamically decided based on the available resources.
        override_num_blocks: Override the number of output blocks from all read tasks.
            By default, the number of output blocks is dynamically decided based on
            input data size and available resources. You shouldn't manually set this
            value in most cases.

        label_selector: Labels required on the node where each read task runs.
        fallback_strategy: Alternative label requirements that Ray tries in order if
            ``label_selector`` can't be satisfied.
        max_calls: The maximum number of read tasks a worker runs before exiting.
        resources: Custom resources to reserve for each read task, expressed as a
            mapping from resource name to quantity.
        accelerator_type: The accelerator type required for each read task.
        runtime_env: The runtime environment to use for each read task.
        ray_remote_args: Additional options passed to :func:`ray.remote` for each read
            task. This argument is deprecated and will be removed in Ray 2.64. Use the
            named remote parameters instead.
    Returns:
        :class:`~ray.data.Dataset` producing rows read from the specified paths.
    """

    datasource = BinaryDatasource(
        paths,
        include_paths=include_paths,
        filesystem=filesystem,
        open_stream_args=arrow_open_stream_args,
        meta_provider=DefaultFileMetadataProvider(),
        partition_filter=partition_filter,
        partitioning=partitioning,
        ignore_missing_paths=ignore_missing_paths,
        shuffle=shuffle,
        file_extensions=file_extensions,
    )
    return read_datasource(
        datasource,
        num_cpus=num_cpus,
        num_gpus=num_gpus,
        memory=memory,
        parallelism=parallelism,
        ray_remote_args=ray_remote_args,
        label_selector=label_selector,
        fallback_strategy=fallback_strategy,
        max_calls=max_calls,
        resources=resources,
        accelerator_type=accelerator_type,
        runtime_env=runtime_env,
        concurrency=concurrency,
        override_num_blocks=override_num_blocks,
    )


@PublicAPI(stability="alpha")
def read_hive(
    table: Optional[str] = None,
    *,
    connection_factory: Callable[[], Connection],
    query: Optional[str] = None,
    schema: Optional["pyarrow.Schema"] = None,
    user: Optional[str] = None,
    limit: Optional[int] = None,
    read_mode: Literal["hs2", "direct"] = "hs2",
    filesystem: Optional["pyarrow.fs.FileSystem"] = None,
    merge_schema: bool = False,
    num_cpus: Optional[float] = None,
    memory: Optional[float] = None,
    resources: Optional[Dict[str, float]] = None,
    label_selector: Optional[Dict[str, str]] = None,
    fallback_strategy: Optional[List[Dict[str, Any]]] = None,
    runtime_env: Optional[Dict[str, Any]] = None,
    override_num_blocks: Optional[int] = None,
) -> Dataset:
    """Read a Hive table or trusted SQL query into a Dataset.

    Install the optional ``impyla`` package on the driver. The default HS2
    mode also needs it on the read worker; direct workers use native file
    and filesystem dependencies instead.
    Configure authentication, transport, and TLS certificate verification in
    ``connection_factory``. ``GSSAPI`` also requires ``impyla[kerberos]`` and
    Kerberos credentials on those nodes.
    The real-server integration test covers ``PLAIN`` with HiveServer2 in
    server mode ``NONE``. It doesn't cover ``NOSASL`` or ``GSSAPI``.

    .. note::

        Query reads require an explicit Arrow schema. DataSourceV2 planning
        needs it on the driver before the read worker executes the query.
        See `issue #66840 <https://github.com/ray-project/ray/issues/66840>`_
        for optional schema inference from the same query execution.
        In HS2 mode, table schema inference checks every column before Dataset
        optimization. If a table has unsupported column types, use ``query``
        to select supported columns and provide a matching schema, even when
        you need only a subset of the table columns.

        In ``read_mode="hs2"``, each Dataset execution runs at most one
        HiveServer2 data query in one Ray task. Ray doesn't retry failed
        HS2 reads. With the default error
        tolerance, a read error or worker loss fails that Dataset execution.
        This API preserves ``DataContext.max_errored_blocks``. If you allow
        block errors, execution can skip failed output and return an
        incomplete result. For table reads, Ray pushes required columns and
        ``Dataset.limit()`` into HiveServer2 when the operation order permits.
        Ray pushes supported parts of top-level AND predicates, including integer
        comparisons, equality between Hive STRING columns and string literals,
        and null checks on simple column names. OR and NOT expressions must be
        translatable as a whole. Ray evaluates remaining filters before any later
        limit. Ray sends query SQL unchanged.
        The ``limit`` argument adds a SQL ``LIMIT`` for table reads.
        The HiveServer2 reader ignores ``override_num_blocks`` with a warning
        to preserve streaming. Output blocks follow Ray's normal block-sizing
        policy. This parameter doesn't parallelize the HiveServer2 query.

        The reader attempts to cancel the HiveServer2 operation and close its
        cursor and connection when reading ends. Closing a Dataset iterator
        can force Ray to stop the read worker before Python cleanup runs.
        Immediate operation cancellation or explicit connection cleanup isn't
        guaranteed.

        For projections containing special column names, Ray reads all columns
        and selects the requested columns locally.

    Notes:
        Direct reads retain Hive's schema. Widening supports only signed
        integers, FLOAT to DOUBLE, and same-scale DECIMAL precision increases,
        including supported ARRAY/MAP/STRUCT types. Top-level CHAR/VARCHAR
        enforce lengths, with padding for CHAR; nested CHAR/VARCHAR is unsupported.
        TIMESTAMP uses timezone-naive microseconds, rounded down even before
        the Unix epoch.
        Filters use converted values.

        Parquet uses names. ORC uses session settings:
        ``orc.force.positional.evolution=true`` selects top-level positions;
        ``orc.schema.evolution.case.sensitive`` controls names. ORC requires
        ``hive.exec.schema.evolution=true`` and
        ``orc.force.positional.evolution.level=1``. Files whose top-level names
        all match ``_col[0-9]+`` follow the session's missing-schema policy.
        Nested fields use names. Missing columns become typed NULLs; extras
        are ignored.

        Parquet schema checks add footer I/O that can repeat across splits
        and delay first output.

    Examples:

        Read a table or a query result. These examples assume
        ``analytics.events`` has exactly two columns, ``id BIGINT`` and
        ``name STRING``, in that order. The ``SELECT *`` example assumes
        HiveServer2 returns ``events.id`` and ``events.name`` as result labels.
        Match the labels returned by your HiveServer2 instance.

        >>> import os  # doctest: +SKIP_EXAMPLE
        >>> import pyarrow as pa
        >>> import ray
        >>> def create_connection():
        ...     from impala.dbapi import connect
        ...     return connect(
        ...         host="hive.example.com",
        ...         port=10000,
        ...         auth_mechanism="PLAIN",
        ...         user="reader",
        ...         password=os.environ["HIVE_NONE_PLACEHOLDER"],
        ...         retries=1,
        ...     )
        >>> table_ds = ray.data.read_hive(
        ...     "analytics.events", connection_factory=create_connection
        ... )
        >>> query_ds = ray.data.read_hive(
        ...     query="SELECT * FROM analytics.events",
        ...     schema=pa.schema(
        ...         [("events.id", pa.int64()), ("events.name", pa.string())]
        ...     ),
        ...     connection_factory=create_connection,
        ... )
        >>> # Use explicit SQL aliases to choose unqualified result labels.
        >>> aliased_query_ds = ray.data.read_hive(
        ...     query=(
        ...         "SELECT id AS event_id, name AS event_name "
        ...         "FROM analytics.events"
        ...     ),
        ...     schema=pa.schema(
        ...         [("event_id", pa.int64()), ("event_name", pa.string())]
        ...     ),
        ...     connection_factory=create_connection,
        ... )

    Args:
        table: The Hive table to read, optionally qualified as
            ``database.table``. Specify exactly one of ``table`` and ``query``.
        connection_factory: A serializable function that takes no arguments and
            returns a new Impyla HiveServer2 connection on each call. In HS2
            mode, Ray calls it on the driver for table metadata and on the read
            worker for data. Query reads with an explicit schema only call it
            on the read worker. In direct mode, Ray calls it only on the driver
            for table metadata; workers read the filesystem directly.
            Ray closes each returned connection. Configure authentication, TLS
            verification, and client retries in the factory. Read credentials
            inside the factory to avoid capturing them in its serialized state.
            Dependencies, credentials, and certificate files must be available
            wherever the factory runs.
        query: A trusted, row-producing SQL query. Specify exactly one of
            ``table`` and ``query``. The query is sent to HiveServer2 as given
            and must return a result set.
        schema: The Arrow schema for a query read. Column names must match the
            HiveServer2 result labels, case-insensitively and in order. Hive may
            prefix ``SELECT *`` result labels with the table name or alias. Use
            those labels in the schema or alias the columns in your query. Table
            reads infer their schema from HiveServer2 metadata; ``schema`` is
            only supported for query reads. Field types must use a supported
            Arrow mapping. Hive ``TIMESTAMP`` maps to ``pa.timestamp("us")``
            without a time zone; sub-microsecond precision is truncated.
        user: The HiveServer2 session user or proxy user passed to
            ``connection.cursor(user=user)``. If omitted, Impyla uses the
            operating system username. Configure the authentication user
            separately in ``connection_factory``.
        limit: The maximum number of rows to read from a table. ``0`` skips
            data scanning. HS2 mode sends it as SQL; direct mode uses Ray's
            global limit. This argument isn't supported for query reads.
        read_mode: ``"hs2"`` preserves the single-query HiveServer2 path.
            ``"direct"`` uses native Parquet/ORC readers for nonpartitioned,
            non-ACID tables. Queries, custom SerDes, Iceberg/Delta/Hudi, and
            Parquet positional access are unsupported. The driver validates
            Hive metadata before file planning. See Notes for compatibility.
        filesystem: The direct-mode filesystem, inferred from LOCATION if omitted.
            Driver and workers need storage credentials, network access and
            client dependencies; storage access doesn't inherit HS2 policies.
            HDFS needs Hadoop/libhdfs; S3 uses the filesystem's credentials.
        merge_schema: In direct mode, ``True`` reads all eligible file schemas
            on the driver before returning the Dataset and retains their paths
            and sizes. ``False`` (default) samples up to 16 files and may miss
            incompatible files. Mixed Parquet timestamp units can fail in Arrow
            before Hive conversion. Native schema-evolution and retry limits
            apply; errors never replay through HS2. Full inference adds driver
            I/O and O(files) serialized lineage. Retained paths aren't an atomic
            snapshot and don't protect against same-path replacements.
            See https://github.com/ray-project/ray/issues/67040 for
            planning optimizations.
        num_cpus: The number of CPUs to reserve for the read task.
        memory: The heap memory in bytes to reserve for the read task.
        resources: Custom resources to reserve for the read task, expressed as
            a mapping from resource name to quantity.
        label_selector: Labels required on the node where the read task runs.
        fallback_strategy: Alternative label requirements that Ray tries in
            order if ``label_selector`` can't be satisfied.
        runtime_env: The runtime environment to use for the read task.
        override_num_blocks: An output block-count hint. The HiveServer2
            reader ignores this hint and logs a warning when you supply a
            value. Output blocks follow Ray's normal block-sizing policy.
            Direct mode forwards this hint to native read planning. This
            parameter doesn't add HiveServer2 query parallelism.

    Returns:
        A :class:`Dataset` containing the Hive table or query results.
    """
    if read_mode not in ("hs2", "direct"):
        raise ValueError("read_mode must be 'hs2' or 'direct'")
    if not isinstance(merge_schema, bool):
        raise TypeError("merge_schema must be a bool")
    if read_mode == "hs2" and (filesystem is not None or merge_schema):
        raise ValueError("filesystem and merge_schema require read_mode='direct'")
    if override_num_blocks is not None and (
        isinstance(override_num_blocks, bool)
        or not isinstance(override_num_blocks, int)
        or override_num_blocks < 1
    ):
        raise ValueError("override_num_blocks must be a positive integer")

    from ray.data._internal.datasource_v2.formats.hive.hive_datasource_v2 import (
        HiveDatasourceV2,
    )

    spec = HiveReadSpec(
        connection_factory=connection_factory,
        user=user,
        table=table,
        query=query,
        schema=schema,
        limit=limit,
    )
    if read_mode == "direct":
        from ray.data._internal.datasource_v2.formats.hive.hive_direct import (
            HiveDirectDatasource,
            read_file_table_metadata,
        )

        source = HiveDirectDatasource(
            read_file_table_metadata(spec),
            filesystem=filesystem,
            merge_schema=merge_schema,
        )
        dataset = _read_datasource_v2(
            source,
            parallelism=override_num_blocks or -1,
            num_cpus=num_cpus,
            memory=memory,
            resources=resources,
            label_selector=label_selector,
            fallback_strategy=fallback_strategy,
            runtime_env=runtime_env,
        )
        if source.column_renames:
            dataset = dataset.rename_columns(source.column_renames)
        expressions = source.column_expressions()
        if expressions:
            dataset = dataset.with_columns(expressions)
        return dataset.limit(limit) if limit is not None else dataset
    if override_num_blocks is not None:
        logger.warning(
            "The `override_num_blocks` argument is ignored by read_hive to "
            "preserve streaming. Output blocks follow Ray's normal "
            "block-sizing policy."
        )
    dataset = _read_datasource_v2(
        HiveDatasourceV2(spec),
        parallelism=1,
        num_cpus=num_cpus,
        memory=memory,
        resources=resources,
        label_selector=label_selector,
        fallback_strategy=fallback_strategy,
        runtime_env=runtime_env,
        ray_remote_args={"max_retries": 0},
    )
    return dataset


@PublicAPI(stability="alpha")
def read_sql(
    sql: str,
    connection_factory: Callable[[], Connection],
    *,
    sql_params: Optional[Any] = None,
    shard_keys: Optional[list[str]] = None,
    shard_hash_fn: str = "MD5",
    parallelism: int = -1,
    num_cpus: Optional[float] = None,
    num_gpus: Optional[float] = None,
    memory: Optional[float] = None,
    concurrency: Optional[int] = None,
    override_num_blocks: Optional[int] = None,
    # Advanced Ray remote parameters
    label_selector: Optional[Dict[str, str]] = None,
    fallback_strategy: Optional[List[Dict[str, Any]]] = None,
    max_calls: Optional[int] = None,
    resources: Optional[Dict[str, float]] = None,
    accelerator_type: Optional[str] = None,
    runtime_env: Optional[Dict[str, Any]] = None,
    ray_remote_args: Optional[Dict[str, Any]] = None,
) -> Dataset:
    """Read from a database that provides a
    `Python DB API2-compliant <https://peps.python.org/pep-0249/>`_ connector.

    .. note::

        Parallelism is supported by databases that support sharding. This means
        that the database needs to support all of the following operations:
        ``MOD``, ``ABS``, and ``CONCAT``.

        You can use ``shard_hash_fn`` to specify the hash function to use for sharding.
        The default is ``MD5``, but other common alternatives include ``hash``,
        ``unicode``, and ``SHA``.

        If the database does not support sharding, the read operation will be
        executed in a single task.

    Examples:
        For examples of reading from larger databases like MySQL and PostgreSQL, see
        :ref:`Read SQL databases <reading_sql>`.

        >>> import os
        >>> import sqlite3
        >>> import tempfile
        >>> import ray
        >>> # Create a simple database
        >>> db_dir = tempfile.TemporaryDirectory()
        >>> db_path = os.path.join(db_dir.name, "example.db")
        >>> connection = sqlite3.connect(db_path)
        >>> _ = connection.execute("CREATE TABLE movie(title, year, score)")
        >>> _ = connection.execute(
        ...     \"\"\"
        ...     INSERT INTO movie VALUES
        ...         ('Monty Python and the Holy Grail', 1975, 8.2),
        ...         ("Monty Python Live at the Hollywood Bowl", 1982, 7.9),
        ...         ("Monty Python's Life of Brian", 1979, 8.0),
        ...         ("Rocky II", 1979, 7.3)
        ...     \"\"\"
        ... )
        >>> connection.commit()
        >>> connection.close()
        >>> def create_connection():
        ...     return sqlite3.connect(db_path)
        >>> # Get all movies
        >>> ds = ray.data.read_sql("SELECT * FROM movie", create_connection)
        >>> ds.count()
        4
        >>> # Get movies after the year 1980
        >>> ds = ray.data.read_sql(
        ...     "SELECT title, score FROM movie WHERE year >= 1980", create_connection
        ... )
        >>> # Get the number of movies per year
        >>> ds = ray.data.read_sql(
        ...     "SELECT year, COUNT(*) FROM movie GROUP BY year", create_connection
        ... )
        >>> db_dir.cleanup()

    Args:
        sql: The SQL query to execute.
        connection_factory: A function that takes no arguments and returns a
            Python DB API2
            `Connection object <https://peps.python.org/pep-0249/#connection-objects>`_.
        sql_params: Parameters to bind to the SQL query. Use the placeholder style
            required by your database connector (per Python DB API2).
        shard_keys: The keys to shard the data by.
        shard_hash_fn: The hash function string to use for sharding. Defaults to "MD5".
            For other databases, common alternatives include "hash" and "SHA".
            This is applied to the shard keys.
        parallelism: This argument is deprecated. Use ``override_num_blocks`` argument.
        num_cpus: The number of CPUs to reserve for each parallel read worker.
        num_gpus: The number of GPUs to reserve for each parallel read worker. For
            example, specify `num_gpus=1` to request 1 GPU for each parallel read
            worker.
        memory: The heap memory in bytes to reserve for each parallel read worker.
        concurrency: The maximum number of Ray tasks to run concurrently. Set this
            to control number of tasks to run concurrently. This doesn't change the
            total number of tasks run or the total number of output blocks. By default,
            concurrency is dynamically decided based on the available resources.
        override_num_blocks: Override the number of output blocks from all read tasks.
            This is used for sharding when shard_keys is provided.
            By default, the number of output blocks is dynamically decided based on
            input data size and available resources. You shouldn't manually set this
            value in most cases.

        label_selector: Labels required on the node where each read task runs.
        fallback_strategy: Alternative label requirements that Ray tries in order if
            ``label_selector`` can't be satisfied.
        max_calls: The maximum number of read tasks a worker runs before exiting.
        resources: Custom resources to reserve for each read task, expressed as a
            mapping from resource name to quantity.
        accelerator_type: The accelerator type required for each read task.
        runtime_env: The runtime environment to use for each read task.
        ray_remote_args: Additional options passed to :func:`ray.remote` for each read
            task. This argument is deprecated and will be removed in Ray 2.64. Use the
            named remote parameters instead.
    Returns:
        A :class:`Dataset` containing the queried data.
    """
    datasource = SQLDatasource(
        sql=sql,
        sql_params=sql_params,
        shard_keys=shard_keys,
        shard_hash_fn=shard_hash_fn,
        connection_factory=connection_factory,
    )
    if override_num_blocks and override_num_blocks > 1:
        if shard_keys is None:
            raise ValueError("shard_keys must be provided when override_num_blocks > 1")

        if not datasource.supports_sharding(override_num_blocks):
            raise ValueError(
                "Database does not support sharding. Please set override_num_blocks to 1."
            )

    return read_datasource(
        datasource,
        num_cpus=num_cpus,
        num_gpus=num_gpus,
        memory=memory,
        parallelism=parallelism,
        ray_remote_args=ray_remote_args,
        label_selector=label_selector,
        fallback_strategy=fallback_strategy,
        max_calls=max_calls,
        resources=resources,
        accelerator_type=accelerator_type,
        runtime_env=runtime_env,
        concurrency=concurrency,
        override_num_blocks=override_num_blocks,
    )


@PublicAPI(stability="alpha")
def read_snowflake(
    sql: str,
    connection_parameters: Dict[str, Any],
    *,
    shard_keys: Optional[list[str]] = None,
    parallelism: int = -1,
    num_cpus: Optional[float] = None,
    num_gpus: Optional[float] = None,
    memory: Optional[float] = None,
    concurrency: Optional[int] = None,
    override_num_blocks: Optional[int] = None,
    # Advanced Ray remote parameters
    label_selector: Optional[Dict[str, str]] = None,
    fallback_strategy: Optional[List[Dict[str, Any]]] = None,
    max_calls: Optional[int] = None,
    resources: Optional[Dict[str, float]] = None,
    accelerator_type: Optional[str] = None,
    runtime_env: Optional[Dict[str, Any]] = None,
    ray_remote_args: Dict[str, Any] = None,
) -> Dataset:
    """Read data from a Snowflake data set.

    Ray runs the query once. Snowflake returns the result as result batches, which
    the read tasks download in parallel as Arrow tables.

    Snowflake ``NUMBER`` columns with a nonzero scale, like ``NUMBER(10, 2)``, are
    read as ``float64``.

    Examples:
        >>> import ray  # doctest: +SKIP_EXAMPLE
        >>> connection_parameters = dict(
        ...     user=...,
        ...     account="ABCDEFG-ABC12345",
        ...     password=...,
        ...     database="SNOWFLAKE_SAMPLE_DATA",
        ...     schema="TPCDS_SF100TCL"
        ... )
        >>> ds = ray.data.read_snowflake("SELECT * FROM CUSTOMERS", connection_parameters)

    Args:
        sql: The SQL query to execute.
        connection_parameters: Keyword arguments to pass to
            ``snowflake.connector.connect``. To view supported parameters, read
            https://docs.snowflake.com/developer-guide/python-connector/python-connector-api#functions.
        shard_keys: The keys to shard the data by. If you set this, Ray reads with
            :func:`~ray.data.read_sql` instead, which runs a separate query for each
            output block that selects rows by a hash of these keys. You don't need
            this for parallel reads.
        parallelism: This argument is deprecated. Use ``override_num_blocks`` argument.
        num_cpus: The number of CPUs to reserve for each parallel read worker.
        num_gpus: The number of GPUs to reserve for each parallel read worker. For
            example, specify `num_gpus=1` to request 1 GPU for each parallel read
            worker.
        memory: The heap memory in bytes to reserve for each parallel read worker.
        concurrency: The maximum number of Ray tasks to run concurrently. Set this
            to control number of tasks to run concurrently. This doesn't change the
            total number of tasks run or the total number of output blocks. By default,
            concurrency is dynamically decided based on the available resources.
        override_num_blocks: Override the number of output blocks from all read tasks.
            Without ``shard_keys``, Ray creates at most one read task per result
            batch. By default, the number of output blocks is dynamically decided
            based on input data size and available resources. You shouldn't manually
            set this value in most cases.

        label_selector: Labels required on the node where each read task runs.
        fallback_strategy: Alternative label requirements that Ray tries in order if
            ``label_selector`` can't be satisfied.
        max_calls: The maximum number of read tasks a worker runs before exiting.
        resources: Custom resources to reserve for each read task, expressed as a
            mapping from resource name to quantity.
        accelerator_type: The accelerator type required for each read task.
        runtime_env: The runtime environment to use for each read task.
        ray_remote_args: Additional options passed to :func:`ray.remote` for each read
            task. This argument is deprecated and will be removed in Ray 2.64. Use the
            named remote parameters instead.
    Returns:
        A ``Dataset`` containing the data from the Snowflake data set.
    """  # noqa: E501
    if shard_keys is None:
        return read_datasource(
            SnowflakeDatasource(sql=sql, connection_parameters=connection_parameters),
            parallelism=parallelism,
            num_cpus=num_cpus,
            num_gpus=num_gpus,
            memory=memory,
            ray_remote_args=ray_remote_args,
            label_selector=label_selector,
            fallback_strategy=fallback_strategy,
            max_calls=max_calls,
            resources=resources,
            accelerator_type=accelerator_type,
            runtime_env=runtime_env,
            concurrency=concurrency,
            override_num_blocks=override_num_blocks,
        )

    import snowflake.connector

    def snowflake_connection_factory():
        return snowflake.connector.connect(**connection_parameters)

    return ray.data.read_sql(
        sql,
        connection_factory=snowflake_connection_factory,
        shard_keys=shard_keys,
        shard_hash_fn="hash",
        parallelism=parallelism,
        num_cpus=num_cpus,
        num_gpus=num_gpus,
        memory=memory,
        ray_remote_args=ray_remote_args,
        label_selector=label_selector,
        fallback_strategy=fallback_strategy,
        max_calls=max_calls,
        resources=resources,
        accelerator_type=accelerator_type,
        runtime_env=runtime_env,
        concurrency=concurrency,
        override_num_blocks=override_num_blocks,
    )


@PublicAPI(stability="alpha")
def read_databricks_tables(
    *,
    warehouse_id: str,
    table: Optional[str] = None,
    query: Optional[str] = None,
    catalog: Optional[str] = None,
    schema: Optional[str] = None,
    credential_provider: Optional[DatabricksCredentialProvider] = None,
    parallelism: int = -1,
    num_cpus: Optional[float] = None,
    num_gpus: Optional[float] = None,
    memory: Optional[float] = None,
    concurrency: Optional[int] = None,
    override_num_blocks: Optional[int] = None,
    # Advanced Ray remote parameters
    label_selector: Optional[Dict[str, str]] = None,
    fallback_strategy: Optional[List[Dict[str, Any]]] = None,
    max_calls: Optional[int] = None,
    resources: Optional[Dict[str, float]] = None,
    accelerator_type: Optional[str] = None,
    runtime_env: Optional[Dict[str, Any]] = None,
    ray_remote_args: Optional[Dict[str, Any]] = None,
) -> Dataset:
    """Read a Databricks unity catalog table or Databricks SQL execution result.

    Before calling this API, set the ``DATABRICKS_TOKEN`` environment
    variable to your Databricks warehouse access token.

    .. code-block:: console

        export DATABRICKS_TOKEN=...

    If you're not running your program on the Databricks runtime, also set the
    ``DATABRICKS_HOST`` environment variable.

    .. code-block:: console

        export DATABRICKS_HOST=adb-<workspace-id>.<random-number>.azuredatabricks.net

    Alternatively, you can provide a custom credential provider for more advanced
    authentication scenarios (e.g., token refresh, dynamic credentials). Create a
    subclass of ``DatabricksCredentialProvider`` and pass it via the
    ``credential_provider`` parameter.

    .. note::

        This function is built on the
        `Databricks statement execution API <https://docs.databricks.com/api/statement-execution/v1/execute-statement>`_.

    Examples:
        Read using environment variables:

        >>> import ray  # doctest: +SKIP_EXAMPLE
        >>> ds = ray.data.read_databricks_tables(
        ...     warehouse_id='...',
        ...     catalog='catalog_1',
        ...     schema='db_1',
        ...     query='select id from table_1 limit 750000',
        ... )

        Read using a custom credential provider:

        >>> from ray.data._internal.datasource.databricks_credentials import (
        ...     DatabricksCredentialProvider,
        ... )
        >>> class MyCredentialProvider(DatabricksCredentialProvider):
        ...     def get_token(self) -> str:
        ...         return "my-token"  # Fetch token from custom source
        ...     def get_host(self) -> str:
        ...         return "my-host.databricks.com"
        ...     def invalidate(self) -> None:
        ...         pass  # Clear cached credentials if applicable
        >>> ds = ray.data.read_databricks_tables(
        ...     warehouse_id='...',
        ...     catalog='catalog_1',
        ...     schema='db_1',
        ...     query='select id from table_1 limit 750000',
        ...     credential_provider=MyCredentialProvider(),
        ... )

    Args:
        warehouse_id: The ID of the Databricks warehouse. The query statement is
            executed on this warehouse.
        table: The name of UC table you want to read. If this argument is set,
            you can't set ``query`` argument, and the reader generates query
            of ``select * from {table_name}`` under the hood.
        query: The query you want to execute. If this argument is set,
            you can't set ``table_name`` argument.
        catalog: (Optional) The default catalog name used by the query.
        schema: (Optional) The default schema used by the query.
        credential_provider: (Optional) A custom credential provider for
            authentication. Must be a subclass of ``DatabricksCredentialProvider``
            implementing ``get_token()``, ``get_host()``, and ``invalidate()``.
            The provider must be picklable (serializable) as it is sent to Ray
            workers for distributed execution. If provided, the provider is used
            exclusively and environment variables are ignored.
        parallelism: This argument is deprecated. Use ``override_num_blocks`` argument.
        num_cpus: The number of CPUs to reserve for each parallel read worker.
        num_gpus: The number of GPUs to reserve for each parallel read worker. For
            example, specify `num_gpus=1` to request 1 GPU for each parallel read
            worker.
        memory: The heap memory in bytes to reserve for each parallel read worker.
        concurrency: The maximum number of Ray tasks to run concurrently. Set this
            to control number of tasks to run concurrently. This doesn't change the
            total number of tasks run or the total number of output blocks. By default,
            concurrency is dynamically decided based on the available resources.
        override_num_blocks: Override the number of output blocks from all read tasks.
            By default, the number of output blocks is dynamically decided based on
            input data size and available resources. You shouldn't manually set this
            value in most cases.

        label_selector: Labels required on the node where each read task runs.
        fallback_strategy: Alternative label requirements that Ray tries in order if
            ``label_selector`` can't be satisfied.
        max_calls: The maximum number of read tasks a worker runs before exiting.
        resources: Custom resources to reserve for each read task, expressed as a
            mapping from resource name to quantity.
        accelerator_type: The accelerator type required for each read task.
        runtime_env: The runtime environment to use for each read task.
        ray_remote_args: Additional options passed to :func:`ray.remote` for each read
            task. This argument is deprecated and will be removed in Ray 2.64. Use the
            named remote parameters instead.
    Returns:
        A :class:`Dataset` containing the queried data.
    """  # noqa: E501
    # Resolve credential provider (single source of truth for token and host)
    from ray.data._internal.datasource.databricks_credentials import (
        DatabricksTableCredentialConfig,
        resolve_credential_provider,
    )
    from ray.data._internal.datasource.databricks_uc_datasource import (
        DatabricksUCDatasource,
    )

    resolved_provider = resolve_credential_provider(
        DatabricksTableCredentialConfig(credential_provider=credential_provider)
    )

    if not catalog:
        from ray.util.spark.utils import get_spark_session

        catalog = get_spark_session().sql("SELECT CURRENT_CATALOG()").collect()[0][0]

    if not schema:
        from ray.util.spark.utils import get_spark_session

        schema = get_spark_session().sql("SELECT CURRENT_DATABASE()").collect()[0][0]

    if query is not None and table is not None:
        raise ValueError("Only one of 'query' and 'table' arguments can be set.")

    if table:
        query = f"select * from {table}"

    if query is None:
        raise ValueError("One of 'query' and 'table' arguments should be set.")

    datasource = DatabricksUCDatasource(
        warehouse_id=warehouse_id,
        catalog=catalog,
        schema=schema,
        query=query,
        credential_provider=resolved_provider,
    )
    return read_datasource(
        datasource=datasource,
        parallelism=parallelism,
        num_cpus=num_cpus,
        num_gpus=num_gpus,
        memory=memory,
        ray_remote_args=ray_remote_args,
        label_selector=label_selector,
        fallback_strategy=fallback_strategy,
        max_calls=max_calls,
        resources=resources,
        accelerator_type=accelerator_type,
        runtime_env=runtime_env,
        concurrency=concurrency,
        override_num_blocks=override_num_blocks,
    )


@PublicAPI(stability="alpha")
def read_hudi(
    table_uri: str,
    *,
    query_type: str = "snapshot",
    filters: Optional[List[Tuple[str, str, str]]] = None,
    hudi_options: Optional[Dict[str, str]] = None,
    storage_options: Optional[Dict[str, str]] = None,
    num_cpus: Optional[float] = None,
    num_gpus: Optional[float] = None,
    memory: Optional[float] = None,
    concurrency: Optional[int] = None,
    override_num_blocks: Optional[int] = None,
    # Advanced Ray remote parameters
    label_selector: Optional[Dict[str, str]] = None,
    fallback_strategy: Optional[List[Dict[str, Any]]] = None,
    max_calls: Optional[int] = None,
    resources: Optional[Dict[str, float]] = None,
    accelerator_type: Optional[str] = None,
    runtime_env: Optional[Dict[str, Any]] = None,
    ray_remote_args: Optional[Dict[str, Any]] = None,
) -> Dataset:
    """Create a :class:`~ray.data.Dataset` from an
    `Apache Hudi table <https://hudi.apache.org>`_.

    Examples:
        >>> import ray
        >>> ds = ray.data.read_hudi( # doctest: +SKIP
        ...     table_uri="/hudi/trips",
        ...     query_type="snapshot",
        ...     filters=[("city", "=", "san_francisco")],
        ... )

        >>> ds = ray.data.read_hudi( # doctest: +SKIP
        ...     table_uri="/hudi/trips",
        ...     query_type="incremental",
        ...     hudi_options={
        ...         "hoodie.read.file_group.start_timestamp": "20230101123456789",
        ...         "hoodie.read.file_group.end_timestamp": "20230201123456789",
        ...     },
        ... )

    Args:
        table_uri: The URI of the Hudi table to read from. Local file paths, S3, and GCS are supported.
        query_type: The Hudi query type to use. Supported values are ``snapshot`` and ``incremental``.
        filters: Optional list of filters to apply to the Hudi table when the
            ``query_type`` is ``snapshot``. Each filter is a tuple of the form
            ``(column_name, operator, value)``. The operator can be
            one of ``"="``, ``"!="``, ``"<"``, ``"<="``, ``">"``, ``">="``.
            Currently, only filters on partition columns will be effective.
        hudi_options: A dictionary of Hudi options to pass to the Hudi reader.
        storage_options: Extra options that make sense for a particular storage
            connection. This is used to store connection parameters like credentials,
            endpoint, etc. See more explanation
            `here <https://github.com/apache/hudi-rs?tab=readme-ov-file#work-with-cloud-storage>`_.
        num_cpus: The number of CPUs to reserve for each parallel read worker.
        num_gpus: The number of GPUs to reserve for each parallel read worker. For
            example, specify `num_gpus=1` to request 1 GPU for each parallel read
            worker.
        memory: The heap memory in bytes to reserve for each parallel read worker.
        concurrency: The maximum number of Ray tasks to run concurrently. Set this
            to control number of tasks to run concurrently. This doesn't change the
            total number of tasks run or the total number of output blocks. By default,
            concurrency is dynamically decided based on the available resources.
        override_num_blocks: Override the number of output blocks from all read tasks.
            By default, the number of output blocks is dynamically decided based on
            input data size and available resources. You shouldn't manually set this
            value in most cases.

        label_selector: Labels required on the node where each read task runs.
        fallback_strategy: Alternative label requirements that Ray tries in order if
            ``label_selector`` can't be satisfied.
        max_calls: The maximum number of read tasks a worker runs before exiting.
        resources: Custom resources to reserve for each read task, expressed as a
            mapping from resource name to quantity.
        accelerator_type: The accelerator type required for each read task.
        runtime_env: The runtime environment to use for each read task.
        ray_remote_args: Additional options passed to :func:`ray.remote` for each read
            task. This argument is deprecated and will be removed in Ray 2.64. Use the
            named remote parameters instead.
    Returns:
        A :class:`~ray.data.Dataset` producing records read from the Hudi table.
    """  # noqa: E501
    datasource = HudiDatasource(
        table_uri=table_uri,
        query_type=query_type,
        filters=filters,
        hudi_options=hudi_options,
        storage_options=storage_options,
    )

    return read_datasource(
        datasource=datasource,
        ray_remote_args=ray_remote_args,
        label_selector=label_selector,
        fallback_strategy=fallback_strategy,
        max_calls=max_calls,
        resources=resources,
        accelerator_type=accelerator_type,
        runtime_env=runtime_env,
        num_cpus=num_cpus,
        num_gpus=num_gpus,
        memory=memory,
        concurrency=concurrency,
        override_num_blocks=override_num_blocks,
    )


@PublicAPI
def from_daft(df: "daft.DataFrame") -> Dataset:
    """Create a :class:`~ray.data.Dataset` from a `Daft DataFrame <https://docs.daft.ai/en/stable/api/dataframe/>`_.

    Args:
        df: A Daft DataFrame

    Returns:
        A :class:`~ray.data.Dataset` holding rows read from the DataFrame.
    """
    import daft
    from packaging.version import parse as parse_version

    if parse_version(daft.__version__) < parse_version("0.7.0"):
        raise RuntimeError(
            f"ray.data.from_daft requires daft >= 0.7.0, but found {daft.__version__}. "
            "Please upgrade daft via 'pip install -U daft'."
        )

    # NOTE: Today this returns a MaterializedDataset. We should also integrate Daft such
    # that we can stream object references into a Ray dataset. Unfortunately this is
    # very tricky today because of the way Ray Datasources are implemented with a fully-
    # materialized `list` of ReadTasks, rather than an iterator which can lazily return
    # these tasks.
    return df.to_ray_dataset()


@PublicAPI
def from_dask(df: "dask.dataframe.DataFrame") -> MaterializedDataset:
    """Create a :class:`~ray.data.Dataset` from a
    `Dask DataFrame <https://docs.dask.org/en/stable/generated/dask.dataframe.DataFrame.html#dask.dataframe.DataFrame>`_.

    Args:
        df: A `Dask DataFrame`_.

    Returns:
        A :class:`~ray.data.MaterializedDataset` holding rows read from the DataFrame.
    """  # noqa: E501
    import dask

    from ray.util.dask import ray_dask_get

    partitions = df.to_delayed()
    persisted_partitions = dask.persist(*partitions, scheduler=ray_dask_get)

    import pandas

    def to_ref(df):
        if isinstance(df, pandas.DataFrame):
            return ray.put(df)
        elif isinstance(df, ray.ObjectRef):
            return df
        else:
            raise ValueError(
                f"Expected a Ray object ref or a Pandas DataFrame, got {type(df)}"
            )

    ds = from_pandas_refs(
        [to_ref(next(iter(part.dask.values()))) for part in persisted_partitions],
    )
    return ds


@PublicAPI
def from_mars(df: "mars.dataframe.DataFrame") -> MaterializedDataset:
    """Create a :class:`~ray.data.Dataset` from a
    `Mars DataFrame <https://mars-project.readthedocs.io/en/latest/reference/dataframe/index.html>`_.

    Args:
        df: A `Mars DataFrame`_, which must be executed by Mars-on-Ray.

    Returns:
        A :class:`~ray.data.MaterializedDataset` holding rows read from the DataFrame.
    """  # noqa: E501
    import mars.dataframe as md

    ds: Dataset = md.to_ray_dataset(df)
    return ds


@PublicAPI
def from_modin(df: "modin.pandas.dataframe.DataFrame") -> MaterializedDataset:
    """Create a :class:`~ray.data.Dataset` from a
    `Modin DataFrame <https://modin.readthedocs.io/en/stable/flow/modin/pandas/dataframe.html>`_.

    Args:
        df: A `Modin DataFrame`_, which must be using the Ray backend.

    Returns:
        A :class:`~ray.data.MaterializedDataset` rows read from the DataFrame.
    """  # noqa: E501
    from modin.distributed.dataframe.pandas.partitions import unwrap_partitions

    parts = unwrap_partitions(df, axis=0)
    ds = from_pandas_refs(parts)
    return ds


@PublicAPI
def from_pandas(
    dfs: Union["pandas.DataFrame", List["pandas.DataFrame"]],
    override_num_blocks: Optional[int] = None,
) -> MaterializedDataset:
    """Create a :class:`~ray.data.Dataset` from a list of pandas dataframes.

    Examples:
        >>> import pandas as pd
        >>> import ray
        >>> df = pd.DataFrame({"a": [1, 2, 3], "b": [4, 5, 6]})
        >>> ray.data.from_pandas(df)  # doctest: +ELLIPSIS
        shape: (3, 2)
        ╭───────┬───────╮
        │ a     ┆ b     │
        │ ---   ┆ ---   │
        │ int64 ┆ int64 │
        ╞═══════╪═══════╡
        │ 1     ┆ 4     │
        │ 2     ┆ 5     │
        │ 3     ┆ 6     │
        ╰───────┴───────╯
        (Showing 3 of 3 rows)

       Create a Ray Dataset from a list of Pandas DataFrames.

        >>> ray.data.from_pandas([df, df])  # doctest: +ELLIPSIS
        shape: (6, 2)
        ╭───────┬───────╮
        │ a     ┆ b     │
        │ ---   ┆ ---   │
        │ int64 ┆ int64 │
        ╞═══════╪═══════╡
        │ 1     ┆ 4     │
        │ 2     ┆ 5     │
        │ 3     ┆ 6     │
        │ 1     ┆ 4     │
        │ 2     ┆ 5     │
        │ 3     ┆ 6     │
        ╰───────┴───────╯
        (Showing 6 of 6 rows)

    Args:
        dfs: A pandas dataframe or a list of pandas dataframes.
        override_num_blocks: Override the number of output blocks from all read tasks.
            By default, the number of output blocks is dynamically decided based on
            input data size and available resources. You shouldn't manually set this
            value in most cases.

    Returns:
        :class:`~ray.data.Dataset` holding data read from the dataframes.
    """
    import pandas as pd

    if isinstance(dfs, pd.DataFrame):
        dfs = [dfs]

    if override_num_blocks is not None:
        if len(dfs) > 1:
            # I assume most users pass a single DataFrame as input. For simplicity, I'm
            # concatenating DataFrames, even though it's not efficient.
            ary = pd.concat(dfs, axis=0)
        else:
            ary = dfs[0]
        dfs = np.array_split(ary, override_num_blocks)

    from ray.data.util.data_batch_conversion import (
        _cast_ndarray_columns_to_tensor_extension,
    )

    context = DataContext.get_current()
    if context.enable_tensor_extension_casting:
        dfs = [_cast_ndarray_columns_to_tensor_extension(df.copy()) for df in dfs]

    return from_pandas_refs([ray.put(df) for df in dfs])


@DeveloperAPI
def from_pandas_refs(
    dfs: Union[ObjectRef["pandas.DataFrame"], List[ObjectRef["pandas.DataFrame"]]],
) -> MaterializedDataset:
    """Create a :class:`~ray.data.Dataset` from a list of Ray object references to
    pandas dataframes.

    Examples:
        >>> import pandas as pd
        >>> import ray
        >>> df_ref = ray.put(pd.DataFrame({"a": [1, 2, 3], "b": [4, 5, 6]}))
        >>> ray.data.from_pandas_refs(df_ref)  # doctest: +ELLIPSIS
        shape: (3, 2)
        ╭───────┬───────╮
        │ a     ┆ b     │
        │ ---   ┆ ---   │
        │ int64 ┆ int64 │
        ╞═══════╪═══════╡
        │ 1     ┆ 4     │
        │ 2     ┆ 5     │
        │ 3     ┆ 6     │
        ╰───────┴───────╯
        (Showing 3 of 3 rows)

        Create a Ray Dataset from a list of Pandas Dataframes references.

        >>> ray.data.from_pandas_refs([df_ref, df_ref])  # doctest: +ELLIPSIS
        shape: (6, 2)
        ╭───────┬───────╮
        │ a     ┆ b     │
        │ ---   ┆ ---   │
        │ int64 ┆ int64 │
        ╞═══════╪═══════╡
        │ 1     ┆ 4     │
        │ 2     ┆ 5     │
        │ 3     ┆ 6     │
        │ 1     ┆ 4     │
        │ 2     ┆ 5     │
        │ 3     ┆ 6     │
        ╰───────┴───────╯
        (Showing 6 of 6 rows)

    Args:
        dfs: A Ray object reference to a pandas dataframe, or a list of
             Ray object references to pandas dataframes.

    Returns:
        :class:`~ray.data.Dataset` holding data read from the dataframes.
    """
    if isinstance(dfs, ray.ObjectRef):
        dfs = [dfs]
    elif isinstance(dfs, list):
        for df in dfs:
            if not isinstance(df, ray.ObjectRef):
                raise ValueError(
                    f"Expected list of Ray object refs, got list containing {type(df)}"
                )
    else:
        raise ValueError(
            f"Expected Ray object ref or list of Ray object refs, got {type(df)}"
        )

    context = DataContext.get_current()
    label_selector = context.execution_options.label_selector
    if context.enable_pandas_block:
        get_metadata_schema = cached_remote_fn(get_table_block_metadata_schema)
        if label_selector:
            get_metadata_schema = get_metadata_schema.options(
                label_selector=label_selector
            )
        metadata_schema = ray.get([get_metadata_schema.remote(df) for df in dfs])
        stats = DatasetStats(metadata={"FromPandas": metadata_schema}, parent=None)
        ctx = DataContext.get_current().copy()
        logical_plan = LogicalPlan(FromPandas(dfs, metadata_schema), ctx)
        return MaterializedDataset(logical_plan, ctx, stats)

    df_to_block = cached_remote_fn(pandas_df_to_arrow_block, num_returns=2)
    if label_selector:
        df_to_block = df_to_block.options(label_selector=label_selector)

    res = [df_to_block.remote(df) for df in dfs]
    blocks, metadata_schema = map(list, zip(*res))
    metadata_schema = ray.get(metadata_schema)
    stats = DatasetStats(metadata={"FromPandas": metadata_schema}, parent=None)
    ctx = DataContext.get_current().copy()
    logical_plan = LogicalPlan(FromPandas(blocks, metadata_schema), ctx)
    return MaterializedDataset(logical_plan, ctx, stats)


@PublicAPI
def from_numpy(ndarrays: Union[np.ndarray, List[np.ndarray]]) -> MaterializedDataset:
    """Creates a :class:`~ray.data.Dataset` from a list of NumPy ndarrays.

    The column name defaults to "data".

    Examples:
        >>> import numpy as np
        >>> import ray
        >>> arr = np.array([1])
        >>> ray.data.from_numpy(arr)  # doctest: +ELLIPSIS
        shape: (1, 1)
        ╭───────╮
        │ data  │
        │ ---   │
        │ int64 │
        ╞═══════╡
        │ 1     │
        ╰───────╯
        (Showing 1 of 1 rows)

        Create a Ray Dataset from a list of NumPy arrays.

        >>> ray.data.from_numpy([arr, arr])  # doctest: +ELLIPSIS
        shape: (2, 1)
        ╭───────╮
        │ data  │
        │ ---   │
        │ int64 │
        ╞═══════╡
        │ 1     │
        │ 1     │
        ╰───────╯
        (Showing 2 of 2 rows)

    Args:
        ndarrays: A NumPy ndarray or a list of NumPy ndarrays.

    Returns:
        :class:`~ray.data.Dataset` holding data from the given ndarrays.
    """
    if isinstance(ndarrays, np.ndarray):
        ndarrays = [ndarrays]

    return from_numpy_refs([ray.put(ndarray) for ndarray in ndarrays])


@DeveloperAPI
def from_numpy_refs(
    ndarrays: Union[ObjectRef[np.ndarray], List[ObjectRef[np.ndarray]]],
) -> MaterializedDataset:
    """Creates a :class:`~ray.data.Dataset` from a list of Ray object references to
    NumPy ndarrays.

    The column name defaults to "data".

    Examples:
        >>> import numpy as np
        >>> import ray
        >>> arr_ref = ray.put(np.array([1]))
        >>> ray.data.from_numpy_refs(arr_ref)  # doctest: +ELLIPSIS
        shape: (1, 1)
        ╭───────╮
        │ data  │
        │ ---   │
        │ int64 │
        ╞═══════╡
        │ 1     │
        ╰───────╯
        (Showing 1 of 1 rows)

        Create a Ray Dataset from a list of NumPy array references.

        >>> ray.data.from_numpy_refs([arr_ref, arr_ref])  # doctest: +ELLIPSIS
        shape: (2, 1)
        ╭───────╮
        │ data  │
        │ ---   │
        │ int64 │
        ╞═══════╡
        │ 1     │
        │ 1     │
        ╰───────╯
        (Showing 2 of 2 rows)

    Args:
        ndarrays: A Ray object reference to a NumPy ndarray or a list of Ray object
            references to NumPy ndarrays.

    Returns:
        :class:`~ray.data.Dataset` holding data from the given ndarrays.
    """
    if isinstance(ndarrays, ray.ObjectRef):
        ndarrays = [ndarrays]
    elif isinstance(ndarrays, list):
        for ndarray in ndarrays:
            if not isinstance(ndarray, ray.ObjectRef):
                raise ValueError(
                    "Expected list of Ray object refs, "
                    f"got list containing {type(ndarray)}"
                )
    else:
        raise ValueError(
            f"Expected Ray object ref or list of Ray object refs, got {type(ndarray)}"
        )

    ctx = DataContext.get_current()
    ndarray_to_block_remote = cached_remote_fn(ndarray_to_block, num_returns=2)
    label_selector = ctx.execution_options.label_selector
    if label_selector:
        ndarray_to_block_remote = ndarray_to_block_remote.options(
            label_selector=label_selector
        )

    res = [ndarray_to_block_remote.remote(ndarray, ctx) for ndarray in ndarrays]
    blocks, metadata_schema = map(list, zip(*res))
    metadata_schema = ray.get(metadata_schema)

    stats = DatasetStats(metadata={"FromNumpy": metadata_schema}, parent=None)
    context = DataContext.get_current().copy()
    logical_plan = LogicalPlan(FromNumpy(blocks, metadata_schema), context)
    return MaterializedDataset(logical_plan, context, stats)


@PublicAPI
def from_arrow(
    tables: Union["pyarrow.Table", bytes, List[Union["pyarrow.Table", bytes]]],
    *,
    override_num_blocks: Optional[int] = None,
) -> MaterializedDataset:
    """Create a :class:`~ray.data.Dataset` from a list of PyArrow tables.

    Examples:
        >>> import pyarrow as pa
        >>> import ray
        >>> table = pa.table({"x": [1]})
        >>> ray.data.from_arrow(table)  # doctest: +ELLIPSIS
        shape: (1, 1)
        ╭───────╮
        │ x     │
        │ ---   │
        │ int64 │
        ╞═══════╡
        │ 1     │
        ╰───────╯
        (Showing 1 of 1 rows)

        Create a Ray Dataset from a list of PyArrow tables.

        >>> ray.data.from_arrow([table, table])  # doctest: +ELLIPSIS
        shape: (2, 1)
        ╭───────╮
        │ x     │
        │ ---   │
        │ int64 │
        ╞═══════╡
        │ 1     │
        │ 1     │
        ╰───────╯
        (Showing 2 of 2 rows)


    Args:
        tables: A PyArrow table, or a list of PyArrow tables,
                or its streaming format in bytes.
        override_num_blocks: Override the number of output blocks from all read tasks.
            By default, the number of output blocks is dynamically decided based on
            input data size and available resources. You shouldn't manually set this
            value in most cases.

    Returns:
        :class:`~ray.data.Dataset` holding data from the PyArrow tables.
    """
    import builtins

    import pyarrow as pa

    if isinstance(tables, (pa.Table, bytes)):
        tables = [tables]

    if override_num_blocks is not None:
        if override_num_blocks <= 0:
            raise ValueError("override_num_blocks must be > 0")
        combined_table = pa.concat_tables(tables) if len(tables) > 1 else tables[0]
        total_rows = len(combined_table)

        if total_rows == 0:
            # Handle empty table case
            tables = [
                combined_table.slice(0, 0) for _ in builtins.range(override_num_blocks)
            ]
        else:
            batch_size = (total_rows + override_num_blocks - 1) // override_num_blocks
            slices = []

            for i in builtins.range(override_num_blocks):
                start = i * batch_size
                if start >= total_rows:
                    break
                length = min(batch_size, total_rows - start)
                slices.append(combined_table.slice(start, length))

            # Pad with empty slices if needed
            if len(slices) < override_num_blocks:
                empty_table = combined_table.slice(0, 0)
                slices.extend([empty_table] * (override_num_blocks - len(slices)))

            tables = slices

    return from_arrow_refs([ray.put(t) for t in tables])


@DeveloperAPI
def from_arrow_refs(
    tables: Union[
        ObjectRef[Union["pyarrow.Table", bytes]],
        List[ObjectRef[Union["pyarrow.Table", bytes]]],
    ],
) -> MaterializedDataset:
    """Create a :class:`~ray.data.Dataset` from a list of Ray object references to
    PyArrow tables.

    Examples:
        >>> import pyarrow as pa
        >>> import ray
        >>> table_ref = ray.put(pa.table({"x": [1]}))
        >>> ray.data.from_arrow_refs(table_ref)  # doctest: +ELLIPSIS
        shape: (1, 1)
        ╭───────╮
        │ x     │
        │ ---   │
        │ int64 │
        ╞═══════╡
        │ 1     │
        ╰───────╯
        (Showing 1 of 1 rows)

        Create a Ray Dataset from a list of PyArrow table references

        >>> ray.data.from_arrow_refs([table_ref, table_ref])  # doctest: +ELLIPSIS
        shape: (2, 1)
        ╭───────╮
        │ x     │
        │ ---   │
        │ int64 │
        ╞═══════╡
        │ 1     │
        │ 1     │
        ╰───────╯
        (Showing 2 of 2 rows)


    Args:
        tables: A Ray object reference to Arrow table, or list of Ray object
                references to Arrow tables, or its streaming format in bytes.

    Returns:
         :class:`~ray.data.Dataset` holding data read from the tables.
    """
    if isinstance(tables, ray.ObjectRef):
        tables = [tables]

    get_metadata_schema = cached_remote_fn(get_table_block_metadata_schema)
    label_selector = DataContext.get_current().execution_options.label_selector
    if label_selector:
        get_metadata_schema = get_metadata_schema.options(label_selector=label_selector)
    metadata_schema = ray.get([get_metadata_schema.remote(t) for t in tables])
    stats = DatasetStats(metadata={"FromArrow": metadata_schema}, parent=None)
    context = DataContext.get_current().copy()
    logical_plan = LogicalPlan(FromArrow(tables, metadata_schema), context)
    return MaterializedDataset(logical_plan, context, stats)


@PublicAPI(stability="alpha")
def read_delta_sharing_tables(
    url: str,
    *,
    limit: Optional[int] = None,
    version: Optional[int] = None,
    timestamp: Optional[str] = None,
    json_predicate_hints: Optional[str] = None,
    num_cpus: Optional[float] = None,
    num_gpus: Optional[float] = None,
    memory: Optional[float] = None,
    concurrency: Optional[int] = None,
    override_num_blocks: Optional[int] = None,
    # Advanced Ray remote parameters
    label_selector: Optional[Dict[str, str]] = None,
    fallback_strategy: Optional[List[Dict[str, Any]]] = None,
    max_calls: Optional[int] = None,
    resources: Optional[Dict[str, float]] = None,
    accelerator_type: Optional[str] = None,
    runtime_env: Optional[Dict[str, Any]] = None,
    ray_remote_args: Optional[Dict[str, Any]] = None,
) -> Dataset:
    """Read data from a Delta Sharing table.
    Delta Sharing projct https://github.com/delta-io/delta-sharing/tree/main

    This function reads data from a Delta Sharing table specified by the URL.
    It supports various options such as limiting the number of rows, specifying
    a version or timestamp, and configuring concurrency.

    Before calling this function, ensure that the URL is correctly formatted
    to point to the Delta Sharing table you want to access. Make sure you have
    a valid delta_share profile in the working directory.

    Examples:
        >>> import ray  # doctest: +SKIP_EXAMPLE
        >>> ds = ray.data.read_delta_sharing_tables(
        ...     url="your-profile.json#your-share-name.your-schema-name.your-table-name",
        ...     limit=100000,
        ...     version=1,
        ... )

    Args:
        url: A URL under the format
            "<profile-file-path>#<share-name>.<schema-name>.<table-name>".
            Example can be found at
            https://github.com/delta-io/delta-sharing/blob/main/README.md#quick-start
        limit: A non-negative integer. Load only the ``limit`` rows if the
            parameter is specified. Use this optional parameter to explore the
            shared table without loading the entire table into memory.
        version: A non-negative integer. Load the snapshot of the table at
            the specified version.
        timestamp: A timestamp to specify the version of the table to read.
        json_predicate_hints: Predicate hints to be applied to the table. For more
            details, see:
            https://github.com/delta-io/delta-sharing/blob/main/PROTOCOL.md#json-predicates-for-filtering.
        num_cpus: The number of CPUs to reserve for each parallel read worker.
        num_gpus: The number of GPUs to reserve for each parallel read worker. For
            example, specify `num_gpus=1` to request 1 GPU for each parallel read
            worker.
        memory: The heap memory in bytes to reserve for each parallel read worker.
        concurrency: The maximum number of Ray tasks to run concurrently. Set this
            to control the number of tasks to run concurrently. This doesn't change the
            total number of tasks run or the total number of output blocks. By default,
            concurrency is dynamically decided based on the available resources.
        override_num_blocks: Override the number of output blocks from all read tasks.
            By default, the number of output blocks is dynamically decided based on
            input data size and available resources. You shouldn't manually set this
            value in most cases.

        label_selector: Labels required on the node where each read task runs.
        fallback_strategy: Alternative label requirements that Ray tries in order if
            ``label_selector`` can't be satisfied.
        max_calls: The maximum number of read tasks a worker runs before exiting.
        resources: Custom resources to reserve for each read task, expressed as a
            mapping from resource name to quantity.
        accelerator_type: The accelerator type required for each read task.
        runtime_env: The runtime environment to use for each read task.
        ray_remote_args: Additional options passed to :func:`ray.remote` for each read
            task. This argument is deprecated and will be removed in Ray 2.64. Use the
            named remote parameters instead.
    Returns:
        A :class:`Dataset` containing the queried data.

    Raises:
        ValueError: If the URL is not properly formatted or if there is an issue
            with the Delta Sharing table connection.
    """

    datasource = DeltaSharingDatasource(
        url=url,
        json_predicate_hints=json_predicate_hints,
        limit=limit,
        version=version,
        timestamp=timestamp,
    )
    # DeltaSharing limit is at the add_files level, it will not return
    # exactly the limit number of rows but it will return less files and rows.
    return ray.data.read_datasource(
        datasource=datasource,
        ray_remote_args=ray_remote_args,
        label_selector=label_selector,
        fallback_strategy=fallback_strategy,
        max_calls=max_calls,
        resources=resources,
        accelerator_type=accelerator_type,
        runtime_env=runtime_env,
        num_cpus=num_cpus,
        num_gpus=num_gpus,
        memory=memory,
        concurrency=concurrency,
        override_num_blocks=override_num_blocks,
    )


@PublicAPI
def from_spark(
    df: "pyspark.sql.DataFrame",
    *,
    parallelism: Optional[int] = None,
    override_num_blocks: Optional[int] = None,
) -> MaterializedDataset:
    """Create a :class:`~ray.data.Dataset` from a
    `Spark DataFrame <https://spark.apache.org/docs/latest/api/python/reference/pyspark.sql/api/pyspark.sql.DataFrame.html>`_.

    Args:
        df: A `Spark DataFrame`_, which must be created by RayDP (Spark-on-Ray).
        parallelism: This argument is deprecated. Use ``override_num_blocks`` argument.
        override_num_blocks: Override the number of output blocks from all read tasks.
            By default, the number of output blocks is dynamically decided based on
            input data size and available resources. You shouldn't manually set this
            value in most cases.

    Returns:
        A :class:`~ray.data.MaterializedDataset` holding rows read from the DataFrame.
    """  # noqa: E501
    import raydp

    parallelism = _get_num_output_blocks(parallelism, override_num_blocks)
    return raydp.spark.spark_dataframe_to_ray_dataset(df, parallelism)


@PublicAPI
def from_huggingface(
    dataset: Union["datasets.Dataset", "datasets.IterableDataset"],
    parallelism: int = -1,
    concurrency: Optional[int] = None,
    override_num_blocks: Optional[int] = None,
) -> Union[MaterializedDataset, Dataset]:
    """Read a Hugging Face Dataset into a Ray Dataset.

    Creates a :class:`~ray.data.MaterializedDataset` from a
    `Hugging Face Datasets Dataset <https://huggingface.co/docs/datasets/package_reference/main_classes#datasets.Dataset/>`_
    or a :class:`~ray.data.Dataset` from a `Hugging Face Datasets IterableDataset <https://huggingface.co/docs/datasets/package_reference/main_classes#datasets.IterableDataset/>`_.

    It is recommended to use :func:`~ray.data.read_parquet` with the ``HfFileSystem``
    filesystem to read Hugging Face datasets rather than ``from_huggingface``.

    See :ref:`Load Hugging Face datasets <loading_huggingface_datasets>` for more details.

    Args:
        dataset: A `Hugging Face Datasets Dataset`_ or `Hugging Face Datasets IterableDataset`_.
            `DatasetDict <https://huggingface.co/docs/datasets/package_reference/main_classes#datasets.DatasetDict/>`_
            and `IterableDatasetDict <https://huggingface.co/docs/datasets/package_reference/main_classes#datasets.IterableDatasetDict/>`_
            are not supported.
        parallelism: This argument is deprecated. Use ``override_num_blocks`` argument.
        concurrency: The maximum number of Ray tasks to run concurrently. Set this
            to control number of tasks to run concurrently. This doesn't change the
            total number of tasks run or the total number of output blocks. By default,
            concurrency is dynamically decided based on the available resources.
        override_num_blocks: Override the number of output blocks from all read tasks.
            By default, the number of output blocks is dynamically decided based on
            input data size and available resources. You shouldn't manually set this
            value in most of cases.

    Returns:
        A :class:`~ray.data.Dataset` holding rows from the `Hugging Face Datasets Dataset`_.
    """  # noqa: E501
    import datasets
    from aiohttp.client_exceptions import ClientResponseError

    from ray.data._internal.datasource.huggingface_datasource import (
        HuggingFaceDatasource,
    )

    if isinstance(dataset, (datasets.IterableDataset, datasets.Dataset)):
        try:
            # Attempt to read data via Hugging Face Hub parquet files. If the
            # returned list of files is empty, attempt read via other methods.
            file_urls = HuggingFaceDatasource.list_parquet_urls_from_dataset(dataset)

            if len(file_urls) > 0:
                # Resolve HTTP 302 redirects
                import requests

                resolved_urls = []
                for url in file_urls:
                    try:
                        resp = requests.head(url, allow_redirects=True, timeout=5)
                        if resp.status_code == 200:
                            resolved_urls.append(resp.url)
                        else:
                            logger.warning(
                                f"Unexpected status {resp.status_code} resolving {url} from "
                                f"Hugging Face Hub parquet files"
                            )
                    except requests.RequestException as e:
                        logger.warning(
                            f"Failed to resolve {url}: {e} from Hugging Face Hub parquet files"
                        )

                if not resolved_urls:
                    raise FileNotFoundError(
                        "No resolvable Parquet URLs found from Hugging Face Hub parquet files"
                    )

                # If file urls are returned, the parquet files are available via API
                # TODO: Add support for reading from http filesystem in
                # FileBasedDatasource. GH Issue:
                # https://github.com/ray-project/ray/issues/42706
                import fsspec.implementations.http

                http = fsspec.implementations.http.HTTPFileSystem()
                return read_parquet(
                    resolved_urls,
                    parallelism=parallelism,
                    filesystem=http,
                    concurrency=concurrency,
                    override_num_blocks=override_num_blocks,
                    # The resolved HTTP URLs might not contain a `.parquet` suffix. So,
                    # we override the default file extension filter and allow all files.
                    file_extensions=None,
                    ray_remote_args={
                        "retry_exceptions": [FileNotFoundError, ClientResponseError]
                    },
                )

        except (FileNotFoundError, ClientResponseError):
            logger.warning(
                "Distributed read via Hugging Face Hub parquet files failed, "
                "falling back on single node read."
            )

    if isinstance(dataset, datasets.IterableDataset):
        # For an IterableDataset, we can use a streaming implementation to read data.
        return read_datasource(
            HuggingFaceDatasource(dataset=dataset),
            parallelism=parallelism,
            concurrency=concurrency,
            override_num_blocks=override_num_blocks,
        )
    if isinstance(dataset, datasets.Dataset):
        # To get the resulting Arrow table from a Hugging Face Dataset after
        # applying transformations (e.g., train_test_split(), shard(), select()),
        # we create a copy of the Arrow table, which applies the indices
        # mapping from the transformations.
        hf_ds_arrow = dataset.with_format("arrow")
        ray_ds = from_arrow(hf_ds_arrow[:], override_num_blocks=override_num_blocks)
        return ray_ds
    if isinstance(dataset, (datasets.DatasetDict, datasets.IterableDatasetDict)):
        available_keys = list(dataset.keys())
        raise DeprecationWarning(
            "You provided a Hugging Face DatasetDict or IterableDatasetDict, "
            "which contains multiple datasets, but `from_huggingface` now "
            "only accepts a single Hugging Face Dataset. To convert just "
            "a single Hugging Face Dataset to a Ray Dataset, specify a split. "
            "For example, `ray.data.from_huggingface(my_dataset_dictionary"
            f"['{available_keys[0]}'])`. "
            f"Available splits are {available_keys}."
        )
    else:
        raise TypeError(
            f"`dataset` must be a `datasets.Dataset`, but got {type(dataset)}"
        )


@PublicAPI
def from_tf(
    dataset: "tf.data.Dataset",
) -> MaterializedDataset:
    """Create a :class:`~ray.data.Dataset` from a
    `TensorFlow Dataset <https://www.tensorflow.org/api_docs/python/tf/data/Dataset/>`_.

    This function is inefficient. Use it to read small datasets or prototype.

    .. warning::
        If your dataset is large, this function may execute slowly or raise an
        out-of-memory error. To avoid issues, read the underyling data with a function
        like :meth:`~ray.data.read_images`.

    .. note::
        This function isn't parallelized. It loads the entire dataset into the local
        node's memory before moving the data to the distributed object store.

    Examples:
        >>> import ray
        >>> import tensorflow_datasets as tfds
        >>> dataset, _ = tfds.load('cifar10', split=["train", "test"])  # doctest: +SKIP
        >>> ds = ray.data.from_tf(dataset)  # doctest: +SKIP
        >>> ds  # doctest: +SKIP
        MaterializedDataset(
            num_blocks=...,
            num_rows=50000,
            schema={
                id: binary,
                image: ArrowTensorTypeV2(shape=(32, 32, 3), dtype=uint8),
                label: int64
            }
        )
        >>> ds.take(1)  # doctest: +SKIP
        [{'id': b'train_16399', 'image': array([[[143,  96,  70],
        [141,  96,  72],
        [135,  93,  72],
        ...,
        [ 96,  37,  19],
        [105,  42,  18],
        [104,  38,  20]],
        ...,
        [[195, 161, 126],
        [187, 153, 123],
        [186, 151, 128],
        ...,
        [212, 177, 147],
        [219, 185, 155],
        [221, 187, 157]]], dtype=uint8), 'label': 7}]

    Args:
        dataset: A `TensorFlow Dataset`_.

    Returns:
        A :class:`MaterializedDataset` that contains the samples stored in the `TensorFlow Dataset`_.
    """  # noqa: E501
    # FIXME: `as_numpy_iterator` errors if `dataset` contains ragged tensors.
    return from_items(list(dataset.as_numpy_iterator()))


@PublicAPI
def from_torch(
    dataset: "torch.utils.data.Dataset",
    local_read: bool = False,
) -> Dataset:
    """Create a :class:`~ray.data.Dataset` from a
    `Torch Dataset <https://pytorch.org/docs/stable/data.html#torch.utils.data.Dataset/>`_.

    The column name defaults to "data".

    .. note::
        The input dataset can either be map-style or iterable-style, and can have arbitrarily large amount of data.
        The data will be sequentially streamed with one single read task.

    Examples:
        >>> import ray
        >>> from torchvision import datasets
        >>> dataset = datasets.MNIST("data", download=True)  # doctest: +SKIP
        >>> ds = ray.data.from_torch(dataset)  # doctest: +SKIP
        >>> ds  # doctest: +SKIP
        MaterializedDataset(num_blocks=..., num_rows=60000, schema={item: object})
        >>> ds.take(1)  # doctest: +SKIP
        {"item": (<PIL.Image.Image image mode=L size=28x28 at 0x...>, 5)}

    Args:
        dataset: A `Torch Dataset`_.
        local_read: If ``True``, perform the read as a local read.


    Returns:
        A :class:`~ray.data.Dataset` containing the Torch dataset samples.
    """  # noqa: E501

    # Files may not be accessible from all nodes, run the read task on current node.
    label_selector = None
    if local_read:
        label_selector = {
            ray._raylet.RAY_NODE_ID_KEY: ray.get_runtime_context().get_node_id()
        }
    return read_datasource(
        TorchDatasource(dataset=dataset),
        label_selector=label_selector,
        # The user might have initialized Ray to have num_cpus = 0 for the head
        # node. For a local read we expect the read task to be executed on the
        # head node, so we should set num_cpus = 0 for the task to allow it to
        # run regardless of the user's head node configuration.
        num_cpus=0 if local_read else None,
        # Only non-parallel, streaming read is currently supported
        override_num_blocks=1,
    )


@PublicAPI
def read_iceberg(
    *,
    table_identifier: str,
    row_filter: Union[str, "BooleanExpression"] = None,
    parallelism: int = -1,
    selected_fields: Tuple[str, ...] = ("*",),
    snapshot_id: Optional[int] = None,
    scan_kwargs: Optional[Dict[str, str]] = None,
    catalog_kwargs: Optional[Dict[str, str]] = None,
    catalog: Optional["Catalog"] = None,
    num_cpus: Optional[float] = None,
    num_gpus: Optional[float] = None,
    memory: Optional[float] = None,
    override_num_blocks: Optional[int] = None,
    # Advanced Ray remote parameters
    label_selector: Optional[Dict[str, str]] = None,
    fallback_strategy: Optional[List[Dict[str, Any]]] = None,
    max_calls: Optional[int] = None,
    resources: Optional[Dict[str, float]] = None,
    accelerator_type: Optional[str] = None,
    runtime_env: Optional[Dict[str, Any]] = None,
    ray_remote_args: Optional[Dict[str, Any]] = None,
) -> Dataset:
    """Create a :class:`~ray.data.Dataset` from an Iceberg table.

    The table to read from is specified using a fully qualified ``table_identifier``.
    Using PyIceberg, any intended row filters, selection of specific fields and
    picking of a particular snapshot ID are applied, and the files that satisfy
    the query are distributed across Ray read tasks.

    By default, ``read_iceberg`` reads through the V2 datasource
    (``DataContext.use_datasource_v2``), which differs from the legacy reader
    in two ways:

    - ``parallelism`` and ``override_num_blocks`` have no effect. The number of
      read tasks follows the estimated in-memory size of the columns read.
    - A filter Iceberg can't evaluate, like ``col("x") * 2 > 10``, runs in Ray
      after the read instead of raising an error.

    To use the legacy reader, set ``DataContext.get_current().use_datasource_v2``
    to ``False`` or set ``RAY_DATA_USE_DATASOURCE_V2=0``. This also moves
    ``read_parquet`` back to its legacy reader.

    If the table's REST catalog plans scans on its server, the task that lists
    the files calls the catalog too. Every node then needs the driver's access
    to the catalog: network, credentials, and files such as a CA bundle.

    Requires PyIceberg 0.11.0 or later.

    .. tip::

        For more details on PyIceberg, see
        - URI: https://py.iceberg.apache.org/

    Examples:
        >>> import ray
        >>> from ray.data.expressions import col  #doctest: +SKIP
        >>> # Read the table and apply filters using Ray Data expressions
        >>> ds = ray.data.read_iceberg( #doctest: +SKIP
        ...     table_identifier="db_name.table_name",
        ...     catalog_kwargs={"name": "default", "type": "glue"}
        ... ).filter(col("column_name") == "literal_value")
        >>> # Select specific columns
        >>> ds = ds.select_columns(["col1", "col2"])  #doctest: +SKIP

    Args:
        table_identifier: Fully qualified table identifier (``db_name.table_name``)
        row_filter: **Deprecated**. Use ``.filter()`` method on the dataset instead.
            A PyIceberg :class:`~pyiceberg.expressions.BooleanExpression`
            to use to filter the data *prior* to reading.
        parallelism: This argument is deprecated. Use ``override_num_blocks`` argument.
        selected_fields: **Deprecated**. Use ``.select_columns()`` method on the dataset instead.
            Which columns from the data to read, passed directly to
            PyIceberg's load functions. Should be an tuple of string column names.
        snapshot_id: Optional snapshot ID for the Iceberg table, by default the latest
            snapshot is used
        scan_kwargs: Optional arguments to pass to PyIceberg's Table.scan() function
             (e.g., case_sensitive, limit, etc.)
        catalog_kwargs: Optional arguments to pass to PyIceberg's catalog.load_catalog()
             function (e.g., name, type, etc.). For the function definition, see
             `pyiceberg catalog
             <https://py.iceberg.apache.org/reference/pyiceberg/catalog/\
             #pyiceberg.catalog.load_catalog>`_.
        catalog: An optional :class:`~ray.data.Catalog` (e.g.
            :class:`~ray.data.DatabricksUnityCatalog`) used to authenticate access.
            When provided, the catalog supplies ``catalog_kwargs`` pointing at its
            Iceberg REST endpoint. ``catalog`` will be ignored if ``catalog_kwargs``
            is specified.
        num_cpus: The number of CPUs to reserve for each parallel read worker.
        num_gpus: The number of GPUs to reserve for each parallel read worker. For
            example, specify `num_gpus=1` to request 1 GPU for each parallel read
            worker.
        memory: The heap memory in bytes to reserve for each parallel read worker.
        override_num_blocks: Override the number of output blocks from all read tasks.
            By default, the number of output blocks is dynamically decided based on
            input data size and available resources, and capped at the number of
            physical files to be read. You shouldn't manually set this value in most
            cases. Only the legacy reader uses it.

        label_selector: Labels required on the node where each read task runs.
        fallback_strategy: Alternative label requirements that Ray tries in order if
            ``label_selector`` can't be satisfied.
        max_calls: The maximum number of read tasks a worker runs before exiting.
        resources: Custom resources to reserve for each read task, expressed as a
            mapping from resource name to quantity.
        accelerator_type: The accelerator type required for each read task.
        runtime_env: The runtime environment to use for each read task.
        ray_remote_args: Additional options passed to :func:`ray.remote` for each read
            task. This argument is deprecated and will be removed in Ray 2.64. Use the
            named remote parameters instead.
    Returns:
        :class:`~ray.data.Dataset` with rows from the Iceberg table.
    """
    from ray.data._internal.datasource.iceberg_datasource import IcebergDatasource

    # Deprecation warning for row_filter parameter
    if row_filter is not None:
        warnings.warn(
            "The 'row_filter' parameter is deprecated and will be removed in a "
            "future release. Use the .filter() method on the dataset instead. "
            "For example: ds = ray.data.read_iceberg(...).filter(col('column') > 5)",
            DeprecationWarning,
            stacklevel=2,
        )

    # Deprecation warning for selected_fields parameter
    if selected_fields != ("*",):
        warnings.warn(
            "The 'selected_fields' parameter is deprecated and will be removed in a "
            "future release. Use the .select_columns() method on the dataset instead. "
            "For example: ds = ray.data.read_iceberg(...).select_columns(['col1', 'col2'])",
            DeprecationWarning,
            stacklevel=2,
        )

    if catalog is not None:
        if catalog_kwargs:
            logger.warning(
                "`catalog` and `catalog_kwargs` are both specified. "
                "Ignoring `catalog` and using `catalog_kwargs` instead."
            )
        else:
            from ray.data.catalog import ReaderFormat

            resolved = catalog.resolve(table_identifier, reader=ReaderFormat.ICEBERG)
            catalog_kwargs = resolved.catalog_kwargs or {}
            if resolved.table_identifier is not None:
                table_identifier = resolved.table_identifier

    if DataContext.get_current().use_datasource_v2:
        from ray.data._internal.datasource_v2.formats.iceberg.iceberg_datasource_v2 import (  # noqa: E501
            IcebergDatasourceV2,
        )

        # Under V2 the task count comes from bin-packing the planned files by
        # size, so there is no knob for it to override.
        if parallelism != -1 or override_num_blocks is not None:
            logger.warning(
                "`parallelism` and `override_num_blocks` are ignored by the "
                "DataSourceV2 Iceberg reader; the number of read tasks is "
                "determined by the size of the files being read."
            )
        return _read_datasource_v2(
            IcebergDatasourceV2(
                table_identifier=table_identifier,
                row_filter=row_filter,
                selected_fields=selected_fields,
                snapshot_id=snapshot_id,
                scan_kwargs=scan_kwargs,
                catalog_kwargs=catalog_kwargs,
            ),
            num_cpus=num_cpus,
            num_gpus=num_gpus,
            memory=memory,
            label_selector=label_selector,
            fallback_strategy=fallback_strategy,
            max_calls=max_calls,
            resources=resources,
            accelerator_type=accelerator_type,
            runtime_env=runtime_env,
            ray_remote_args=ray_remote_args,
        )

    # Setup the Datasource
    datasource = IcebergDatasource(
        table_identifier=table_identifier,
        row_filter=row_filter,
        selected_fields=selected_fields,
        snapshot_id=snapshot_id,
        scan_kwargs=scan_kwargs,
        catalog_kwargs=catalog_kwargs,
    )

    dataset = read_datasource(
        datasource=datasource,
        parallelism=parallelism,
        num_cpus=num_cpus,
        num_gpus=num_gpus,
        memory=memory,
        override_num_blocks=override_num_blocks,
        ray_remote_args=ray_remote_args,
        label_selector=label_selector,
        fallback_strategy=fallback_strategy,
        max_calls=max_calls,
        resources=resources,
        accelerator_type=accelerator_type,
        runtime_env=runtime_env,
    )

    return dataset


@PublicAPI
def read_lance(
    uri: Union[str, List[str]],
    *,
    version: Optional[Union[int, str]] = None,
    columns: Optional[List[str]] = None,
    filter: Optional[str] = None,
    storage_options: Optional[Dict[str, str]] = None,
    scanner_options: Optional[Dict[str, Any]] = None,
    num_cpus: Optional[float] = None,
    num_gpus: Optional[float] = None,
    memory: Optional[float] = None,
    concurrency: Optional[int] = None,
    override_num_blocks: Optional[int] = None,
    # Advanced Ray remote parameters
    label_selector: Optional[Dict[str, str]] = None,
    fallback_strategy: Optional[List[Dict[str, Any]]] = None,
    max_calls: Optional[int] = None,
    resources: Optional[Dict[str, float]] = None,
    accelerator_type: Optional[str] = None,
    runtime_env: Optional[Dict[str, Any]] = None,
    ray_remote_args: Optional[Dict[str, Any]] = None,
) -> Dataset:
    """Create a :class:`~ray.data.Dataset` from one or more
    `Lance Datasets <https://lance-format.github.io/lance-python-doc/dataset.html>`_.

    .. note::
        Filtered reads leave row-count metadata unknown without scanning the
        data during planning. ``count()`` executes the read. Non-stratified
        ``train_test_split()`` uses materialized rows to determine split sizes.
        Count-only reads may still read payload columns because this reader
        does not support automatic projection pushdown. Use ``columns`` to
        explicitly limit the columns read when appropriate.

    Examples:
        >>> import ray
        >>> ds = ray.data.read_lance( # doctest: +SKIP
        ...     uri="./db_name.lance",
        ...     columns=["image", "label"],
        ...     filter="label = 2 AND text IS NOT NULL",
        ... )
        >>> # Read from multiple Lance datasets:
        >>> ds = ray.data.read_lance( # doctest: +SKIP
        ...     uri=["./db1.lance", "./db2.lance"],
        ... )

    Args:
        uri: The URI (or list of URIs) of the Lance dataset(s) to read from.
            Local file paths, S3, and GCS are supported. When multiple URIs are
            provided, the data from all datasets is combined into a single Dataset.
        version: Load a specific version of the Lance dataset. This can be an
            integer version number or a string tag. By default, the
            latest version is loaded.
        columns: The columns to read. By default, all columns are read.
        filter: A string that is a valid SQL WHERE clause. Read returns
            only the rows matching the filter. See
            `Lance filter push-down <https://lance.org/guide/read_and_write/#filter-push-down>`_
            for valid SQL expressions. By default, no filter is applied.
            **Deprecated**. Use `dataset.filter(expr=expr)` instead to filter rows.
        storage_options: Extra options that make sense for a particular storage
            connection. This is used to store connection parameters like credentials,
            endpoint, etc. For more information, see `Object Store Configuration <https://lance.org/guide/object_store/>`_.
        scanner_options: Additional options to configure the `LanceDataset.scanner()`
            method, such as `batch_size`. For more information,
            see `Lance Python API doc <https://lance-format.github.io/lance-python-doc/all-modules.html#lance.dataset.LanceDataset.scanner>`_
            The `fragments` option is not supported when reading multiple datasets.
        num_cpus: The number of CPUs to reserve for each parallel read worker.
        num_gpus: The number of GPUs to reserve for each parallel read worker. For
            example, specify `num_gpus=1` to request 1 GPU for each parallel read
            worker.
        memory: The heap memory in bytes to reserve for each parallel read worker.
        concurrency: The maximum number of Ray tasks to run concurrently. Set this
            to control number of tasks to run concurrently. This doesn't change the
            total number of tasks run or the total number of output blocks. By default,
            concurrency is dynamically decided based on the available resources.
        override_num_blocks: Override the number of output blocks from all read tasks.
            By default, the number of output blocks is dynamically decided based on
            input data size and available resources. You shouldn't manually set this
            value in most cases.

        label_selector: Labels required on the node where each read task runs.
        fallback_strategy: Alternative label requirements that Ray tries in order if
            ``label_selector`` can't be satisfied.
        max_calls: The maximum number of read tasks a worker runs before exiting.
        resources: Custom resources to reserve for each read task, expressed as a
            mapping from resource name to quantity.
        accelerator_type: The accelerator type required for each read task.
        runtime_env: The runtime environment to use for each read task.
        ray_remote_args: Additional options passed to :func:`ray.remote` for each read
            task. This argument is deprecated and will be removed in Ray 2.64. Use the
            named remote parameters instead.
    Returns:
        A :class:`~ray.data.Dataset` producing records read from the Lance dataset(s).
    """  # noqa: E501

    # Check for deprecated filter parameter
    if filter is not None:
        warnings.warn(
            "The `filter` argument is deprecated and will not be supported in a future release. "
            "Use `dataset.filter(expr=expr)` instead to filter rows.",
            DeprecationWarning,
            stacklevel=2,
        )

    if isinstance(uri, list) and len(uri) == 0:
        raise ValueError("`uri` list must not be empty.")

    datasource = LanceDatasource(
        uri=uri,
        version=version,
        columns=columns,
        filter=filter,
        storage_options=storage_options,
        scanner_options=scanner_options,
    )

    return read_datasource(
        datasource=datasource,
        ray_remote_args=ray_remote_args,
        label_selector=label_selector,
        fallback_strategy=fallback_strategy,
        max_calls=max_calls,
        resources=resources,
        accelerator_type=accelerator_type,
        runtime_env=runtime_env,
        num_cpus=num_cpus,
        num_gpus=num_gpus,
        memory=memory,
        concurrency=concurrency,
        override_num_blocks=override_num_blocks,
    )


@PublicAPI(stability="alpha")
def read_clickhouse(
    *,
    table: str,
    dsn: str,
    columns: Optional[List[str]] = None,
    filter: Optional[str] = None,
    order_by: Optional[Tuple[List[str], bool]] = None,
    client_settings: Optional[Dict[str, Any]] = None,
    client_kwargs: Optional[Dict[str, Any]] = None,
    num_cpus: Optional[float] = None,
    num_gpus: Optional[float] = None,
    memory: Optional[float] = None,
    concurrency: Optional[int] = None,
    override_num_blocks: Optional[int] = None,
    # Advanced Ray remote parameters
    label_selector: Optional[Dict[str, str]] = None,
    fallback_strategy: Optional[List[Dict[str, Any]]] = None,
    max_calls: Optional[int] = None,
    resources: Optional[Dict[str, float]] = None,
    accelerator_type: Optional[str] = None,
    runtime_env: Optional[Dict[str, Any]] = None,
    ray_remote_args: Optional[Dict[str, Any]] = None,
) -> Dataset:
    """Create a :class:`~ray.data.Dataset` from a ClickHouse table or view.

    Examples:
        >>> import ray
        >>> ds = ray.data.read_clickhouse( # doctest: +SKIP
        ...     table="default.table",
        ...     dsn="clickhouse+http://username:password@host:8124/default",
        ...     columns=["timestamp", "age", "status", "text", "label"],
        ...     filter="age > 18 AND status = 'active'",
        ...     order_by=(["timestamp"], False),
        ... )

    Args:
        table: Fully qualified table or view identifier (e.g.,
            "default.table_name").
        dsn: A string in standard DSN (Data Source Name) HTTP format (e.g.,
            "clickhouse+http://username:password@host:8124/default").
            For more information, see `ClickHouse Connection String doc
            <https://clickhouse.com/docs/en/integrations/sql-clients/cli#connection_string>`_.
        columns: Optional list of columns to select from the data source.
            If no columns are specified, all columns will be selected by default.
        filter: Optional SQL filter string that will be used in the WHERE statement
            (e.g., "label = 2 AND text IS NOT NULL"). The filter string must be valid for use in
            a ClickHouse SQL WHERE clause. Please Note: Parallel reads are not currently supported
            when a filter is set. Specifying a filter forces the parallelism to 1 to ensure
            deterministic and consistent results. For more information, see `ClickHouse SQL WHERE Clause doc
            <https://clickhouse.com/docs/en/sql-reference/statements/select/where>`_.
        order_by: Optional tuple containing a list of columns to order by and a boolean indicating whether the order
            should be descending (True for DESC, False for ASC). Please Note: order_by is required to support
            parallelism. If not provided, the data will be read in a single task. This is to ensure
            that the data is read in a consistent order across all tasks.
        client_settings: Optional ClickHouse server settings to be used with the session/every request.
            For more information, see `ClickHouse Client Settings
            <https://clickhouse.com/docs/en/integrations/python#settings-argument>`_.
        client_kwargs: Optional additional arguments to pass to the ClickHouse client. For more information,
            see `ClickHouse Core Settings <https://clickhouse.com/docs/en/integrations/python#additional-options>`_.
        num_cpus: The number of CPUs to reserve for each parallel read worker.
        num_gpus: The number of GPUs to reserve for each parallel read worker. For
            example, specify `num_gpus=1` to request 1 GPU for each parallel read
            worker.
        memory: The heap memory in bytes to reserve for each parallel read worker.
        concurrency: The maximum number of Ray tasks to run concurrently. Set this
            to control number of tasks to run concurrently. This doesn't change the
            total number of tasks run or the total number of output blocks. By default,
            concurrency is dynamically decided based on the available resources.
        override_num_blocks: Override the number of output blocks from all read tasks.
            By default, the number of output blocks is dynamically decided based on
            input data size and available resources. You shouldn't manually set this
            value in most cases.

        label_selector: Labels required on the node where each read task runs.
        fallback_strategy: Alternative label requirements that Ray tries in order if
            ``label_selector`` can't be satisfied.
        max_calls: The maximum number of read tasks a worker runs before exiting.
        resources: Custom resources to reserve for each read task, expressed as a
            mapping from resource name to quantity.
        accelerator_type: The accelerator type required for each read task.
        runtime_env: The runtime environment to use for each read task.
        ray_remote_args: Additional options passed to :func:`ray.remote` for each read
            task. This argument is deprecated and will be removed in Ray 2.64. Use the
            named remote parameters instead.
    Returns:
        A :class:`~ray.data.Dataset` producing records read from the ClickHouse table or view.
    """  # noqa: E501
    datasource = ClickHouseDatasource(
        table=table,
        dsn=dsn,
        columns=columns,
        filter=filter,
        order_by=order_by,
        client_settings=client_settings,
        client_kwargs=client_kwargs,
    )

    return read_datasource(
        datasource=datasource,
        ray_remote_args=ray_remote_args,
        label_selector=label_selector,
        fallback_strategy=fallback_strategy,
        max_calls=max_calls,
        resources=resources,
        accelerator_type=accelerator_type,
        runtime_env=runtime_env,
        num_cpus=num_cpus,
        num_gpus=num_gpus,
        memory=memory,
        concurrency=concurrency,
        override_num_blocks=override_num_blocks,
    )


@Deprecated(
    message=(
        "``read_unity_catalog`` is deprecated. Use ``read_delta``, "
        "``read_parquet``, or ``read_iceberg`` with a "
        "``catalog=ray.data.DatabricksUnityCatalog(...)`` instead. For example::\n\n"
        "    catalog = ray.data.DatabricksUnityCatalog(url=..., token=..., region=...)\n"
        "    ds = ray.data.read_delta('main.sales.transactions', catalog=catalog)"
    ),
    warning=True,
)
def read_unity_catalog(
    table: str,
    url: Optional[str] = None,
    token: Optional[str] = None,
    *,
    credential_provider: Optional["DatabricksCredentialProvider"] = None,
    data_format: Optional[str] = None,
    region: Optional[str] = None,
    reader_kwargs: Optional[dict] = None,
) -> Dataset:
    """Loads a Unity Catalog table or files into a Ray Dataset using Databricks Unity Catalog credential vending,
    with automatic short-lived cloud credential handoff for secure, parallel, distributed access from external engines.

    This function works by leveraging Unity Catalog's credential vending feature, which grants temporary, least-privilege
    credentials for the cloud storage location backing the requested table or data files. It authenticates via the Unity Catalog
    REST API (Unity Catalog credential vending for external system access, `Databricks Docs <https://docs.databricks.com/en/external-access/credential-vending.html>`_),
    ensuring that permissions are enforced at the Databricks principal (user, group, or service principal) making the request.
    The function supports reading data directly from AWS S3, Azure Data Lake, or GCP GCS in standard formats including Delta and Parquet.

    Examples:
        Read a Unity Catalog Delta table:

        >>> import ray
        >>> ds = ray.data.read_unity_catalog(  # doctest: +SKIP
        ...     table="main.sales.transactions",
        ...     url="https://dbc-XXXXXXX-XXXX.cloud.databricks.com",
        ...     token="dapi...",
        ...     region="us-west-2"
        ... )
        >>> ds.show(3)  # doctest: +SKIP

        Read using a custom credential provider:

        >>> from ray.data._internal.datasource.databricks_credentials import (  # doctest: +SKIP
        ...     StaticCredentialProvider,
        ... )
        >>> provider = StaticCredentialProvider(  # doctest: +SKIP
        ...     token="dapi...",
        ...     host="https://dbc-XXXXXXX-XXXX.cloud.databricks.com",
        ... )
        >>> ds = ray.data.read_unity_catalog(  # doctest: +SKIP
        ...     table="main.sales.transactions",
        ...     credential_provider=provider,
        ...     region="us-west-2"
        ... )

    Args:
        table: Unity Catalog table path in format ``catalog.schema.table``.
        url: Databricks workspace URL (e.g., ``"https://dbc-XXXXXXX-XXXX.cloud.databricks.com"``).
            Required if ``credential_provider`` is not specified. Please prefer to use
            credential_provider instead of url and token parameters. This parameter will be
            deprecated in a future release.
        token: Databricks Personal Access Token with ``EXTERNAL USE SCHEMA`` permission.
            Required if ``credential_provider`` is not specified. Please prefer to use
            credential_provider instead of url and token parameters. This parameter will be
            deprecated in a future release.
        credential_provider: (Optional) A custom credential provider for
            authentication. Must be a subclass of ``DatabricksCredentialProvider``
            implementing ``get_token()``, ``get_host()``, and ``invalidate()``.
            The provider must be picklable (serializable) as it is sent to Ray
            workers for distributed execution. If provided, the provider is used
            exclusively and ``url``/``token`` parameters are ignored.
        data_format: Data format (``"delta"`` or ``"parquet"``). If not specified, inferred from table metadata.
        region: AWS region for S3 access (e.g., ``"us-west-2"``). Required for AWS, not needed for Azure/GCP.
        reader_kwargs: Additional arguments passed to the underlying Ray Data reader.

    Returns:
        A :class:`~ray.data.Dataset` containing the data from Unity Catalog.
    """  # noqa: E501
    from ray.data.catalog import DatabricksUnityCatalog, ReaderFormat

    catalog = DatabricksUnityCatalog(
        url=url,
        token=token,
        credential_provider=credential_provider,
        region=region,
    )
    reader_kwargs = reader_kwargs or {}

    fmt = ReaderFormat(data_format.lower()) if data_format else None
    if fmt is None:
        fmt = catalog.infer_format(table)
        if fmt is None:
            raise ValueError(
                f"Could not infer the data format for table {table!r}. Pass "
                f"`data_format` explicitly (one of: "
                f"{', '.join(f.value for f in ReaderFormat)})."
            )

    if fmt is ReaderFormat.DELTA:
        return read_delta(table, catalog=catalog, **reader_kwargs)
    if fmt is ReaderFormat.PARQUET:
        return read_parquet(table, catalog=catalog, **reader_kwargs)
    if fmt is ReaderFormat.ICEBERG:
        return read_iceberg(table_identifier=table, catalog=catalog, **reader_kwargs)
    raise ValueError(f"Unsupported data_format for read_unity_catalog: {fmt!r}")


@PublicAPI(stability="alpha")
def read_delta(
    path: Union[str, List[str]],
    version: Optional[int] = None,
    *,
    storage_options: Optional[Dict[str, Any]] = None,
    filesystem: Optional["pyarrow.fs.FileSystem"] = None,
    catalog: Optional["Catalog"] = None,
    columns: Optional[List[str]] = None,
    partition_filters: Optional[
        Union[List[Tuple[str, str, Any]], List[List[Tuple[str, str, Any]]]]
    ] = None,
    parallelism: int = -1,
    num_cpus: Optional[float] = None,
    num_gpus: Optional[float] = None,
    memory: Optional[float] = None,
    shuffle: Union[Literal["files"], None] = None,
    include_paths: bool = False,
    concurrency: Optional[int] = None,
    override_num_blocks: Optional[int] = None,
    # Advanced Ray remote parameters
    label_selector: Optional[Dict[str, str]] = None,
    fallback_strategy: Optional[List[Dict[str, Any]]] = None,
    max_calls: Optional[int] = None,
    resources: Optional[Dict[str, float]] = None,
    accelerator_type: Optional[str] = None,
    runtime_env: Optional[Dict[str, Any]] = None,
    ray_remote_args: Optional[Dict[str, Any]] = None,
    **arrow_parquet_args,
):
    """Creates a :class:`~ray.data.Dataset` from a Delta Lake table.

    ``read_delta`` reads the table's transaction log with the ``deltalake``
    library, then reads its Parquet data files with Ray Data. It supports:

    - Schema evolution: columns that older files lack are filled with nulls
    - Tables in cloud storage (Azure, S3, GCS), with credentials from
      ``storage_options``
    - Skipping files with the column statistics in the Delta log, and row
      groups with the statistics in each file's footer

    .. note::

        Tables with column mapping (``delta.columnMapping.mode`` set to
        ``name`` or ``id``) aren't supported yet, and ``read_delta`` raises
        ``NotImplementedError`` for them.

    .. note::

        ``read_delta`` reads through the DataSourceV2 pipeline. It opens the
        table once, on the driver, when ``read_delta`` is called, which pins
        the version and loads the file list. It skips files using the
        statistics in the Delta log, and splits files into row-group read
        units. It raises ``NotImplementedError`` for tables that need a reader
        feature other than ``timestampNtz``, ``v2Checkpoint``,
        ``vacuumProtocolCheck`` and ``columnMapping`` (with the mode
        ``none``), or that have binary partition columns, ``RuntimeError``
        for tables with deletion vectors, and ``ValueError`` if ``columns``
        names a column twice, if ``include_paths`` would replace the table's
        own ``path`` column or, once the dataset runs, if the log names data
        files outside the table directory, as a shallow clone's does. With
        ``preserve_order``, it reads the files in path order, not in the
        log's order, and ``Dataset.input_files()`` returns an empty list, as
        with ``read_parquet()``. The driver and the worker nodes
        need read access to the table; credentials in ``storage_options`` are
        passed to the Ray tasks that list and read its files. To read with
        the V1 reader, set
        ``ray.data.DataContext.get_current().use_datasource_v2 = False`` (or
        ``RAY_DATA_USE_DATASOURCE_V2=0`` in the environment before importing
        Ray). This shared setting also affects ``read_parquet()`` and
        ``read_orc()``.

    Examples:

        Read a local Delta table:

        >>> import ray
        >>> ds = ray.data.read_delta("/path/to/delta-table/") # doctest: +SKIP

        Read from S3 with credentials:

        >>> ds = ray.data.read_delta(  # doctest: +SKIP
        ...     "s3://bucket/delta-table/",
        ...     storage_options={
        ...         "AWS_ACCESS_KEY_ID": "...",
        ...         "AWS_SECRET_ACCESS_KEY": "...",
        ...     },
        ... )

        Read from Azure with default credentials:

        >>> ds = ray.data.read_delta(  # doctest: +SKIP
        ...     "az://container/delta-table/",
        ...     storage_options={"use_azure_cli": "true"},
        ... )

        Read only the files of one partition:

        >>> ds = ray.data.read_delta(  # doctest: +SKIP
        ...     "s3://bucket/delta-table/",
        ...     partition_filters=[("date", "=", "2026-01-02")],
        ... )

    Args:
        path: A single path to a Delta Lake table. Multiple tables are not
            supported.
        version: The version of the Delta Lake table to read. If not specified,
            the latest version is read.
        storage_options: A dictionary of storage options passed to the
            ``deltalake`` library for authentication and configuration.
            Supported keys depend on the storage backend:
            `S3 options <https://docs.rs/object_store/latest/object_store/\
            aws/enum.AmazonS3ConfigKey.html#variants>`_,
            `Azure options <https://docs.rs/object_store/latest/object_store/\
            azure/enum.AzureConfigKey.html#variants>`_,
            `GCS options <https://docs.rs/object_store/latest/object_store/\
            gcp/enum.GoogleConfigKey.html#variants>`_.
        filesystem: The PyArrow filesystem
            implementation to read from. These filesystems are specified in the
            `pyarrow docs <https://arrow.apache.org/docs/python/api/\
            filesystems.html#filesystem-implementations>`_. Specify this parameter if
            you need to provide specific configurations to the filesystem. By default,
            the filesystem is automatically selected based on the scheme of the paths.
            For example, if the path begins with ``s3://``, the ``S3FileSystem`` is
            used. If ``None``, this function uses a system-chosen implementation.
        catalog: An optional :class:`~ray.data.Catalog` (e.g.
            :class:`~ray.data.DatabricksUnityCatalog`) used to authenticate access.
            When provided, ``path`` is interpreted as a catalog table identifier
            (e.g. ``"catalog.schema.table"``) rather than a filesystem path, and
            the catalog resolves the physical location and credentials.
        columns: A list of column names to read. Only the specified columns are
            read during the file scan.
        partition_filters: Filters on the table's partition columns, so only the
            matching partitions' files are listed and read. Uses ``deltalake``'s
            tuple format: ``(column, op, value)`` with ``op`` one of ``=``,
            ``!=``, ``<``, ``<=``, ``>``, ``>=``, ``in`` and ``not in``. A flat
            list of tuples is an AND of them, and a list of such lists is an OR
            of the inner ANDs (this form needs ``deltalake`` 1.6.6 or later).
            Every column must be a partition column, so the result is exact. To
            filter on other columns, use :meth:`~ray.data.Dataset.filter`.
            Write values in the column type's standard form, for example
            ``'2024-01-02'`` for a date and ``'2024-01-02 03:04:05'`` for a
            timestamp in UTC; ``''`` stands for null. NaN isn't supported.
        parallelism: This argument is deprecated. Use ``override_num_blocks`` argument.
        num_cpus: The number of CPUs to reserve for each parallel read worker.
        num_gpus: The number of GPUs to reserve for each parallel read worker. For
            example, specify `num_gpus=1` to request 1 GPU for each parallel read
            worker.
        memory: The heap memory in bytes to reserve for each parallel read worker.
        shuffle: If setting to "files", randomly shuffle input files order before read.
            Defaults to not shuffle with ``None``.
        include_paths: If ``True``, include the path to each file. File paths are
            stored in the ``'path'`` column.
        concurrency: The maximum number of Ray tasks to run concurrently. Set this
            to control number of tasks to run concurrently. This doesn't change the
            total number of tasks run or the total number of output blocks. By default,
            concurrency is dynamically decided based on the available resources.
        override_num_blocks: Override the number of output blocks from all read tasks.
            By default, the number of output blocks is dynamically decided based on
            input data size and available resources. You shouldn't manually set this
            value in most cases.
        label_selector: Labels required on the node where each read task runs.
        fallback_strategy: Alternative label requirements that Ray tries in order if
            ``label_selector`` can't be satisfied.
        max_calls: The maximum number of read tasks a worker runs before exiting.
        resources: Custom resources to reserve for each read task, expressed as a
            mapping from resource name to quantity.
        accelerator_type: The accelerator type required for each read task.
        runtime_env: The runtime environment to use for each read task.
        ray_remote_args: Additional options passed to :func:`ray.remote` for each read
            task. This argument is deprecated and will be removed in Ray 2.64. Use the
            named remote parameters instead.
        **arrow_parquet_args: Other parquet read options to pass to PyArrow. For the full
            set of arguments, see the `PyArrow API <https://arrow.apache.org/docs/\
                python/generated/pyarrow.dataset.Scanner.html\
                    #pyarrow.dataset.Scanner.from_fragment>`_. The DataSourceV2
            reader accepts only ``batch_size``, ``batch_readahead``,
            ``fragment_readahead``, ``use_threads``, ``cache_metadata`` and
            ``memory_pool``, and ignores them; it raises ``ValueError`` for
            any other option. Use :meth:`~ray.data.Dataset.filter` instead of
            ``filter``.

    Returns:
        :class:`~ray.data.Dataset` producing records read from the specified
        Delta Lake table.

    """
    # Modified from ray.data._internal.util._check_import, which is meant for objects,
    # not functions. Move to _check_import if moved to a DataSource object.
    import importlib

    package = "deltalake"
    try:
        importlib.import_module(package)
    except ImportError:
        raise ImportError(
            f"`ray.data.read_delta` depends on '{package}', but '{package}' "
            f"couldn't be imported. You can install '{package}' by running `pip "
            f"install {package}`."
        )

    from deltalake import DeltaTable

    # This seems reasonable to keep it at one table, even Spark doesn't really support
    # multi-table reads, it's usually up to the developer to keep it in one table.
    if not isinstance(path, str):
        raise ValueError("Only a single Delta Lake table path is supported.")

    if catalog is not None:
        from ray.data.catalog import ReaderFormat

        resolved = catalog.resolve(path, reader=ReaderFormat.DELTA)
        path = resolved.path
        if resolved.storage_options:
            storage_options = {**resolved.storage_options, **(storage_options or {})}
        if resolved.filesystem is not None:
            if filesystem is not None:
                logger.warning(
                    "Both `filesystem` and `catalog` were specified. Overriding "
                    "the provided `filesystem` with the catalog-resolved "
                    "credentials."
                )
            # `to_pyarrow_dataset` emits table-relative file paths and requires
            # the filesystem to be rooted at the table directory. The catalog
            # vends a bucket-rooted filesystem, so wrap it in a SubTreeFileSystem
            # rooted at the table path (see `DeltaTable.to_pyarrow_dataset`).
            import pyarrow.fs as pafs

            _, normalized_path = pafs.FileSystem.from_uri(path)
            filesystem = pafs.SubTreeFileSystem(normalized_path, resolved.filesystem)

    from ray.data._internal.datasource_v2.formats.delta.delta_datasource_v2 import (
        DeltaDatasourceV2,
        check_column_mapping,
        check_delta_scan_options,
        deletion_vectors_error,
        open_delta_table,
    )

    ctx = DataContext.get_current()
    if ctx.use_datasource_v2:
        check_delta_scan_options(arrow_parquet_args)
        # Opens the table once, and puts its file list in the object store for
        # the listing.
        table_info, loaded_add_actions = open_delta_table(
            path,
            version=version,
            storage_options=storage_options,
            partition_filters=partition_filters,
            include_paths=include_paths,
        )
        datasource_v2 = DeltaDatasourceV2(
            table_info,
            loaded_add_actions=loaded_add_actions,
            storage_options=storage_options,
            filesystem=filesystem,
            columns=columns,
            include_paths=include_paths,
            shuffle=shuffle,
            version_pinned_by_caller=version is not None,
            partition_filters=partition_filters,
        )
        return _read_datasource_v2(
            datasource_v2,
            parallelism=_get_num_output_blocks(parallelism, override_num_blocks),
            num_cpus=num_cpus,
            num_gpus=num_gpus,
            memory=memory,
            ray_remote_args=ray_remote_args,
            label_selector=label_selector,
            fallback_strategy=fallback_strategy,
            max_calls=max_calls,
            resources=resources,
            accelerator_type=accelerator_type,
            runtime_env=runtime_env,
            concurrency=concurrency,
        )

    dt = DeltaTable(path, version=version, storage_options=storage_options)
    # ``to_pyarrow_dataset`` doesn't apply column mapping, and some deltalake
    # versions (1.6.4 to 1.6.6) don't reject the table either, so the columns
    # would read back as nulls.
    check_column_mapping(dt.metadata().configuration)
    partition_filter_kwargs = (
        _delta_partition_filter_kwargs(dt, partition_filters)
        if partition_filters is not None
        else {}
    )
    try:
        pa_dataset = dt.to_pyarrow_dataset(
            filesystem=filesystem, **partition_filter_kwargs
        )
    except Exception as e:
        error_msg = str(e)
        # from: https://github.com/delta-io/delta-rs/blob/main/python/deltalake/table.py
        if "deletionVectors" in error_msg:
            # `to_pyarrow_dataset` hands raw Parquet fragments to pyarrow, which
            # can't apply the deletion-vector bitmaps, so deltalake refuses.
            raise deletion_vectors_error(error_msg) from e
        raise

    datasource = ParquetDatasource.from_pyarrow_dataset(
        pa_dataset,
        columns=columns,
        to_batch_kwargs=arrow_parquet_args if arrow_parquet_args else None,
        shuffle=shuffle,
        include_paths=include_paths,
        known_file_sizes=_delta_file_sizes(dt),
    )

    return read_datasource(
        datasource,
        parallelism=parallelism,
        num_cpus=num_cpus,
        num_gpus=num_gpus,
        memory=memory,
        ray_remote_args=ray_remote_args,
        label_selector=label_selector,
        fallback_strategy=fallback_strategy,
        max_calls=max_calls,
        resources=resources,
        accelerator_type=accelerator_type,
        runtime_env=runtime_env,
        concurrency=concurrency,
        override_num_blocks=override_num_blocks,
    )


@PublicAPI(stability="alpha")
def read_kafka(
    topics: Union[str, List[str]],
    *,
    bootstrap_servers: Union[str, List[str]],
    trigger: Literal["once"] = "once",
    start_offset: Union[
        int, datetime, Literal["earliest"], PerPartitionOffsets
    ] = "earliest",
    end_offset: Union[int, datetime, Literal["latest"], PerPartitionOffsets] = "latest",
    kafka_auth_config: Optional[KafkaAuthConfig] = None,
    consumer_config: Optional[Dict[str, Any]] = None,
    num_cpus: Optional[float] = None,
    num_gpus: Optional[float] = None,
    memory: Optional[float] = None,
    override_num_blocks: Optional[int] = None,
    timeout_ms: Optional[int] = None,
    # Advanced Ray remote parameters
    label_selector: Optional[Dict[str, str]] = None,
    fallback_strategy: Optional[List[Dict[str, Any]]] = None,
    max_calls: Optional[int] = None,
    resources: Optional[Dict[str, float]] = None,
    accelerator_type: Optional[str] = None,
    runtime_env: Optional[Dict[str, Any]] = None,
    ray_remote_args: Optional[Dict[str, Any]] = None,
) -> Dataset:
    """Read data from Kafka topics.

    This function supports bounded reads from Kafka topics, reading messages
    between a start and end offset. Only the "once" trigger is
    supported for now, which performs a single bounded read. Currently we only
    have one read task for each partition.

    Examples:
        >>> import ray  # doctest: +SKIP_EXAMPLE
        >>> # Read from a single topic with offset range
        >>> ds = ray.data.read_kafka(
        ...     topics="my-topic",
        ...     bootstrap_servers="localhost:9092",
        ...     start_offset=0,
        ...     end_offset=1000,
        ... )
        >>> # Read from a topic using datetime range
        >>> from datetime import datetime
        >>> ds = ray.data.read_kafka(
        ...     topics="my-topic",
        ...     bootstrap_servers="localhost:9092",
        ...     start_offset=datetime(2025, 1, 1),
        ...     end_offset=datetime(2025, 1, 2),
        ... )

        >>> # Read using per-partition start offsets; partition 2 falls back
        >>> # to "earliest" because it is not listed
        >>> ds = ray.data.read_kafka(
        ...     topics="my-topic",
        ...     bootstrap_servers="localhost:9092",
        ...     start_offset={
        ...         "my-topic": {
        ...             0: 1500,
        ...             1: "earliest",
        ...         }
        ...     },
        ...     end_offset="latest",
        ... )

    Args:
        topics: Kafka topic name(s) to read from. Can be a single topic name
            or a list of topic names.
        bootstrap_servers: Kafka broker addresses. Can be a single string or
            a list of strings.
        trigger: Trigger mode for reading. Only "once" is supported, which
            performs a single bounded read.
        start_offset: Starting position for reading. Can be:

            - int: Offset number
            - datetime: Read from the first message at or after this time. Datetimes with no timezone info are treated as UTC.
            - str: "earliest"
            - Dict[str, Dict[int, Union[int, str]]]: Per-partition offsets
              mapping ``{topic: {partition_id: offset}}``. Partitions not
              listed fall back to ``"earliest"``.

        end_offset: Ending position for reading (exclusive). Can be:

            - int: Offset number
            - datetime: Read up to (but not including) the first message at or after this time. Datetimes with no timezone info are treated as UTC.
            - str: "latest"
            - Dict[str, Dict[int, Union[int, str]]]: Per-partition offsets
              mapping ``{topic: {partition_id: offset}}``. Partitions not
              listed fall back to ``"latest"``.

        kafka_auth_config: Authentication configuration (kafka-python style). Deprecated; prefer consumer_config with Confluent keys. Mutually exclusive with consumer_config.
        consumer_config: Confluent/librdkafka consumer configuration dict to
            pass through directly to the underlying client. These options override
            defaults and any mapped values from `kafka_auth_config`. The `bootstrap.servers` option is derived from `bootstrap_servers` and cannot be overridden here.
            See https://docs.confluent.io/platform/current/clients/confluent-kafka-python/html/index.html#pythonclient-configuration for more details.
        num_cpus: The number of CPUs to reserve for each parallel read worker.
        num_gpus: The number of GPUs to reserve for each parallel read worker.
        memory: The heap memory in bytes to reserve for each parallel read worker.
        override_num_blocks: Override the number of output blocks from all read tasks.
            By default, the number of output blocks is dynamically decided based on
            input data size and available resources. You shouldn't manually set this
            value in most cases.
        timeout_ms: Optional timeout in milliseconds for every read task to poll until reaching end_offset.
            If None (default), no task-level timeout is applied and each read task
            will poll until it reaches end_offset. If set, the read task will stop
            polling after the timeout and return the messages it has read so far.

        label_selector: Labels required on the node where each read task runs.
        fallback_strategy: Alternative label requirements that Ray tries in order if
            ``label_selector`` can't be satisfied.
        max_calls: The maximum number of read tasks a worker runs before exiting.
        resources: Custom resources to reserve for each read task, expressed as a
            mapping from resource name to quantity.
        accelerator_type: The accelerator type required for each read task.
        runtime_env: The runtime environment to use for each read task.
        ray_remote_args: Additional options passed to :func:`ray.remote` for each read
            task. This argument is deprecated and will be removed in Ray 2.64. Use the
            named remote parameters instead.
    Returns:
        A :class:`~ray.data.Dataset` containing Kafka messages with the following schema:
        - offset: int64 - Message offset within partition
        - key: binary - Message key as raw bytes
        - value: binary - Message value as raw bytes
        - topic: string - Topic name
        - partition: int32 - Partition ID
        - timestamp: int64 - Message timestamp in milliseconds
        - timestamp_type: int32 - 0=CreateTime, 1=LogAppendTime
        - headers: map<string, binary> - Message headers (keys as strings, values as bytes)

    Raises:
        ValueError: If invalid parameters are provided.
        ImportError: If confluent-kafka is not installed.
    """  # noqa: E501
    if trigger != "once":
        raise ValueError(f"Only trigger='once' is supported. Got trigger={trigger!r}")

    return ray.data.read_datasource(
        KafkaDatasource(
            topics=topics,
            bootstrap_servers=bootstrap_servers,
            start_offset=start_offset,
            end_offset=end_offset,
            kafka_auth_config=kafka_auth_config,
            consumer_config=consumer_config,
            timeout_ms=timeout_ms,
        ),
        parallelism=-1,
        num_cpus=num_cpus,
        num_gpus=num_gpus,
        memory=memory,
        ray_remote_args=ray_remote_args,
        label_selector=label_selector,
        fallback_strategy=fallback_strategy,
        max_calls=max_calls,
        resources=resources,
        accelerator_type=accelerator_type,
        runtime_env=runtime_env,
        override_num_blocks=override_num_blocks,
    )


def _get_datasource_or_legacy_reader(
    ds: Datasource,
    ctx: DataContext,
    kwargs: dict,
) -> Union[Datasource, Reader]:
    """Generates reader.

    Args:
        ds: Datasource to read from.
        ctx: Dataset config to use.
        kwargs: Additional kwargs to pass to the legacy reader if
            `Datasource.create_reader` is implemented.

    Returns:
        The datasource or a generated legacy reader.
    """
    DataContext._set_current(ctx)

    if ds.should_create_reader:
        warnings.warn(
            "`create_reader` has been deprecated in Ray 2.9. Instead of creating a "
            "`Reader`, implement `Datasource.get_read_tasks` and "
            "`Datasource.estimate_inmemory_data_size`.",
            RayDeprecationWarning,
        )
        with forbid_untrusted_unpickling():
            datasource_or_legacy_reader = ds.create_reader(**kwargs)
        if not isinstance(datasource_or_legacy_reader, Reader):
            # A reader written to the interface without subclassing ``Reader``
            # lacks the guarded entry points the framework calls.
            datasource_or_legacy_reader = _DuckTypedReader(datasource_or_legacy_reader)
    else:
        datasource_or_legacy_reader = ds

    return datasource_or_legacy_reader


def _resolve_parquet_args(
    tensor_column_schema: Optional[TensorColumnSchema] = None,
    **arrow_parquet_args,
) -> Dict[str, Any]:
    if tensor_column_schema is not None:
        existing_block_udf = arrow_parquet_args.pop("_block_udf", None)

        def _block_udf(block: "pyarrow.Table") -> "pyarrow.Table":
            from ray.data.extensions import ArrowTensorArray

            for tensor_col_name, (dtype, shape) in tensor_column_schema.items():
                if block.num_rows == 0:
                    # Empty tables (e.g., dummy tables for schema inference)
                    # have no buffers to decode. Construct a properly shaped
                    # empty ndarray so from_numpy infers the correct tensor
                    # type (shape + dtype).
                    np_col = np.empty((0,) + shape, dtype=dtype)
                else:
                    # NOTE(Clark): We use NumPy to consolidate these
                    # potentially non-contiguous buffers, and to do buffer
                    # bookkeeping in general.
                    np_col = _create_possibly_ragged_ndarray(
                        [
                            np.ndarray(shape, buffer=buf.as_buffer(), dtype=dtype)
                            for buf in block.column(tensor_col_name)
                        ]
                    )

                block = block.set_column(
                    block._ensure_integer_index(tensor_col_name),
                    tensor_col_name,
                    ArrowTensorArray.from_numpy(np_col, column_name=tensor_col_name),
                )
            if existing_block_udf is not None:
                # Apply UDF after casting the tensor columns.
                block = existing_block_udf(block)
            return block

        arrow_parquet_args["_block_udf"] = _block_udf
    return arrow_parquet_args


def _get_num_output_blocks(
    parallelism: int = -1,
    override_num_blocks: Optional[int] = None,
) -> int:
    if parallelism != -1:
        logger.warning(
            "The argument ``parallelism`` is deprecated in Ray 2.10. Please specify "
            "argument ``override_num_blocks`` instead."
        )
    elif override_num_blocks is not None:
        parallelism = override_num_blocks
    return parallelism


def _delta_partition_filter_kwargs(
    dt: "DeltaTable",
    partition_filters: Union[
        List[Tuple[str, str, Any]], List[List[Tuple[str, str, Any]]]
    ],
) -> Dict[str, Any]:
    """The ``to_pyarrow_dataset`` argument that applies ``partition_filters``.

    deltalake 1.6.6 added ``file_pruning_predicate``, which takes an AND list
    or an OR of AND lists, and deprecated ``partitions``, which older versions
    use and which only takes an AND list.

    Args:
        dt: The table being read.
        partition_filters: ``read_delta``'s ``partition_filters``.

    Returns:
        Keyword arguments for ``DeltaTable.to_pyarrow_dataset``.
    """
    from deltalake import DeltaTable

    if not isinstance(partition_filters, list) or not partition_filters:
        raise ValueError(
            "`partition_filters` must be a non-empty list of (column, op, value) "
            "tuples, or a list of such lists."
        )
    is_dnf = all(isinstance(group, list) for group in partition_filters)
    groups = partition_filters if is_dnf else [partition_filters]
    partition_columns = set(dt.metadata().partition_columns)
    for group in groups:
        if not isinstance(group, list) or not group:
            raise ValueError(
                "`partition_filters` must be a list of (column, op, value) tuples, "
                f"or a list of such lists; got {partition_filters!r}."
            )
        for condition in group:
            if not isinstance(condition, tuple) or len(condition) != 3:
                raise ValueError(
                    "Each partition filter must be a (column, op, value) tuple; "
                    f"got {condition!r}."
                )
            # deltalake also accepts other columns, but prunes those only by
            # file statistics, so non-matching rows would come back. Keep the
            # result exact.
            if condition[0] not in partition_columns:
                raise ValueError(
                    "`partition_filters` can only use partition columns, but "
                    f"{condition[0]!r} isn't one (partition columns: "
                    f"{sorted(partition_columns)}). Use `Dataset.filter` to "
                    "filter on other columns."
                )

    parameters = inspect.signature(DeltaTable.to_pyarrow_dataset).parameters
    if "file_pruning_predicate" in parameters:
        return {"file_pruning_predicate": partition_filters}
    if is_dnf:
        raise ValueError(
            "`partition_filters` with OR groups (a list of lists) needs deltalake "
            "1.6.6 or later. Upgrade deltalake, or pass a single list of "
            "conditions to AND them."
        )
    return {"partitions": partition_filters}


def _delta_file_sizes(dt: "DeltaTable") -> Dict[str, int]:
    """File sizes from the Delta log, keyed by ``to_pyarrow_dataset`` fragment path.

    Lets the reader skip a ``get_file_info`` call (one request on object
    storage) per file. The log stores paths URL-encoded once more than the
    fragment paths ``to_pyarrow_dataset`` builds, so they're decoded once.

    Args:
        dt: The table being read.

    Returns:
        A map from fragment path to file size in bytes.
    """
    import urllib.parse

    import pyarrow as pa

    # deltalake 1.x returns an arro3-core table; ``pa.table`` converts it
    # through the Arrow C stream interface.
    actions = pa.table(dt.get_add_actions(flatten=True)).select(["path", "size_bytes"])
    return {
        urllib.parse.unquote(path): size
        for path, size in zip(
            actions["path"].to_pylist(), actions["size_bytes"].to_pylist()
        )
        if path is not None and size is not None
    }
