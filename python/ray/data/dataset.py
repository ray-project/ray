import collections
import copy
import functools
import html
import inspect
import itertools
import logging
import operator
import time
import warnings
from typing import (
    TYPE_CHECKING,
    Any,
    Callable,
    Dict,
    Generic,
    Iterable,
    Iterator,
    List,
    Literal,
    Mapping,
    Optional,
    Tuple,
    TypeVar,
    Union,
)

import numpy as np

import ray
import ray.cloudpickle as pickle
from ray._common.usage import usage_lib
from ray._private.internal_api import get_memory_info_reply, get_state_from_address
from ray._private.thirdparty.tabulate.tabulate import tabulate
from ray.data._internal.compute import ComputeStrategy, TaskPoolStrategy
from ray.data._internal.dataset_id import generate_dataset_ulid
from ray.data._internal.dataset_repr import (
    build_dataset_ascii_repr,
    build_dataset_summary_repr,
)
from ray.data._internal.datasource.bigquery_datasink import BigQueryDatasink
from ray.data._internal.datasource.clickhouse_datasink import (
    ClickHouseDatasink,
    ClickHouseTableSettings,
    SinkMode,
)
from ray.data._internal.datasource.csv_datasink import CSVDatasink
from ray.data._internal.datasource.delta_datasink import DeltaDatasink
from ray.data._internal.datasource.iceberg_datasink import IcebergDatasink
from ray.data._internal.datasource.image_datasink import ImageDatasink
from ray.data._internal.datasource.json_datasink import JSONDatasink
from ray.data._internal.datasource.kafka_datasink import KafkaDatasink
from ray.data._internal.datasource.lance_datasink import LanceDatasink
from ray.data._internal.datasource.mongo_datasink import MongoDatasink
from ray.data._internal.datasource.numpy_datasink import NumpyDatasink
from ray.data._internal.datasource.orc_datasink import ORCDatasink
from ray.data._internal.datasource.parquet_datasink import ParquetDatasink
from ray.data._internal.datasource.snowflake_datasink import SnowflakeDatasink
from ray.data._internal.datasource.sql_datasink import SQLDatasink
from ray.data._internal.datasource.tfrecords_datasink import TFRecordDatasink
from ray.data._internal.datasource.turbopuffer_datasink import TurbopufferDatasink
from ray.data._internal.datasource.webdataset_datasink import (
    WebDatasetDatasink,
    WebDatasetEncoderConfig,
)
from ray.data._internal.equalize import _equalize
from ray.data._internal.execution.interfaces import RefBundle
from ray.data._internal.execution.interfaces.executor import OutputIterator
from ray.data._internal.execution.interfaces.ref_bundle import (
    BlockEntry,
    _ref_bundles_iterator_to_block_refs_list,
)
from ray.data._internal.execution.util import memory_string
from ray.data._internal.iterator.iterator_impl import DataIteratorImpl
from ray.data._internal.iterator.stream_split_iterator import StreamSplitDataIterator
from ray.data._internal.logical.interfaces import LogicalPlan, SourceOperator
from ray.data._internal.logical.operators import (
    Count,
    Filter,
    FlatMap,
    InputData,
    Join,
    Limit,
    MapBatches,
    MapRows,
    Mix as MixLogicalOperator,
    MixStoppingCondition,
    Project,
    RandomizeBlocks,
    RandomShuffle,
    Repartition,
    ShuffleBatches,
    Sort,
    StreamingRepartition,
    StreamingSplit,
    Union as UnionLogicalOperator,
    Write,
    Zip,
)
from ray.data._internal.pandas_block import PandasBlockBuilder, PandasBlockSchema
from ray.data._internal.planner.exchange.sort_task_spec import SortKey
from ray.data._internal.random_config import RandomSeedConfig, get_timestamp_seed
from ray.data._internal.remote_fn import cached_remote_fn
from ray.data._internal.split import _get_num_rows, _split_at_indices
from ray.data._internal.stats import DatasetStats, DatasetStatsSummary, _StatsManager
from ray.data._internal.tensor_extensions.arrow import (
    ArrowVariableShapedTensorType,
    get_arrow_extension_fixed_shape_tensor_types,
)
from ray.data._internal.usage.util import record_operators_usage
from ray.data._internal.util import (
    AllToAllAPI,
    ConsumptionAPI,
    _validate_min_bytes_per_file_args,
    _validate_rows_per_file_args,
    create_streaming_split_dataset,
    explain_plan,
    get_compute_strategy,
    merge_resources_to_ray_remote_args,
)
from ray.data._internal.utils.transform_pyarrow import _create_empty_table
from ray.data.aggregate import (
    AggregateFn,
    AggregateFnV2,
    Max,
    Mean,
    Min,
    Std,
    Sum,
    Unique,
)
from ray.data.block import (
    Block,
    BlockAccessor,
    DataBatch,
    DataBatchColumn,
    T,
    U,
    UserDefinedFunction,
    _apply_batch_format,
    _take_first_non_empty_schema,
)
from ray.data.collate_fn import CollateFn
from ray.data.context import DataContext
from ray.data.datasource import Connection, Datasink, FilenameProvider, SaveMode
from ray.data.datasource.datasink import WriteResult, _gen_datasink_write_result
from ray.data.datasource.file_datasink import _FileDatasink
from ray.data.datasource.util import (
    _validate_head_node_resources_for_local_scheduling,
)
from ray.data.datatype import DataType
from ray.data.exceptions import omit_traceback_stdout
from ray.data.iterator import DataIterator
from ray.data.random_access_dataset import RandomAccessDataset
from ray.types import ObjectRef
from ray.util.annotations import (
    Deprecated,
    DeveloperAPI,
    PublicAPI,
    RayDeprecationWarning,
)
from ray.util.debug import log_once
from ray.widgets import Template
from ray.widgets.util import repr_with_fallback

if TYPE_CHECKING:
    import daft
    import dask
    import jax
    import mars
    import modin
    import pandas
    import pyarrow
    import pyspark
    import tensorflow as tf
    import torch
    import torch.utils.data
    from tensorflow_metadata.proto.v0 import schema_pb2

    from ray.data._internal.execution.interfaces import Executor, NodeIdStr
    from ray.data._internal.execution.streaming_executor import StreamingExecutor
    from ray.data._internal.execution.streaming_executor_state import Topology
    from ray.data._internal.logical.interfaces.logical_operator import LogicalOperator
    from ray.data.catalog import Catalog
    from ray.data.grouped_data import GroupedData
    from ray.data.stats import DatasetSummary

from ray.data.expressions import Expr, StarExpr, UnnestExpr, col

logger = logging.getLogger(__name__)

# Special column name for train/test split to avoid collision with user columns
_TRAIN_TEST_SPLIT_COLUMN = "__ray_train_test_split_is_train__"

TensorflowFeatureTypeSpec = Union[
    "tf.TypeSpec", List["tf.TypeSpec"], Dict[str, "tf.TypeSpec"]
]

TensorFlowTensorBatchType = Union["tf.Tensor", Dict[str, "tf.Tensor"]]

CollatedData = TypeVar("CollatedData")
TorchBatchType = Union[Dict[str, "torch.Tensor"], CollatedData]

TorchDeviceType = Union[str, "torch.device", int]
"""
A device identifier, which can be a string (e.g. 'cpu', 'cuda:0'),
a torch.device object, or an integer (e.g. 0 for 'cuda:0').
"""

BT_API_GROUP = "Basic Transformations"
SSR_API_GROUP = "Sorting, Shuffling and Repartitioning"
SMJ_API_GROUP = "Splitting, Merging, Joining Datasets"
GGA_API_GROUP = "Grouped and Global Aggregations"
CD_API_GROUP = "Consuming Data"
IOC_API_GROUP = "I/O and Conversion"
IM_API_GROUP = "Inspecting Metadata"
E_API_GROUP = "Execution"
EXPRESSION_API_GROUP = "Expressions"


def _warn_on_ray_remote_args_fn(
    ray_remote_args_fn: Optional[Callable[[], Dict[str, Any]]],
) -> None:
    if ray_remote_args_fn is not None:
        warnings.warn(
            "`ray_remote_args_fn` is deprecated and will be removed in Ray 2.64.",
            RayDeprecationWarning,
            stacklevel=3,
        )


def _warn_on_ray_remote_args(ray_remote_args: Dict[str, Any]) -> None:
    if ray_remote_args:
        # with_column, add_column, and drop_columns call other Dataset methods. Skip
        # those calls so the warning points to where the public API was called.
        stacklevel = 1
        frame = inspect.currentframe()
        while frame is not None and frame.f_code.co_filename == __file__:
            stacklevel += 1
            frame = frame.f_back

        warnings.warn(
            "`ray_remote_args` is deprecated and will be removed in Ray 2.64. "
            "Use the named remote parameters instead.",
            RayDeprecationWarning,
            stacklevel=stacklevel,
        )


def _merge_named_ray_remote_args(
    ray_remote_args: Dict[str, Any],
    *,
    label_selector: Optional[Dict[str, str]],
    fallback_strategy: Optional[List[Dict[str, Any]]],
    max_calls: Optional[int],
    resources: Optional[Dict[str, float]],
    accelerator_type: Optional[str],
    runtime_env: Optional[Dict[str, Any]],
) -> Dict[str, Any]:
    """Merge named remote parameters into a copy of ``ray_remote_args``."""
    ray_remote_args = ray_remote_args.copy()
    named_args = {
        "label_selector": label_selector,
        "fallback_strategy": fallback_strategy,
        "max_calls": max_calls,
        "resources": resources,
        "accelerator_type": accelerator_type,
        "runtime_env": runtime_env,
    }
    ray_remote_args.update(
        {name: value for name, value in named_args.items() if value is not None}
    )
    return ray_remote_args


@PublicAPI
class Dataset:
    """A Dataset is a distributed data collection for data loading and processing.

    Datasets are distributed pipelines that produce ``ObjectRef[Block]`` outputs,
    where each block holds data in Arrow format, representing a shard of the overall
    data collection. The block also determines the unit of parallelism. For more
    details, see :ref:`Ray Data Key Concepts <data_key_concepts>`.

    Datasets can be created in multiple ways:

    * from external storage systems such as local disk, S3, HDFS etc. via the ``read_*()`` APIs.
    * from existing memory data via ``from_*()`` APIs
    * from synthetic data via ``range_*()`` APIs

    The (potentially processed) Dataset can be saved back to external storage systems
    via the ``write_*()`` APIs.

    Examples:
        >>> import ray
        >>> # Create dataset from synthetic data.
        >>> ds = ray.data.range(1000)
        >>> # Create dataset from in-memory data.
        >>> ds = ray.data.from_items(
        ...     [{"col1": i, "col2": i * 2} for i in range(1000)]
        ... )
        >>> # Create dataset from external storage system.
        >>> ds = ray.data.read_parquet("s3://bucket/path")  # doctest: +SKIP
        >>> # Save dataset back to external storage system.
        >>> ds.write_csv("s3://bucket/output")  # doctest: +SKIP

    Dataset has two kinds of operations: transformation, which takes in Dataset
    and outputs a new Dataset (e.g. :py:meth:`.map_batches()`); and consumption,
    which produces values (not a data stream) as output
    (e.g. :meth:`.iter_batches()`).

    Dataset transformations are lazy, with execution of the transformations being
    triggered by downstream consumption.

    Dataset supports parallel processing at scale:

    * transformations such as :py:meth:`.map_batches()`
    * aggregations such as :py:meth:`.min()`/:py:meth:`.max()`/:py:meth:`.mean()`,
    * grouping via :py:meth:`.groupby()`,
    * shuffling operations such as :py:meth:`.sort()`, :py:meth:`.random_shuffle()`, and :py:meth:`.repartition()`
    * joining via :py:meth:`.join()`

    Examples:
        >>> import ray
        >>> ds = ray.data.range(1000)
        >>> # Transform batches (Dict[str, np.ndarray]) with map_batches().
        >>> ds.map_batches(lambda batch: {"id": batch["id"] * 2})  # doctest: +ELLIPSIS
        MapBatches(<lambda>)
        +- Dataset(num_rows=1000, schema={id: int64})
        >>> # Compute the maximum.
        >>> ds.max("id")
        999
        >>> # Shuffle this dataset randomly.
        >>> ds.random_shuffle()  # doctest: +ELLIPSIS
        shape: (1000, 1)
        ╭───────╮
        │ id    │
        │ ---   │
        │ int64 │
        ╰───────╯
        (Dataset isn't materialized)
        >>> # Sort it back in order.
        >>> ds.sort("id")  # doctest: +ELLIPSIS
        shape: (1000, 1)
        ╭───────╮
        │ id    │
        │ ---   │
        │ int64 │
        ╰───────╯
        (Dataset isn't materialized)

    Both unexecuted and materialized Datasets can be passed between Ray tasks and
    actors without incurring a copy. Dataset supports conversion to/from several
    more featureful dataframe libraries (e.g., Spark, Dask, Modin, MARS), and are also
    compatible with distributed TensorFlow / PyTorch.
    """

    def __init__(
        self,
        logical_plan: LogicalPlan,
        context: DataContext,
        in_stats: DatasetStats,
        cache: Optional["_ExecutionCache"] = None,
        dataset_name: Optional[str] = None,
    ):
        """Construct a Dataset (internal API).

        The constructor is not part of the Dataset API. Use the ``ray.data.*``
        read methods to construct a dataset.

        Args:
            logical_plan: The logical plan that produces this dataset.
            context: The :class:`~ray.data.DataContext` for this dataset.
            in_stats: The initial execution statistics. They seed the stats for input
                that the executor can't observe, such as data from the ``from_*``
                APIs.
            cache: The execution cache. If ``None``, the dataset starts with an empty
                cache.
            dataset_name: The name of the dataset, used as a prefix for metrics
                tags.
        """
        usage_lib.record_library_usage("dataset")  # Legacy telemetry name.

        self._logical_plan = logical_plan
        self._context = context
        self._in_stats = in_stats
        self._cache = cache if cache is not None else _ExecutionCache()
        self._dataset_name = dataset_name
        self._run_index = -1

        # Handle to currently running executor for this dataset.
        self._current_executor: Optional["Executor"] = None
        self._write_ds = None

        # Bind context to logical plan.
        self._logical_plan.context = context

        if self._context.use_legacy_dataset_ids:
            self._set_uuid(_StatsManager.gen_dataset_id_from_stats_actor())
        else:
            self._set_uuid(generate_dataset_ulid())

    @classmethod
    def _from_parent(cls, parent: "Dataset", logical_plan: LogicalPlan) -> "Dataset":
        """Create a new Dataset from a transformation on a parent Dataset.

        Copies the parent's cache (shallow), in_stats, context, and dataset_name.
        """
        return cls(
            logical_plan,
            parent._context,
            parent._in_stats,
            cache=parent._cache.copy(),
            dataset_name=parent._dataset_name,
        )

    @staticmethod
    def copy(
        ds: "Dataset", _deep_copy: bool = False, _as: Optional[type] = None
    ) -> "Dataset":
        """Create a new Dataset from the state of an existing one.

        Args:
            ds: The dataset to copy.
            _deep_copy: If ``True``, the new dataset gets copies of the logical plan,
                context, and stats, and a deep copy of the execution cache. If
                ``False``, it shares the plan, context, and stats, and gets a copy of
                the execution cache.
            _as: The class of the new dataset. Defaults to the class of ``ds``.

        Returns:
            A new dataset of class ``_as``.
        """
        if not _as:
            _as = type(ds)
        if _deep_copy:
            return _as(
                copy.copy(ds._logical_plan),
                ds._context.copy(),
                copy.copy(ds._in_stats),
                cache=ds._cache.deep_copy(),
                dataset_name=ds._dataset_name,
            )
        else:
            return _as(
                ds._logical_plan,
                ds._context,
                ds._in_stats,
                cache=ds._cache.copy(),
                dataset_name=ds._dataset_name,
            )

    @PublicAPI(api_group=BT_API_GROUP)
    def map(
        self,
        fn: UserDefinedFunction[Dict[str, Any], Dict[str, Any]],
        *,
        compute: Optional[ComputeStrategy] = None,
        fn_args: Optional[Iterable[Any]] = None,
        fn_kwargs: Optional[Dict[str, Any]] = None,
        fn_constructor_args: Optional[Iterable[Any]] = None,
        fn_constructor_kwargs: Optional[Dict[str, Any]] = None,
        num_cpus: Optional[float] = None,
        num_gpus: Optional[float] = None,
        memory: Optional[float] = None,
        concurrency: Optional[Union[int, Tuple[int, int], Tuple[int, int, int]]] = None,
        # Advanced Ray ``remote`` parameters
        label_selector: Optional[Dict[str, str]] = None,
        fallback_strategy: Optional[List[Dict[str, Any]]] = None,
        max_calls: Optional[int] = None,
        resources: Optional[Dict[str, float]] = None,
        accelerator_type: Optional[str] = None,
        runtime_env: Optional[Dict[str, Any]] = None,
        ray_remote_args_fn: Optional[Callable[[], Dict[str, Any]]] = None,
        **ray_remote_args,
    ) -> "Dataset":
        """Apply the given function to each row of this dataset.

        Use this method to transform your data. To learn more, see
        :ref:`Transforming rows <transforming_rows>`.

        You can use either a function or a callable class to perform the transformation.
        For functions, Ray Data uses stateless Ray tasks. For classes, Ray Data uses
        stateful Ray actors. For more information, see
        :ref:`Stateful Transforms <stateful_transforms>`.

        .. tip::

            If your transformation is vectorized like most NumPy or pandas operations,
            :meth:`~Dataset.map_batches` might be faster.

        .. warning::
            Specifying both ``num_cpus`` and ``num_gpus`` for map tasks is experimental,
            and may result in scheduling or stability issues. Please
            `report any issues <https://github.com/ray-project/ray/issues/new/choose>`_
            to the Ray team.

        Examples:

            >>> import os
            >>> from typing import Any, Dict
            >>> import ray
            >>> def parse_filename(row: Dict[str, Any]) -> Dict[str, Any]:
            ...     row["filename"] = os.path.basename(row["path"])
            ...     return row
            >>> ds = (
            ...     ray.data.read_images("s3://anonymous@ray-example-data/image-datasets/simple", include_paths=True)
            ...     .map(parse_filename)
            ... )
            >>> print(ds.schema())
            Column    Type
            ------    ----
            image     ArrowTensorTypeV2(shape=(32, 32, 3), dtype=uint8)
            path      string
            filename  string

        Time complexity: O(dataset size / parallelism)

        Args:
            fn: The function to apply to each row, or a class type
                that can be instantiated to create such a callable.
            compute: The compute strategy to use for the map operation.

                * If ``compute`` is not specified for a function, will use ``ray.data.TaskPoolStrategy()`` to launch concurrent tasks based on the available resources and number of input blocks.

                * Use ``ray.data.TaskPoolStrategy(size=n)`` to launch at most ``n`` concurrent Ray tasks.

                * If ``compute`` is not specified for a callable class, will use ``ray.data.ActorPoolStrategy(min_size=1, max_size=None)`` to launch an autoscaling actor pool from 1 to unlimited workers.

                * Use ``ray.data.ActorPoolStrategy(size=n)`` to use a fixed size actor pool of ``n`` workers.

                * Use ``ray.data.ActorPoolStrategy(min_size=m, max_size=n)`` to use an autoscaling actor pool from ``m`` to ``n`` workers.

                * Use ``ray.data.ActorPoolStrategy(min_size=m, max_size=n, initial_size=initial)`` to use an autoscaling actor pool from ``m`` to ``n`` workers, with an initial size of ``initial``.

            fn_args: Positional arguments to pass to ``fn`` after the first argument.
                These arguments are top-level arguments to the underlying Ray task.
            fn_kwargs: Keyword arguments to pass to ``fn``. These arguments are
                top-level arguments to the underlying Ray task.
            fn_constructor_args: Positional arguments to pass to ``fn``'s constructor.
                You can only provide this if ``fn`` is a callable class. These arguments
                are top-level arguments in the underlying Ray actor construction task.
            fn_constructor_kwargs: Keyword arguments to pass to ``fn``'s constructor.
                This can only be provided if ``fn`` is a callable class. These arguments
                are top-level arguments in the underlying Ray actor construction task.
            num_cpus: The number of CPUs to reserve for each parallel map worker.
            num_gpus: The number of GPUs to reserve for each parallel map worker. For
                example, specify `num_gpus=1` to request 1 GPU for each parallel map
                worker.
            memory: The heap memory in bytes to reserve for each parallel map worker.
            concurrency: This argument is deprecated. Use ``compute`` argument.
            label_selector: Labels required on the node where each worker runs.
            fallback_strategy: Alternative label requirements that Ray tries in order
                when ``label_selector`` can't be satisfied.
            max_calls: The maximum number of calls a task worker handles before exiting.
                This option only applies to task workers.
            resources: Custom resources to reserve for each worker, expressed as a
                mapping from resource name to quantity.
            accelerator_type: The accelerator type required on the node where each
                worker runs.
            runtime_env: The runtime environment to use for each worker.
            ray_remote_args_fn: A function that returns a dictionary of remote args
                passed to each map worker. The purpose of this argument is to generate
                dynamic arguments for each actor/task, and will be called each time prior
                to initializing the worker. Args returned from this dict will always
                override the args in ``ray_remote_args``. Note: this is an advanced,
                experimental feature. This argument is deprecated and will be removed
                in Ray 2.64.
            **ray_remote_args: Additional resource requirements to request from
                Ray for each map worker. See :func:`ray.remote` for details. This
                argument is deprecated and will be removed in Ray 2.64.

        .. seealso::

            :meth:`~Dataset.flat_map`
                Call this method to create new rows from existing ones. Unlike
                :meth:`~Dataset.map`, a function passed to
                :meth:`~Dataset.flat_map` can return multiple rows.

            :meth:`~Dataset.map_batches`
                Call this method to transform batches of data.

        Returns:
            A new :class:`Dataset` with the transformation applied to each row.
        """  # noqa: E501
        _warn_on_ray_remote_args_fn(ray_remote_args_fn)
        _warn_on_ray_remote_args(ray_remote_args)

        compute = get_compute_strategy(
            fn,
            fn_constructor_args=fn_constructor_args,
            compute=compute,
            concurrency=concurrency,
            data_context=self.context,
        )

        ray_remote_args = merge_resources_to_ray_remote_args(
            num_cpus,
            num_gpus,
            memory,
            ray_remote_args,
        )
        ray_remote_args = _merge_named_ray_remote_args(
            ray_remote_args,
            label_selector=label_selector,
            fallback_strategy=fallback_strategy,
            max_calls=max_calls,
            resources=resources,
            accelerator_type=accelerator_type,
            runtime_env=runtime_env,
        )

        map_op = MapRows(
            fn,
            input_dependencies=[self._logical_plan.dag],
            fn_args=fn_args,
            fn_kwargs=fn_kwargs,
            fn_constructor_args=fn_constructor_args,
            fn_constructor_kwargs=fn_constructor_kwargs,
            compute=compute,
            ray_remote_args_fn=ray_remote_args_fn,
            ray_remote_args=ray_remote_args,
        )
        logical_plan = LogicalPlan(map_op, self.context)
        return Dataset._from_parent(self, logical_plan)

    @Deprecated(message="Use set_name() instead", warning=True)
    def _set_name(self, name: Optional[str]):
        self.set_name(name)

    def set_name(self, name: Optional[str]) -> None:
        """Set the name of the dataset.

        Used as a prefix for metrics tags.

        Args:
            name: The name of the dataset, or ``None`` to clear it.
        """
        self._dataset_name = name

    @property
    @Deprecated(message="Use name() instead", warning=True)
    def _name(self) -> Optional[str]:
        return self.name

    @property
    def name(self) -> Optional[str]:
        """Returns the user-defined dataset name"""
        return self._dataset_name

    def get_dataset_id(self) -> str:
        """Unique ID of the dataset, including the dataset name,
        UUID, and current execution index.

        Returns:
            The dataset ID.
        """
        return self._get_dataset_id_for_run(self._run_index)

    def _get_dataset_id_for_run(self, run_index: int) -> str:
        """Helper to return the dataset id for the given run index."""
        return f"{self._dataset_name or 'dataset'}_{self._uuid}_{run_index}"

    def _get_dataset_id_for_next_run(self) -> str:
        """Helper to return the dataset id for the next run index."""
        return self._get_dataset_id_for_run(self._run_index + 1)

    @PublicAPI(api_group=BT_API_GROUP)
    def map_batches(
        self,
        fn: UserDefinedFunction[DataBatch, DataBatch],
        *,
        batch_size: Union[int, None, Literal["auto"]] = None,
        compute: Optional[ComputeStrategy] = None,
        batch_format: Optional[str] = "default",
        zero_copy_batch: bool = True,
        fn_args: Optional[Iterable[Any]] = None,
        fn_kwargs: Optional[Dict[str, Any]] = None,
        fn_constructor_args: Optional[Iterable[Any]] = None,
        fn_constructor_kwargs: Optional[Dict[str, Any]] = None,
        num_cpus: Optional[float] = None,
        num_gpus: Optional[float] = None,
        memory: Optional[float] = None,
        concurrency: Optional[Union[int, Tuple[int, int], Tuple[int, int, int]]] = None,
        udf_modifying_row_count: bool = True,
        # Advanced Ray ``remote`` parameters
        label_selector: Optional[Dict[str, str]] = None,
        fallback_strategy: Optional[List[Dict[str, Any]]] = None,
        max_calls: Optional[int] = None,
        resources: Optional[Dict[str, float]] = None,
        accelerator_type: Optional[str] = None,
        runtime_env: Optional[Dict[str, Any]] = None,
        ray_remote_args_fn: Optional[Callable[[], Dict[str, Any]]] = None,
        **ray_remote_args,
    ) -> "Dataset":
        """Apply the given function to batches of data.

        This method is useful for preprocessing data and performing inference. To learn
        more, see :ref:`Transforming batches <transforming_batches>`.

        You can use either a function or a callable class to perform the transformation.
        For functions, Ray Data uses stateless Ray tasks. For classes, Ray Data uses
        stateful Ray actors. For more information, see
        :ref:`Stateful Transforms <stateful_transforms>`.

        .. tip::
            To understand the format of the input to ``fn``, call :meth:`~Dataset.take_batch`
            on the dataset to get a batch in the same format as will be passed to ``fn``.

        .. note::
            ``fn`` should generally avoid modifying data buffers behind its input
            since these could be zero-copy views into the underlying object residing
            inside Ray's Object Store.

            To perform any modifications it's recommended to copy the data you
            want to modify.

            In rare cases when you can't copy inside your UDF, you can instead
            specify ``zero_copy_batch=False`` and then Ray Data will copy the
            *whole* batch for you, providing ``fn`` with a copy rather than
            a zero-copy view.

        .. warning::
            Specifying both ``num_cpus`` and ``num_gpus`` for map tasks is experimental,
            and may result in scheduling or stability issues. Please
            `report any issues <https://github.com/ray-project/ray/issues/new/choose>`_
            to the Ray team.

        Examples:

            Call :meth:`~Dataset.map_batches` to transform your data.

            >>> from typing import Dict
            >>> import numpy as np
            >>> import ray
            >>> def add_dog_years(batch: Dict[str, np.ndarray]) -> Dict[str, np.ndarray]:
            ...     batch["age_in_dog_years"] = 7 * batch["age"]
            ...     return batch
            >>> ds = (
            ...     ray.data.from_items([
            ...         {"name": "Luna", "age": 4},
            ...         {"name": "Rory", "age": 14},
            ...         {"name": "Scout", "age": 9},
            ...     ])
            ...     .map_batches(add_dog_years, batch_size="auto")
            ... )
            >>> ds.show()
            {'name': 'Luna', 'age': 4, 'age_in_dog_years': 28}
            {'name': 'Rory', 'age': 14, 'age_in_dog_years': 98}
            {'name': 'Scout', 'age': 9, 'age_in_dog_years': 63}

            If your function returns large objects, yield outputs in chunks.

            >>> from typing import Dict
            >>> import ray
            >>> import numpy as np
            >>> def map_fn_with_large_output(batch: Dict[str, np.ndarray]) -> Dict[str, np.ndarray]:
            ...     for i in range(3):
            ...         yield {"large_output": np.ones((100, 1000))}
            >>> ds = (
            ...     ray.data.from_items([1])
            ...     .map_batches(map_fn_with_large_output, batch_size="auto")
            ... )

            If you require stateful transformation,
            use Python callable class. Here is an example showing how to use stateful transforms to create model inference workers, without having to reload the model on each call.

            >>> from typing import Dict
            >>> import numpy as np
            >>> import torch
            >>> import ray
            >>> class TorchPredictor:
            ...
            ...     def __init__(self):
            ...         self.model = torch.nn.Identity().cuda()
            ...         self.model.eval()
            ...
            ...     def __call__(self, batch: Dict[str, np.ndarray]) -> Dict[str, np.ndarray]:
            ...         inputs = torch.as_tensor(batch["data"], dtype=torch.float32).cuda()
            ...         with torch.inference_mode():
            ...             batch["output"] = self.model(inputs).detach().cpu().numpy()
            ...         return batch
            >>> ds = (
            ...     ray.data.from_numpy(np.ones((32, 100)))
            ...     .map_batches(
            ...         TorchPredictor,
            ...         # Two workers with one GPU each
            ...         compute=ray.data.ActorPoolStrategy(size=2),
            ...         # Batch size is required if you're using GPUs.
            ...         batch_size=4,
            ...         num_gpus=1
            ...     )
            ... )

            To learn more, see
            :ref:`End-to-end: Offline Batch Inference <batch_inference_home>`.

        Args:
            fn: The function or generator to apply to a record batch, or a class type
                that can be instantiated to create such a callable. Note ``fn`` must be
                pickle-able.
            batch_size: The desired number of rows in each batch. Use ``"auto"`` to
                dynamically determine batch size based on the per-row size of the data. Use
                ``None`` to pass entire blocks as batches (blocks may contain different
                numbers of rows). Default ``batch_size`` is ``None``.
                The actual size of the batch provided to ``fn`` may be smaller than
                ``batch_size`` if ``batch_size`` doesn't evenly divide the block(s) sent
                to a given map task. When ``num_gpus`` is set, ``batch_size`` must be an
                explicit integer value, not ``"auto"`` or ``None``. Only use ``None``
                if you intend to process entire blocks as batches. Otherwise,
                prefer ``"auto"``, or an explicit batch size (e.g., ``1024``).
            compute: The compute strategy to use for the map operation.

                * If ``compute`` is not specified for a function, will use ``ray.data.TaskPoolStrategy()`` to launch concurrent tasks based on the available resources and number of input blocks.

                * Use ``ray.data.TaskPoolStrategy(size=n)`` to launch at most ``n`` concurrent Ray tasks.

                * If ``compute`` is not specified for a callable class, will use ``ray.data.ActorPoolStrategy(min_size=1, max_size=None)`` to launch an autoscaling actor pool from 1 to unlimited workers.

                * Use ``ray.data.ActorPoolStrategy(size=n)`` to use a fixed size actor pool of ``n`` workers.

                * Use ``ray.data.ActorPoolStrategy(min_size=m, max_size=n)`` to use an autoscaling actor pool from ``m`` to ``n`` workers.

                * Use ``ray.data.ActorPoolStrategy(min_size=m, max_size=n, initial_size=initial)`` to use an autoscaling actor pool from ``m`` to ``n`` workers, with an initial size of ``initial``.

            batch_format: If ``"default"`` or ``"numpy"``, batches are
                ``Dict[str, numpy.ndarray]``. If ``"pandas"``, batches are
                ``pandas.DataFrame``. If ``"pyarrow"``, batches are
                ``pyarrow.Table``. If ``"cudf"`` [Experimental], batches are
                ``cudf.DataFrame`` (requires cudf to be installed).
                If ``batch_format`` is set to ``None`` input block format
                will be used.
            zero_copy_batch: Whether ``fn`` should be provided zero-copy, read-only
                batches. If this is ``True`` and no copy is required for the
                ``batch_format`` conversion, the batch is a zero-copy, read-only
                view on data in Ray's object store, which can decrease memory
                utilization and improve performance. Setting this to ``False``,
                will make a copy of the *whole* batch, therefore allowing UDF to
                modify underlying data buffers (like tensors, binary arrays, etc)
                in place. It's recommended to copy only the data you need to
                modify instead of resorting to copying the whole batch.
            fn_args: Positional arguments to pass to ``fn`` after the first argument.
                These arguments are top-level arguments to the underlying Ray task.
            fn_kwargs: Keyword arguments to pass to ``fn``. These arguments are
                top-level arguments to the underlying Ray task.
            fn_constructor_args: Positional arguments to pass to ``fn``'s constructor.
                You can only provide this if ``fn`` is a callable class. These arguments
                are top-level arguments in the underlying Ray actor construction task.
            fn_constructor_kwargs: Keyword arguments to pass to ``fn``'s constructor.
                This can only be provided if ``fn`` is a callable class. These arguments
                are top-level arguments in the underlying Ray actor construction task.
            num_cpus: The number of CPUs to reserve for each parallel map worker.
            num_gpus: The number of GPUs to reserve for each parallel map worker. For
                example, specify `num_gpus=1` to request 1 GPU for each parallel map
                worker.
            memory: The heap memory in bytes to reserve for each parallel map worker.
            concurrency: This argument is deprecated. Use ``compute`` argument.
            udf_modifying_row_count: If your UDF produces the same number of output rows
                as it receives, set this parameter to False. It allows Ray Data to
                perform more optimizations like limit pushdown.
            label_selector: Labels required on the node where each worker runs.
            fallback_strategy: Alternative label requirements that Ray tries in order
                when ``label_selector`` can't be satisfied.
            max_calls: The maximum number of calls a task worker handles before exiting.
                This option only applies to task workers.
            resources: Custom resources to reserve for each worker, expressed as a
                mapping from resource name to quantity.
            accelerator_type: The accelerator type required on the node where each
                worker runs.
            runtime_env: The runtime environment to use for each worker.
            ray_remote_args_fn: A function that returns a dictionary of remote args
                passed to each map worker. The purpose of this argument is to generate
                dynamic arguments for each actor/task, and will be called each time prior
                to initializing the worker. Args returned from this dict will always
                override the args in ``ray_remote_args``. Note: this is an advanced,
                experimental feature. This argument is deprecated and will be removed
                in Ray 2.64.
            **ray_remote_args: Additional resource requirements to request from
                Ray for each map worker. See :func:`ray.remote` for details. This
                argument is deprecated and will be removed in Ray 2.64.

        .. note::

            The size of the batches provided to ``fn`` might be smaller than the
            specified ``batch_size`` if ``batch_size`` doesn't evenly divide the
            block(s) sent to a given map task.

            If ``batch_size`` is set and each input block is smaller than the
            ``batch_size``, Ray Data will bundle up many blocks as the input for one
            task, until their total size is equal to or greater than the given
            ``batch_size``.
            If ``batch_size`` is not set, the bundling will not be performed. Each task
            will receive entire input block as a batch.

        .. seealso::

            :meth:`~Dataset.iter_batches`
                Call this function to iterate over batches of data.

            :meth:`~Dataset.take_batch`
                Call this function to get a batch of data from the dataset
                in the same format as will be passed to the `fn` function of
                :meth:`~Dataset.map_batches`.

            :meth:`~Dataset.flat_map`
                Call this method to create new records from existing ones. Unlike
                :meth:`~Dataset.map`, a function passed to :meth:`~Dataset.flat_map`
                can return multiple records.

            :meth:`~Dataset.map`
                Call this method to transform one record at time.

        Returns:
            A new :class:`Dataset` with the transformation applied to each batch.
        """  # noqa: E501
        _warn_on_ray_remote_args_fn(ray_remote_args_fn)
        _warn_on_ray_remote_args(ray_remote_args)

        use_gpus = num_gpus is not None and num_gpus > 0
        if use_gpus and (batch_size is None or batch_size == "auto"):
            raise ValueError(
                "You must provide `batch_size` to `map_batches` when requesting GPUs. "
                "The optimal batch size depends on the model, data, and GPU used. "
                "We recommend using the largest batch size that doesn't result "
                "in your GPU device running out of memory. You can view the GPU memory "
                "usage via the Ray dashboard."
            )

        if isinstance(batch_size, int) and batch_size < 1:
            raise ValueError("Batch size can't be negative or 0")

        return self.map_batches_internal(
            fn,
            batch_size=batch_size,
            compute=compute,
            batch_format=batch_format,
            zero_copy_batch=zero_copy_batch,
            fn_args=fn_args,
            fn_kwargs=fn_kwargs,
            fn_constructor_args=fn_constructor_args,
            fn_constructor_kwargs=fn_constructor_kwargs,
            num_cpus=num_cpus,
            num_gpus=num_gpus,
            memory=memory,
            label_selector=label_selector,
            fallback_strategy=fallback_strategy,
            max_calls=max_calls,
            resources=resources,
            accelerator_type=accelerator_type,
            runtime_env=runtime_env,
            concurrency=concurrency,
            udf_modifying_row_count=udf_modifying_row_count,
            ray_remote_args_fn=ray_remote_args_fn,
            **ray_remote_args,
        )

    @DeveloperAPI
    def map_batches_internal(
        self,
        fn: UserDefinedFunction[DataBatch, DataBatch],
        *,
        batch_size: Union[int, None, Literal["auto"]] = None,
        compute: Optional[ComputeStrategy] = None,
        batch_format: Optional[str] = "default",
        zero_copy_batch: bool = True,
        fn_args: Optional[Iterable[Any]] = None,
        fn_kwargs: Optional[Dict[str, Any]] = None,
        fn_constructor_args: Optional[Iterable[Any]] = None,
        fn_constructor_kwargs: Optional[Dict[str, Any]] = None,
        num_cpus: Optional[float] = None,
        num_gpus: Optional[float] = None,
        memory: Optional[float] = None,
        concurrency: Optional[Union[int, Tuple[int, int], Tuple[int, int, int]]] = None,
        udf_modifying_row_count: bool = True,
        # Advanced Ray ``remote`` parameters
        label_selector: Optional[Dict[str, str]] = None,
        fallback_strategy: Optional[List[Dict[str, Any]]] = None,
        max_calls: Optional[int] = None,
        resources: Optional[Dict[str, float]] = None,
        accelerator_type: Optional[str] = None,
        runtime_env: Optional[Dict[str, Any]] = None,
        ray_remote_args_fn: Optional[Callable[[], Dict[str, Any]]] = None,
        **ray_remote_args,
    ) -> "Dataset":
        """Apply a function to batches without public ``map_batches`` validation."""
        # NOTE: The `map_groups` implementation calls `map_batches` with
        # `batch_size=None`. The issue is that if you request GPUs with
        # `batch_size=None`, then `map_batches` raises a value error. So, to allow users
        # to call `map_groups` with  GPUs, we need a separate method that doesn't
        # perform batch size validation.
        if batch_size is None or batch_size == "auto":
            min_rows_per_bundled_input = None
        else:  # batch size is an int
            min_rows_per_bundled_input = batch_size

        compute = get_compute_strategy(
            fn,
            fn_constructor_args=fn_constructor_args,
            compute=compute,
            concurrency=concurrency,
            data_context=self.context,
        )

        if num_cpus is not None:
            ray_remote_args["num_cpus"] = num_cpus

        if num_gpus is not None:
            ray_remote_args["num_gpus"] = num_gpus

        if memory is not None:
            ray_remote_args["memory"] = memory

        ray_remote_args = _merge_named_ray_remote_args(
            ray_remote_args,
            label_selector=label_selector,
            fallback_strategy=fallback_strategy,
            max_calls=max_calls,
            resources=resources,
            accelerator_type=accelerator_type,
            runtime_env=runtime_env,
        )

        batch_format = _apply_batch_format(batch_format)

        map_batches_op = MapBatches(
            fn,
            input_dependencies=[self._logical_plan.dag],
            batch_size=batch_size,
            can_modify_num_rows=udf_modifying_row_count,
            batch_format=batch_format,
            zero_copy_batch=zero_copy_batch,
            min_rows_per_bundled_input=min_rows_per_bundled_input,
            fn_args=fn_args,
            fn_kwargs=fn_kwargs,
            fn_constructor_args=fn_constructor_args,
            fn_constructor_kwargs=fn_constructor_kwargs,
            compute=compute,
            ray_remote_args_fn=ray_remote_args_fn,
            ray_remote_args=ray_remote_args,
        )
        logical_plan = LogicalPlan(map_batches_op, self.context)
        return Dataset._from_parent(self, logical_plan)

    @PublicAPI(api_group=EXPRESSION_API_GROUP, stability="alpha")
    def with_columns(
        self,
        exprs: Optional[Union[Mapping[str, "Expr"], "UnnestExpr"]] = None,
        *more_exprs: Union[Mapping[str, "Expr"], "UnnestExpr"],
        compute: Optional[ComputeStrategy] = None,
        num_cpus: Optional[float] = None,
        num_gpus: Optional[float] = None,
        memory: Optional[float] = None,
        # Advanced Ray ``remote`` parameters
        label_selector: Optional[Dict[str, str]] = None,
        fallback_strategy: Optional[List[Dict[str, Any]]] = None,
        max_calls: Optional[int] = None,
        resources: Optional[Dict[str, float]] = None,
        accelerator_type: Optional[str] = None,
        runtime_env: Optional[Dict[str, Any]] = None,
        **ray_remote_args,
    ) -> "Dataset":
        """Add or overwrite multiple columns via expressions in a single projection.

        This is the multi-column counterpart of :meth:`with_column`. All
        expressions are evaluated within one projection over the existing
        columns, which avoids the repeated work of chaining several
        ``with_column`` calls.

        In addition to a mapping from column name to expression, positional
        arguments may be :func:`~ray.data.expressions.unnest` expressions:
        each wraps a struct-typed expression and contributes one output
        column per struct field, named after the fields.

        Examples:
            >>> import ray
            >>> from ray.data.expressions import col
            >>> ds = ray.data.range(100)
            >>> ds.with_columns({
            ...     "id_2": col("id") * 2,
            ...     "id_3": col("id") * 3,
            ... }).show(2)
            {'id': 0, 'id_2': 0, 'id_3': 0}
            {'id': 1, 'id_2': 2, 'id_3': 3}

            See :func:`~ray.data.expressions.unnest` for expanding a
            struct-returning UDF into multiple columns, including mixed
            usage such as ``ds.with_columns({"a2": col("a") * 2},
            unnest(make_features(col("a"), col("b"))))``.

        Args:
            exprs: A mapping from new column name to the expression that
                defines its values, or an
                :func:`~ray.data.expressions.unnest` expression. Column
                order follows the mapping's insertion order.
            *more_exprs: Additional mappings or
                :func:`~ray.data.expressions.unnest` expressions, appended
                in argument order.
            compute: The compute strategy to use for the projection operation.
            num_cpus: The number of CPUs to reserve for each worker.
            num_gpus: The number of GPUs to reserve for each worker.
            memory: The heap memory in bytes to reserve for each worker.
            label_selector: Labels required on the node where each worker runs.
            fallback_strategy: Alternative label requirements that Ray tries in order
                when ``label_selector`` can't be satisfied.
            max_calls: The maximum number of calls a task worker handles before exiting.
                This option only applies to task workers.
            resources: Custom resources to reserve for each worker, expressed as a
                mapping from resource name to quantity.
            accelerator_type: The accelerator type required on the node where each
                worker runs.
            runtime_env: The runtime environment to use for each worker.
            **ray_remote_args: Additional resource requirements to request from
                Ray for the map tasks (e.g., ``num_gpus=1``). This argument is
                deprecated and will be removed in Ray 2.64.

        Returns:
            A new dataset with the added or overwritten columns.
        """
        from ray.data.expressions import DownloadExpr

        _warn_on_ray_remote_args(ray_remote_args)

        args = [] if exprs is None else [exprs]
        args.extend(more_exprs)

        projection_exprs: List[Expr] = [StarExpr()]
        for arg in args:
            if isinstance(arg, UnnestExpr):
                projection_exprs.append(arg)
            elif isinstance(arg, Mapping):
                if any(isinstance(expr, DownloadExpr) for expr in arg.values()):
                    raise ValueError(
                        "`with_columns` does not support DownloadExpr. "
                        "Use `with_column` for download expressions instead."
                    )
                projection_exprs.extend(expr.alias(name) for name, expr in arg.items())
            else:
                raise TypeError(
                    "`with_columns` arguments must be mappings from column "
                    "name to expression, or unnest() expressions, got "
                    f"{type(arg).__name__}."
                )
        if len(projection_exprs) == 1:
            return self

        from ray.data._internal.logical.operators import Project

        ray_remote_args = merge_resources_to_ray_remote_args(
            num_cpus,
            num_gpus,
            memory,
            ray_remote_args,
        )
        ray_remote_args = _merge_named_ray_remote_args(
            ray_remote_args,
            label_selector=label_selector,
            fallback_strategy=fallback_strategy,
            max_calls=max_calls,
            resources=resources,
            accelerator_type=accelerator_type,
            runtime_env=runtime_env,
        )

        project_op = Project(
            exprs=projection_exprs,
            input_dependencies=[self._logical_plan.dag],
            compute=compute,
            ray_remote_args=ray_remote_args,
        )
        logical_plan = LogicalPlan(project_op, self.context)
        return Dataset._from_parent(self, logical_plan)

    @PublicAPI(api_group=EXPRESSION_API_GROUP, stability="alpha")
    def with_column(
        self,
        column_name: str,
        expr: Expr,
        *,
        compute: Optional[ComputeStrategy] = None,
        num_cpus: Optional[float] = None,
        num_gpus: Optional[float] = None,
        memory: Optional[float] = None,
        # Advanced Ray ``remote`` parameters
        label_selector: Optional[Dict[str, str]] = None,
        fallback_strategy: Optional[List[Dict[str, Any]]] = None,
        max_calls: Optional[int] = None,
        resources: Optional[Dict[str, float]] = None,
        accelerator_type: Optional[str] = None,
        runtime_env: Optional[Dict[str, Any]] = None,
        **ray_remote_args,
    ) -> "Dataset":
        """Add a new column to the dataset via an expression.

        This method allows you to add a new column to a dataset by applying an
        expression. The expression can be composed of existing columns, literals,
        and user-defined functions (UDFs).

        For callable class UDFs, Ray Data automatically uses actor semantics to maintain
        state across batches. You can customize the compute strategy to control parallelism
        and resource allocation.

        Examples:
            >>> import ray
            >>> from ray.data.expressions import col
            >>> ds = ray.data.range(100)
            >>> # Add a new column 'id_2' by multiplying 'id' by 2.
            >>> ds.with_column("id_2", col("id") * 2).show(2)
            {'id': 0, 'id_2': 0}
            {'id': 1, 'id_2': 2}

            >>> # Using a UDF with with_column
            >>> from ray.data.datatype import DataType
            >>> from ray.data.expressions import udf
            >>> import pyarrow.compute as pc
            >>>
            >>> @udf(return_dtype=DataType.int32())
            ... def add_one(column):
            ...     return pc.add(column, 1)
            >>>
            >>> ds.with_column("id_plus_one", add_one(col("id"))).show(2)
            {'id': 0, 'id_plus_one': 1}
            {'id': 1, 'id_plus_one': 2}

            >>> # Using a callable class UDF (automatically uses actors)
            >>> @udf(return_dtype=DataType.int32())
            ... class AddOffset:
            ...     def __init__(self, offset):
            ...         self.offset = offset
            ...     def __call__(self, x):
            ...         return pc.add(x, self.offset)
            >>>
            >>> add_five = AddOffset(5)
            >>> ds.with_column("id_plus_five", add_five(col("id"))).show(2)
            {'id': 0, 'id_plus_five': 5}
            {'id': 1, 'id_plus_five': 6}

        Args:
            column_name: The name of the new column.
            expr: An expression that defines the new column values. For
                :func:`~ray.data.expressions.download`, see that function for
                how missing objects and transient download failures are handled.
            compute: The compute strategy to use for the projection operation.
                If not specified and the expression contains callable class UDFs,
                Ray Data automatically uses ``ActorPoolStrategy`` for actor semantics.
                Otherwise, uses ``TaskPoolStrategy``.

                * Use ``ray.data.ActorPoolStrategy(size=n)`` to use a fixed size
                  actor pool of ``n`` workers.
                * Use ``ray.data.ActorPoolStrategy(min_size=m, max_size=n)`` to use
                  an autoscaling actor pool from ``m`` to ``n`` workers.
            num_cpus: The number of CPUs to reserve for each worker.
            num_gpus: The number of GPUs to reserve for each worker.
            memory: The heap memory in bytes to reserve for each worker.
            label_selector: Labels required on the node where each worker runs.
            fallback_strategy: Alternative label requirements that Ray tries in order
                when ``label_selector`` can't be satisfied.
            max_calls: The maximum number of calls a task worker handles before exiting.
                This option only applies to task workers.
            resources: Custom resources to reserve for each worker, expressed as a
                mapping from resource name to quantity.
            accelerator_type: The accelerator type required on the node where each
                worker runs.
            runtime_env: The runtime environment to use for each worker.
            **ray_remote_args: Additional resource requirements to request from
                Ray for the map tasks (e.g., `num_gpus=1`). This argument is deprecated
                and will be removed in Ray 2.64.

        Returns:
            A new dataset with the added column evaluated via the expression.
        """
        # TODO: update schema based on the expression AST.
        from ray.data._internal.logical.operators import Download

        # TODO: Once the expression API supports UDFs, we can clean up the code here.
        from ray.data.expressions import DownloadExpr

        if isinstance(expr, DownloadExpr):
            _warn_on_ray_remote_args(ray_remote_args)
            ray_remote_args = merge_resources_to_ray_remote_args(
                num_cpus,
                num_gpus,
                memory,
                ray_remote_args,
            )
            ray_remote_args = _merge_named_ray_remote_args(
                ray_remote_args,
                label_selector=label_selector,
                fallback_strategy=fallback_strategy,
                max_calls=max_calls,
                resources=resources,
                accelerator_type=accelerator_type,
                runtime_env=runtime_env,
            )
            download_op = Download(
                uri_column_names=[expr.uri_column_name],
                output_bytes_column_names=[column_name],
                input_dependencies=[self._logical_plan.dag],
                ray_remote_args=ray_remote_args,
                filesystem=expr.filesystem,
            )
            logical_plan = LogicalPlan(download_op, self.context)
            return Dataset._from_parent(self, logical_plan)

        return self.with_columns(
            {column_name: expr},
            compute=compute,
            num_cpus=num_cpus,
            num_gpus=num_gpus,
            memory=memory,
            label_selector=label_selector,
            fallback_strategy=fallback_strategy,
            max_calls=max_calls,
            resources=resources,
            accelerator_type=accelerator_type,
            runtime_env=runtime_env,
            **ray_remote_args,
        )

    @Deprecated(message="Use `with_column` API instead")
    @PublicAPI(api_group=BT_API_GROUP)
    def add_column(
        self,
        col: str,
        fn: Callable[
            [DataBatch],
            DataBatchColumn,
        ],
        *,
        batch_format: Optional[str] = "pandas",
        compute: Optional[ComputeStrategy] = None,
        concurrency: Optional[int] = None,
        num_cpus: Optional[float] = None,
        num_gpus: Optional[float] = None,
        memory: Optional[float] = None,
        # Advanced Ray ``remote`` parameters
        label_selector: Optional[Dict[str, str]] = None,
        fallback_strategy: Optional[List[Dict[str, Any]]] = None,
        max_calls: Optional[int] = None,
        resources: Optional[Dict[str, float]] = None,
        accelerator_type: Optional[str] = None,
        runtime_env: Optional[Dict[str, Any]] = None,
        **ray_remote_args,
    ) -> "Dataset":
        """Add the given column to the dataset.

        A function generating the new column values given the batch in pyarrow or pandas
        format must be specified. This function must operate on batches of
        `batch_format`.

        Examples:


            >>> import ray
            >>> ds = ray.data.range(100)
            >>> ds.schema()
            Column  Type
            ------  ----
            id      int64

            Add a new column equal to ``id * 2``.

            >>> ds.add_column("new_id", lambda df: df["id"] * 2).schema()
            Column  Type
            ------  ----
            id      int64
            new_id  int64

        Time complexity: O(dataset size / parallelism)

        Args:
            col: Name of the column to add. If the name already exists, the
                column is overwritten.
            fn: Map function generating the column values given a batch of
                records in pandas format.
            batch_format: If ``"default"`` or ``"numpy"``, batches are
                ``Dict[str, numpy.ndarray]``. If ``"pandas"``, batches are
                ``pandas.DataFrame``. If ``"pyarrow"``, batches are
                ``pyarrow.Table``. If ``"cudf"`` [Experimental], batches are
                ``cudf.DataFrame``.
                If ``"numpy"``, batches are ``Dict[str, numpy.ndarray]``.
            compute: This argument is deprecated. Use ``concurrency`` argument.
            concurrency: The maximum number of Ray workers to use concurrently.
            num_cpus: The number of CPUs to reserve for each worker.
            num_gpus: The number of GPUs to reserve for each worker.
            memory: The heap memory in bytes to reserve for each worker.
            label_selector: Labels required on the node where each worker runs.
            fallback_strategy: Alternative label requirements that Ray tries in order
                when ``label_selector`` can't be satisfied.
            max_calls: The maximum number of calls a task worker handles before exiting.
                This option only applies to task workers.
            resources: Custom resources to reserve for each worker, expressed as a
                mapping from resource name to quantity.
            accelerator_type: The accelerator type required on the node where each
                worker runs.
            runtime_env: The runtime environment to use for each worker.
            **ray_remote_args: Additional resource requirements to request from
                Ray (e.g., num_gpus=1 to request GPUs for the map tasks). See
                :func:`ray.remote` for details. This argument is deprecated and will be
                removed in Ray 2.64.

        Returns:
            A new :class:`Dataset` with the specified column added or overwritten.
        """
        # Check that batch_format
        accepted_batch_formats = ["pandas", "pyarrow", "numpy", "cudf"]
        if batch_format not in accepted_batch_formats:
            raise ValueError(
                f"batch_format argument must be on of {accepted_batch_formats}, "
                f"got: {batch_format}"
            )

        def add_column(batch: DataBatch) -> DataBatch:
            column = fn(batch)
            if batch_format == "pandas":
                import pandas as pd

                # The index of the column must be set
                # to align with the index of the batch.
                if isinstance(column, (pd.DataFrame, pd.Index, pd.Series)):
                    column.index = batch.index
                batch.loc[:, col] = column
                return batch
            elif batch_format == "pyarrow":
                import pyarrow as pa

                assert isinstance(column, (pa.Array, pa.ChunkedArray)), (
                    f"For pyarrow batch format, the function must return a pyarrow "
                    f"Array, got: {type(column)}"
                )
                # Historically, this method was written for pandas batch format.
                # To resolve https://github.com/ray-project/ray/issues/48090,
                # we also allow pyarrow batch format which is preferred but would be
                # a breaking change to enforce.

                # For pyarrow, the index of the column will be -1 if it is missing in
                # which case we'll want to append it
                column_idx = batch.schema.get_field_index(col)
                if column_idx == -1:
                    return batch.append_column(col, column)
                return batch.set_column(column_idx, col, column)

            elif batch_format == "cudf":
                import cudf

                # cuDF uses pandas-like API: batch[col] = column
                if isinstance(column, (cudf.DataFrame, cudf.Index, cudf.Series)):
                    column.index = batch.index
                batch[col] = column
                return batch

            else:
                # batch format is assumed to be numpy since we checked at the
                # beginning of the add_column function
                assert isinstance(column, np.ndarray), (
                    f"For numpy batch format, the function must return a "
                    f"numpy.ndarray, got: {type(column)}"
                )
                batch[col] = column
                return batch

        if not callable(fn):
            raise ValueError("`fn` must be callable, got {}".format(fn))

        return self.map_batches(
            add_column,
            batch_format=batch_format,
            compute=compute,
            concurrency=concurrency,
            zero_copy_batch=True,
            num_cpus=num_cpus,
            num_gpus=num_gpus,
            memory=memory,
            label_selector=label_selector,
            fallback_strategy=fallback_strategy,
            max_calls=max_calls,
            resources=resources,
            accelerator_type=accelerator_type,
            runtime_env=runtime_env,
            **ray_remote_args,
        )

    @PublicAPI(api_group=BT_API_GROUP)
    def drop_columns(
        self,
        cols: List[str],
        *,
        compute: Optional[ComputeStrategy] = None,
        concurrency: Optional[int] = None,
        num_cpus: Optional[float] = None,
        num_gpus: Optional[float] = None,
        memory: Optional[float] = None,
        # Advanced Ray ``remote`` parameters
        label_selector: Optional[Dict[str, str]] = None,
        fallback_strategy: Optional[List[Dict[str, Any]]] = None,
        max_calls: Optional[int] = None,
        resources: Optional[Dict[str, float]] = None,
        accelerator_type: Optional[str] = None,
        runtime_env: Optional[Dict[str, Any]] = None,
        **ray_remote_args,
    ) -> "Dataset":
        """Drop one or more columns from the dataset.

        Examples:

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
            >>> ds.drop_columns(["variety"]).schema()
            Column        Type
            ------        ----
            sepal.length  double
            sepal.width   double
            petal.length  double
            petal.width   double

        Time complexity: O(dataset size / parallelism)

        Args:
            cols: Names of the columns to drop. If any name does not exist,
                an exception is raised. Column names must be unique. When the
                input schema is known statically, missing columns are reported
                at the ``drop_columns`` call; otherwise the error surfaces
                during materialization.
            compute: This argument is deprecated. Use ``concurrency`` argument.
            concurrency: The maximum number of Ray workers to use concurrently.
            num_cpus: The number of CPUs to reserve for each worker.
            num_gpus: The number of GPUs to reserve for each worker.
            memory: The heap memory in bytes to reserve for each worker.
            label_selector: Labels required on the node where each worker runs.
            fallback_strategy: Alternative label requirements that Ray tries in order
                when ``label_selector`` can't be satisfied.
            max_calls: The maximum number of calls a task worker handles before exiting.
                This option only applies to task workers.
            resources: Custom resources to reserve for each worker, expressed as a
                mapping from resource name to quantity.
            accelerator_type: The accelerator type required on the node where each
                worker runs.
            runtime_env: The runtime environment to use for each worker.
            **ray_remote_args: Additional resource requirements to request from
                Ray (e.g., num_gpus=1 to request GPUs for the map tasks). See
                :func:`ray.remote` for details. This argument is deprecated and will be
                removed in Ray 2.64.

        Returns:
            A new :class:`Dataset` with the specified columns removed.
        """  # noqa: E501
        import pyarrow as pa

        # Dropping no columns is a no-op; return early to avoid schema
        # inference, the uniqueness check, and a redundant ``Project`` that
        # would just select every column.
        if not cols:
            _warn_on_ray_remote_args(ray_remote_args)
            return self

        cols_set = set(cols)
        if len(cols) != len(cols_set):
            raise ValueError(f"drop_columns expects unique column names, got: {cols}")

        # When the input schema is known, reshape into a ``Project`` over the
        # surviving columns so the typed schema chain stays intact and
        # ``Dataset.schema()`` resolves without a ``limit(1)`` execution.
        # When ``keep`` is empty (all columns dropped), fall through to the
        # ``MapBatches`` path — ``select_columns([])`` would yield an
        # internal ``__bsp_stub`` placeholder column, but the empty-table
        # semantics of ``pyarrow.Table.drop(all_columns)`` are what users
        # expect from ``drop_columns``.
        input_schema = self._logical_plan.dag.infer_schema()
        if isinstance(input_schema, pa.Schema):
            input_schema_names_set = set(input_schema.names)
            missing = [c for c in cols if c not in input_schema_names_set]
            if missing:
                raise KeyError(
                    f"drop_columns: column(s) not found in dataset schema: "
                    f"{missing}. Available columns: {input_schema.names}"
                )
            keep = [c for c in input_schema.names if c not in cols_set]
            if keep:
                return self.select_columns(
                    keep,
                    compute=compute,
                    concurrency=concurrency,
                    num_cpus=num_cpus,
                    num_gpus=num_gpus,
                    memory=memory,
                    label_selector=label_selector,
                    fallback_strategy=fallback_strategy,
                    max_calls=max_calls,
                    resources=resources,
                    accelerator_type=accelerator_type,
                    runtime_env=runtime_env,
                    **ray_remote_args,
                )

        # Fallback: input schema unknown (UDF chain) or all columns dropped.
        def drop_columns(batch):
            return batch.drop(cols)

        return self.map_batches(
            drop_columns,
            batch_format="pyarrow",
            zero_copy_batch=True,
            compute=compute,
            concurrency=concurrency,
            num_cpus=num_cpus,
            num_gpus=num_gpus,
            memory=memory,
            label_selector=label_selector,
            fallback_strategy=fallback_strategy,
            max_calls=max_calls,
            resources=resources,
            accelerator_type=accelerator_type,
            runtime_env=runtime_env,
            **ray_remote_args,
        )

    @PublicAPI(api_group=BT_API_GROUP)
    def select_columns(
        self,
        cols: Union[str, List[str]],
        *,
        compute: Optional[ComputeStrategy] = None,
        concurrency: Optional[int] = None,
        num_cpus: Optional[float] = None,
        num_gpus: Optional[float] = None,
        memory: Optional[float] = None,
        # Advanced Ray ``remote`` parameters
        label_selector: Optional[Dict[str, str]] = None,
        fallback_strategy: Optional[List[Dict[str, Any]]] = None,
        max_calls: Optional[int] = None,
        resources: Optional[Dict[str, float]] = None,
        accelerator_type: Optional[str] = None,
        runtime_env: Optional[Dict[str, Any]] = None,
        **ray_remote_args,
    ) -> "Dataset":
        """Select one or more columns from the dataset.

        Specified columns must be in the dataset schema.

        .. tip::
            If you're reading parquet files with :meth:`ray.data.read_parquet`,
            you might be able to speed it up by using projection pushdown; see
            :ref:`Parquet column pruning <parquet_column_pruning>` for details.

        Examples:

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
            >>> ds.select_columns(["sepal.length", "sepal.width"]).schema()
            Column        Type
            ------        ----
            sepal.length  double
            sepal.width   double

        Time complexity: O(dataset size / parallelism)

        Args:
            cols: Names of the columns to select. If a name isn't in the
                dataset schema, an exception is raised. Columns also should be unique.
            compute: This argument is deprecated. Use ``concurrency`` argument.
            concurrency: The maximum number of Ray workers to use concurrently.
            num_cpus: The number of CPUs to reserve for each worker.
            num_gpus: The number of GPUs to reserve for each worker.
            memory: The heap memory in bytes to reserve for each worker.
            label_selector: Labels required on the node where each worker runs.
            fallback_strategy: Alternative label requirements that Ray tries in order
                when ``label_selector`` can't be satisfied.
            max_calls: The maximum number of calls a task worker handles before exiting.
                This option only applies to task workers.
            resources: Custom resources to reserve for each worker, expressed as a
                mapping from resource name to quantity.
            accelerator_type: The accelerator type required on the node where each
                worker runs.
            runtime_env: The runtime environment to use for each worker.
            **ray_remote_args: Additional resource requirements to request from
                Ray (e.g., num_gpus=1 to request GPUs for the map tasks). See
                :func:`ray.remote` for details. This argument is deprecated and will be
                removed in Ray 2.64.

        Returns:
            A new :class:`Dataset` composed with the specified columns.
        """  # noqa: E501
        from ray.data.expressions import col

        _warn_on_ray_remote_args(ray_remote_args)

        if isinstance(cols, str):
            exprs = [col(cols)]
        elif isinstance(cols, list):
            if not all(isinstance(col, str) for col in cols):
                raise ValueError(
                    "select_columns requires all elements of 'cols' to be strings."
                )
            if len(cols) != len(set(cols)):
                raise ValueError(
                    "select_columns expected unique column names, "
                    f"got duplicate column names: {cols}"
                )
            exprs = [col(c) for c in cols]
        else:
            raise TypeError(
                "select_columns requires 'cols' to be a string or a list of strings."
            )
        compute = TaskPoolStrategy(size=concurrency)
        ray_remote_args = merge_resources_to_ray_remote_args(
            num_cpus,
            num_gpus,
            memory,
            ray_remote_args,
        )
        ray_remote_args = _merge_named_ray_remote_args(
            ray_remote_args,
            label_selector=label_selector,
            fallback_strategy=fallback_strategy,
            max_calls=max_calls,
            resources=resources,
            accelerator_type=accelerator_type,
            runtime_env=runtime_env,
        )

        select_op = Project(
            exprs=exprs,
            input_dependencies=[self._logical_plan.dag],
            compute=compute,
            ray_remote_args=ray_remote_args,
        )
        logical_plan = LogicalPlan(select_op, self.context)
        return Dataset._from_parent(self, logical_plan)

    @PublicAPI(api_group=BT_API_GROUP)
    def rename_columns(
        self,
        names: Union[List[str], Dict[str, str]],
        *,
        concurrency: Optional[Union[int, Tuple[int, int], Tuple[int, int, int]]] = None,
        num_cpus: Optional[float] = None,
        num_gpus: Optional[float] = None,
        memory: Optional[float] = None,
        # Advanced Ray ``remote`` parameters
        label_selector: Optional[Dict[str, str]] = None,
        fallback_strategy: Optional[List[Dict[str, Any]]] = None,
        max_calls: Optional[int] = None,
        resources: Optional[Dict[str, float]] = None,
        accelerator_type: Optional[str] = None,
        runtime_env: Optional[Dict[str, Any]] = None,
        **ray_remote_args,
    ) -> "Dataset":
        """Rename columns in the dataset.

        Examples:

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

            You can pass a dictionary mapping old column names to new column names.

            >>> ds.rename_columns({"variety": "category"}).schema()
            Column        Type
            ------        ----
            sepal.length  double
            sepal.width   double
            petal.length  double
            petal.width   double
            category      string

            Or you can pass a list of new column names.

            >>> ds.rename_columns(
            ...     ["sepal_length", "sepal_width", "petal_length", "petal_width", "variety"]
            ... ).schema()
            Column        Type
            ------        ----
            sepal_length  double
            sepal_width   double
            petal_length  double
            petal_width   double
            variety       string

        Args:
            names: A dictionary that maps old column names to new column names, or a
                list of new column names.
            concurrency: The maximum number of Ray workers to use concurrently.
            num_cpus: The number of CPUs to reserve for each worker.
            num_gpus: The number of GPUs to reserve for each worker.
            memory: The heap memory in bytes to reserve for each worker.
            label_selector: Labels required on the node where each worker runs.
            fallback_strategy: Alternative label requirements that Ray tries in order
                when ``label_selector`` can't be satisfied.
            max_calls: The maximum number of calls a task worker handles before exiting.
                This option only applies to task workers.
            resources: Custom resources to reserve for each worker, expressed as a
                mapping from resource name to quantity.
            accelerator_type: The accelerator type required on the node where each
                worker runs.
            runtime_env: The runtime environment to use for each worker.
            **ray_remote_args: Additional resource requirements to request from
                Ray (e.g., num_gpus=1 to request GPUs for the map tasks). See
                :func:`ray.remote` for details. This argument is deprecated and will be
                removed in Ray 2.64.

        Returns:
            A new :class:`Dataset` with the specified columns renamed.
        """  # noqa: E501

        _warn_on_ray_remote_args(ray_remote_args)

        if isinstance(names, dict):
            if not names:
                raise ValueError("rename_columns received 'names' with no entries.")

            if len(names.values()) != len(set(names.values())):
                raise ValueError(
                    f"rename_columns received duplicate values in the 'names': {names}"
                )

            if not all(
                isinstance(k, str) and isinstance(v, str) for k, v in names.items()
            ):
                raise ValueError(
                    "rename_columns requires both keys and values in the 'names' "
                    "to be strings."
                )

            exprs = [col(prev)._rename(new) for prev, new in names.items()]

        elif isinstance(names, list):
            if not names:
                raise ValueError(
                    "rename_columns requires 'names' with at least one column name."
                )

            if len(names) != len(set(names)):
                raise ValueError(
                    f"rename_columns received duplicate values in the 'names': {names}"
                )

            if not all(isinstance(col, str) for col in names):
                raise ValueError(
                    "rename_columns requires all elements in the 'names' to be strings."
                )

            current_names = self.schema().names
            if len(current_names) != len(names):
                raise ValueError(
                    f"rename_columns requires 'names': {names} length match current "
                    f"schema names: {current_names}."
                )

            exprs = [col(prev)._rename(new) for prev, new in zip(current_names, names)]
        else:
            raise TypeError(
                f"rename_columns expected names to be either List[str] or "
                f"Dict[str, str], got {type(names)}."
            )

        if concurrency is not None and not isinstance(concurrency, int):
            raise ValueError(
                f"Expected `concurrency` to be an integer or `None`, but "
                f"got {concurrency}."
            )

        # Construct the plan and project operation

        compute = TaskPoolStrategy(size=concurrency)
        ray_remote_args = merge_resources_to_ray_remote_args(
            num_cpus,
            num_gpus,
            memory,
            ray_remote_args,
        )
        ray_remote_args = _merge_named_ray_remote_args(
            ray_remote_args,
            label_selector=label_selector,
            fallback_strategy=fallback_strategy,
            max_calls=max_calls,
            resources=resources,
            accelerator_type=accelerator_type,
            runtime_env=runtime_env,
        )

        select_op = Project(
            exprs=[StarExpr(), *exprs],
            input_dependencies=[self._logical_plan.dag],
            compute=compute,
            ray_remote_args=ray_remote_args,
        )
        logical_plan = LogicalPlan(select_op, self.context)
        return Dataset._from_parent(self, logical_plan)

    @PublicAPI(api_group=BT_API_GROUP)
    def flat_map(
        self,
        fn: UserDefinedFunction[
            Dict[str, Any], Union[List[Dict[str, Any]], Dict[str, Any]]
        ],
        *,
        compute: Optional[ComputeStrategy] = None,
        fn_args: Optional[Iterable[Any]] = None,
        fn_kwargs: Optional[Dict[str, Any]] = None,
        fn_constructor_args: Optional[Iterable[Any]] = None,
        fn_constructor_kwargs: Optional[Dict[str, Any]] = None,
        num_cpus: Optional[float] = None,
        num_gpus: Optional[float] = None,
        memory: Optional[float] = None,
        concurrency: Optional[Union[int, Tuple[int, int], Tuple[int, int, int]]] = None,
        # Advanced Ray ``remote`` parameters
        label_selector: Optional[Dict[str, str]] = None,
        fallback_strategy: Optional[List[Dict[str, Any]]] = None,
        max_calls: Optional[int] = None,
        resources: Optional[Dict[str, float]] = None,
        accelerator_type: Optional[str] = None,
        runtime_env: Optional[Dict[str, Any]] = None,
        ray_remote_args_fn: Optional[Callable[[], Dict[str, Any]]] = None,
        **ray_remote_args,
    ) -> "Dataset":
        """Apply the given function to each row and then flatten results.

        Use this method if your transformation returns multiple rows for each input
        row.

        You can use either a function or a callable class to perform the transformation.
        For functions, Ray Data uses stateless Ray tasks. For classes, Ray Data uses
        stateful Ray actors. For more information, see
        :ref:`Stateful Transforms <stateful_transforms>`.

        .. tip::
            :meth:`~Dataset.map_batches` can also modify the number of rows. If your
            transformation is vectorized like most NumPy and pandas operations,
            it might be faster.

        .. warning::
            Specifying both ``num_cpus`` and ``num_gpus`` for map tasks is experimental,
            and may result in scheduling or stability issues. Please
            `report any issues <https://github.com/ray-project/ray/issues/new/choose>`_
            to the Ray team.

        Examples:

            >>> from typing import Any, Dict, List
            >>> import ray
            >>> def duplicate_row(row: Dict[str, Any]) -> List[Dict[str, Any]]:
            ...     return [row] * 2
            >>> print(
            ...     ray.data.range(3)
            ...     .flat_map(duplicate_row)
            ...     .take_all()
            ... )
            [{'id': 0}, {'id': 0}, {'id': 1}, {'id': 1}, {'id': 2}, {'id': 2}]

        Time complexity: O(dataset size / parallelism)

        Args:
            fn: The function or generator to apply to each record, or a class type
                that can be instantiated to create such a callable.
            compute: The compute strategy to use for the map operation.

                * If ``compute`` is not specified for a function, will use ``ray.data.TaskPoolStrategy()`` to launch concurrent tasks based on the available resources and number of input blocks.

                * Use ``ray.data.TaskPoolStrategy(size=n)`` to launch at most ``n`` concurrent Ray tasks.

                * If ``compute`` is not specified for a callable class, will use ``ray.data.ActorPoolStrategy(min_size=1, max_size=None)`` to launch an autoscaling actor pool from 1 to unlimited workers.

                * Use ``ray.data.ActorPoolStrategy(size=n)`` to use a fixed size actor pool of ``n`` workers.

                * Use ``ray.data.ActorPoolStrategy(min_size=m, max_size=n)`` to use an autoscaling actor pool from ``m`` to ``n`` workers.

                * Use ``ray.data.ActorPoolStrategy(min_size=m, max_size=n, initial_size=initial)`` to use an autoscaling actor pool from ``m`` to ``n`` workers, with an initial size of ``initial``.

            fn_args: Positional arguments to pass to ``fn`` after the first argument.
                These arguments are top-level arguments to the underlying Ray task.
            fn_kwargs: Keyword arguments to pass to ``fn``. These arguments are
                top-level arguments to the underlying Ray task.
            fn_constructor_args: Positional arguments to pass to ``fn``'s constructor.
                You can only provide this if ``fn`` is a callable class. These arguments
                are top-level arguments in the underlying Ray actor construction task.
            fn_constructor_kwargs: Keyword arguments to pass to ``fn``'s constructor.
                This can only be provided if ``fn`` is a callable class. These arguments
                are top-level arguments in the underlying Ray actor construction task.
            num_cpus: The number of CPUs to reserve for each parallel map worker.
            num_gpus: The number of GPUs to reserve for each parallel map worker. For
                example, specify `num_gpus=1` to request 1 GPU for each parallel map
                worker.
            memory: The heap memory in bytes to reserve for each parallel map worker.
            concurrency: This argument is deprecated. Use ``compute`` argument.
            label_selector: Labels required on the node where each worker runs.
            fallback_strategy: Alternative label requirements that Ray tries in order
                when ``label_selector`` can't be satisfied.
            max_calls: The maximum number of calls a task worker handles before exiting.
                This option only applies to task workers.
            resources: Custom resources to reserve for each worker, expressed as a
                mapping from resource name to quantity.
            accelerator_type: The accelerator type required on the node where each
                worker runs.
            runtime_env: The runtime environment to use for each worker.
            ray_remote_args_fn: A function that returns a dictionary of remote args
                passed to each map worker. The purpose of this argument is to generate
                dynamic arguments for each actor/task, and will be called each time
                prior to initializing the worker. Args returned from this dict will
                always override the args in ``ray_remote_args``. Note: this is an
                advanced, experimental feature. This argument is deprecated and will be
                removed in Ray 2.64.
            **ray_remote_args: Additional resource requirements to request from
                Ray for each map worker. See :func:`ray.remote` for details. This
                argument is deprecated and will be removed in Ray 2.64.

        .. seealso::

            :meth:`~Dataset.map_batches`
                Call this method to transform batches of data.

            :meth:`~Dataset.map`
                Call this method to transform one row at time.

        Returns:
            A new :class:`Dataset` containing the flattened results of applying the function to each row.
        """
        _warn_on_ray_remote_args_fn(ray_remote_args_fn)
        _warn_on_ray_remote_args(ray_remote_args)

        compute = get_compute_strategy(
            fn,
            fn_constructor_args=fn_constructor_args,
            compute=compute,
            concurrency=concurrency,
            data_context=self.context,
        )

        ray_remote_args = merge_resources_to_ray_remote_args(
            num_cpus,
            num_gpus,
            memory,
            ray_remote_args,
        )
        ray_remote_args = _merge_named_ray_remote_args(
            ray_remote_args,
            label_selector=label_selector,
            fallback_strategy=fallback_strategy,
            max_calls=max_calls,
            resources=resources,
            accelerator_type=accelerator_type,
            runtime_env=runtime_env,
        )

        op = FlatMap(
            fn=fn,
            input_dependencies=[self._logical_plan.dag],
            fn_args=fn_args,
            fn_kwargs=fn_kwargs,
            fn_constructor_args=fn_constructor_args,
            fn_constructor_kwargs=fn_constructor_kwargs,
            compute=compute,
            ray_remote_args_fn=ray_remote_args_fn,
            ray_remote_args=ray_remote_args,
        )
        logical_plan = LogicalPlan(op, self.context)
        return Dataset._from_parent(self, logical_plan)

    @PublicAPI(api_group=BT_API_GROUP)
    def filter(
        self,
        fn: Optional[UserDefinedFunction[Dict[str, Any], bool]] = None,
        expr: Optional[Union[str, Expr]] = None,
        *,
        compute: Optional[ComputeStrategy] = None,
        fn_args: Optional[Iterable[Any]] = None,
        fn_kwargs: Optional[Dict[str, Any]] = None,
        fn_constructor_args: Optional[Iterable[Any]] = None,
        fn_constructor_kwargs: Optional[Dict[str, Any]] = None,
        num_cpus: Optional[float] = None,
        num_gpus: Optional[float] = None,
        memory: Optional[float] = None,
        concurrency: Optional[Union[int, Tuple[int, int], Tuple[int, int, int]]] = None,
        # Advanced Ray ``remote`` parameters
        label_selector: Optional[Dict[str, str]] = None,
        fallback_strategy: Optional[List[Dict[str, Any]]] = None,
        max_calls: Optional[int] = None,
        resources: Optional[Dict[str, float]] = None,
        accelerator_type: Optional[str] = None,
        runtime_env: Optional[Dict[str, Any]] = None,
        ray_remote_args_fn: Optional[Callable[[], Dict[str, Any]]] = None,
        **ray_remote_args,
    ) -> "Dataset":
        """Filter out rows that don't satisfy the given predicate.

        You can use either a function or a callable class or an expression to
        perform the transformation.
        For functions, Ray Data uses stateless Ray tasks. For classes, Ray Data uses
        stateful Ray actors. For more information, see
        :ref:`Stateful Transforms <stateful_transforms>`.

        .. tip::
           If you use the `expr` parameter with a predicate expression, Ray Data
           optimizes your filter with native Arrow interfaces.

        .. deprecated::
           String expressions are deprecated and will be removed in a future version.
           Use predicate expressions from `ray.data.expressions` instead.

        Examples:

            >>> import ray
            >>> from ray.data.expressions import col
            >>> ds = ray.data.range(100)
            >>> # String expressions (deprecated - will warn)
            >>> ds.filter(expr="id <= 4").take_all()
            [{'id': 0}, {'id': 1}, {'id': 2}, {'id': 3}, {'id': 4}]
            >>> # Using predicate expressions (preferred)
            >>> ds.filter(expr=(col("id") > 10) & (col("id") < 20)).take_all()
            [{'id': 11}, {'id': 12}, {'id': 13}, {'id': 14}, {'id': 15}, {'id': 16}, {'id': 17}, {'id': 18}, {'id': 19}]

        Time complexity: O(dataset size / parallelism)

        Args:
            fn: The predicate to apply to each row, or a class type
                that can be instantiated to create such a callable.
            expr: An expression that represents a predicate (boolean condition) for filtering.
                Can be either a string expression (deprecated) or a predicate expression
                from `ray.data.expressions`.
            compute: The compute strategy to use for the map operation.

                * If ``compute`` is not specified for a function, will use ``ray.data.TaskPoolStrategy()`` to launch concurrent tasks based on the available resources and number of input blocks.

                * Use ``ray.data.TaskPoolStrategy(size=n)`` to launch at most ``n`` concurrent Ray tasks.

                * If ``compute`` is not specified for a callable class, will use ``ray.data.ActorPoolStrategy(min_size=1, max_size=None)`` to launch an autoscaling actor pool from 1 to unlimited workers.

                * Use ``ray.data.ActorPoolStrategy(size=n)`` to use a fixed size actor pool of ``n`` workers.

                * Use ``ray.data.ActorPoolStrategy(min_size=m, max_size=n)`` to use an autoscaling actor pool from ``m`` to ``n`` workers.

                * Use ``ray.data.ActorPoolStrategy(min_size=m, max_size=n, initial_size=initial)`` to use an autoscaling actor pool from ``m`` to ``n`` workers, with an initial size of ``initial``.

            fn_args: Positional arguments to pass to ``fn`` after the first argument.
                These arguments are top-level arguments to the underlying Ray task.
            fn_kwargs: Keyword arguments to pass to ``fn``. These arguments are
                top-level arguments to the underlying Ray task.
            fn_constructor_args: Positional arguments to pass to ``fn``'s constructor.
                You can only provide this if ``fn`` is a callable class. These arguments
                are top-level arguments in the underlying Ray actor construction task.
            fn_constructor_kwargs: Keyword arguments to pass to ``fn``'s constructor.
                This can only be provided if ``fn`` is a callable class. These arguments
                are top-level arguments in the underlying Ray actor construction task.

            num_cpus: The number of CPUs to reserve for each parallel map worker.
            num_gpus: The number of GPUs to reserve for each parallel map worker. For
                example, specify `num_gpus=1` to request 1 GPU for each parallel map
                worker.
            memory: The heap memory in bytes to reserve for each parallel map worker.
            concurrency: This argument is deprecated. Use ``compute`` argument.
            label_selector: Labels required on the node where each worker runs.
            fallback_strategy: Alternative label requirements that Ray tries in order
                when ``label_selector`` can't be satisfied.
            max_calls: The maximum number of calls a task worker handles before exiting.
                This option only applies to task workers.
            resources: Custom resources to reserve for each worker, expressed as a
                mapping from resource name to quantity.
            accelerator_type: The accelerator type required on the node where each
                worker runs.
            runtime_env: The runtime environment to use for each worker.
            ray_remote_args_fn: A function that returns a dictionary of remote args
                passed to each map worker. The purpose of this argument is to generate
                dynamic arguments for each actor/task, and will be called each time
                prior to initializing the worker. Args returned from this dict will
                always override the args in ``ray_remote_args``. Note: this is an
                advanced, experimental feature. This argument is deprecated and will be
                removed in Ray 2.64.
            **ray_remote_args: Additional resource requirements to request from
                Ray (e.g., num_gpus=1 to request GPUs for the map tasks). See
                :func:`ray.remote` for details. This argument is deprecated and will be
                removed in Ray 2.64.

        Returns:
            A new :class:`Dataset` containing only the rows that satisfy the predicate.
        """
        _warn_on_ray_remote_args_fn(ray_remote_args_fn)
        _warn_on_ray_remote_args(ray_remote_args)

        # Ensure exactly one of fn or expr is provided
        provided_params = sum([fn is not None, expr is not None])
        if provided_params != 1:
            raise ValueError("Exactly one of 'fn' or 'expr' must be provided.")

        # Helper function to check for incompatible function parameters
        def _check_fn_params_incompatible(param_type):
            if (
                fn_args is not None
                or fn_kwargs is not None
                or fn_constructor_args is not None
                or fn_constructor_kwargs is not None
            ):
                raise ValueError(
                    f"when '{param_type}' is used, 'fn_args/fn_kwargs' or 'fn_constructor_args/fn_constructor_kwargs' cannot be used."
                )

        # Merge ray remote args early
        ray_remote_args = merge_resources_to_ray_remote_args(
            num_cpus,
            num_gpus,
            memory,
            ray_remote_args,
        )
        ray_remote_args = _merge_named_ray_remote_args(
            ray_remote_args,
            label_selector=label_selector,
            fallback_strategy=fallback_strategy,
            max_calls=max_calls,
            resources=resources,
            accelerator_type=accelerator_type,
            runtime_env=runtime_env,
        )

        # Initialize Filter operator arguments with proper types
        input_op = self._logical_plan.dag
        predicate_expr: Optional[Expr] = None
        filter_fn: Optional[UserDefinedFunction] = None
        filter_fn_args: Optional[Iterable[Any]] = None
        filter_fn_kwargs: Optional[Dict[str, Any]] = None
        filter_fn_constructor_args: Optional[Iterable[Any]] = None
        filter_fn_constructor_kwargs: Optional[Dict[str, Any]] = None
        filter_compute: Optional[ComputeStrategy] = None

        if expr is not None:
            _check_fn_params_incompatible("expr")

            # Check if expr is a string (deprecated) or Expr object
            if isinstance(expr, str):
                warnings.warn(
                    "String expressions are deprecated and will be removed in a future version. "
                    "Use predicate expressions from ray.data.expressions instead. "
                    "For example: from ray.data.expressions import col; "
                    "ds.filter(expr=col('column_name') > 5)",
                    DeprecationWarning,
                    stacklevel=2,
                )

                from ray.data._internal.planner.plan_expression.expression_evaluator import (  # noqa: E501
                    ExpressionEvaluator,
                )

                # TODO: (srinathk) bind the expression to the actual schema.
                # If expr is a string, convert it to a pyarrow.dataset.Expression
                # Initialize ExpressionEvaluator with valid columns, if available
                # str -> Ray Data's Expression
                predicate_expr = ExpressionEvaluator.parse_native_expression(expr)
            else:
                # expr is an Expr object (predicate expression)
                predicate_expr = expr

            filter_compute = get_compute_strategy(
                fn=None,
                compute=compute,
                concurrency=concurrency,
                data_context=self.context,
            )
        else:
            warnings.warn(
                "Use 'expr' instead of 'fn' when possible for performant filters."
            )

            if not callable(fn):
                raise ValueError(
                    f"fn must be a UserDefinedFunction, but got "
                    f"{type(fn).__name__} instead."
                )

            filter_fn = fn
            filter_fn_args = fn_args
            filter_fn_kwargs = fn_kwargs
            filter_fn_constructor_args = fn_constructor_args
            filter_fn_constructor_kwargs = fn_constructor_kwargs
            filter_compute = get_compute_strategy(
                fn=fn,
                fn_constructor_args=fn_constructor_args,
                compute=compute,
                concurrency=concurrency,
                data_context=self.context,
            )

        # Create Filter operator with explicitly typed arguments
        filter_op = Filter(
            predicate_expr=predicate_expr,
            fn=filter_fn,
            input_dependencies=[input_op],
            fn_args=filter_fn_args,
            fn_kwargs=filter_fn_kwargs,
            fn_constructor_args=filter_fn_constructor_args,
            fn_constructor_kwargs=filter_fn_constructor_kwargs,
            compute=filter_compute,
            ray_remote_args_fn=ray_remote_args_fn,
            ray_remote_args=ray_remote_args,
        )

        logical_plan = LogicalPlan(filter_op, self.context)
        return Dataset._from_parent(self, logical_plan)

    @PublicAPI(api_group=BT_API_GROUP, stability="alpha")
    def dropna(
        self,
        how: Literal["any", "all"] = "any",
        *,
        thresh: Optional[int] = None,
        subset: Optional[Union[str, List[str]]] = None,
    ) -> "Dataset":
        """Drop rows with missing values.

        A value is missing if it's null or, in a floating-point column, NaN, as
        in pandas and PySpark. To drop rows with nulls but keep NaN, filter with
        :meth:`Expr.is_not_null() <ray.data.expressions.Expr.is_not_null>`
        instead.

        Examples:
            >>> import ray
            >>> ds = ray.data.from_items([
            ...     {"a": 1, "b": 1.0},
            ...     {"a": None, "b": 2.0},
            ...     {"a": None, "b": float("nan")},
            ... ])
            >>> ds.dropna().take_all()
            [{'a': 1, 'b': 1.0}]
            >>> ds.dropna(subset=["b"]).take_all()
            [{'a': 1, 'b': 1.0}, {'a': None, 'b': 2.0}]
            >>> ds.dropna(how="all").take_all()
            [{'a': 1, 'b': 1.0}, {'a': None, 'b': 2.0}]

        Time complexity: O(dataset size / parallelism)

        Args:
            how: ``"any"`` drops a row if any of the checked columns is missing
                a value. ``"all"`` drops a row only if all of them are.
            thresh: Keep only rows with at least this many non-missing values in
                the checked columns. If set, ``how`` is ignored, as in PySpark.
            subset: The column or columns to check. If ``None``, check every
                column. Ray Data then needs the dataset's schema, and runs the
                dataset up to its first block if the schema isn't known yet.

        Returns:
            A new dataset without the rows that have missing values.

        Raises:
            ValueError: If ``how`` isn't ``"any"`` or ``"all"``, ``thresh`` is
                negative, or ``subset`` is empty, repeats a column, or names a
                column the dataset doesn't have.
        """
        import pyarrow.compute as pc

        from ray.data.expressions import _create_pyarrow_compute_udf

        if how not in ("any", "all"):
            raise ValueError(f"how must be 'any' or 'all', got {how!r}.")
        if thresh is not None and (
            isinstance(thresh, bool) or not isinstance(thresh, int) or thresh < 0
        ):
            raise ValueError(f"thresh must be a non-negative integer, got {thresh!r}.")

        columns = self._na_columns(subset, "subset")
        if not columns:
            return self
        is_missing = _create_pyarrow_compute_udf(
            pc.is_null, return_dtype=DataType.bool()
        )
        present = [~is_missing(col(c), nan_is_null=True) for c in columns]
        if thresh is not None:
            num_present = functools.reduce(
                operator.add, (p.cast(DataType.int64()) for p in present)
            )
            return self.filter(expr=num_present >= thresh)
        combine = operator.and_ if how == "any" else operator.or_
        return self.filter(expr=functools.reduce(combine, present))

    @PublicAPI(api_group=BT_API_GROUP, stability="alpha")
    def fillna(
        self,
        value: Union[Any, Mapping[str, Any]],
        *,
        subset: Optional[Union[str, List[str]]] = None,
    ) -> "Dataset":
        """Replace missing values.

        A value is missing if it's null or, in a floating-point column, NaN, as
        in pandas and PySpark. To replace nulls but keep NaN, use
        :meth:`Expr.fill_null() <ray.data.expressions.Expr.fill_null>` with
        :meth:`~ray.data.Dataset.with_column` instead.

        Filled columns follow the type rules of
        :meth:`Expr.fill_null() <ray.data.expressions.Expr.fill_null>`. For
        example, filling an ``int64`` column with ``0`` keeps ``int64``, and
        filling it with ``0.5`` makes it ``float64``. A fill value of another
        kind, such as a number for a string column, raises an error, where
        pandas stores the value in an ``object`` column and PySpark skips the
        column. If Ray Data knows the schema, that error is a ``ValueError``
        from this call. Otherwise it comes when the dataset runs, as a
        ``UserCodeException`` caused by pyarrow's ``ArrowNotImplementedError``.

        Examples:
            >>> import ray
            >>> ds = ray.data.from_items([
            ...     {"a": 1.0, "b": "x"},
            ...     {"a": float("nan"), "b": None},
            ...     {"a": None, "b": "z"},
            ... ])
            >>> ds.fillna({"a": 0.0, "b": "missing"}).take_all()
            [{'a': 1.0, 'b': 'x'}, {'a': 0.0, 'b': 'missing'}, {'a': 0.0, 'b': 'z'}]
            >>> ds.fillna(-1.0, subset="a").take_all()
            [{'a': 1.0, 'b': 'x'}, {'a': -1.0, 'b': None}, {'a': -1.0, 'b': 'z'}]

        Time complexity: O(dataset size / parallelism)

        Args:
            value: The value to fill with, or a dict that maps each column to
                fill to its value.
            subset: The column or columns to fill with a scalar ``value``. If
                ``None``, fill every column. Ray Data then needs the dataset's
                schema, and runs the dataset up to its first block if the schema
                isn't known yet. Must be ``None`` if ``value`` is a dict.

        Returns:
            A new dataset with the missing values replaced.

        Raises:
            ValueError: If a fill value is ``None``, or if ``subset`` is set with
                a dict ``value``. Also if the columns to fill are empty or
                repeat, or if the schema is known and a column is missing or a
                fill value can't fill its column.
        """
        import pyarrow as pa

        from ray.data._internal.arrow_aggregation import _nan_to_null
        from ray.data._internal.planner.plan_expression.expression_evaluator import (
            eval_expr,
        )
        from ray.data.expressions import pyarrow_udf

        if isinstance(value, Mapping):
            if subset is not None:
                raise ValueError(
                    "Pass subset only with a scalar value. A dict value names "
                    "the columns to fill."
                )
            values = dict(value)
            columns = self._na_columns(list(values), "value")
        else:
            columns = self._na_columns(subset, "subset")
            values = dict.fromkeys(columns, value)
        if not columns:
            return self

        nan_to_null = pyarrow_udf(return_dtype=DataType(object))(_nan_to_null)
        exprs = {c: nan_to_null(col(c)).fill_null(values[c]) for c in columns}

        # Evaluate the fill on an empty table so that a value that can't fill
        # its column fails now rather than when the dataset runs.
        schema = self.schema(fetch_if_missing=False)
        if schema is not None and isinstance(schema.base_schema, pa.Schema):
            empty = schema.base_schema.empty_table()
            for c, expr in exprs.items():
                try:
                    eval_expr(expr, empty)
                except pa.ArrowException as e:
                    raise ValueError(
                        f"Can't fill column {c!r} of type "
                        f"{empty.schema.field(c).type} with {values[c]!r}. "
                        "Use subset or a dict value to choose the columns to fill."
                    ) from e
        return self.with_columns(exprs)

    def _na_columns(
        self, columns: Optional[Union[str, List[str]]], arg_name: str
    ) -> List[str]:
        """Return the columns that ``dropna`` and ``fillna`` act on.

        Args:
            columns: A column name, a list of column names, or ``None`` for
                every column.
            arg_name: The argument ``columns`` came from, for error messages.

        Returns:
            The column names, or an empty list if ``columns`` is ``None`` and
            the dataset has no schema because it has no blocks.
        """
        if columns is None:
            return self.columns() or []

        sort_key = SortKey(columns)
        names = sort_key.get_columns()
        if not names:
            raise ValueError(f"{arg_name} must name at least one column.")
        if len(set(names)) != len(names):
            raise ValueError(f"{arg_name} repeats a column: {names}.")
        # A no-op if the schema isn't known without running the dataset. Then a
        # missing column fails when the dataset runs.
        sort_key.validate_schema(self.schema(fetch_if_missing=False))
        return names

    @PublicAPI(api_group=SSR_API_GROUP)
    def repartition(
        self,
        num_blocks: Optional[int] = None,
        target_num_rows_per_block: Optional[int] = None,
        *,
        strict: bool = False,
        shuffle: bool = False,
        keys: Optional[List[str]] = None,
        sort: bool = False,
    ) -> "Dataset":
        """Repartition the :class:`Dataset` into exactly this number of
        :ref:`blocks <dataset_concept>`.

        This method can be useful to tune the performance of your pipeline. To learn
        more, see :ref:`Advanced: Performance tips and tuning <data_performance_tips>`.

        If you're writing data to files, you can also use this method to change the
        number of output files. To learn more, see
        :ref:`Change the number of output files <changing-number-output-files>`.

        .. note::

            Repartition has three modes:

             * When ``num_blocks`` and ``shuffle=True`` are specified Ray Data performs a full distributed shuffle producing exactly ``num_blocks`` blocks.
             * When ``num_blocks`` and ``shuffle=False`` are specified, Ray Data does NOT perform full shuffle, instead opting in for splitting and combining of the blocks attempting to minimize the necessary data movement (relative to full-blown shuffle). Exactly ``num_blocks`` will be produced.
             * If ``target_num_rows_per_block`` is set (exclusive with ``num_blocks`` and ``shuffle``), streaming repartitioning will be executed, where blocks will be made to carry no more than ``target_num_rows_per_block`` rows. Smaller blocks will be combined into bigger ones up to ``target_num_rows_per_block`` as well.

            .. image:: /data/images/dataset-shuffle.svg
                :align: center

            ..
                https://docs.google.com/drawings/d/132jhE3KXZsf29ho1yUdPrCHB9uheHBWHJhDQMXqIVPA/edit

        .. tip::

            Repartitioning with ``keys`` or ``shuffle=True`` shuffles the whole dataset.
            Under ``ShuffleStrategy.SHUFFLE_V2`` the shuffle goes through
            :ref:`disk-based shuffle <disk-based-shuffle>` by default, so it isn't
            bounded by the cluster's aggregate object-store memory. Shuffling
            through the object store instead
            (``ray.data.DataContext.get_current().use_disk_based_hash_shuffle = False``
            or ``RAY_DATA_ENABLE_DISK_SHUFFLE=0``) is deprecated and will be
            removed in Ray 2.64.

        Examples:
            >>> import ray
            >>> ds = ray.data.range(100).repartition(10).materialize()
            >>> ds.num_blocks()
            10

        Time complexity: O(dataset size / parallelism)

        Args:
            num_blocks: Number of blocks after repartitioning.
            target_num_rows_per_block: [Experimental] The target number of rows per block to
                repartition. Performs streaming repartitioning of the dataset (no shuffling).
                Note that either `num_blocks` or
                `target_num_rows_per_block` must be set, but not both. When
                `target_num_rows_per_block` is set, it only repartitions
                :class:`Dataset` :ref:`blocks <dataset_concept>` that are larger than
                `target_num_rows_per_block`. Note that the system will internally
                figure out the number of rows per :ref:`blocks <dataset_concept>` for
                optimal execution, based on the `target_num_rows_per_block`. This is
                the current behavior because of the implementation and may change in
                the future.
            strict: If ``True``, ``repartition`` guarantees that all output blocks,
                except for the last one, will have exactly ``target_num_rows_per_block`` rows.
                If ``False``, ``repartition`` uses best-effort bundling and may produce at most
                one block smaller than ``target_num_rows_per_block`` per input block without
                forcing exact sizes through block splitting.
                This parameter is only used with ``target_num_rows_per_block``.
                Defaults to ``False``.
            shuffle: Whether to perform a distributed shuffle during the
                repartition. When shuffle is enabled, each output block
                contains a subset of data rows from each input block, which
                requires all-to-all data movement. When shuffle is disabled,
                output blocks are created from adjacent input blocks,
                minimizing data movement. When shuffle is enabled with
                ``ShuffleStrategy.SHUFFLE_V2`` and no keys, rows within each input
                block are divided into contiguous slices and assigned to output
                partitions in order.
            keys: List of key columns repartitioning will use to determine which
                partition will row belong to after repartitioning (by applying
                hash-partitioning algorithm to the whole dataset). Note that, this
                config is only relevant when `DataContext.use_hash_based_shuffle`
                is set to True.
            sort: Whether the blocks should be sorted after repartitioning. Note,
                that by default blocks will be sorted in the ascending order.

        Note that you must set either `num_blocks` or `target_num_rows_per_block`
        but not both.
        Additionally note that this operation materializes the entire dataset
        when you set shuffle to True, using disk when disk-based shuffle is enabled.

        Returns:
            The repartitioned :class:`Dataset`.
        """  # noqa: E501

        if target_num_rows_per_block is not None:
            if keys is not None:
                warnings.warn(
                    "`keys` is ignored when `target_num_rows_per_block` is set."
                )
            if sort is not False:
                warnings.warn(
                    "`sort` is ignored when `target_num_rows_per_block` is set."
                )
        else:
            if strict:
                # strict is used in row-based repartition only
                warnings.warn(
                    "`strict` is ignored when `target_num_rows_per_block` is not set. "
                    "Use `target_num_rows_per_block` instead of `num_blocks` to enable `strict` mode."
                )

        if (num_blocks is None) and (target_num_rows_per_block is None):
            raise ValueError(
                "Either `num_blocks` or `target_num_rows_per_block` must be set"
            )

        if (num_blocks is not None) and (target_num_rows_per_block is not None):
            raise ValueError(
                "Only one of `num_blocks` or `target_num_rows_per_block` must be set, "
                "but not both."
            )

        if target_num_rows_per_block is not None and shuffle:
            raise ValueError(
                "`shuffle` must be False when `target_num_rows_per_block` is set."
            )
        if target_num_rows_per_block is not None:
            op = StreamingRepartition(
                target_num_rows_per_block=target_num_rows_per_block,
                input_dependencies=[self._logical_plan.dag],
                strict=strict,
            )
        else:
            op = Repartition(
                num_outputs=num_blocks,
                input_dependencies=[self._logical_plan.dag],
                shuffle=shuffle,
                keys=keys,
                sort=sort,
            )

        logical_plan = LogicalPlan(op, self.context)
        return Dataset._from_parent(self, logical_plan)

    @PublicAPI(api_group=SSR_API_GROUP, stability="alpha")
    def shuffle_batches(
        self,
        batch_size: int | None = None,
        *,
        seed: int | RandomSeedConfig | None = None,
        compute: TaskPoolStrategy | None = None,
        num_cpus: float | None = None,
        memory: float | None = None,
    ) -> "Dataset":
        """Shuffle rows within batches using parallel Ray Data tasks.

        Each batch receives a uniform random permutation. With ``batch_size=None``,
        shuffle each input block independently. A positive ``batch_size`` uses
        target-sized batching, as in :meth:`map_batches`. Batches can span input
        blocks, but each task's final batch can be smaller, including in the middle
        of the dataset. Shuffle batches are independent of consumer batch sizes
        and output block sizes.

        A downstream :meth:`limit` can reduce the input before shuffling, so its
        result can differ from a prefix of the unlimited shuffle.

        To construct exact windows, call :meth:`repartition` with
        ``target_num_rows_per_block`` and ``strict=True``, then shuffle each block
        with ``batch_size=None``. Only the final window can be smaller. Window
        boundaries follow the upstream execution order.

        This operation streams results without materializing the whole dataset.
        Rows don't move between shuffle batches, and batches aren't randomly
        reordered. Use :meth:`random_shuffle` for global row shuffling. See
        :ref:`shuffling_data` for usage and performance considerations.

        Examples:
            >>> import ray
            >>> ds = ray.data.range(20, override_num_blocks=4)
            >>> shuffled = ds.shuffle_batches(batch_size=8, seed=42)
            >>> sum(len(b) for b in shuffled.iter_batches(batch_format="pyarrow"))
            20
            >>> # Shuffle exact eight-row windows, except the final remainder.
            >>> exact = ds.repartition(
            ...     target_num_rows_per_block=8, strict=True
            ... ).shuffle_batches(seed=42)
            >>> sum(len(b) for b in exact.iter_batches(batch_format="pyarrow"))
            20

        Args:
            batch_size: Target rows per shuffle batch. If None, shuffle each
                input block independently. Defaults to None.
                A value of one returns the input unchanged.
            seed: Optional integer seed or :class:`RandomSeedConfig`. An integer
                repeats permutations for the same input layout and task grouping.
                Enable ``preserve_order`` on the dataset's execution options for
                reproducible output order. None reseeds between executions.
            compute: Optional task-pool strategy controlling shuffle parallelism.
            num_cpus: CPU reservation for each shuffle map task.
            memory: Heap-memory scheduling reservation per shuffle task, in bytes.
                This is not a hard memory limit.

        Returns:
            A Dataset with rows shuffled within each batch.
        """
        if batch_size is not None:
            if isinstance(batch_size, bool) or not isinstance(batch_size, int):
                raise TypeError("batch_size must be an integer or None")
            if batch_size <= 0:
                raise ValueError("batch_size must be positive")
        if compute is not None and not isinstance(compute, TaskPoolStrategy):
            raise TypeError("shuffle_batches currently supports TaskPoolStrategy only")

        seed_config = RandomSeedConfig.create_seed_config(seed)
        if seed_config.seed is not None:
            # Validate on the driver rather than failing a remote shuffle task.
            np.random.SeedSequence(seed_config.seed)
        if batch_size == 1:
            return self
        if seed_config.seed is None:
            # Pin the base seed so task retries replay the same permutation.
            seed_config = RandomSeedConfig(
                seed=get_timestamp_seed(), reseed_after_execution=True
            )

        remote_args = {}
        if num_cpus is not None:
            remote_args["num_cpus"] = num_cpus
        if memory is not None:
            remote_args["memory"] = memory
        op = ShuffleBatches(
            input_dependencies=[self._logical_plan.dag],
            batch_size=batch_size,
            seed_config=seed_config,
            compute=compute,
            ray_remote_args=remote_args,
        )
        return Dataset._from_parent(self, LogicalPlan(op, self.context))

    @AllToAllAPI
    @PublicAPI(api_group=SSR_API_GROUP)
    def random_shuffle(
        self,
        *,
        seed: Optional[Union[int, RandomSeedConfig]] = None,
        num_blocks: Optional[int] = None,
        **ray_remote_args,
    ) -> "Dataset":
        """Randomly shuffle the rows of this :class:`Dataset`.

        .. tip::

            This method can be slow. For better performance, try
            :ref:`iterating over batches with shuffling <iterating-over-batches-with-shuffling>`.
            Also, see :ref:`Optimize shuffles <optimizing_shuffles>`.

        Examples:
            >>> import ray
            >>> from ray.data import RandomSeedConfig
            >>> ds = ray.data.range(100)
            >>> ds.random_shuffle().take(3)  # doctest: +SKIP
            [{'id': 41}, {'id': 21}, {'id': 92}]
            >>> ds.random_shuffle(seed=42).take(3)  # doctest: +SKIP
            [{'id': 24}, {'id': 97}, {'id': 17}]

            Fully deterministic across executions:
            >>> ds = ray.data.range(100)
            >>> ds.random_shuffle(seed=RandomSeedConfig(seed=42, reseed_after_execution=False)).take(3)  # doctest: +SKIP
            [{'id': 24}, {'id': 97}, {'id': 17}]
            >>> ds.random_shuffle(seed=RandomSeedConfig(seed=42, reseed_after_execution=False)).take(3)  # doctest: +SKIP
            [{'id': 24}, {'id': 97}, {'id': 17}]

            Reproducible but non-deterministic across executions (e.g., training epochs):
            >>> ds = ray.data.range(100)
            >>> ds.random_shuffle(seed=RandomSeedConfig(seed=42, reseed_after_execution=True)).take(3)  # doctest: +SKIP
            [{'id': 29}, {'id': 79}, {'id': 39}]
            >>> ds.random_shuffle(seed=RandomSeedConfig(seed=42, reseed_after_execution=True)).take(3)  # doctest: +SKIP
            [{'id': 40}, {'id': 7}, {'id': 90}]

        Time complexity: O(dataset size / parallelism)

        Args:
            seed: An optional random seed. Can be an integer or a :class:`RandomSeedConfig`
                object. If an integer is provided, it defaults to fully deterministic
                behavior (same shuffle order across executions). If None, the shuffle
                is non-deterministic. See :class:`RandomSeedConfig` for more details on seed behavior.
            num_blocks: This parameter is deprecated. It was previously intended to
                specify the number of output blocks in the shuffled dataset, but is no
                longer supported. To control the number of output blocks, use
                :meth:`Dataset.repartition` after shuffling instead.
            **ray_remote_args: Additional resource requirements to request from
                Ray (e.g., num_gpus=1 to request GPUs for the map tasks). See
                :func:`ray.remote` for details.

        Returns:
            The shuffled :class:`Dataset`.
        """  # noqa: E501

        if num_blocks is not None:
            raise DeprecationWarning(
                "`num_blocks` parameter is deprecated in Ray 2.9. random_shuffle() "
                "does not support to change the number of output blocks. Use "
                "repartition() instead.",  # noqa: E501
            )

        # We set use_timestamp_as_default=True to pin the seed at plan time
        # so that retried shuffle tasks produce the same output.
        # See https://github.com/ray-project/ray/pull/50924.
        seed_config = RandomSeedConfig.create_seed_config(
            seed, use_timestamp_as_default=True
        )

        op = RandomShuffle(
            seed_config=seed_config,
            input_dependencies=[self._logical_plan.dag],
            ray_remote_args=ray_remote_args,
        )
        logical_plan = LogicalPlan(op, self.context)
        return Dataset._from_parent(self, logical_plan)

    @AllToAllAPI
    @PublicAPI(api_group=SSR_API_GROUP)
    def randomize_block_order(
        self,
        *,
        seed: Optional[Union[int, RandomSeedConfig]] = None,
    ) -> "Dataset":
        """Randomly shuffle the :ref:`blocks <dataset_concept>` of this :class:`Dataset`.

        This method is useful if you :meth:`~Dataset.split` your dataset into shards and
        want to randomize the data in each shard without performing a full
        :meth:`~Dataset.random_shuffle`.

        Examples:
            >>> import ray
            >>> ds = ray.data.range(100)
            >>> ds.take(5)
            [{'id': 0}, {'id': 1}, {'id': 2}, {'id': 3}, {'id': 4}]
            >>> ds.randomize_block_order().take(5)  # doctest: +SKIP
            {'id': 15}, {'id': 16}, {'id': 17}, {'id': 18}, {'id': 19}]
            >>> ds.randomize_block_order(seed=RandomSeedConfig(seed=42, reseed_after_execution=False)).take(5)  # doctest: +SKIP
            [{'id': 44}, {'id': 45}, {'id': 46}, {'id': 47}, {'id': 80}]
            >>> ds.randomize_block_order(seed=RandomSeedConfig(seed=42, reseed_after_execution=False)).take(5)  # doctest: +SKIP
            [{'id': 44}, {'id': 45}, {'id': 46}, {'id': 47}, {'id': 80}]

            Reproducible but non-deterministic across executions (e.g., training epochs):
            >>> ds = ray.data.range(100)
            >>> ds.randomize_block_order(seed=RandomSeedConfig(seed=42, reseed_after_execution=True)).take(5)  # doctest: +SKIP
            [{'id': 40}, {'id': 41}, {'id': 42}, {'id': 43}, {'id': 28}]
            >>> ds.randomize_block_order(seed=RandomSeedConfig(seed=42, reseed_after_execution=True)).take(5)  # doctest: +SKIP
            [{'id': 92}, {'id': 93}, {'id': 94}, {'id': 95}, {'id': 88}]

        Args:
            seed: An optional random seed. Can be an integer or a :class:`RandomSeedConfig`
                object. If an integer is provided, it defaults to fully deterministic
                behavior (same block order across executions). If None, the block
                order is non-deterministic. See :class:`RandomSeedConfig` for more details on
                seed behavior.

        Returns:
            The block-shuffled :class:`Dataset`.
        """  # noqa: E501

        seed_config = RandomSeedConfig.create_seed_config(seed)

        op = RandomizeBlocks(
            seed_config=seed_config,
            input_dependencies=[self._logical_plan.dag],
        )
        logical_plan = LogicalPlan(op, self.context)
        return Dataset._from_parent(self, logical_plan)

    @PublicAPI(api_group=BT_API_GROUP)
    def random_sample(
        self, fraction: float, *, seed: Optional[Union[int, RandomSeedConfig]] = None
    ) -> "Dataset":
        """Returns a new :class:`Dataset` containing a random fraction of the rows.
        In other words, this method "randomly filters" the rows of the dataset without
        shuffling (i.e., changing the order of the rows).

        .. note::

            This method returns roughly ``fraction * total_rows`` rows. An exact number
            of rows isn't guaranteed.

        Examples:
            >>> import ray
            >>> from ray.data import RandomSeedConfig
            >>> ds1 = ray.data.range(100)
            >>> ds1.random_sample(0.1).count()  # doctest: +SKIP
            10
            >>> # Deterministic across executions
            >>> ds2 = ray.data.range(1000)
            >>> ds2.random_sample(0.123, seed=42).take(2)  # doctest: +SKIP
            [{'id': 2}, {'id': 9}]
            >>> ds2.random_sample(0.123, seed=42).take(2)  # doctest: +SKIP
            [{'id': 2}, {'id': 9}]
            >>> # Different sample each execution
            >>> ds2.random_sample(0.123, seed=RandomSeedConfig(seed=42, reseed_after_execution=True)).take(2)  # doctest: +SKIP
            [{'id': 2}, {'id': 9}]
            >>> ds2.random_sample(0.123, seed=RandomSeedConfig(seed=42, reseed_after_execution=True)).take(2)  # doctest: +SKIP
            [{'id': 15}, {'id': 23}]

        Args:
            fraction: The fraction of elements to sample. It must be between 0 and 1 (inclusive).
            seed: An optional random seed. Can be an integer or a :class:`RandomSeedConfig`
                object. If an integer is provided, it defaults to fully deterministic
                behavior (same sample across executions). If None, the sample
                is non-deterministic. See :class:`RandomSeedConfig` for more details on
                seed behavior.

        Returns:
            Returns a :class:`Dataset` containing the sampled rows.
        """
        import pandas as pd
        import pyarrow as pa

        if self._logical_plan.initial_num_blocks() == 0:
            raise ValueError("Cannot sample from an empty Dataset.")

        if fraction < 0 or fraction > 1:
            raise ValueError("Fraction must be between 0 and 1.")

        seed_config = RandomSeedConfig.create_seed_config(seed)

        from ray.data._internal.execution.interfaces.task_context import TaskContext

        def random_sample(
            batch: DataBatch, seed_config: RandomSeedConfig, data_context: DataContext
        ):
            ctx = TaskContext.get_current()

            seed_result = seed_config.get_seed_tuple(data_context=data_context)

            if "rng" in ctx.kwargs:
                rng = ctx.kwargs["rng"]
            elif seed_result is None:
                rng = np.random.default_rng()
                ctx.kwargs["rng"] = rng
            else:
                rng = np.random.default_rng(seed_result.to_rng_args(ctx.task_idx))
                ctx.kwargs["rng"] = rng

            mask_idx = np.where(rng.random(len(batch)) < fraction)[0]
            if isinstance(batch, pa.Table):
                return batch.take(mask_idx)
            elif isinstance(batch, pd.DataFrame):
                return batch.iloc[mask_idx, :]

            raise ValueError(f"Unsupported batch type: {type(batch)}")

        return self.map_batches(
            random_sample,
            fn_args=(seed_config, self.context),
            batch_format=None,
            batch_size=None,
        )

    @ConsumptionAPI
    @PublicAPI(api_group=SMJ_API_GROUP)
    def streaming_split(
        self,
        n: int,
        *,
        equal: bool = False,
        locality_hints: Optional[List["NodeIdStr"]] = None,
    ) -> List[DataIterator]:
        """Returns ``n`` :class:`DataIterators <ray.data.DataIterator>` that can
        be used to read disjoint subsets of the dataset in parallel.

        This method is the recommended way to consume :class:`Datasets <Dataset>` for
        distributed training.

        Streaming split works by delegating the execution of this :class:`Dataset` to a
        coordinator actor. The coordinator pulls block references from the executed
        stream, and divides those blocks among ``n`` output iterators. Iterators pull
        blocks from the coordinator actor to return to their caller on ``next``.

        The returned iterators are also repeatable; each iteration will trigger a
        new execution of the Dataset. There is an implicit barrier at the start of
        each iteration, which means that `next` must be called on all iterators before
        the iteration starts.

        .. warning::

            Because iterators are pulling blocks from the same :class:`Dataset`
            execution, if one iterator falls behind, other iterators may be stalled.

        Examples:

            >>> import ray
            >>> ds = ray.data.range(100)
            >>> it1, it2 = ds.streaming_split(2, equal=True)

            Consume data from iterators in parallel.

            >>> @ray.remote
            ... def consume(it):
            ...     for batch in it.iter_batches():
            ...         pass
            >>> ray.get([consume.remote(it1), consume.remote(it2)])
            [None, None]

            You can loop over the iterators multiple times (multiple epochs).

            >>> @ray.remote
            ... def train(it):
            ...     NUM_EPOCHS = 2
            ...     for _ in range(NUM_EPOCHS):
            ...         for batch in it.iter_batches():
            ...             pass
            >>> ray.get([train.remote(it1), train.remote(it2)])
            [None, None]

            The following remote function call blocks waiting for a read on ``it2`` to
            start.

            >>> ray.get(train.remote(it1))  # doctest: +SKIP

        Args:
            n: Number of output iterators to return.
            equal: If ``True``, each output iterator sees an exactly equal number
                of rows, dropping data if necessary. If ``False``, some iterators may
                see slightly more or less rows than others, but no data is dropped.
            locality_hints: Specify the node ids corresponding to each iterator
                location. Dataset will try to minimize data movement based on the
                iterator output locations. This list must have length ``n``. You can
                get the current node id of a task or actor by calling
                ``ray.get_runtime_context().get_node_id()``.

        Returns:
            The output iterator splits. These iterators are Ray-serializable and can
            be freely passed to any Ray task or actor.

        .. seealso::

            :meth:`Dataset.split`
                Unlike :meth:`~Dataset.streaming_split`, :meth:`~Dataset.split`
                materializes the dataset in memory.
        """
        split_dataset = create_streaming_split_dataset(
            self, n, equal=equal, locality_hints=locality_hints
        )
        return StreamSplitDataIterator.create(split_dataset, n, locality_hints)

    @ConsumptionAPI
    @PublicAPI(api_group=SMJ_API_GROUP)
    def split(
        self, n: int, *, equal: bool = False, locality_hints: Optional[List[Any]] = None
    ) -> List["MaterializedDataset"]:
        """Materialize and split the dataset into ``n`` disjoint pieces.

        This method returns a list of ``MaterializedDataset`` that can be passed to Ray
        Tasks and Actors and used to read the dataset rows in parallel.

        Examples:

            >>> import ray
            >>> @ray.remote
            ... class Worker:
            ...     def train(self, data_iterator):
            ...         for batch in data_iterator.iter_batches(batch_size=8):
            ...             pass
            >>> workers = [Worker.remote() for _ in range(4)]
            >>> shards = ray.data.range(100).split(n=4, equal=True)
            >>> ray.get([w.train.remote(s) for w, s in zip(workers, shards)])
            [None, None, None, None]

        Time complexity: O(1)

        Args:
            n: Number of child datasets to return.
            equal: Whether to guarantee each split has an equal
                number of records. This might drop records if the rows can't be
                divided equally among the splits.
            locality_hints: [Experimental] A list of Ray actor handles of size ``n``.
                The system tries to co-locate the blocks of the i-th dataset
                with the i-th actor to maximize data locality.

        Returns:
            A list of ``n`` disjoint dataset splits.

        .. seealso::

            :meth:`Dataset.split_at_indices`
                Unlike :meth:`~Dataset.split`, which splits a dataset into approximately
                equal splits, :meth:`Dataset.split_proportionately` lets you split a
                dataset into different sizes.

            :meth:`Dataset.split_proportionately`
                This method is equivalent to :meth:`Dataset.split_at_indices` if
                you compute indices manually.

            :meth:`Dataset.streaming_split`.
                Unlike :meth:`~Dataset.split`, :meth:`~Dataset.streaming_split`
                doesn't materialize the dataset in memory.
        """
        if n <= 0:
            raise ValueError(f"The number of splits {n} is not positive.")

        # fallback to split_at_indices for equal split without locality hints.
        # simple benchmarks shows spilit_at_indices yields more stable performance.
        # https://github.com/ray-project/ray/pull/26641 for more context.
        if equal and locality_hints is None:
            count = self.count()
            split_index = count // n
            # we are creating n split_indices which will generate
            # n + 1 splits; the last split will at most contains (n - 1)
            # rows, which could be safely dropped.
            split_indices = [split_index * i for i in range(1, n + 1)]
            shards = self.split_at_indices(split_indices)
            return shards[:n]

        if locality_hints and len(locality_hints) != n:
            raise ValueError(
                f"The length of locality_hints {len(locality_hints)} "
                f"doesn't equal the number of splits {n}."
            )

        bundle: RefBundle = self._execute()
        # We should not free blocks since we will materialize the Datasets.
        owned_by_consumer = False
        stats = self._raw_stats()
        block_refs = bundle.block_refs
        metadata = bundle.metadata

        if locality_hints is None:
            block_refs_splits = np.array_split(block_refs, n)
            metadata_splits = np.array_split(metadata, n)

            split_datasets = []
            for block_refs_split, metadata_split in zip(
                block_refs_splits, metadata_splits
            ):
                ref_bundles = [
                    RefBundle(
                        [BlockEntry(b, m)],
                        owns_blocks=owned_by_consumer,
                        schema=bundle.schema,
                    )
                    for b, m in zip(block_refs_split, metadata_split)
                ]
                logical_plan = LogicalPlan(
                    InputData(input_data=ref_bundles),
                    self.context,
                )
                split_datasets.append(
                    MaterializedDataset(
                        logical_plan,
                        self.context.copy(),
                        stats,
                    )
                )
            return split_datasets

        metadata_mapping = dict(zip(block_refs, metadata))

        # If the locality_hints is set, we use a two-round greedy algorithm
        # to co-locate the blocks with the actors based on block
        # and actor's location (node_id).
        #
        # The split algorithm tries to allocate equally-sized blocks regardless
        # of locality. Thus we first calculate the expected number of blocks
        # for each split.
        #
        # In the first round, for each actor, we look for all blocks that
        # match the actor's node_id, then allocate those matched blocks to
        # this actor until we reach the limit(expected number).
        #
        # In the second round: fill each actor's allocation with
        # remaining unallocated blocks until we reach the limit.

        def build_allocation_size_map(
            num_blocks: int, actors: List[Any]
        ) -> Dict[Any, int]:
            """Given the total number of blocks and a list of actors, calcuate
            the expected number of blocks to allocate for each actor.
            """
            num_actors = len(actors)
            num_blocks_per_actor = num_blocks // num_actors
            num_blocks_left = num_blocks - num_blocks_per_actor * n
            num_blocks_by_actor = {}
            for i, actor in enumerate(actors):
                num_blocks_by_actor[actor] = num_blocks_per_actor
                if i < num_blocks_left:
                    num_blocks_by_actor[actor] += 1
            return num_blocks_by_actor

        def build_block_refs_by_node_id(
            blocks: List[ObjectRef[Block]],
        ) -> Dict[str, List[ObjectRef[Block]]]:
            """Build the reverse index from node_id to block_refs. For
            simplicity, if the block is stored on multiple nodes we
            only pick the first one.
            """
            block_ref_locations = ray.experimental.get_object_locations(blocks)
            block_refs_by_node_id = collections.defaultdict(list)
            for block_ref in blocks:
                node_ids = block_ref_locations.get(block_ref, {}).get("node_ids", [])
                node_id = node_ids[0] if node_ids else None
                block_refs_by_node_id[node_id].append(block_ref)
            return block_refs_by_node_id

        def build_node_id_by_actor(actors: List[Any]) -> Dict[Any, str]:
            """Build a map from a actor to its node_id."""
            actors_state = ray._private.state.actors()
            return {
                actor: actors_state.get(actor._actor_id.hex(), {})
                .get("Address", {})
                .get("NodeID")
                for actor in actors
            }

        # expected number of blocks to be allocated for each actor
        expected_block_count_by_actor = build_allocation_size_map(
            len(block_refs), locality_hints
        )
        # the reverse index from node_id to block_refs
        block_refs_by_node_id = build_block_refs_by_node_id(block_refs)
        # the map from actor to its node_id
        node_id_by_actor = build_node_id_by_actor(locality_hints)

        allocation_per_actor = collections.defaultdict(list)

        # In the first round, for each actor, we look for all blocks that
        # match the actor's node_id, then allocate those matched blocks to
        # this actor until we reach the limit(expected number)
        for actor in locality_hints:
            node_id = node_id_by_actor[actor]
            matching_blocks = block_refs_by_node_id[node_id]
            expected_block_count = expected_block_count_by_actor[actor]
            allocation = []
            while matching_blocks and len(allocation) < expected_block_count:
                allocation.append(matching_blocks.pop())
            allocation_per_actor[actor] = allocation

        # In the second round: fill each actor's allocation with
        # remaining unallocated blocks until we reach the limit
        remaining_block_refs = list(
            itertools.chain.from_iterable(block_refs_by_node_id.values())
        )
        for actor in locality_hints:
            while (
                len(allocation_per_actor[actor]) < expected_block_count_by_actor[actor]
            ):
                allocation_per_actor[actor].append(remaining_block_refs.pop())

        assert len(remaining_block_refs) == 0, len(remaining_block_refs)

        per_split_bundles = []
        for actor in locality_hints:
            blocks = allocation_per_actor[actor]
            metadata = [metadata_mapping[b] for b in blocks]
            bundle = RefBundle(
                tuple(BlockEntry(b, m) for b, m in zip(blocks, metadata)),
                owns_blocks=owned_by_consumer,
                schema=bundle.schema,
            )
            per_split_bundles.append(bundle)

        if equal:
            # equalize the splits
            per_split_bundles = _equalize(per_split_bundles, owned_by_consumer)

        split_datasets = []
        for bundle in per_split_bundles:
            logical_plan = LogicalPlan(InputData(input_data=[bundle]), self.context)
            split_datasets.append(
                MaterializedDataset(
                    logical_plan,
                    self.context.copy(),
                    stats,
                )
            )
        return split_datasets

    @ConsumptionAPI
    @PublicAPI(api_group=SMJ_API_GROUP)
    def split_at_indices(self, indices: List[int]) -> List["MaterializedDataset"]:
        """Materialize and split the dataset at the given indices (like ``np.split``).

        Examples:
            >>> import ray
            >>> ds = ray.data.range(10)
            >>> d1, d2, d3 = ds.split_at_indices([2, 5])
            >>> d1.take_batch()
            {'id': array([0, 1])}
            >>> d2.take_batch()
            {'id': array([2, 3, 4])}
            >>> d3.take_batch()
            {'id': array([5, 6, 7, 8, 9])}

        Time complexity: O(num splits)

        Args:
            indices: List of sorted integers which indicate where the dataset
                are split. If an index exceeds the length of the dataset,
                an empty dataset is returned.

        Returns:
            The dataset splits.

        .. seealso::

            :meth:`Dataset.split`
                Unlike :meth:`~Dataset.split_at_indices`, which lets you split a
                dataset into different sizes, :meth:`Dataset.split` splits a dataset
                into approximately equal splits.

            :meth:`Dataset.split_proportionately`
                This method is equivalent to :meth:`Dataset.split_at_indices` if
                you compute indices manually.

            :meth:`Dataset.streaming_split`.
                Unlike :meth:`~Dataset.split`, :meth:`~Dataset.streaming_split`
                doesn't materialize the dataset in memory.
        """

        if len(indices) < 1:
            raise ValueError("indices must be at least of length 1")
        if sorted(indices) != indices:
            raise ValueError("indices must be sorted")
        if indices[0] < 0:
            raise ValueError("indices must be positive")
        start_time = time.perf_counter()
        bundle: RefBundle = self._execute()
        blocks, metadata = _split_at_indices(
            [(entry.ref, entry.metadata) for entry in bundle.blocks],
            indices,
        )
        split_duration = time.perf_counter() - start_time
        parent_stats = self._raw_stats()
        splits = []

        for bs, ms in zip(blocks, metadata):
            stats = DatasetStats(metadata={"Split": ms}, parent=parent_stats)
            stats.time_total_s = split_duration
            ref_bundles = [
                RefBundle([BlockEntry(b, m)], owns_blocks=False, schema=bundle.schema)
                for b, m in zip(bs, ms)
            ]
            logical_plan = LogicalPlan(
                InputData(input_data=ref_bundles),
                self.context,
            )

            splits.append(
                MaterializedDataset(
                    logical_plan,
                    self.context.copy(),
                    stats,
                )
            )
        return splits

    @ConsumptionAPI
    @PublicAPI(api_group=SMJ_API_GROUP)
    def split_proportionately(
        self, proportions: List[float]
    ) -> List["MaterializedDataset"]:
        """Materialize and split the dataset using proportions.

        A common use case for this is splitting the dataset into train
        and test sets (equivalent to eg. scikit-learn's ``train_test_split``).
        For a higher level abstraction, see :meth:`Dataset.train_test_split`.

        This method splits datasets so that all splits
        always contains at least one row. If that isn't possible,
        an exception is raised.

        This is equivalent to caulculating the indices manually and calling
        :meth:`Dataset.split_at_indices`.

        Examples:
            >>> import ray
            >>> ds = ray.data.range(10)
            >>> d1, d2, d3 = ds.split_proportionately([0.2, 0.5])
            >>> d1.take_batch()
            {'id': array([0, 1])}
            >>> d2.take_batch()
            {'id': array([2, 3, 4, 5, 6])}
            >>> d3.take_batch()
            {'id': array([7, 8, 9])}

        Time complexity: O(num splits)

        Args:
            proportions: List of proportions to split the dataset according to.
                Must sum up to less than 1, and each proportion must be bigger
                than 0.

        Returns:
            The dataset splits.

        .. seealso::

            :meth:`Dataset.split`
                Unlike :meth:`~Dataset.split_proportionately`, which lets you split a
                dataset into different sizes, :meth:`Dataset.split` splits a dataset
                into approximately equal splits.

            :meth:`Dataset.split_at_indices`
                :meth:`Dataset.split_proportionately` uses this method under the hood.

            :meth:`Dataset.streaming_split`.
                Unlike :meth:`~Dataset.split`, :meth:`~Dataset.streaming_split`
                doesn't materialize the dataset in memory.
        """

        if len(proportions) < 1:
            raise ValueError("proportions must be at least of length 1")
        if sum(proportions) >= 1:
            raise ValueError("proportions must sum to less than 1")
        if any(p <= 0 for p in proportions):
            raise ValueError("proportions must be bigger than 0")

        ds, dataset_length = self._try_count_or_materialize(self)
        cumulative_proportions = np.cumsum(proportions)
        split_indices = [
            int(dataset_length * proportion) for proportion in cumulative_proportions
        ]

        # Ensure each split has at least one element
        subtract = 0
        for i in range(len(split_indices) - 2, -1, -1):
            split_indices[i] -= subtract
            if split_indices[i] == split_indices[i + 1]:
                subtract += 1
                split_indices[i] -= 1
        if any(i <= 0 for i in split_indices):
            raise ValueError(
                "Couldn't create non-empty splits with the given proportions."
            )

        return ds.split_at_indices(split_indices)

    @ConsumptionAPI
    @PublicAPI(api_group=SMJ_API_GROUP)
    def train_test_split(
        self,
        test_size: Union[int, float],
        *,
        shuffle: bool = False,
        seed: Optional[int] = None,
        stratify: Optional[str] = None,
    ) -> Tuple["MaterializedDataset", "MaterializedDataset"]:
        """Materialize and split the dataset into train and test subsets.

        Examples:

            >>> import ray
            >>> ds = ray.data.range(8)
            >>> train, test = ds.train_test_split(test_size=0.25)
            >>> train.take_batch()
            {'id': array([0, 1, 2, 3, 4, 5])}
            >>> test.take_batch()
            {'id': array([6, 7])}

        Args:
            test_size: If float, should be between 0.0 and 1.0 and represent the
                proportion of the dataset to include in the test split. If int,
                represents the absolute number of test samples. The train split
                always complements the test split.
            shuffle: Whether or not to globally shuffle the dataset before splitting.
                Defaults to ``False``. This may be a very expensive operation with a
                large dataset.
            seed: Fix the random seed to use for shuffle, otherwise one is chosen
                based on system randomness. Ignored if ``shuffle=False``.
            stratify: Optional column name to use for stratified sampling. If provided,
                the splits will maintain the same proportions of each class in the
                stratify column across both train and test sets.

        Returns:
            Train and test subsets as two ``MaterializedDatasets``.

        .. seealso::

            :meth:`Dataset.split_proportionately`
        """
        ds = self

        if shuffle:
            ds = ds.random_shuffle(seed=seed)

        if not isinstance(test_size, (int, float)):
            raise TypeError(f"`test_size` must be int or float got {type(test_size)}.")

        # Validate that shuffle=True and stratify are not both specified
        if shuffle and stratify is not None:
            raise ValueError(
                "Cannot specify both 'shuffle=True' and 'stratify' parameters. "
                "Stratified splitting maintains class proportions and is incompatible with shuffling."
            )

        # Handle stratified splitting
        if stratify is not None:
            return self._stratified_train_test_split(ds, test_size, stratify)

        # Handle non-stratified splitting (existing logic)
        if isinstance(test_size, float):
            self._validate_test_size_float(test_size)
            return ds.split_proportionately([1 - test_size])
        else:
            ds, ds_length = self._try_count_or_materialize(ds)
            ds_length = self._validate_test_size_int(test_size, ds, ds_length=ds_length)
            return ds.split_at_indices([ds_length - test_size])

    def _try_count_or_materialize(self, ds: "Dataset") -> Tuple["Dataset", int]:
        dataset_length = ds._meta_count()
        if dataset_length is None:
            # Materialize once so split_at_indices() can reuse the computed snapshot.
            # Calling count() first would execute the upstream pipeline for counting,
            # then execute it again for the split.
            ds = ds.materialize()
            dataset_length = ds._meta_count()
            if dataset_length is None:
                dataset_length = ds.count()
        return ds, dataset_length

    def _stratified_train_test_split(
        self, ds: "Dataset", test_size: Union[int, float], stratify: str
    ) -> Tuple["MaterializedDataset", "MaterializedDataset"]:
        """Perform stratified train-test split on the dataset.

        Args:
            ds: The dataset to split.
            test_size: Test size as int or float.
            stratify: Column name to use for stratified sampling.

        Returns:
            Train and test subsets as two MaterializedDatasets.
        """
        # Normalize test_size to float (only materialize if needed)
        if isinstance(test_size, int):
            ds_length = self._validate_test_size_int(test_size, ds)
            test_size = test_size / ds_length
        else:
            self._validate_test_size_float(test_size)

        def add_train_flag(group_batch):
            n = len(group_batch)
            test_count = int(n * test_size)
            group_batch[_TRAIN_TEST_SPLIT_COLUMN] = np.array(
                [True] * (n - test_count) + [False] * test_count
            )
            return group_batch

        split_ds = ds.groupby(stratify).map_groups(add_train_flag).materialize()

        train_ds = split_ds.filter(
            lambda row: row[_TRAIN_TEST_SPLIT_COLUMN]
        ).drop_columns([_TRAIN_TEST_SPLIT_COLUMN])
        test_ds = split_ds.filter(
            lambda row: not row[_TRAIN_TEST_SPLIT_COLUMN]
        ).drop_columns([_TRAIN_TEST_SPLIT_COLUMN])

        return train_ds, test_ds

    def _validate_test_size_float(self, test_size: float) -> None:
        """Validate test_size when it's a float.

        Args:
            test_size: Test size as float between 0 and 1.

        Raises:
            ValueError: If test_size is not in valid range.
        """
        if test_size <= 0 or test_size >= 1:
            raise ValueError(
                "If `test_size` is a float, it must be bigger than 0 and smaller "
                f"than 1. Got {test_size}."
            )

    def _validate_test_size_int(
        self,
        test_size: int,
        ds: "Dataset",
        ds_length: Optional[int] = None,
    ) -> int:
        """Validate test_size when it's an int and return dataset length.

        Args:
            test_size: Test size as int.
            ds: Dataset to validate against.
            ds_length: Dataset length if already known.

        Returns:
            Dataset length for reuse.

        Raises:
            ValueError: If test_size is not in valid range.
        """
        if ds_length is None:
            ds_length = ds.count()
        if test_size <= 0 or test_size >= ds_length:
            raise ValueError(
                "If `test_size` is an int, it must be bigger than 0 and smaller "
                f"than the size of the dataset ({ds_length}). "
                f"Got {test_size}."
            )
        return ds_length

    @PublicAPI(stability="alpha", api_group=SMJ_API_GROUP)
    def streaming_train_test_split(
        self,
        test_size: float,
        *,
        split_type: Literal["hash", "random"] = "random",
        hash_column: Optional[str] = None,
        seed: Optional[int] = None,
        **ray_remote_kwargs,
    ) -> Tuple["Dataset", "Dataset"]:
        """split the dataset into train and test subsets in a streaming manner.
        This method is recommended for large datasets.

        The split type can be either "hash" or "random".
        - "random": The dataset is split into random train and test subsets.
        - "hash": The dataset is split into train and test subsets based on the hash of the key column.

        .. tip::
            Make sure to set the `preserve_order` flag in the `ExecutionOptions` to True
            to ensure that the split is deterministic across pipeline executions. This is important
            to avoid test rows to end up in the train set and vice versa on multiple executions.
            This can be set with ``ray.data.DataContext.get_current().execution_options.preserve_order = True``.

        Examples:
            Examples with Random split:

            >>> import ray
            >>> ctx = ray.data.DataContext.get_current()
            >>> ctx.execution_options.preserve_order = True
            >>> ds = ray.data.range(8)
            >>> train, test = ds.streaming_train_test_split(test_size=0.25, seed=0)
            >>> train.count()
            6
            >>> test.count()
            2
            >>> ctx.execution_options.preserve_order = False

            Examples with Hash split:

            >>> import ray
            >>> ds = ray.data.range(8)
            >>> train, test = ds.streaming_train_test_split(test_size=0.25, split_type="hash", hash_column="id")
            >>> train.take_batch()  # doctest: +SKIP
            {'id': array([0, 2, 3, 4, 5, 6])}
            >>> test.take_batch()  # doctest: +SKIP
            {'id': array([1, 7])}

        Args:
            test_size: The proportion of the dataset to include in the test split.
                Must be between 0.0 and 1.0.
            split_type: The type of split to perform. Can be "hash" or "random".
            hash_column: The column to use for the hash split. Required for hash split and
                ignored for random split.
            seed: The seed to use for the random split. Ignored for hash split.
            **ray_remote_kwargs: Additional kwargs to pass to the Ray remote function.

        Returns:
            Train and test subsets as two ``Dataset``.

        .. seealso::

            :meth:`Dataset.train_test_split`
        """
        import hashlib

        import pyarrow as pa

        from ray.data._internal.execution.interfaces.task_context import TaskContext

        if test_size <= 0 or test_size >= 1:
            raise ValueError("test_size must be between 0 and 1.")

        if seed is not None and split_type == "hash":
            raise ValueError("seed is not supported for hash split")

        if hash_column is not None and split_type == "random":
            raise ValueError("hash_column is not supported for random split")

        def random_split(batch: pa.Table):
            """Perform a random split on a batch: each row goes to train with probability (1 - test_proportion),
            or to test otherwise.

            This version ensures that the random choices are **stable per Ray task execution** by seeding
            the RNG with a combination of a user-specified seed and the Ray task ID.
            """
            ctx = TaskContext.get_current()
            if "train_test_split_rng" in ctx.kwargs:
                rng = ctx.kwargs["train_test_split_rng"]
            elif seed is None:
                rng = np.random.default_rng([ctx.task_idx])
                ctx.kwargs["train_test_split_rng"] = rng
            else:
                rng = np.random.default_rng([ctx.task_idx, seed])
                ctx.kwargs["train_test_split_rng"] = rng

            # Draw Bernoulli samples: 1 = train, 0 = test
            is_train = rng.random(batch.num_rows) < (1 - test_size)
            return batch.append_column(
                _TRAIN_TEST_SPLIT_COLUMN, pa.array(is_train, type=pa.bool_())
            )

        def hash_split(batch: pa.Table) -> tuple[pa.Table, pa.Table]:
            def key_to_bucket(key: Any) -> int:
                # 64-bit integer in [0, 2^64)
                h = int.from_bytes(
                    hashlib.blake2b(str(key).encode(), digest_size=8).digest(), "big"
                )
                return True if h < (1 - test_size) * (1 << 64) else False

            if hash_column in batch.column_names:
                # Use provided key for hashing
                keys = batch[hash_column].to_numpy()
            else:
                raise ValueError(f"Key column {hash_column} not found in batch")

            bucket_arr = pa.array([key_to_bucket(key) for key in keys], type=pa.bool_())
            return batch.append_column(_TRAIN_TEST_SPLIT_COLUMN, bucket_arr)

        if split_type == "random":
            bucketted = self.map_batches(
                random_split,
                batch_format="pyarrow",
                **ray_remote_kwargs,
            )
        elif split_type == "hash":
            if hash_column is None:
                raise ValueError("hash_column is required for hash split")
            bucketted = self.map_batches(
                hash_split,
                batch_format="pyarrow",
                **ray_remote_kwargs,
            )
        else:
            raise ValueError(f"Invalid split type: {split_type}")

        ds_train = bucketted.filter(
            expr=f"{_TRAIN_TEST_SPLIT_COLUMN} == True"
        ).drop_columns([_TRAIN_TEST_SPLIT_COLUMN])
        ds_test = bucketted.filter(
            expr=f"{_TRAIN_TEST_SPLIT_COLUMN} == False"
        ).drop_columns([_TRAIN_TEST_SPLIT_COLUMN])

        return ds_train, ds_test

    @PublicAPI(api_group=SMJ_API_GROUP)
    def union(self, *other: "Dataset") -> "Dataset":
        """Concatenate :class:`Datasets <ray.data.Dataset>` across rows.

        The union doesn't append one dataset after another. By default, it
        emits blocks in the order the input datasets produce them, so the
        output order isn't deterministic. If you set
        ``DataContext.execution_options.preserve_order`` to ``True``, it
        interleaves blocks round-robin: one block from each dataset in
        argument order, then the next block from each, until every dataset
        runs out. Within each dataset, blocks keep their order.

        .. caution::
            Unioned datasets aren't lineage-serializable. As a result, they can't be
            used as a tunable hyperparameter in Ray Tune.

        Examples:

            >>> import ray
            >>> ctx = ray.data.DataContext.get_current()
            >>> ctx.execution_options.preserve_order = True
            >>> ds1 = ray.data.range(4, override_num_blocks=2)
            >>> ds2 = ray.data.range(4, override_num_blocks=2)
            >>> [row["id"] for row in ds1.union(ds2).take_all()]
            [0, 1, 0, 1, 2, 3, 2, 3]
            >>> ctx.execution_options.preserve_order = False

        Args:
            *other: The datasets to combine with this one. The datasets
                must have the same schema as this dataset, otherwise the
                behavior is undefined.

        Returns:
            A new dataset holding the rows of the input datasets.
        """
        start_time = time.perf_counter()

        datasets = [self] + list(other)
        logical_plans = [union_ds._logical_plan for union_ds in datasets]
        op = UnionLogicalOperator(
            [plan.dag for plan in logical_plans],
        )
        logical_plan = LogicalPlan(op, self.context)

        stats = DatasetStats(
            metadata={"Union": []},
            parent=[d._raw_stats() for d in datasets],
        )
        stats.time_total_s = time.perf_counter() - start_time
        return Dataset(
            logical_plan,
            self.context.copy(),
            stats,
        )

    @PublicAPI(stability="alpha", api_group=SMJ_API_GROUP)
    def mix(
        self,
        *other: "Dataset",
        weights: Optional[List[float]] = None,
        stopping_condition: MixStoppingCondition = MixStoppingCondition.STOP_ON_LONGEST_DROP,
    ) -> "Dataset":
        """Mix this dataset with others using weighted interleaving.

        This is a streaming operator that interleaves blocks from multiple
        input datasets into a single output stream, respecting the target row
        ratio specified by ``weights``. Each output block is drawn from exactly
        one input dataset; the operator tracks cumulative row counts and always
        pulls from whichever dataset has fallen furthest behind its target ratio.

        .. caution::
            Mixed datasets aren't lineage-serializable. As a result, they can't
            be used as a tunable hyperparameter in Ray Tune.

        Examples:

            >>> import ray
            >>> ds1 = ray.data.from_items([{"x": 1}, {"x": 2}, {"x": 3}, {"x": 4}]).repartition(2)
            >>> ds2 = ray.data.from_items([{"x": 5}, {"x": 6}, {"x": 7}, {"x": 8}]).repartition(2)
            >>> ds = ds1.mix(ds2, weights=[0.5, 0.5])
            >>> list(ds.iter_batches(batch_size=4))  # doctest: +SKIP
            [{'x': [1, 2, 5, 6]}, {'x': [3, 4, 7, 8]}]

        Args:
            *other: The other datasets to mix with this one. All datasets
                must produce the same schema.
            weights: Target row ratios for each dataset, where the first
                weight corresponds to ``self`` and subsequent weights
                correspond to ``*other`` in order. If ``None``, defaults
                to equal weight per dataset. Weights are normalized
                internally so they don't need to sum to 1.
            stopping_condition: Controls when the pipeline terminates.
                See :class:`~ray.data.MixStoppingCondition` for options.
                Defaults to ``STOP_ON_LONGEST_DROP``.

        Returns:
            A new dataset whose rows are interleaved from the input datasets
            according to the specified weights.

        Raises:
            ValueError: If the length of ``weights`` doesn't match the
                number of datasets.
        """
        datasets = [self] + list(other)

        if weights is None:
            weights = [1.0] * len(datasets)

        if len(weights) != len(datasets):
            raise ValueError(
                f"Number of datasets ({len(datasets)}) must match "
                f"number of weights ({len(weights)})."
            )

        start_time = time.perf_counter()

        logical_plans = [ds._logical_plan for ds in datasets]
        op = MixLogicalOperator(
            [plan.dag for plan in logical_plans],
            weights=weights,
            stopping_condition=stopping_condition,
        )
        logical_plan = LogicalPlan(op, self.context)

        stats = DatasetStats(
            metadata={"Mix": []},
            parent=[d._raw_stats() for d in datasets],
        )
        stats.time_total_s = time.perf_counter() - start_time
        return Dataset(
            logical_plan,
            self.context.copy(),
            stats,
        )

    @AllToAllAPI
    @PublicAPI(api_group=SMJ_API_GROUP)
    def join(
        self,
        ds: "Dataset",
        join_type: str,
        num_partitions: int,
        on: Tuple[str, ...] = ("id",),
        right_on: Optional[Tuple[str, ...]] = None,
        left_suffix: Optional[str] = None,
        right_suffix: Optional[str] = None,
        *,
        condition: Optional[Expr] = None,
        partition_size_hint: Optional[int] = None,
        aggregator_ray_remote_args: Optional[Dict[str, Any]] = None,
        validate_schemas: bool = False,
    ) -> "Dataset":
        """Join :class:`Datasets <ray.data.Dataset>` on join keys.

        Joins require the ``polars`` package.

        Before joining, Ray Data fills missing non-key columns in each shuffle
        partition with nulls of their declared types. This applies to inputs with
        a known Arrow schema, and to pandas inputs whose join keys have a known
        scalar type. For pandas inputs, Ray Data doesn't fill columns with the
        ``object`` dtype, or with a nested, extension, or unknown type. If a join
        key has one of these types, it doesn't fill any column of that input.
        Ray Data also casts join keys that are entirely null in a partition to their
        declared type. For inputs with a known Arrow schema, it does the same for
        non-key columns.

        .. tip::

            Joins hash-shuffle both input datasets by key. Under
            ``ShuffleStrategy.SHUFFLE_V2`` the shuffle goes through
            :ref:`disk-based shuffle <disk-based-shuffle>` by default, so it isn't
            bounded by the cluster's aggregate object-store memory. Shuffling
            through the object store instead
            (``ray.data.DataContext.get_current().use_disk_based_hash_shuffle = False``
            or ``RAY_DATA_ENABLE_DISK_SHUFFLE=0``) is deprecated and will be
            removed in Ray 2.64.

        Args:
            ds: Other dataset to join against
            join_type: The kind of join that should be performed, one of ("inner",
                "left_outer", "right_outer", "full_outer", "left_semi", "right_semi",
                "left_anti", "right_anti").
            num_partitions: Total number of "partitions" input sequences will be split
                into with each partition being joined independently. Increasing number
                of partitions allows to reduce individual partition size, hence reducing
                memory requirements when individual partitions are being joined. Note
                that, consequently, this will also be a total number of blocks that will
                be produced as a result of executing join.
            on: The columns from the left operand that will be used as
                keys for the join operation.
            right_on: The columns from the right operand that will be
                used as keys for the join operation. When none, `on` will
                be assumed to be a list of columns to be used for the right dataset
                as well.
            left_suffix: Suffix for left non-key columns with overlapping names,
                including list and struct columns. Semi and anti joins keep the
                original names of the retained side.
            right_suffix: Suffix for right output columns with overlapping names,
                including list and struct columns.
            condition: (Optional) Additional join condition, as an expression over
                the *input* column names of both operands (before any suffix is
                applied). Every conjunct of the form ``col("a") == col("b")``
                with ``a`` from one operand and ``b`` from the other is hashed
                on like the ``on`` keys, so the join only produces the rows
                that satisfy it. Unlike the ``on`` keys, the two columns
                aren't merged into one: both stay in the output, as with
                ``join(...).filter(col("a") == col("b"))`` on an inner join. A
                column name that exists in both operands is ambiguous and
                raises. ``condition`` complements ``on``; it can't replace it,
                and any other kind of conjunct (``<``, a comparison against a
                literal, ``|``, ...) is not supported yet.
            partition_size_hint: (Optional) **Deprecated** and ignored. The join is
                now executed on the v2 hash-shuffle path, which sizes reduce-task
                memory from observed partition sizes rather than a hint. This
                parameter has no effect and will be removed in a future release.
            aggregator_ray_remote_args: (Optional) Parameter overriding `ray.remote`
                args passed when constructing joining (aggregator) workers.
            validate_schemas: (Optional) Controls whether validation of provided
                configuration against input schemas will be performed (defaults to
                false, since obtaining schemas could be prohibitively expensive).

        Returns:
            A :class:`Dataset` that holds rows of input left Dataset joined with the
            right Dataset based on join type and keys.

        Examples:

            >>> import ray
            >>> doubles_ds = ray.data.range(4).map(
            ...     lambda row: {"id": row["id"], "double": int(row["id"]) * 2}
            ... )
            >>> squares_ds = ray.data.range(4).map(
            ...     lambda row: {"id": row["id"], "square": int(row["id"]) ** 2}
            ... )
            >>> # Inner join example
            >>> joined_ds = doubles_ds.join(
            ...     squares_ds,
            ...     join_type="inner",
            ...     num_partitions=2,
            ...     on=("id",),
            ... )
            >>> for row in sorted(joined_ds.take_all(), key=lambda item: item["id"]):
            ...     print(row)
            {'id': 0, 'double': 0, 'square': 0}
            {'id': 1, 'double': 2, 'square': 1}
            {'id': 2, 'double': 4, 'square': 4}
            {'id': 3, 'double': 6, 'square': 9}

            >>> # Left anti-join example: find rows in doubles_ds that don't match squares_ds
            >>> partial_squares_ds = ray.data.range(2).map(
            ...     lambda row: {"id": row["id"] + 2, "square": int(row["id"]) ** 2}
            ... )
            >>> anti_joined_ds = doubles_ds.join(
            ...     partial_squares_ds,
            ...     join_type="left_anti",
            ...     num_partitions=2,
            ...     on=("id",),
            ... )
            >>> for row in sorted(anti_joined_ds.take_all(), key=lambda item: item["id"]):
            ...     print(row)
            {'id': 0, 'double': 0}
            {'id': 1, 'double': 2}

            >>> # Left semi-join example: find rows in doubles_ds that have matches in squares_ds
            >>> # (only returns columns from left dataset)
            >>> semi_joined_ds = doubles_ds.join(
            ...     squares_ds,
            ...     join_type="left_semi",
            ...     num_partitions=2,
            ...     on=("id",),
            ... )
            >>> for row in sorted(semi_joined_ds.take_all(), key=lambda item: item["id"]):
            ...     print(row)
            {'id': 0, 'double': 0}
            {'id': 1, 'double': 2}
            {'id': 2, 'double': 4}
            {'id': 3, 'double': 6}
        """

        if not isinstance(on, (tuple, list)):
            raise ValueError(
                f"Expected tuple or list as `on` (got {type(on).__name__})"
            )

        if right_on and not isinstance(right_on, (tuple, list)):
            raise ValueError(
                f"Expected tuple or list as `right_on` (got {type(right_on).__name__})"
            )

        if condition is not None and not isinstance(condition, Expr):
            raise ValueError(
                f"Expected an `Expr` as `condition` (got {type(condition).__name__})"
            )

        # NOTE: If no separate keys provided for the right side, assume just the left
        #       side ones
        right_on = right_on or on

        if partition_size_hint is not None:
            warnings.warn(
                "`partition_size_hint` is deprecated and ignored: joins now run on "
                "the v2 hash-shuffle path, which sizes reduce-task memory from "
                "observed partition sizes. It will be removed in a future release.",
                DeprecationWarning,
                stacklevel=2,
            )

        op = Join(
            left_input_op=self._logical_plan.dag,
            right_input_op=ds._logical_plan.dag,
            left_key_columns=on,
            right_key_columns=right_on,
            join_type=join_type,
            num_partitions=num_partitions,
            left_columns_suffix=left_suffix,
            right_columns_suffix=right_suffix,
            partition_size_hint=partition_size_hint,
            aggregator_ray_remote_args=aggregator_ray_remote_args,
            condition=condition,
        )

        # Fails now on an unknown or ambiguous column when the input schemas are
        # inferable; otherwise the planner reports it.
        resolved = op.resolve_condition() if condition is not None else None

        # NOTE: By default validating schemas are disabled as it could be arbitrarily
        #       expensive (potentially executing whole pipeline to completion) to fetch
        #       one currently
        if validate_schemas:
            left_op_schema: Optional["Schema"] = self.schema()
            right_op_schema: Optional["Schema"] = ds.schema()

            if condition is not None and resolved is None:
                # The schemas couldn't be inferred; resolve against the
                # executed ones.
                resolved = op.resolve_condition(left_op_schema, right_op_schema)
            left_keys, right_keys = tuple(on), tuple(right_on)
            if resolved is not None:
                left_keys += resolved.left_condition_key_columns
                right_keys += resolved.right_condition_key_columns
            Join._validate_schemas(
                left_op_schema, right_op_schema, left_keys, right_keys
            )

        return Dataset._from_parent(self, LogicalPlan(op, self.context))

    @AllToAllAPI
    @PublicAPI(api_group=GGA_API_GROUP)
    def groupby(
        self,
        key: Union[str, List[str], None],
        num_partitions: Optional[int] = None,
    ) -> "GroupedData":
        """Group rows of a :class:`Dataset` according to a column.

        Use this method to transform data based on a
        categorical variable.

        .. tip::

            Grouping hash-shuffles the dataset by key. Under
            ``ShuffleStrategy.SHUFFLE_V2`` the shuffle goes through
            :ref:`disk-based shuffle <disk-based-shuffle>` by default, so it isn't
            bounded by the cluster's aggregate object-store memory. Shuffling
            through the object store instead
            (``ray.data.DataContext.get_current().use_disk_based_hash_shuffle = False``
            or ``RAY_DATA_ENABLE_DISK_SHUFFLE=0``) is deprecated and will be
            removed in Ray 2.64.

        Examples:

            >>> import pandas as pd
            >>> import ray
            >>> def normalize_variety(group: pd.DataFrame) -> pd.DataFrame:
            ...     for feature in group.drop(columns=["variety"]).columns:
            ...         group[feature] = group[feature] / group[feature].abs().max()
            ...     return group
            >>> ds = (
            ...     ray.data.read_parquet("s3://anonymous@ray-example-data/iris.parquet")
            ...     .groupby("variety")
            ...     .map_groups(normalize_variety, batch_format="pandas")
            ... )

        Time complexity: O(dataset size * log(dataset size / parallelism))

        Args:
            key: A column name or list of column names.
                If this is ``None``, place all rows in a single group.

            num_partitions: Number of partitions data will be partitioned into (only
                relevant if hash-shuffling strategy is used). When not set defaults
                to `DataContext.min_parallelism`.

        Returns:
            A lazy :class:`~ray.data.grouped_data.GroupedData`.

        .. seealso::

            :meth:`~ray.data.grouped_data.GroupedData.map_groups`
                Call this method to transform groups of data.
        """
        from ray.data.grouped_data import GroupedData

        # Always allow None since groupby interprets that as grouping all
        # records into a single global group.
        if key is not None:
            # Fetching the schema can trigger execution, so don't fetch it for
            # input validation.
            SortKey(key).validate_schema(self.schema(fetch_if_missing=False))

        if num_partitions is not None and num_partitions <= 0:
            raise ValueError("`num_partitions` must be a positive integer")

        return GroupedData(self, key, num_partitions=num_partitions)

    @AllToAllAPI
    @ConsumptionAPI
    @PublicAPI(api_group=GGA_API_GROUP)
    def unique(self, column: str, ignore_nulls: bool = False) -> List[Any]:
        """List the unique elements in a given column.

        Examples:

            >>> import ray
            >>> ds = ray.data.from_items([1, 2, 3, 2, 3])
            >>> sorted(ds.unique("item"))
            [1, 2, 3]

            This function is very useful for computing labels
            in a machine learning dataset:

            >>> import ray
            >>> ds = ray.data.read_csv("s3://anonymous@ray-example-data/iris.csv")
            >>> sorted(ds.unique("target"))
            [0, 1, 2]

            One common use case is to convert the class labels
            into integers for training and inference:

            >>> classes = {0: 'Setosa', 1: 'Versicolor', 2: 'Virginica'}
            >>> def preprocessor(df, classes):
            ...     df["variety"] = df["target"].map(classes)
            ...     return df
            >>> train_ds = ds.map_batches(
            ...     preprocessor, fn_kwargs={"classes": classes}, batch_format="pandas", batch_size="auto")
            >>> train_ds.sort("sepal length (cm)").take(1)  # Sort to make it deterministic
            [{'sepal length (cm)': 4.3, ..., 'variety': 'Setosa'}]

        Time complexity: O(dataset size / parallelism)

        Args:
            column: The column to collect unique elements over.
            ignore_nulls: If ``True``, ignore null values in the column.

        Returns:
            A list with unique elements in the given column.
        """  # noqa: E501
        ret = self._aggregate_on(Unique, column, ignore_nulls=ignore_nulls)
        return self._aggregate_result(ret) or []

    @AllToAllAPI
    @ConsumptionAPI
    @PublicAPI(api_group=GGA_API_GROUP)
    def aggregate(self, *aggs: AggregateFn) -> Union[Any, Dict[str, Any]]:
        """Aggregate values using one or more functions.

        Use this method to compute metrics like the product of a column.

        Examples:

            >>> import ray
            >>> from ray.data.aggregate import AggregateFn
            >>> ds = ray.data.from_items([{"number": i} for i in range(1, 10)])
            >>> aggregation = AggregateFn(
            ...     init=lambda column: 1,
            ...     # Apply this to each row to produce a partial aggregate result
            ...     accumulate_row=lambda a, row: a * row["number"],
            ...     # Apply this to merge partial aggregate results into a final result
            ...     merge=lambda a1, a2: a1 * a2,
            ...     name="prod"
            ... )
            >>> print(ds.aggregate(aggregation))
            {'prod': 362880}

        Time complexity: O(dataset size / parallelism)

        Args:
            *aggs: :class:`Aggregations <ray.data.aggregate.AggregateFn>` to perform.

        Returns:
            A ``dict`` where each each value is an aggregation for a given column.
        """
        ret = self.groupby(None).aggregate(*aggs).take(1)
        return ret[0] if len(ret) > 0 else None

    @AllToAllAPI
    @ConsumptionAPI
    @PublicAPI(api_group=GGA_API_GROUP)
    def sum(
        self, on: Optional[Union[str, List[str]]] = None, ignore_nulls: bool = True
    ) -> Union[Any, Dict[str, Any]]:
        """Compute the sum of one or more columns.

        Examples:
            >>> import ray
            >>> ray.data.range(100).sum("id")
            4950
            >>> ray.data.from_items([
            ...     {"A": i, "B": i**2}
            ...     for i in range(100)
            ... ]).sum(["A", "B"])
            {'sum(A)': 4950, 'sum(B)': 328350}

        Args:
            on: a column name or a list of column names to aggregate.
            ignore_nulls: Whether to ignore null values. If ``True``, null
                values are ignored when computing the sum. If ``False``,
                when a null value is encountered, the output is ``None``.
                Ray Data considers ``np.nan``, ``None``, and ``pd.NaT`` to be null
                values. Default is ``True``.

        Returns:
            The sum result.

            For different values of ``on``, the return varies:

            - ``on=None``: a dict containing the column-wise sum of all
              columns,
            - ``on="col"``: a scalar representing the sum of all items in
              column ``"col"``,
            - ``on=["col_1", ..., "col_n"]``: an n-column ``dict``
              containing the column-wise sum of the provided columns.

            If the dataset is empty, all values are null. If ``ignore_nulls`` is
            ``False`` and any value is null, then the output is ``None``.
        """
        ret = self._aggregate_on(Sum, on, ignore_nulls=ignore_nulls)
        return self._aggregate_result(ret)

    @AllToAllAPI
    @ConsumptionAPI
    @PublicAPI(api_group=GGA_API_GROUP)
    def min(
        self, on: Optional[Union[str, List[str]]] = None, ignore_nulls: bool = True
    ) -> Union[Any, Dict[str, Any]]:
        """Return the minimum of one or more columns.

        Examples:
            >>> import ray
            >>> ray.data.range(100).min("id")
            0
            >>> ray.data.from_items([
            ...     {"A": i, "B": i**2}
            ...     for i in range(100)
            ... ]).min(["A", "B"])
            {'min(A)': 0, 'min(B)': 0}

        Args:
            on: a column name or a list of column names to aggregate.
            ignore_nulls: Whether to ignore null values. If ``True``, null
                values are ignored when computing the min; if ``False``,
                when a null value is encountered, the output is ``None``.
                This method considers ``np.nan``, ``None``, and ``pd.NaT`` to be null
                values. Default is ``True``.

        Returns:
            The min result.

            For different values of ``on``, the return varies:

            - ``on=None``: an dict containing the column-wise min of
              all columns,
            - ``on="col"``: a scalar representing the min of all items in
              column ``"col"``,
            - ``on=["col_1", ..., "col_n"]``: an n-column dict
              containing the column-wise min of the provided columns.

            If the dataset is empty, all values are null. If ``ignore_nulls`` is
            ``False`` and any value is null, then the output is ``None``.
        """
        ret = self._aggregate_on(Min, on, ignore_nulls=ignore_nulls)
        return self._aggregate_result(ret)

    @AllToAllAPI
    @ConsumptionAPI
    @PublicAPI(api_group=GGA_API_GROUP)
    def max(
        self, on: Optional[Union[str, List[str]]] = None, ignore_nulls: bool = True
    ) -> Union[Any, Dict[str, Any]]:
        """Return the maximum of one or more columns.

        Examples:
            >>> import ray
            >>> ray.data.range(100).max("id")
            99
            >>> ray.data.from_items([
            ...     {"A": i, "B": i**2}
            ...     for i in range(100)
            ... ]).max(["A", "B"])
            {'max(A)': 99, 'max(B)': 9801}

        Args:
            on: a column name or a list of column names to aggregate.
            ignore_nulls: Whether to ignore null values. If ``True``, null
                values are ignored when computing the max; if ``False``,
                when a null value is encountered, the output is ``None``.
                This method considers ``np.nan``, ``None``, and ``pd.NaT`` to be null
                values. Default is ``True``.

        Returns:
            The max result.

            For different values of ``on``, the return varies:

            - ``on=None``: an dict containing the column-wise max of
              all columns,
            - ``on="col"``: a scalar representing the max of all items in
              column ``"col"``,
            - ``on=["col_1", ..., "col_n"]``: an n-column dict
              containing the column-wise max of the provided columns.

            If the dataset is empty, all values are null. If ``ignore_nulls`` is
            ``False`` and any value is null, then the output is ``None``.
        """
        ret = self._aggregate_on(Max, on, ignore_nulls=ignore_nulls)
        return self._aggregate_result(ret)

    @AllToAllAPI
    @ConsumptionAPI
    @PublicAPI(api_group=GGA_API_GROUP)
    def mean(
        self, on: Optional[Union[str, List[str]]] = None, ignore_nulls: bool = True
    ) -> Union[Any, Dict[str, Any]]:
        """Compute the mean of one or more columns.

        Examples:
            >>> import ray
            >>> ray.data.range(100).mean("id")
            49.5
            >>> ray.data.from_items([
            ...     {"A": i, "B": i**2}
            ...     for i in range(100)
            ... ]).mean(["A", "B"])
            {'mean(A)': 49.5, 'mean(B)': 3283.5}

        Args:
            on: a column name or a list of column names to aggregate.
            ignore_nulls: Whether to ignore null values. If ``True``, null
                values are ignored when computing the mean; if ``False``,
                when a null value is encountered, the output is ``None``.
                This method considers ``np.nan``, ``None``, and ``pd.NaT`` to be null
                values. Default is ``True``.

        Returns:
            The mean result.

            For different values of ``on``, the return varies:

            - ``on=None``: an dict containing the column-wise mean of
              all columns,
            - ``on="col"``: a scalar representing the mean of all items in
              column ``"col"``,
            - ``on=["col_1", ..., "col_n"]``: an n-column dict
              containing the column-wise mean of the provided columns.

            If the dataset is empty, all values are null. If ``ignore_nulls`` is
            ``False`` and any value is null, then the output is ``None``.
        """
        ret = self._aggregate_on(Mean, on, ignore_nulls=ignore_nulls)
        return self._aggregate_result(ret)

    @AllToAllAPI
    @ConsumptionAPI
    @PublicAPI(api_group=GGA_API_GROUP)
    def std(
        self,
        on: Optional[Union[str, List[str]]] = None,
        ddof: int = 1,
        ignore_nulls: bool = True,
    ) -> Union[Any, Dict[str, Any]]:
        """Compute the standard deviation of one or more columns.

        .. note::
            This method uses Welford's online method for an accumulator-style
            computation of the standard deviation. This method has
            numerical stability, and is computable in a single pass. This may give
            different (but more accurate) results than NumPy, Pandas, and sklearn, which
            use a less numerically stable two-pass algorithm.
            To learn more, see
            `the Wikapedia article <https://en.wikipedia.org/wiki/Algorithms_for_calculating_variance#Welford's_online_algorithm>`_.

        Examples:
            >>> import ray
            >>> round(ray.data.range(100).std("id", ddof=0), 5)
            28.86607
            >>> result = ray.data.from_items([
            ...     {"A": i, "B": i**2}
            ...     for i in range(100)
            ... ]).std(["A", "B"])
            >>> [(key, round(value, 10)) for key, value in result.items()]
            [('std(A)', 29.0114919759), ('std(B)', 2968.1748039269)]

        Args:
            on: a column name or a list of column names to aggregate.
            ddof: Delta Degrees of Freedom. The divisor used in calculations
                is ``N - ddof``, where ``N`` represents the number of elements.
            ignore_nulls: Whether to ignore null values. If ``True``, null
                values are ignored when computing the std; if ``False``,
                when a null value is encountered, the output is ``None``.
                This method considers ``np.nan``, ``None``, and ``pd.NaT`` to be null
                values. Default is ``True``.

        Returns:
            The standard deviation result.

            For different values of ``on``, the return varies:

            - ``on=None``: an dict containing the column-wise std of
              all columns,
            - ``on="col"``: a scalar representing the std of all items in
              column ``"col"``,
            - ``on=["col_1", ..., "col_n"]``: an n-column dict
              containing the column-wise std of the provided columns.

            If the dataset is empty, all values are null. If ``ignore_nulls`` is
            ``False`` and any value is null, then the output is ``None``.
        """  # noqa: E501
        ret = self._aggregate_on(Std, on, ignore_nulls=ignore_nulls, ddof=ddof)
        return self._aggregate_result(ret)

    @AllToAllAPI
    @ConsumptionAPI
    @PublicAPI(api_group=GGA_API_GROUP, stability="alpha")
    def summary(
        self,
        columns: Optional[List[str]] = None,
        override_dtype_agg_mapping: Optional[
            Dict[DataType, Callable[[str], List[AggregateFnV2]]]
        ] = None,
    ) -> "DatasetSummary":
        """Generate a statistical summary of the dataset, organized by data type.

        This method computes various statistics for different column dtypes:

        - For numerical dtypes (int*, float*, decimal, bool): count, mean, min, max, std, approx_quantile (median), missing%, zero%
        - For string and binary dtypes: count, missing%, approx_top_k (top 10 values)
        - For temporal dtypes (timestamp, date, time, duration): count, min, max, missing%
        - For other dtypes: count, missing%, approx_top_k

        You can customize the aggregations performed for specific data types using the
        `override_dtype_agg_mapping` parameter.

        The summary separates statistics into two tables:
        - Schema-matching stats: Statistics that preserve the original column type (e.g., min/max for integers)
        - Schema-changing stats: Statistics that change the type (e.g., mean converts int to float)

        Examples:
            >>> import ray
            >>> ds = ray.data.from_items([
            ...     {"age": 25, "salary": 50000, "name": "Alice", "city": "NYC"},
            ...     {"age": 30, "salary": 60000, "name": None, "city": "LA"},
            ...     {"age": 0, "salary": None, "name": "Bob", "city": None},
            ... ])
            >>> summary = ds.summary()
            >>> # Get combined pandas DataFrame with all statistics
            >>> summary.to_pandas()  # doctest: +SKIP
                      statistic        age                         city                           name        salary
            0  approx_quantile[0]  25.000000                         None                           None  60000.000000
            1      approx_topk[0]        NaN   {'city': 'LA', 'count': 1}    {'count': 1, 'name': 'Bob'}           NaN
            2      approx_topk[1]        NaN  {'city': 'NYC', 'count': 1}  {'count': 1, 'name': 'Alice'}           NaN
            3               count   3.000000                            3                              3      3.000000
            4                 max  30.000000                          NaN                            NaN  60000.000000
            5                mean  18.333333                         None                           None  55000.000000
            6                 min   0.000000                          NaN                            NaN  50000.000000
            7         missing_pct   0.000000                    33.333333                      33.333333     33.333333
            8                 std  13.123346                         None                           None   5000.000000
            9            zero_pct  33.333333                         None                           None      0.000000

            >>> # Access individual column statistics
            >>> summary.get_column_stats("age")  # doctest: +SKIP
            statistic               value
            0   approx_quantile[0]  25.000000
            1       approx_topk[0]        NaN
            2       approx_topk[1]        NaN
            3                count   3.000000
            4                  max  30.000000
            5                 mean  18.333333
            6                  min   0.000000
            7          missing_pct   0.000000
            8                  std  13.123346
            9            zero_pct  33.333333

            Custom aggregations for specific types:

            >>> from ray.data.datatype import DataType
            >>> from ray.data.aggregate import Sum, Count
            >>> # Override aggregations for int64 columns
            >>> custom_mapping = {
            ...     DataType.int64(): lambda col: [Count(on=col), Sum(on=col)]
            ... }
            >>> summary = ds.summary(override_dtype_agg_mapping=custom_mapping)

        Args:
            columns: Optional list of column names to include in the summary.
                If None, all columns will be included.
            override_dtype_agg_mapping: Optional mapping from DataType to factory
                functions. Each factory function takes a column name and returns a
                list of aggregators for that column. This will be merged with the
                default mapping, with user-provided mappings taking precedence.

        Returns:
            A DatasetSummary object with methods to access statistics and the
            original dataset schema. Use `to_pandas()` to get all statistics
            as a DataFrame, or `get_column_stats(col)` for a specific column
        """
        from ray.data.stats import (
            DatasetSummary,
            _build_summary_table,
            _dtype_aggregators_for_dataset,
            _parse_summary_stats,
        )

        # Compute aggregations
        dtype_aggs = _dtype_aggregators_for_dataset(
            self.schema(),
            columns=columns,
            dtype_agg_mapping=override_dtype_agg_mapping,
        )

        if not dtype_aggs.aggregators:
            raise ValueError(
                "summary() requires at least one column with a supported type. "
                f"Columns provided: {columns if columns is not None else 'all'}. "
                "Check that the specified columns exist and have supported types "
                "(numeric, string, binary, or temporal). Columns with None or "
                "object types are skipped."
            )

        aggs_dataset = self.groupby(None).aggregate(*dtype_aggs.aggregators)
        agg_result = aggs_dataset.take(1)[0]

        # Separate statistics by whether they preserve original column types
        original_schema = self.schema().base_schema
        agg_schema = aggs_dataset.schema().base_schema
        (
            schema_matching_stats,
            schema_changing_stats,
            all_columns,
        ) = _parse_summary_stats(
            agg_result, original_schema, agg_schema, dtype_aggs.aggregators
        )

        # Build PyArrow tables
        schema_matching_table = _build_summary_table(
            schema_matching_stats, all_columns, original_schema, preserve_types=True
        )
        schema_changing_table = _build_summary_table(
            schema_changing_stats, all_columns, original_schema, preserve_types=False
        )

        return DatasetSummary(
            _stats_matching_column_dtype=schema_matching_table,
            _stats_mismatching_column_dtype=schema_changing_table,
            dataset_schema=original_schema,
            columns=list(all_columns),
        )

    @AllToAllAPI
    @PublicAPI(api_group=SSR_API_GROUP)
    def sort(
        self,
        key: Union[str, List[str]],
        descending: Union[bool, List[bool]] = False,
        boundaries: Optional[List[Union[int, float]]] = None,
    ) -> "Dataset":
        """Sort the dataset by the specified one or more key columns.
        The `key` parameter must be specified (i.e., it cannot be `None`).

        .. note::
            If provided, the `boundaries` parameter can only be used to partition
            the first sort key.

        Examples:
            >>> import ray
            >>> ds = ray.data.range(15)
            >>> ds = ds.sort("id", descending=False, boundaries=[5, 10])
            >>> for df in ray.get(ds.to_pandas_refs()):
            ...     print(df)
               id
            0   0
            1   1
            2   2
            3   3
            4   4
               id
            0   5
            1   6
            2   7
            3   8
            4   9
               id
            0  10
            1  11
            2  12
            3  13
            4  14

        Time complexity: O(dataset size * log(dataset size / parallelism))

        Args:
            key: The column or a list of columns to sort by.
            descending: Whether to sort in descending order. Must be a boolean or a list
                of booleans matching the number of the columns.
            boundaries: The list of values based on which to repartition the dataset.
                For example, if the input boundary is [10,20], rows with values less
                than 10 will be divided into the first block, rows with values greater
                than or equal to 10 and less than 20 will be divided into the
                second block, and rows with values greater than or equal to 20
                will be divided into the third block. If not provided, the
                boundaries will be sampled from the input blocks. This feature
                only supports numeric columns right now.

        Returns:
            A new, sorted :class:`Dataset`.

        Raises:
            ``ValueError``: if the sort key is None.
        """
        if key is None:
            raise ValueError("The 'key' parameter cannot be None for sorting.")
        sort_key = SortKey(key, descending, boundaries)
        op = Sort(
            sort_key=sort_key,
            input_dependencies=[self._logical_plan.dag],
        )
        logical_plan = LogicalPlan(op, self.context)
        return Dataset._from_parent(self, logical_plan)

    @Deprecated(
        message=(
            "`Dataset.zip` is deprecated and will be removed in Ray 2.64. Use `join` "
            "on a shared key instead. `zip` relies on deterministic ordering for "
            "correctness, which Ray Data doesn't guarantee by default."
        ),
        warning=True,
    )
    def zip(self, *other: "Dataset") -> "Dataset":
        """Zip the columns of this dataset with the columns of another.

        The datasets must have the same number of rows. Their column sets are
        merged, and any duplicate column names are disambiguated with suffixes like
        ``"_1"``.

        .. note::
            The smaller of the two datasets is repartitioned to align the number
            of rows per block with the larger dataset.

        .. note::
            Zipped datasets aren't lineage-serializable. As a result, they can't be used
            as a tunable hyperparameter in Ray Tune.

        Examples:
            >>> import ray
            >>> ds1 = ray.data.range(5)
            >>> ds2 = ray.data.range(5)
            >>> ds3 = ray.data.range(5)
            >>> ds1.zip(ds2, ds3).take_batch()
            {'id': array([0, 1, 2, 3, 4]), 'id_1': array([0, 1, 2, 3, 4]), 'id_2': array([0, 1, 2, 3, 4])}

        Args:
            *other: The datasets to combine with this one. The datasets
                must have the same row count as this dataset, otherwise the
                ValueError is raised.

        Returns:
            A :class:`Dataset` containing the columns of the second dataset
            concatenated horizontally with the columns of the first dataset,
            with duplicate column names disambiguated with suffixes like ``"_1"``.

        Raises:
            ValueError: If the datasets have different row counts.
        """
        op = Zip(
            [self._logical_plan.dag] + [other._logical_plan.dag for other in other]
        )
        logical_plan = LogicalPlan(op, self.context)
        return Dataset._from_parent(self, logical_plan)

    @PublicAPI(api_group=BT_API_GROUP)
    def limit(self, limit: int) -> "Dataset":
        """Truncate the dataset to the first ``limit`` rows.

        Unlike :meth:`~Dataset.take`, this method doesn't move data to the caller's
        machine. Instead, it returns a new :class:`Dataset` pointing to the truncated
        distributed data.

        Examples:
            >>> import ray
            >>> ds = ray.data.range(1000)
            >>> ds.limit(5).count()
            5

        Time complexity: O(limit specified)

        Args:
            limit: The size of the dataset to truncate to.

        Returns:
            The truncated dataset.
        """
        op = Limit(limit=limit, input_dependencies=[self._logical_plan.dag])
        logical_plan = LogicalPlan(op, self.context)
        return Dataset._from_parent(self, logical_plan)

    @ConsumptionAPI
    @PublicAPI(api_group=CD_API_GROUP)
    def take_batch(
        self, batch_size: int = 20, *, batch_format: Optional[str] = "default"
    ) -> DataBatch:
        """Return up to ``batch_size`` rows from the :class:`Dataset` in a batch.

        Ray Data represents batches as NumPy arrays or pandas DataFrames. You can
        configure the batch type by specifying ``batch_format``.

        This method is useful for inspecting inputs to :meth:`~Dataset.map_batches`.

        .. warning::

            :meth:`~Dataset.take_batch` moves up to ``batch_size`` rows to the caller's
            machine. If ``batch_size`` is large, this method can cause an `
            ``OutOfMemory`` error on the caller.

        Examples:

            >>> import ray
            >>> ds = ray.data.range(100)
            >>> ds.take_batch(5)
            {'id': array([0, 1, 2, 3, 4])}

        Time complexity: O(batch_size specified)

        Args:
            batch_size: The maximum number of rows to return.
            batch_format: If ``"default"`` or ``"numpy"``, batches are
                ``Dict[str, numpy.ndarray]``. If ``"pandas"``, batches are
                ``pandas.DataFrame``. If ``"pyarrow"``, batches are
                ``pyarrow.Table``. If ``"cudf"`` [Experimental], batches are
                ``cudf.DataFrame``.

        Returns:
            A batch of up to ``batch_size`` rows from the dataset.

        Raises:
            ``ValueError``: if the dataset is empty.
        """
        batch_format = _apply_batch_format(batch_format)
        limited_ds = self.limit(batch_size)

        try:
            res = next(
                iter(
                    limited_ds.iter_batches(
                        batch_size=batch_size,
                        prefetch_batches=0,
                        batch_format=batch_format,
                    )
                )
            )
        except StopIteration:
            raise ValueError("The dataset is empty.")
        self._synchronize_progress_bar()

        # Save the computed stats to the original dataset.
        self._cache.set_stats(limited_ds._raw_stats())
        return res

    @ConsumptionAPI
    @PublicAPI(api_group=CD_API_GROUP)
    def take(self, limit: int = 20) -> List[Dict[str, Any]]:
        """Return up to ``limit`` rows from the :class:`Dataset`.

        This method is useful for inspecting data.

        .. warning::

            :meth:`~Dataset.take` moves up to ``limit`` rows to the caller's machine. If
            ``limit`` is large, this method can cause an ``OutOfMemory`` error on the
            caller.

        Examples:

            >>> import ray
            >>> ds = ray.data.range(100)
            >>> ds.take(3)
            [{'id': 0}, {'id': 1}, {'id': 2}]

        Time complexity: O(limit specified)

        Args:
            limit: The maximum number of rows to return.

        Returns:
            A list of up to ``limit`` rows from the dataset.

        .. seealso::

            :meth:`~Dataset.take_all`
                Call this method to return all rows.
        """
        if ray.util.log_once("dataset_take"):
            logger.info(
                "Tip: Use `take_batch()` instead of `take() / show()` to return "
                "records in pandas or numpy batch format."
            )
        output = []

        limited_ds = self.limit(limit)
        for row in limited_ds.iter_rows():
            output.append(row)
            if len(output) >= limit:
                break
        self._synchronize_progress_bar()

        # Save the computed stats to the original dataset.
        self._cache.set_stats(limited_ds._raw_stats())
        return output

    @ConsumptionAPI
    @PublicAPI(api_group=CD_API_GROUP)
    def take_all(self, limit: Optional[int] = None) -> List[Dict[str, Any]]:
        """Return all of the rows in this :class:`Dataset`.

        This method is useful for inspecting small datasets.

        .. warning::

            :meth:`~Dataset.take_all` moves the entire dataset to the caller's
            machine. If the dataset is large, this method can cause an
            ``OutOfMemory`` error on the caller.

        Examples:
            >>> import ray
            >>> ds = ray.data.range(5)
            >>> ds.take_all()
            [{'id': 0}, {'id': 1}, {'id': 2}, {'id': 3}, {'id': 4}]

        Time complexity: O(dataset size)

        Args:
            limit: Raise an error if the size exceeds the specified limit.

        Returns:
            A list of all the rows in the dataset.

        .. seealso::

            :meth:`~Dataset.take`
                Call this method to return a specific number of rows.
        """
        output = []
        for row in self.iter_rows():
            output.append(row)
            if limit is not None and len(output) > limit:
                raise ValueError(
                    f"The dataset has more than the given limit of {limit} records."
                )
        self._synchronize_progress_bar()
        return output

    @ConsumptionAPI
    @PublicAPI(api_group=CD_API_GROUP)
    def show(self, limit: int = 20) -> None:
        """Print up to the given number of rows from the :class:`Dataset`.

        This method is useful for inspecting data.

        Examples:

            >>> import ray
            >>> ds = ray.data.range(100)
            >>> ds.show(3)
            {'id': 0}
            {'id': 1}
            {'id': 2}

        Time complexity: O(limit specified)

        Args:
            limit: The maximum number of row to print.

        .. seealso::

            :meth:`~Dataset.take`
                Call this method to get (not print) a given number of rows.
        """
        for row in self.take(limit):
            print(row)

    @ConsumptionAPI(
        if_more_than_read=True,
        datasource_metadata="row count",
        pattern="Examples:",
    )
    @PublicAPI(api_group=IM_API_GROUP)
    def count(self) -> int:
        """Count the number of rows in the dataset.

        For Datasets which only read Parquet files (created with
        :meth:`~ray.data.read_parquet`), this method reads the file metadata to
        efficiently count the number of rows without reading in the entire data.
        A plain read with ``merge_schema=True`` may use row counts recorded
        during planning; files changed or removed afterwards may not be reflected.

        Examples:
            >>> import ray
            >>> ds = ray.data.range(10)
            >>> ds.count()
            10

        Returns:
            The number of records in the dataset.
        """
        # Handle empty dataset.
        if self._logical_plan.initial_num_blocks() == 0:
            return 0

        # For parquet, we can return the count directly from metadata.
        meta_count = self._meta_count()
        if meta_count is not None:
            return meta_count

        from ray.data._internal.logical.operators.read_operator import (
            ListFiles,
            ReadFiles,
        )

        read = self._logical_plan.dag
        if (
            isinstance(read, ReadFiles)
            and read.planned_num_rows is not None
            and read.block_udf is None
            and self.context.checkpoint_config is None
            and read.scanner.metadata_row_count_is_exact()
            and read.get_projection_map() is None
            and isinstance(read.input_dependencies[0], ListFiles)
        ):
            listing = read.input_dependencies[0]
            if (
                listing.partition_filter is None
                and listing.predicate is None
                and listing.limit is None
                and listing.partition_pruner is None
                and listing.projected_columns is None
            ):
                return read.planned_num_rows

        # NOTE: Project the dataset to avoid the need to carry actual
        #       data when we're only interested in the total count
        count_op = Count(
            input_dependencies=[
                Project(exprs=[], input_dependencies=[self._logical_plan.dag])
            ]
        )
        logical_plan = LogicalPlan(count_op, self.context)
        count_ds = Dataset._from_parent(self, logical_plan)

        count = 0
        for batch in count_ds.iter_batches(batch_size=None):
            assert Count.COLUMN_NAME in batch, (
                "Outputs from the 'Count' logical operator should contain a column "
                f"named '{Count.COLUMN_NAME}'"
            )
            count += batch[Count.COLUMN_NAME].sum()
        # Explicitly cast to int to avoid returning `np.int64`, which is the result
        # from calculating `sum()` from numpy batches.
        return int(count)

    def _base_schema(
        self, fetch_if_missing: bool = True
    ) -> Optional[Union[type, "pyarrow.lib.Schema"]]:
        """Gets the underlying raw schema value not wrapped in Schema class."""
        config = self._logical_plan.context.checkpoint_config
        generated_id = config.generated_id_column if config is not None else None
        base_schema = self._cache.get_schema(
            self._logical_plan.dag, generated_id=generated_id
        )
        if base_schema is None:
            base_schema = self._logical_plan.dag.infer_schema()

        # ``BindGeneratedIdColumn`` adds the configured generated ID column
        # when the plan is optimized for execution, possibly after this
        # dataset was built (Ray Train sets ``checkpoint_config`` on built
        # datasets). Re-infer over the bound plan when the column is missing
        # from the current answer, so the schema matches the rows execution
        # produces — also when the schema was cached before the config was
        # set.
        schema_names = getattr(base_schema, "names", None)
        if generated_id is not None and (
            schema_names is None or generated_id not in schema_names
        ):
            # Lazy import: the rules package imports back into ``ray.data``.
            from ray.data._internal.logical.rules.bind_generated_id_column import (
                BindGeneratedIdColumn,
            )

            bound_plan = BindGeneratedIdColumn().apply(self._logical_plan)
            if bound_plan is not self._logical_plan:
                bound_schema = bound_plan.dag.infer_schema()
                # ``None`` when an op erases the schema (e.g. a UDF). The
                # current answer may come from executed blocks and is the
                # best one available; never trade a known schema for None.
                if bound_schema is not None:
                    base_schema = bound_schema

        if base_schema is None and fetch_if_missing:
            # Lazily execute only the first block to minimize computation.
            # We achieve this by appending a Limit[1] operation to a copy of
            # this plan, which we then execute to get its schema.
            dag = self._logical_plan.dag
            if isinstance(dag, StreamingSplit):
                # Unwrap StreamingSplit since it is a terminal operator
                # that cannot be wrapped into other ops like Limit.
                dag = dag.input_dependencies[0]
                limited_ds = Dataset(
                    LogicalPlan(dag, self.context),
                    self.context,
                    DatasetStats(metadata={}, parent=None),
                ).limit(1)
            else:
                limited_ds = self.limit(1)
            iter_ref_bundles, _, executor = limited_ds._execute_to_iterator()
            if executor is not None:
                # Make sure executor is fully shutdown upon exiting
                with executor:
                    base_schema = _take_first_non_empty_schema(
                        bundle.schema for bundle in iter_ref_bundles
                    )
        if base_schema is not None:
            self._cache.set_schema(
                self._logical_plan.dag, base_schema, generated_id=generated_id
            )
        return base_schema

    @ConsumptionAPI(
        if_more_than_read=True,
        datasource_metadata="schema",
        extra_condition="or if ``fetch_if_missing=True`` (the default)",
        pattern="Time complexity:",
    )
    @PublicAPI(api_group=IM_API_GROUP)
    def schema(self, fetch_if_missing: bool = True) -> Optional["Schema"]:
        """Return the schema of the dataset.

        Examples:
            >>> import ray
            >>> ds = ray.data.range(10)
            >>> ds.schema()
            Column  Type
            ------  ----
            id      int64

        Time complexity: O(1)

        Args:
            fetch_if_missing: If True, synchronously fetch the schema if it's
                not known. If False, None is returned if the schema is not known.
                Default is True.

        Returns:
            The :class:`ray.data.Schema` class of the records, or None if the
            schema is not known and fetch_if_missing is False.
        """
        base_schema = self._base_schema(fetch_if_missing=fetch_if_missing)
        if base_schema is not None:
            return Schema(base_schema, data_context=self.context)
        return None

    @ConsumptionAPI(
        if_more_than_read=True,
        datasource_metadata="schema",
        extra_condition="or if ``fetch_if_missing=True`` (the default)",
        pattern="Time complexity:",
    )
    @PublicAPI(api_group=IM_API_GROUP)
    def columns(self, fetch_if_missing: bool = True) -> Optional[List[str]]:
        """Returns the columns of this Dataset.

        Time complexity: O(1)

        Example:
            >>> import ray
            >>> # Create dataset from synthetic data.
            >>> ds = ray.data.range(1000)
            >>> ds.columns()
            ['id']

        Args:
            fetch_if_missing: If True, synchronously fetch the column names from the
                schema if it's not known. If False, None is returned if the schema is
                not known. Default is True.

        Returns:
            A list of the column names for this Dataset or None if schema is not known
            and `fetch_if_missing` is False.

        """
        schema = self.schema(fetch_if_missing=fetch_if_missing)
        if schema is not None:
            return schema.names
        return None

    @PublicAPI(api_group=IM_API_GROUP)
    def num_blocks(self) -> int:
        """Return the number of blocks of this :class:`Dataset`.

        This method is only implemented for :class:`~ray.data.MaterializedDataset`,
        since the number of blocks may dynamically change during execution.
        For instance, during read and transform operations, Ray Data may dynamically
        adjust the number of blocks to respect memory limits, increasing the
        number of blocks at runtime.

        Returns:
            The number of blocks of this :class:`Dataset`.
        """
        raise NotImplementedError(
            "Number of blocks is only available for `MaterializedDataset`,"
            "because the number of blocks may dynamically change during execution."
            "Call `ds.materialize()` to get a `MaterializedDataset`."
        )

    @ConsumptionAPI
    @PublicAPI(api_group=IM_API_GROUP)
    def size_bytes(self) -> int:
        """Return the in-memory size of the dataset.

        Examples:
            >>> import ray
            >>> ds = ray.data.range(10)
            >>> ds.size_bytes()
            80

        Returns:
            The in-memory size of the dataset in bytes.
        """
        # If the size is known from metadata, return it.
        if self._logical_plan.dag.infer_metadata().size_bytes is not None:
            return self._logical_plan.dag.infer_metadata().size_bytes

        cached = self._cache.get_size_bytes(self._logical_plan.dag)
        if cached is not None:
            return cached
        return self._execute().size_bytes()

    @ConsumptionAPI
    @PublicAPI(api_group=IM_API_GROUP)
    def input_files(self) -> List[str]:
        """Return the list of input files for the dataset.

        Examples:
            >>> import ray
            >>> ds = ray.data.read_binary_files(
            ...     "s3://anonymous@ray-example-data/pdf-sample_0.pdf"
            ... )
            >>> ds.input_files()
            ['ray-example-data/pdf-sample_0.pdf']

        Returns:
            The list of input files used to create the dataset, or an empty
            list if the input files is not known.
        """
        return self._logical_plan.input_files() or []

    @ConsumptionAPI
    @PublicAPI(api_group=IOC_API_GROUP)
    def write_parquet(
        self,
        path: str,
        *,
        partition_cols: Optional[List[str]] = None,
        filesystem: Optional["pyarrow.fs.FileSystem"] = None,
        catalog: Optional["Catalog"] = None,
        try_create_dir: bool = True,
        arrow_open_stream_args: Optional[Dict[str, Any]] = None,
        filename_provider: Optional[FilenameProvider] = None,
        arrow_parquet_args_fn: Optional[Callable[[], Dict[str, Any]]] = None,
        min_rows_per_file: Optional[int] = None,
        max_rows_per_file: Optional[int] = None,
        min_bytes_per_file: Optional[int] = None,
        ray_remote_args: Optional[Dict[str, Any]] = None,
        concurrency: Optional[int] = None,
        num_rows_per_file: Optional[int] = None,
        mode: SaveMode = SaveMode.APPEND,
        **arrow_parquet_args,
    ) -> None:
        """Writes the :class:`~ray.data.Dataset` to parquet files under the provided ``path``.

        The number of files is determined by the number of blocks in the dataset.
        To control the number of blocks, call
        :meth:`~ray.data.Dataset.repartition`.

        If pyarrow can't represent your data, this method errors.

        By default, the format of the output files is ``{uuid}_{block_idx}.parquet``,
        where ``uuid`` is a unique id for the dataset. To modify this behavior,
        implement a custom :class:`~ray.data.datasource.FilenameProvider` and pass it in
        as the ``filename_provider`` argument.

        Examples:
            >>> import ray
            >>> ds = ray.data.range(100)
            >>> ds.write_parquet("local:///tmp/data/")

        Time complexity: O(dataset size / parallelism)

        Args:
            path: The path to the destination root directory, where
                parquet files are written to.
            partition_cols: Column names by which to partition the dataset.
                Files are writted in Hive partition style.
            filesystem: The pyarrow filesystem implementation to write to.
                These filesystems are specified in the
                `pyarrow docs <https://arrow.apache.org/docs\
                /python/api/filesystems.html#filesystem-implementations>`_.
                Specify this if you need to provide specific configurations to the
                filesystem. By default, the filesystem is automatically selected based
                on the scheme of the paths. For example, if the path begins with
                ``s3://``, the ``S3FileSystem`` is used.
            catalog: An optional :class:`~ray.data.Catalog` (e.g.
                :class:`~ray.data.DatabricksUnityCatalog`). When provided, ``path``
                is interpreted as a catalog table identifier (e.g.
                ``"catalog.schema.table"``) rather than a filesystem path, and the
                catalog resolves the physical write location and write credentials.
                If both ``filesystem`` and ``catalog`` are given, the
                catalog-resolved filesystem takes precedence.
            try_create_dir: If ``True``, attempts to create all directories in the
                destination path. Does nothing if all directories already
                exist. Defaults to ``True``.
            arrow_open_stream_args: kwargs passed to
                `pyarrow.fs.FileSystem.open_output_stream <https://arrow.apache.org\
                /docs/python/generated/pyarrow.fs.FileSystem.html\
                #pyarrow.fs.FileSystem.open_output_stream>`_, which is used when
                opening the file to write to.
            filename_provider: A :class:`~ray.data.datasource.FilenameProvider`
                implementation. Use this parameter to customize what your filenames
                look like. The filename is expected to be templatized with `{i}`
                to ensure unique filenames when writing multiple files. If it's not
                templatized, Ray Data will add `{i}` to the filename to ensure
                compatibility with the pyarrow `write_dataset <https://arrow.apache.org/docs/python/generated/pyarrow.dataset.write_dataset.html>`_.
            arrow_parquet_args_fn: Callable that returns a dictionary of write
                arguments that are provided to `pyarrow.parquet.ParquetWriter() <https:/\
                    /arrow.apache.org/docs/python/generated/\
                        pyarrow.parquet.ParquetWriter.html>`_
                when writing each block to a file. Overrides
                any duplicate keys from ``arrow_parquet_args``. Use this argument
                instead of ``arrow_parquet_args`` if any of your write arguments
                can't pickled, or if you'd like to lazily resolve the write
                arguments for each dataset block. See the note below for more details.
            min_rows_per_file: [Experimental] The target minimum number of rows to write
                to each file. If ``None``, Ray Data writes a system-chosen number of
                rows to each file. If the number of rows per block is larger than the
                specified value, Ray Data writes the number of rows per block to each file.
                The specified value is a hint, not a strict limit. Ray Data
                might write more or fewer rows to each file. Using this option with
                non-empty ``partition_cols`` is deprecated and will no longer be
                supported after February 2027. Use
                :meth:`~ray.data.Dataset.repartition` with the same partition columns,
                an explicit ``num_blocks``, and ``max_rows_per_file`` instead. When the
                rows for each partition are in a single block, removing
                ``min_rows_per_file`` doesn't change the output layout.
            max_rows_per_file: [Experimental] The target maximum number of rows to write
                to each file. If ``None``, Ray Data writes a system-chosen number of
                rows to each file. If the number of rows per block is smaller than the
                specified value, Ray Data writes the number of rows per block to each file.
                The specified value is a hint, not a strict limit. Ray Data
                might write more or fewer rows to each file. If both ``min_rows_per_file``
                and ``max_rows_per_file`` are specified, ``max_rows_per_file`` takes
                precedence when they cannot both be satisfied.
            min_bytes_per_file: [Experimental] The minimum in-memory size, in bytes,
                of input blocks to combine for each write. This must be a positive
                integer. Ray Data combines small input blocks until their total
                in-memory size reaches this value. Note that
                since this is compared against the uncompressed in-memory size, the
                resulting on-disk files will typically be much smaller than this value
                due to Parquet compression and encoding. Ray Data doesn't split blocks
                or write inputs that exceed this value, so output files can be larger.
                Partitioning can also cause actual file sizes to differ. Operator
                fusion is disabled when this parameter is set. You can't use this
                parameter with ``min_rows_per_file``, ``max_rows_per_file``, or
                ``num_rows_per_file``.
            ray_remote_args: Kwargs passed to :func:`ray.remote` in the write tasks.
            concurrency: The maximum number of Ray tasks to run concurrently. Set this
                to control number of tasks to run concurrently. This doesn't change the
                total number of tasks run. By default, concurrency is dynamically
                decided based on the available resources.
            num_rows_per_file: [Deprecated] Use min_rows_per_file instead.
            mode: Determines how to handle existing files. Valid modes are "overwrite", "error",
                "ignore", "append". Defaults to "append".
                NOTE: This method isn't atomic. "Overwrite" first deletes all the data
                before writing to `path`.
            **arrow_parquet_args: Options to pass to
                `pyarrow.parquet.ParquetWriter() <https:/\
                    /arrow.apache.org/docs/python/generated/\
                        pyarrow.parquet.ParquetWriter.html>`_, which is used to write
                out each block to a file. See `arrow_parquet_args_fn` for more detail.

        .. note::

            When using `arrow_parquet_args` or `arrow_parquet_args_fn` to pass extra
            options to pyarrow, there are some special cases:

            - `partitioning_flavor`: if it's not provided, default is "hive" in Ray Data.
              Otherwise, it follows pyarrow's behavior: `None` for pyarrow's DirectoryPartitioning,
              "hive" for HivePartitioning, and "filename" for FilenamePartitioning.
              See `pyarrow.dataset.partitioning` <https://arrow.apache.org/docs/python/generated/pyarrow.dataset.partitioning.html>_.
            - `row_group_size`: if provided, it's passed to
              `pyarrow.parquet.ParquetWriter.write_table() <https:/\
                  /arrow.apache.org/docs/python/generated/pyarrow\
                      .parquet.ParquetWriter.html\
                      #pyarrow.parquet.ParquetWriter.write_table>`_.

        """  # noqa: E501
        if arrow_parquet_args_fn is None:
            arrow_parquet_args_fn = lambda: {}  # noqa: E731

        if catalog is not None:
            from ray.data.catalog import CatalogAccessMode, ReaderFormat

            # A catalog resolves a pre-existing, credential-vended location, so
            # directory creation is both unnecessary and unsupported: it requires
            # bucket-level permissions the vended (prefix-scoped) credentials
            # typically lack.
            if try_create_dir:
                raise ValueError(
                    "`try_create_dir` is not supported when writing through a "
                    "`catalog`. The catalog resolves an existing location with "
                    "vended credentials, and directory creation on object storage "
                    "needs bucket-level access that the credentials may not have."
                )

            resolved = catalog.resolve(
                path, reader=ReaderFormat.PARQUET, mode=CatalogAccessMode.WRITE
            )
            path = resolved.path
            if resolved.filesystem is not None:
                if filesystem is not None:
                    raise ValueError(
                        "`filesystem` cannot be specified with `catalog`. The "
                        "`catalog` will resolve the `filesystem` with appropriate "
                        "credentials automatically."
                    )
                filesystem = resolved.filesystem

        _validate_min_bytes_per_file_args(
            min_bytes_per_file=min_bytes_per_file,
            num_rows_per_file=num_rows_per_file,
            min_rows_per_file=min_rows_per_file,
            max_rows_per_file=max_rows_per_file,
        )
        effective_min_rows, effective_max_rows = _validate_rows_per_file_args(
            num_rows_per_file=num_rows_per_file,
            min_rows_per_file=min_rows_per_file,
            max_rows_per_file=max_rows_per_file,
        )

        datasink = ParquetDatasink(
            path,
            partition_cols=partition_cols,
            arrow_parquet_args_fn=arrow_parquet_args_fn,
            arrow_parquet_args=arrow_parquet_args,
            min_rows_per_file=effective_min_rows,
            max_rows_per_file=effective_max_rows,
            min_bytes_per_file=min_bytes_per_file,
            filesystem=filesystem,
            try_create_dir=try_create_dir,
            open_stream_args=arrow_open_stream_args,
            filename_provider=filename_provider,
            dataset_uuid=self._uuid,
            mode=mode,
        )
        self.write_datasink(
            datasink,
            ray_remote_args=ray_remote_args,
            concurrency=concurrency,
        )

    @ConsumptionAPI
    @PublicAPI(api_group=IOC_API_GROUP)
    def write_json(
        self,
        path: str,
        *,
        filesystem: Optional["pyarrow.fs.FileSystem"] = None,
        try_create_dir: bool = True,
        arrow_open_stream_args: Optional[Dict[str, Any]] = None,
        filename_provider: Optional[FilenameProvider] = None,
        pandas_json_args_fn: Optional[Callable[[], Dict[str, Any]]] = None,
        min_rows_per_file: Optional[int] = None,
        ray_remote_args: Optional[Dict[str, Any]] = None,
        concurrency: Optional[int] = None,
        num_rows_per_file: Optional[int] = None,
        mode: SaveMode = SaveMode.APPEND,
        **pandas_json_args,
    ) -> None:
        """Writes the :class:`~ray.data.Dataset` to JSON and JSONL files.

        The number of files is determined by the number of blocks in the dataset.
        To control the number of number of blocks, call
        :meth:`~ray.data.Dataset.repartition`.

        This method is only supported for datasets with records that are convertible to
        pandas dataframes.

        By default, the format of the output files is ``{uuid}_{block_idx}.json``,
        where ``uuid`` is a unique id for the dataset. To modify this behavior,
        implement a custom :class:`~ray.data.datasource.FilenameProvider` and pass it in
        as the ``filename_provider`` argument.

        Examples:
            Write the dataset as JSON file to a local directory.

            >>> import ray
            >>> import pandas as pd
            >>> ds = ray.data.from_pandas([pd.DataFrame({"one": [1], "two": ["a"]})])
            >>> ds.write_json("local:///tmp/data")

            Write the dataset as JSONL files to a local directory.

            >>> ds = ray.data.read_json("s3://anonymous@ray-example-data/train.jsonl")
            >>> ds.write_json("local:///tmp/data")

        Time complexity: O(dataset size / parallelism)

        Args:
            path: The path to the destination root directory, where
                the JSON files are written to.
            filesystem: The pyarrow filesystem implementation to write to.
                These filesystems are specified in the
                `pyarrow docs <https://arrow.apache.org/docs\
                /python/api/filesystems.html#filesystem-implementations>`_.
                Specify this if you need to provide specific configurations to the
                filesystem. By default, the filesystem is automatically selected based
                on the scheme of the paths. For example, if the path begins with
                ``s3://``, the ``S3FileSystem`` is used.
            try_create_dir: If ``True``, attempts to create all directories in the
                destination path. Does nothing if all directories already
                exist. Defaults to ``True``.
            arrow_open_stream_args: kwargs passed to
                `pyarrow.fs.FileSystem.open_output_stream <https://arrow.apache.org\
                /docs/python/generated/pyarrow.fs.FileSystem.html\
                #pyarrow.fs.FileSystem.open_output_stream>`_, which is used when
                opening the file to write to.
            filename_provider: A :class:`~ray.data.datasource.FilenameProvider`
                implementation. Use this parameter to customize what your filenames
                look like.
            pandas_json_args_fn: Callable that returns a dictionary of write
                arguments that are provided to
                `pandas.DataFrame.to_json() <https://pandas.pydata.org/docs/reference/\
                    api/pandas.DataFrame.to_json.html>`_
                when writing each block to a file. Overrides
                any duplicate keys from ``pandas_json_args``. Use this parameter
                instead of ``pandas_json_args`` if any of your write arguments
                can't be pickled, or if you'd like to lazily resolve the write
                arguments for each dataset block.
            min_rows_per_file: [Experimental] The target minimum number of rows to write
                to each file. If ``None``, Ray Data writes a system-chosen number of
                rows to each file. If the number of rows per block is larger than the
                specified value, Ray Data writes the number of rows per block to each file.
                The specified value is a hint, not a strict limit. Ray Data
                might write more or fewer rows to each file.
            ray_remote_args: kwargs passed to :func:`ray.remote` in the write tasks.
            concurrency: The maximum number of Ray tasks to run concurrently. Set this
                to control number of tasks to run concurrently. This doesn't change the
                total number of tasks run. By default, concurrency is dynamically
                decided based on the available resources.
            num_rows_per_file: Deprecated. Use ``min_rows_per_file`` instead.
            mode: Determines how to handle existing files. Valid modes are "overwrite", "error",
                "ignore", "append". Defaults to "append".
                NOTE: This method isn't atomic. "Overwrite" first deletes all the data
                before writing to `path`.
            **pandas_json_args: These args are passed to
                `pandas.DataFrame.to_json() <https://pandas.pydata.org/docs/reference/\
                    api/pandas.DataFrame.to_json.html>`_,
                which is used under the hood to write out each
                :class:`~ray.data.Dataset` block. These
                are dict(orient="records", lines=True) by default.
        """
        if pandas_json_args_fn is None:
            pandas_json_args_fn = lambda: {}  # noqa: E731

        effective_min_rows, _ = _validate_rows_per_file_args(
            num_rows_per_file=num_rows_per_file, min_rows_per_file=min_rows_per_file
        )

        datasink = JSONDatasink(
            path,
            pandas_json_args_fn=pandas_json_args_fn,
            pandas_json_args=pandas_json_args,
            min_rows_per_file=effective_min_rows,
            filesystem=filesystem,
            try_create_dir=try_create_dir,
            open_stream_args=arrow_open_stream_args,
            filename_provider=filename_provider,
            dataset_uuid=self._uuid,
            mode=mode,
        )
        self.write_datasink(
            datasink,
            ray_remote_args=ray_remote_args,
            concurrency=concurrency,
        )

    @ConsumptionAPI
    @PublicAPI(stability="alpha", api_group=IOC_API_GROUP)
    def write_iceberg(
        self,
        table_identifier: str,
        catalog_kwargs: Optional[Dict[str, Any]] = None,
        catalog: Optional["Catalog"] = None,
        snapshot_properties: Optional[Dict[str, str]] = None,
        mode: "SaveMode" = SaveMode.APPEND,
        overwrite_filter: Optional["Expr"] = None,
        upsert_kwargs: Optional[Dict[str, Any]] = None,
        overwrite_kwargs: Optional[Dict[str, Any]] = None,
        ray_remote_args: Optional[Dict[str, Any]] = None,
        concurrency: Optional[int] = None,
    ) -> None:
        """Writes the :class:`~ray.data.Dataset` to an Iceberg table.

        .. tip::
            For more details on PyIceberg, see
            - URI: https://py.iceberg.apache.org/

        Examples:
            >>> import ray  # doctest: +SKIP_EXAMPLE
            >>> import pandas as pd
            >>> from ray.data import SaveMode
            >>> from ray.data.expressions import col
            >>> # Basic append (default behavior)
            >>> docs = [{"id": i, "title": f"Doc {i}"} for i in range(4)]
            >>> ds = ray.data.from_pandas(pd.DataFrame(docs))
            >>> ds.write_iceberg(
            ...     table_identifier="db_name.table_name",
            ...     catalog_kwargs={"name": "default", "type": "sql"}
            ... )
            >>> # Schema evolution is automatic - new columns are added automatically
            >>> enriched_docs = [{"id": i, "title": f"Doc {i}", "category": "new"} for i in range(3)]
            >>> ds_enriched = ray.data.from_pandas(pd.DataFrame(enriched_docs))
            >>> ds_enriched.write_iceberg(
            ...     table_identifier="db_name.table_name",
            ...     catalog_kwargs={"name": "default", "type": "sql"}
            ... )
            >>> # Upsert mode - update existing rows or insert new ones
            >>> updated_docs = [{"id": 2, "title": "Updated Doc 2"}, {"id": 5, "title": "New Doc 5"}]
            >>> ds_updates = ray.data.from_pandas(pd.DataFrame(updated_docs))
            >>> ds_updates.write_iceberg(
            ...     table_identifier="db_name.table_name",
            ...     catalog_kwargs={"name": "default", "type": "sql"},
            ...     mode=SaveMode.UPSERT,
            ...     upsert_kwargs={"join_cols": ["id"]},
            ... )
            >>> # Partial overwrite with Ray Data expressions
            >>> ds.write_iceberg(
            ...     table_identifier="events.user_activity",
            ...     catalog_kwargs={"name": "default", "type": "rest"},
            ...     mode=SaveMode.OVERWRITE,
            ...     overwrite_filter=col("date") >= "2024-10-28"
            ... )

        Args:
            table_identifier: Fully qualified table identifier (``db_name.table_name``)
            catalog_kwargs: Optional arguments to pass to PyIceberg's catalog.load_catalog()
                function (such as name, type, etc.). For the function definition, see
                `pyiceberg catalog
                <https://py.iceberg.apache.org/reference/pyiceberg/catalog/\
                #pyiceberg.catalog.load_catalog>`_.
            catalog: An optional :class:`~ray.data.Catalog` (e.g.
                :class:`~ray.data.DatabricksUnityCatalog`). When provided, the catalog
                supplies ``catalog_kwargs`` pointing at its Iceberg REST endpoint.
                ``catalog`` is ignored if ``catalog_kwargs`` is also specified.
            snapshot_properties: Custom properties to write to snapshot when committing
                to an iceberg table.
            mode: Write mode using SaveMode enum. Options:

                * SaveMode.APPEND (default): Add new data to the table without checking for duplicates.
                * SaveMode.UPSERT: Update existing rows that match on the join condition (``join_cols`` in ``upsert_kwargs``),
                  or insert new rows if they don't exist in the table.
                * SaveMode.OVERWRITE: Replace all existing data in the table with new data, or replace
                  data matching overwrite_filter if specified.

            overwrite_filter: Optional filter for OVERWRITE mode to perform partial overwrites.
                Must be a Ray Data expression from `ray.data.expressions`. Only rows matching
                this filter are replaced. If None with OVERWRITE mode, replaces all table data.
                Example: `col("date") >= "2024-01-01"` or `(col("region") == "US") & (col("status") == "active")`
            upsert_kwargs: Optional arguments for upsert operations.
                Supported parameters: join_cols (List[str]), case_sensitive (bool), branch (str).
                Note: Ray Data uses a copy-on-write strategy that always updates all columns
                for matched keys and inserts all new keys for optimal parallelism.
            overwrite_kwargs: Optional arguments to pass through to PyIceberg's table.overwrite() method.
                Supported parameters: case_sensitive (bool), branch (str). See PyIceberg documentation
                for details.
            ray_remote_args: kwargs passed to :func:`ray.remote` in the write tasks.
            concurrency: The maximum number of Ray tasks to run concurrently. Set this
                to control number of tasks to run concurrently. This doesn't change the
                total number of tasks run. By default, concurrency is dynamically
                decided based on the available resources.

        Note:
            Schema evolution is automatically enabled. New columns in the incoming data
            are automatically added to the table schema. The schema is extracted
            automatically from the data being written.
        """
        if catalog is not None:
            if catalog_kwargs:
                raise ValueError("`catalog_kwargs` cannot be specified with `catalog`.")

            from ray.data.catalog import CatalogAccessMode, ReaderFormat

            resolved = catalog.resolve(
                table_identifier,
                reader=ReaderFormat.ICEBERG,
                mode=CatalogAccessMode.WRITE,
            )
            catalog_kwargs = resolved.catalog_kwargs or {}
            if resolved.table_identifier is not None:
                table_identifier = resolved.table_identifier

        datasink = IcebergDatasink(
            table_identifier=table_identifier,
            catalog_kwargs=catalog_kwargs,
            snapshot_properties=snapshot_properties,
            mode=mode,
            overwrite_filter=overwrite_filter,
            upsert_kwargs=upsert_kwargs,
            overwrite_kwargs=overwrite_kwargs,
        )

        self.write_datasink(
            datasink,
            ray_remote_args=ray_remote_args,
            concurrency=concurrency,
        )

    @ConsumptionAPI
    @PublicAPI(stability="alpha", api_group=IOC_API_GROUP)
    def write_delta(
        self,
        path: str,
        *,
        catalog: Optional["Catalog"] = None,
        mode: "SaveMode" = SaveMode.APPEND,
        partition_by: Optional[List[str]] = None,
        storage_options: Optional[Dict[str, str]] = None,
        schema_mode: str = "merge",
        filesystem: Optional["pyarrow.fs.FileSystem"] = None,
        name: Optional[str] = None,
        description: Optional[str] = None,
        ray_remote_args: Optional[Dict[str, Any]] = None,
        concurrency: Optional[int] = None,
    ) -> None:
        """Writes the :class:`~ray.data.Dataset` to a Delta Lake table.

        This is a prototype that supports ``APPEND`` and ``OVERWRITE`` modes. Each
        write task writes Parquet data files to the table location, and the driver
        performs a single atomic commit to the Delta transaction log using the
        ``deltalake`` library. If the table doesn't exist, it's created.

        .. tip::
            For more details on Delta Lake, see https://delta.io/ and the
            ``deltalake`` Python library.

        Examples:
            >>> import ray  # doctest: +SKIP_EXAMPLE
            >>> import pandas as pd
            >>> from ray.data import SaveMode
            >>> docs = [{"id": i, "title": f"Doc {i}"} for i in range(4)]
            >>> ds = ray.data.from_pandas(pd.DataFrame(docs))
            >>> # Append (default) - creates the table if it doesn't exist.
            >>> ds.write_delta("/tmp/my_delta_table")
            >>> # Overwrite the table contents.
            >>> ds.write_delta("/tmp/my_delta_table", mode=SaveMode.OVERWRITE)
            >>> # Partitioned write.
            >>> ds.write_delta("/tmp/my_delta_table", partition_by=["id"])
            >>> # A later append with an extra column adds it to the table
            >>> # automatically (the default schema_mode="merge") -- existing
            >>> # rows read back with None for it.
            >>> more_docs = [{"id": 4, "title": "Doc 4", "views": 100}]
            >>> ray.data.from_pandas(pd.DataFrame(more_docs)).write_delta(
            ...     "/tmp/my_delta_table"
            ... )
            >>> # Reject that same write instead, leaving the table untouched.
            >>> ray.data.from_pandas(pd.DataFrame(more_docs)).write_delta(
            ...     "/tmp/my_delta_table", schema_mode="error"
            ... )

        Args:
            path: URI of the Delta table (e.g. ``/tmp/my_table`` or
                ``s3://bucket/my_table``). If ``catalog`` is set, this is instead
                the table identifier the catalog resolves (e.g.
                ``"main.schema.table"``).
            catalog: Optional catalog (e.g. a Unity Catalog connector) that
                resolves ``path`` to its physical location and vends
                credentials for it. See :class:`~ray.data.catalog.Catalog`.
                Cannot be combined with ``filesystem``.
            mode: Write mode using the :class:`~ray.data.SaveMode` enum. Options:

                * ``SaveMode.APPEND`` (default): Add new data to the table.
                * ``SaveMode.OVERWRITE``: Replace all existing data in the table.

            partition_by: Optional list of columns to partition the table by.
            storage_options: A dictionary of storage options passed to the
                ``deltalake`` library for authentication and configuration (e.g.
                cloud credentials).
            schema_mode: How an ``APPEND`` handles a field present in the
                data being written but absent from the table's current
                schema, including fields nested in structs, lists, or maps.
                Has no effect on ``SaveMode.OVERWRITE`` (which always
                replaces the table's schema wholesale) or when the table
                doesn't exist yet (there's no existing schema to compare
                against). One of:

                * ``"merge"`` (default): Add the new field to the table
                  before committing the write, like SQL's
                  ``ALTER TABLE ... ADD COLUMN``. The new field is always
                  added as nullable, and every row written before this
                  reads back with ``None`` for it.
                * ``"error"``: Reject the write with a ``ValueError``
                  instead, leaving the table's schema unchanged.

                A field present in *both* the data and the table, but with
                an incompatible type (for example, writing a string into a
                column the table has as an integer), always raises a
                ``ValueError`` -- regardless of ``schema_mode``. Only adding
                a brand-new field is supported; changing an existing
                field's type is not.
            filesystem: Optional PyArrow filesystem used for worker Parquet
                writes, instead of one built from ``storage_options`` or ambient
                credentials. Cannot be combined with ``catalog``.
            name: Optional table name recorded in the Delta metadata when a new
                table is created.
            description: Optional table description recorded in the Delta metadata
                when a new table is created.
            ray_remote_args: kwargs passed to :func:`ray.remote` in the write tasks.
            concurrency: The maximum number of Ray tasks to run concurrently. Set
                this to control number of tasks to run concurrently. This doesn't
                change the total number of tasks run. By default, concurrency is
                dynamically decided based on the available resources.
        """
        # Only meaningful with a catalog: it's the identifier the catalog
        # resolves, captured before ``path`` is rewritten to the physical
        # location below, so a later refresh can re-resolve the same table.
        table_identifier = path if catalog is not None else None
        # Preserved before any catalog merge below, so a later credential
        # refresh can re-merge fresh catalog values with these (which should
        # always win) instead of with a since-stale merged dict.
        user_storage_options = storage_options
        if catalog is not None:
            from ray.data.catalog import CatalogAccessMode, ReaderFormat

            if filesystem is not None:
                raise ValueError(
                    "`filesystem` cannot be specified with `catalog`. The "
                    "`catalog` will resolve the `filesystem` with appropriate "
                    "credentials automatically."
                )
            resolved = catalog.resolve(
                path, reader=ReaderFormat.DELTA, mode=CatalogAccessMode.WRITE
            )
            path = resolved.path
            if resolved.storage_options:
                storage_options = {
                    **resolved.storage_options,
                    **(user_storage_options or {}),
                }
            if resolved.filesystem is not None:
                filesystem = resolved.filesystem

        datasink = DeltaDatasink(
            path=path,
            mode=mode,
            partition_by=partition_by,
            storage_options=storage_options,
            schema_mode=schema_mode,
            user_storage_options=user_storage_options,
            filesystem=filesystem,
            catalog=catalog,
            table_identifier=table_identifier,
            name=name,
            description=description,
        )

        self.write_datasink(
            datasink,
            ray_remote_args=ray_remote_args,
            concurrency=concurrency,
        )

    @PublicAPI(stability="alpha", api_group=IOC_API_GROUP)
    @ConsumptionAPI
    def write_images(
        self,
        path: str,
        column: str,
        file_format: str = "png",
        *,
        filesystem: Optional["pyarrow.fs.FileSystem"] = None,
        try_create_dir: bool = True,
        arrow_open_stream_args: Optional[Dict[str, Any]] = None,
        filename_provider: Optional[FilenameProvider] = None,
        ray_remote_args: Optional[Dict[str, Any]] = None,
        concurrency: Optional[int] = None,
        mode: SaveMode = SaveMode.APPEND,
    ) -> None:
        """Writes the :class:`~ray.data.Dataset` to images.

        Examples:
            >>> import ray
            >>> ds = ray.data.read_images("s3://anonymous@ray-example-data/image-datasets/simple")
            >>> ds.write_images("local:///tmp/images", column="image")

        Time complexity: O(dataset size / parallelism)

        Args:
            path: The path to the destination root directory, where
                the images are written to.
            column: The column containing the data you want to write to images.
            file_format: The image file format to write with. For available options,
                see `Image file formats <https://pillow.readthedocs.io/en/latest\
                /handbook/image-file-formats.html>`_.
            filesystem: The pyarrow filesystem implementation to write to.
                These filesystems are specified in the
                `pyarrow docs <https://arrow.apache.org/docs\
                /python/api/filesystems.html#filesystem-implementations>`_.
                Specify this if you need to provide specific configurations to the
                filesystem. By default, the filesystem is automatically selected based
                on the scheme of the paths. For example, if the path begins with
                ``s3://``, the ``S3FileSystem`` is used.
            try_create_dir: If ``True``, attempts to create all directories in the
                destination path. Does nothing if all directories already
                exist. Defaults to ``True``.
            arrow_open_stream_args: kwargs passed to
                `pyarrow.fs.FileSystem.open_output_stream <https://arrow.apache.org\
                /docs/python/generated/pyarrow.fs.FileSystem.html\
                #pyarrow.fs.FileSystem.open_output_stream>`_, which is used when
                opening the file to write to.
            filename_provider: A :class:`~ray.data.datasource.FilenameProvider`
                implementation. Use this parameter to customize what your filenames
                look like.
            ray_remote_args: kwargs passed to :func:`ray.remote` in the write tasks.
            concurrency: The maximum number of Ray tasks to run concurrently. Set this
                to control number of tasks to run concurrently. This doesn't change the
                total number of tasks run. By default, concurrency is dynamically
                decided based on the available resources.
            mode: Determines how to handle existing files. Valid modes are "overwrite", "error",
                "ignore", "append". Defaults to "append".
                NOTE: This method isn't atomic. "Overwrite" first deletes all the data
                before writing to `path`.
        """  # noqa: E501
        datasink = ImageDatasink(
            path,
            column,
            file_format,
            filesystem=filesystem,
            try_create_dir=try_create_dir,
            open_stream_args=arrow_open_stream_args,
            filename_provider=filename_provider,
            dataset_uuid=self._uuid,
            mode=mode,
        )
        self.write_datasink(
            datasink,
            ray_remote_args=ray_remote_args,
            concurrency=concurrency,
        )

    @ConsumptionAPI
    @PublicAPI(api_group=IOC_API_GROUP)
    def write_csv(
        self,
        path: str,
        *,
        filesystem: Optional["pyarrow.fs.FileSystem"] = None,
        try_create_dir: bool = True,
        arrow_open_stream_args: Optional[Dict[str, Any]] = None,
        filename_provider: Optional[FilenameProvider] = None,
        arrow_csv_args_fn: Optional[Callable[[], Dict[str, Any]]] = None,
        min_rows_per_file: Optional[int] = None,
        ray_remote_args: Optional[Dict[str, Any]] = None,
        concurrency: Optional[int] = None,
        num_rows_per_file: Optional[int] = None,
        mode: SaveMode = SaveMode.APPEND,
        **arrow_csv_args,
    ) -> None:
        """Writes the :class:`~ray.data.Dataset` to CSV files.

        The number of files is determined by the number of blocks in the dataset.
        To control the number of number of blocks, call
        :meth:`~ray.data.Dataset.repartition`.

        This method is only supported for datasets with records that are convertible to
        pyarrow tables.

        By default, the format of the output files is ``{uuid}_{block_idx}.csv``,
        where ``uuid`` is a unique id for the dataset. To modify this behavior,
        implement a custom :class:`~ray.data.datasource.FilenameProvider`
        and pass it in as the ``filename_provider`` argument.


        Examples:
            Write the dataset as CSV files to a local directory.

            >>> import ray
            >>> ds = ray.data.range(100)
            >>> ds.write_csv("local:///tmp/data")

            Write the dataset as CSV files to S3.

            >>> import ray
            >>> ds = ray.data.range(100)
            >>> ds.write_csv("s3://bucket/folder/")  # doctest: +SKIP

        Time complexity: O(dataset size / parallelism)

        Args:
            path: The path to the destination root directory, where
                the CSV files are written to.
            filesystem: The pyarrow filesystem implementation to write to.
                These filesystems are specified in the
                `pyarrow docs <https://arrow.apache.org/docs\
                /python/api/filesystems.html#filesystem-implementations>`_.
                Specify this if you need to provide specific configurations to the
                filesystem. By default, the filesystem is automatically selected based
                on the scheme of the paths. For example, if the path begins with
                ``s3://``, the ``S3FileSystem`` is used.
            try_create_dir: If ``True``, attempts to create all directories in the
                destination path if ``True``. Does nothing if all directories already
                exist. Defaults to ``True``.
            arrow_open_stream_args: kwargs passed to
                `pyarrow.fs.FileSystem.open_output_stream <https://arrow.apache.org\
                /docs/python/generated/pyarrow.fs.FileSystem.html\
                #pyarrow.fs.FileSystem.open_output_stream>`_, which is used when
                opening the file to write to.
            filename_provider: A :class:`~ray.data.datasource.FilenameProvider`
                implementation. Use this parameter to customize what your filenames
                look like.
            arrow_csv_args_fn: Callable that returns a dictionary of write
                arguments that are provided to `pyarrow.write.write_csv <https://\
                arrow.apache.org/docs/python/generated/\
                pyarrow.csv.write_csv.html#pyarrow.csv.write_csv>`_ when writing each
                block to a file. Overrides any duplicate keys from ``arrow_csv_args``.
                Use this argument instead of ``arrow_csv_args`` if any of your write
                arguments cannot be pickled, or if you'd like to lazily resolve the
                write arguments for each dataset block.
            min_rows_per_file: [Experimental] The target minimum number of rows to write
                to each file. If ``None``, Ray Data writes a system-chosen number of
                rows to each file. If the number of rows per block is larger than the
                specified value, Ray Data writes the number of rows per block to each file.
                The specified value is a hint, not a strict limit. Ray Data
                might write more or fewer rows to each file.
            ray_remote_args: kwargs passed to :func:`ray.remote` in the write tasks.
            concurrency: The maximum number of Ray tasks to run concurrently. Set this
                to control number of tasks to run concurrently. This doesn't change the
                total number of tasks run. By default, concurrency is dynamically
                decided based on the available resources.
            num_rows_per_file: [Deprecated] Use min_rows_per_file instead.
            mode: Determines how to handle existing files. Valid modes are "overwrite", "error",
                "ignore", "append". Defaults to "append".
                NOTE: This method isn't atomic. "Overwrite" first deletes all the data
                before writing to `path`.
            **arrow_csv_args: Options to pass to `pyarrow.write.write_csv <https://\
                arrow.apache.org/docs/python/generated/pyarrow.csv.write_csv.html\
                    #pyarrow.csv.write_csv>`_
                when writing each block to a file.
        """
        if arrow_csv_args_fn is None:
            arrow_csv_args_fn = lambda: {}  # noqa: E731

        effective_min_rows, _ = _validate_rows_per_file_args(
            num_rows_per_file=num_rows_per_file, min_rows_per_file=min_rows_per_file
        )

        datasink = CSVDatasink(
            path,
            arrow_csv_args_fn=arrow_csv_args_fn,
            arrow_csv_args=arrow_csv_args,
            min_rows_per_file=effective_min_rows,
            filesystem=filesystem,
            try_create_dir=try_create_dir,
            open_stream_args=arrow_open_stream_args,
            filename_provider=filename_provider,
            dataset_uuid=self._uuid,
            mode=mode,
        )
        self.write_datasink(
            datasink,
            ray_remote_args=ray_remote_args,
            concurrency=concurrency,
        )

    @ConsumptionAPI
    @PublicAPI(stability="alpha", api_group=IOC_API_GROUP)
    def write_orc(
        self,
        path: str,
        *,
        filesystem: Optional["pyarrow.fs.FileSystem"] = None,
        try_create_dir: bool = True,
        arrow_open_stream_args: Optional[Dict[str, Any]] = None,
        filename_provider: Optional[FilenameProvider] = None,
        arrow_orc_args_fn: Optional[Callable[[], Dict[str, Any]]] = None,
        min_rows_per_file: Optional[int] = None,
        ray_remote_args: Optional[Dict[str, Any]] = None,
        concurrency: Optional[int] = None,
        mode: SaveMode = SaveMode.APPEND,
        **arrow_orc_args,
    ) -> None:
        """Writes the :class:`~ray.data.Dataset` to ORC files.

        The number of files is determined by the number of blocks in the dataset.
        To control the number of number of blocks, call
        :meth:`~ray.data.Dataset.repartition`.

        This method is only supported for datasets with records that are convertible to
        pyarrow tables.

        By default, the format of the output files is ``{uuid}_{block_idx}.orc``,
        where ``uuid`` is a unique id for the dataset. To modify this behavior,
        implement a custom :class:`~ray.data.datasource.FilenameProvider`
        and pass it in as the ``filename_provider`` argument.


        Examples:
            Write the dataset as ORC files to a local directory.

            >>> import ray
            >>> ds = ray.data.range(100)
            >>> ds.write_orc("/tmp/data")

            Write the dataset as ORC files to S3.

            >>> import ray
            >>> ds = ray.data.range(100)
            >>> ds.write_orc("s3://bucket/folder/")  # doctest: +SKIP

        Time complexity: O(dataset size / parallelism)

        Args:
            path: The path to the destination root directory, where
                the ORC files are written to.
            filesystem: The pyarrow filesystem implementation to write to.
                These filesystems are specified in the
                `pyarrow docs <https://arrow.apache.org/docs\
                /python/api/filesystems.html#filesystem-implementations>`_.
                Specify this if you need to provide specific configurations to the
                filesystem. By default, the filesystem is automatically selected based
                on the scheme of the paths. For example, if the path begins with
                ``s3://``, the ``S3FileSystem`` is used.
            try_create_dir: If ``True``, attempts to create all directories in the
                destination path if ``True``. Does nothing if all directories already
                exist. Defaults to ``True``.
            arrow_open_stream_args: kwargs passed to
                `pyarrow.fs.FileSystem.open_output_stream <https://arrow.apache.org\
                /docs/python/generated/pyarrow.fs.FileSystem.html\
                #pyarrow.fs.FileSystem.open_output_stream>`_, which is used when
                opening the file to write to. Don't pass ``compression`` here.
                To configure ORC compression, pass ``compression`` directly to
                :meth:`write_orc`.
            filename_provider: A :class:`~ray.data.datasource.FilenameProvider`
                implementation. Use this parameter to customize what your filenames
                look like.
            arrow_orc_args_fn: Callable that returns a dictionary of write
                arguments that are provided to `pyarrow.orc.write_table <https://\
                arrow.apache.org/docs/python/generated/\
                pyarrow.orc.write_table.html#pyarrow.orc.write_table>`_ when writing
                each block to a file. Overrides any duplicate keys from
                ``arrow_orc_args``. Use this argument instead of ``arrow_orc_args``
                if any of your write arguments cannot be pickled, or if you'd like to
                lazily resolve the write arguments for each dataset block.
            min_rows_per_file: [Experimental] The target minimum number of rows to write
                to each file. If ``None``, Ray Data writes a system-chosen number of
                rows to each file. If the number of rows per block is larger than the
                specified value, Ray Data writes the number of rows per block to each file.
                The specified value is a hint, not a strict limit. Ray Data
                might write more or fewer rows to each file.
            ray_remote_args: kwargs passed to :func:`ray.remote` in the write tasks.
            concurrency: The maximum number of Ray tasks to run concurrently. Set this
                to control number of tasks to run concurrently. This doesn't change the
                total number of tasks run. By default, concurrency is dynamically
                decided based on the available resources.
            mode: Determines how to handle existing files. Valid modes are "overwrite", "error",
                "ignore", "append". Defaults to "append".
                NOTE: This method isn't atomic. "Overwrite" first deletes all the data
                before writing to `path`.
            **arrow_orc_args: Options to pass to `pyarrow.orc.write_table <https://\
                arrow.apache.org/docs/python/generated/pyarrow.orc.write_table.html\
                    #pyarrow.orc.write_table>`_
                when writing each block to a file.
        """
        if arrow_orc_args_fn is None:
            arrow_orc_args_fn = lambda: {}  # noqa: E731

        effective_min_rows, _ = _validate_rows_per_file_args(
            min_rows_per_file=min_rows_per_file
        )

        datasink = ORCDatasink(
            path,
            arrow_orc_args_fn=arrow_orc_args_fn,
            arrow_orc_args=arrow_orc_args,
            min_rows_per_file=effective_min_rows,
            filesystem=filesystem,
            try_create_dir=try_create_dir,
            open_stream_args=arrow_open_stream_args,
            filename_provider=filename_provider,
            dataset_uuid=self._uuid,
            mode=mode,
        )
        self.write_datasink(
            datasink,
            ray_remote_args=ray_remote_args,
            concurrency=concurrency,
        )

    @ConsumptionAPI
    @PublicAPI(api_group=IOC_API_GROUP)
    def write_tfrecords(
        self,
        path: str,
        *,
        tf_schema: Optional["schema_pb2.Schema"] = None,
        filesystem: Optional["pyarrow.fs.FileSystem"] = None,
        try_create_dir: bool = True,
        arrow_open_stream_args: Optional[Dict[str, Any]] = None,
        filename_provider: Optional[FilenameProvider] = None,
        min_rows_per_file: Optional[int] = None,
        ray_remote_args: Optional[Dict[str, Any]] = None,
        concurrency: Optional[int] = None,
        num_rows_per_file: Optional[int] = None,
        mode: SaveMode = SaveMode.APPEND,
    ) -> None:
        """Write the :class:`~ray.data.Dataset` to TFRecord files.

        The `TFRecord <https://www.tensorflow.org/tutorials/load_data/tfrecord>`_
        files contain
        `tf.train.Example <https://www.tensorflow.org/api_docs/python/tf/train/\
            Example>`_
        records, with one Example record for each row in the dataset.

        .. warning::
            tf.train.Feature only natively stores ints, floats, and bytes,
            so this function only supports datasets with these data types,
            and will error if the dataset contains unsupported types.

        The number of files is determined by the number of blocks in the dataset.
        To control the number of number of blocks, call
        :meth:`~ray.data.Dataset.repartition`.

        This method is only supported for datasets with records that are convertible to
        pyarrow tables.

        By default, the format of the output files is ``{uuid}_{block_idx}.tfrecords``,
        where ``uuid`` is a unique id for the dataset. To modify this behavior,
        implement a custom :class:`~ray.data.datasource.FilenameProvider`
        and pass it in as the ``filename_provider`` argument.

        Examples:
            >>> import ray
            >>> ds = ray.data.range(100)
            >>> ds.write_tfrecords("local:///tmp/data/")

        Time complexity: O(dataset size / parallelism)

        Args:
            path: The path to the destination root directory, where tfrecords
                files are written to.
            tf_schema: A TensorFlow Schema protobuf (`schema_pb2.Schema`) that
                defines the structure of the TFRecord examples.
            filesystem: The pyarrow filesystem implementation to write to.
                These filesystems are specified in the
                `pyarrow docs <https://arrow.apache.org/docs\
                /python/api/filesystems.html#filesystem-implementations>`_.
                Specify this if you need to provide specific configurations to the
                filesystem. By default, the filesystem is automatically selected based
                on the scheme of the paths. For example, if the path begins with
                ``s3://``, the ``S3FileSystem`` is used.
            try_create_dir: If ``True``, attempts to create all directories in the
                destination path. Does nothing if all directories already
                exist. Defaults to ``True``.
            arrow_open_stream_args: kwargs passed to
                `pyarrow.fs.FileSystem.open_output_stream <https://arrow.apache.org\
                /docs/python/generated/pyarrow.fs.FileSystem.html\
                #pyarrow.fs.FileSystem.open_output_stream>`_, which is used when
                opening the file to write to.
            filename_provider: A :class:`~ray.data.datasource.FilenameProvider`
                implementation. Use this parameter to customize what your filenames
                look like.
            min_rows_per_file: [Experimental] The target minimum number of rows to write
                to each file. If ``None``, Ray Data writes a system-chosen number of
                rows to each file. If the number of rows per block is larger than the
                specified value, Ray Data writes the number of rows per block to each file.
                The specified value is a hint, not a strict limit. Ray Data
                might write more or fewer rows to each file.
            ray_remote_args: kwargs passed to :func:`ray.remote` in the write tasks.
            concurrency: The maximum number of Ray tasks to run concurrently. Set this
                to control number of tasks to run concurrently. This doesn't change the
                total number of tasks run. By default, concurrency is dynamically
                decided based on the available resources.
            num_rows_per_file: [Deprecated] Use min_rows_per_file instead.
            mode: Determines how to handle existing files. Valid modes are "overwrite", "error",
                "ignore", "append". Defaults to "append".
                NOTE: This method isn't atomic. "Overwrite" first deletes all the data
                before writing to `path`.
        """
        effective_min_rows, _ = _validate_rows_per_file_args(
            num_rows_per_file=num_rows_per_file, min_rows_per_file=min_rows_per_file
        )

        datasink = TFRecordDatasink(
            path=path,
            tf_schema=tf_schema,
            min_rows_per_file=effective_min_rows,
            filesystem=filesystem,
            try_create_dir=try_create_dir,
            open_stream_args=arrow_open_stream_args,
            filename_provider=filename_provider,
            dataset_uuid=self._uuid,
            mode=mode,
        )
        self.write_datasink(
            datasink,
            ray_remote_args=ray_remote_args,
            concurrency=concurrency,
        )

    @ConsumptionAPI
    @PublicAPI(stability="alpha", api_group=IOC_API_GROUP)
    def write_webdataset(
        self,
        path: str,
        *,
        filesystem: Optional["pyarrow.fs.FileSystem"] = None,
        try_create_dir: bool = True,
        arrow_open_stream_args: Optional[Dict[str, Any]] = None,
        filename_provider: Optional[FilenameProvider] = None,
        min_rows_per_file: Optional[int] = None,
        ray_remote_args: Optional[Dict[str, Any]] = None,
        encoder: WebDatasetEncoderConfig = True,
        concurrency: Optional[int] = None,
        num_rows_per_file: Optional[int] = None,
        mode: SaveMode = SaveMode.APPEND,
    ) -> None:
        """Writes the dataset to `WebDataset <https://github.com/webdataset/webdataset>`_
        tar archives.

        Each row is written as a WebDataset sample.

        This is only supported for datasets convertible to Arrow records.
        To control the number of files, use :meth:`Dataset.repartition`.

        Unless a custom filename provider is given, generated output filenames end
        in ``.tar``.

        Examples:

            >>> import ray  # doctest: +SKIP_EXAMPLE
            >>> ds = ray.data.from_items(
            ...     [
            ...         {"__key__": f"{i:06d}", "txt": str(i)}
            ...         for i in range(100)
            ...     ]
            ... )
            >>> ds.write_webdataset("s3://bucket/folder/")

        Time complexity: O(dataset size / parallelism)

        Args:
            path: The path to the destination root directory, where WebDataset tar
                archives are written.
            filesystem: The filesystem implementation to write to.
            try_create_dir: If ``True``, attempts to create all
                directories in the destination path. Does nothing if all directories
                already exist. Defaults to ``True``.
            arrow_open_stream_args: kwargs passed to
                ``pyarrow.fs.FileSystem.open_output_stream``
            filename_provider: A :class:`~ray.data.datasource.FilenameProvider`
                implementation. Use this parameter to customize what your filenames
                look like.
            min_rows_per_file: [Experimental] The target minimum number of rows to write
                to each file. If ``None``, Ray Data writes a system-chosen number of
                rows to each file. If the number of rows per block is larger than the
                specified value, Ray Data writes the number of rows per block to each file.
                The specified value is a hint, not a strict limit. Ray Data
                might write more or fewer rows to each file.
            ray_remote_args: Kwargs passed to :func:`ray.remote` in the write tasks.
            encoder: Controls how dataset rows are encoded into WebDataset samples.
                A boolean or string selects the built-in encoder, which automatically
                handles common data types based on column-name extensions. A callable
                receives and returns a sample dictionary, and a list applies multiple
                encoder specifications in sequence. Set this to ``None`` to skip
                encoding; in that case, each non-special value that isn't ``None``
                must already be bytes or a string.
            concurrency: The maximum number of Ray tasks to run concurrently. Set this
                to control number of tasks to run concurrently. This doesn't change the
                total number of tasks run. By default, concurrency is dynamically
                decided based on the available resources.
            num_rows_per_file: [Deprecated] Use min_rows_per_file instead.
            mode: Determines how to handle existing files. Valid modes are "overwrite", "error",
                "ignore", "append". Defaults to "append".
                NOTE: This method isn't atomic. "Overwrite" first deletes all the data
                before writing to `path`.
        """
        effective_min_rows, _ = _validate_rows_per_file_args(
            num_rows_per_file=num_rows_per_file, min_rows_per_file=min_rows_per_file
        )

        datasink = WebDatasetDatasink(
            path,
            encoder=encoder,
            min_rows_per_file=effective_min_rows,
            filesystem=filesystem,
            try_create_dir=try_create_dir,
            open_stream_args=arrow_open_stream_args,
            filename_provider=filename_provider,
            dataset_uuid=self._uuid,
            mode=mode,
        )
        self.write_datasink(
            datasink,
            ray_remote_args=ray_remote_args,
            concurrency=concurrency,
        )

    @ConsumptionAPI
    @PublicAPI(api_group=IOC_API_GROUP)
    def write_numpy(
        self,
        path: str,
        *,
        column: str,
        filesystem: Optional["pyarrow.fs.FileSystem"] = None,
        try_create_dir: bool = True,
        arrow_open_stream_args: Optional[Dict[str, Any]] = None,
        filename_provider: Optional[FilenameProvider] = None,
        min_rows_per_file: Optional[int] = None,
        ray_remote_args: Optional[Dict[str, Any]] = None,
        concurrency: Optional[int] = None,
        num_rows_per_file: Optional[int] = None,
        mode: SaveMode = SaveMode.APPEND,
    ) -> None:
        """Writes a column of the :class:`~ray.data.Dataset` to .npy files.

        This is only supported for columns in the datasets that can be converted to
        NumPy arrays.

        The number of files is determined by the number of blocks in the dataset.
        To control the number of number of blocks, call
        :meth:`~ray.data.Dataset.repartition`.


        By default, the format of the output files is ``{uuid}_{block_idx}.npy``,
        where ``uuid`` is a unique id for the dataset. To modify this behavior,
        implement a custom :class:`~ray.data.datasource.FilenameProvider`
        and pass it in as the ``filename_provider`` argument.

        Examples:
            >>> import ray
            >>> ds = ray.data.range(100)
            >>> ds.write_numpy("local:///tmp/data/", column="id")

        Time complexity: O(dataset size / parallelism)

        Args:
            path: The path to the destination root directory, where
                the npy files are written to.
            column: The name of the column that contains the data to
                be written.
            filesystem: The pyarrow filesystem implementation to write to.
                These filesystems are specified in the
                `pyarrow docs <https://arrow.apache.org/docs\
                /python/api/filesystems.html#filesystem-implementations>`_.
                Specify this if you need to provide specific configurations to the
                filesystem. By default, the filesystem is automatically selected based
                on the scheme of the paths. For example, if the path begins with
                ``s3://``, the ``S3FileSystem`` is used.
            try_create_dir: If ``True``, attempts to create all directories in
                destination path. Does nothing if all directories already
                exist. Defaults to ``True``.
            arrow_open_stream_args: kwargs passed to
                `pyarrow.fs.FileSystem.open_output_stream <https://arrow.apache.org\
                /docs/python/generated/pyarrow.fs.FileSystem.html\
                #pyarrow.fs.FileSystem.open_output_stream>`_, which is used when
                opening the file to write to.
            filename_provider: A :class:`~ray.data.datasource.FilenameProvider`
                implementation. Use this parameter to customize what your filenames
                look like.
            min_rows_per_file: [Experimental] The target minimum number of rows to write
                to each file. If ``None``, Ray Data writes a system-chosen number of
                rows to each file. If the number of rows per block is larger than the
                specified value, Ray Data writes the number of rows per block to each file.
                The specified value is a hint, not a strict limit. Ray Data
                might write more or fewer rows to each file.
            ray_remote_args: kwargs passed to :func:`ray.remote` in the write tasks.
            concurrency: The maximum number of Ray tasks to run concurrently. Set this
                to control number of tasks to run concurrently. This doesn't change the
                total number of tasks run. By default, concurrency is dynamically
                decided based on the available resources.
            num_rows_per_file: [Deprecated] Use min_rows_per_file instead.
            mode: Determines how to handle existing files. Valid modes are "overwrite", "error",
                "ignore", "append". Defaults to "append".
                NOTE: This method isn't atomic. "Overwrite" first deletes all the data
                before writing to `path`.
        """
        effective_min_rows, _ = _validate_rows_per_file_args(
            num_rows_per_file=num_rows_per_file, min_rows_per_file=min_rows_per_file
        )

        datasink = NumpyDatasink(
            path,
            column,
            min_rows_per_file=effective_min_rows,
            filesystem=filesystem,
            try_create_dir=try_create_dir,
            open_stream_args=arrow_open_stream_args,
            filename_provider=filename_provider,
            dataset_uuid=self._uuid,
            mode=mode,
        )
        self.write_datasink(
            datasink,
            ray_remote_args=ray_remote_args,
            concurrency=concurrency,
        )

    @ConsumptionAPI
    def write_sql(
        self,
        sql: str,
        connection_factory: Callable[[], Connection],
        ray_remote_args: Optional[Dict[str, Any]] = None,
        concurrency: Optional[int] = None,
    ) -> None:
        """Write to a database that provides a
        `Python DB API2-compliant <https://peps.python.org/pep-0249/>`_ connector.

        .. note::

            This method writes data in parallel using the DB API2 ``executemany``
            method. To learn more about this method, see
            `PEP 249 <https://peps.python.org/pep-0249/#executemany>`_.

        Examples:

            >>> import os
            >>> import sqlite3
            >>> import tempfile
            >>> import ray
            >>> db_dir = tempfile.TemporaryDirectory()
            >>> db_path = os.path.join(db_dir.name, "example.db")
            >>> connection = sqlite3.connect(db_path)
            >>> _ = connection.execute("CREATE TABLE movie(title, year, score)")
            >>> dataset = ray.data.from_items([
            ...     {"title": "Monty Python and the Holy Grail", "year": 1975, "score": 8.2},
            ...     {"title": "And Now for Something Completely Different", "year": 1971, "score": 7.5}
            ... ])
            >>> dataset.write_sql(
            ...     "INSERT INTO movie VALUES(?, ?, ?)", lambda: sqlite3.connect(db_path)
            ... )
            >>> result = connection.execute("SELECT * FROM movie ORDER BY year")
            >>> print(result.fetchall())
            [('And Now for Something Completely Different', 1971, 7.5), ('Monty Python and the Holy Grail', 1975, 8.2)]
            >>> connection.close()
            >>> db_dir.cleanup()

        Arguments:
            sql: An ``INSERT INTO`` statement with one parameter per column, in the
                dataset's known column order. Ray binds each block by column name
                in that order. If the column order is unknown before execution,
                all nonempty blocks must have the same column order. Use
                :meth:`Dataset.select_columns` to set it explicitly. A mismatch
                across write tasks is reported after those tasks may have committed.
            connection_factory: A function that takes no arguments and returns a
                Python DB API2
                `Connection object <https://peps.python.org/pep-0249/#connection-objects>`_.
            ray_remote_args: Keyword arguments passed to :func:`ray.remote` in the
                write tasks.
            concurrency: The maximum number of Ray tasks to run concurrently. Set this
                to control number of tasks to run concurrently. This doesn't change the
                total number of tasks run. By default, concurrency is dynamically
                decided based on the available resources.
        """  # noqa: E501
        datasink = SQLDatasink(
            sql=sql,
            connection_factory=connection_factory,
            # Fetching a missing schema would run part of the dataset an extra time.
            column_names=self.columns(fetch_if_missing=False),
        )
        self.write_datasink(
            datasink,
            ray_remote_args=ray_remote_args,
            concurrency=concurrency,
        )

    @ConsumptionAPI
    def write_snowflake(
        self,
        table: str,
        connection_parameters: Dict[str, Any],
        *,
        ray_remote_args: Optional[Dict[str, Any]] = None,
        concurrency: Optional[int] = None,
    ) -> None:
        """Write this ``Dataset`` to a Snowflake table.

        Each write task loads its rows with ``write_pandas``, which stages them as
        Parquet files and runs ``COPY INTO``. If the table doesn't exist, Snowflake
        creates it with column types inferred from the data. Otherwise, the rows are
        appended to it.

        Examples:

            >>> import ray  # doctest: +SKIP_EXAMPLE
            >>> connection_parameters = dict(
            ...     user=...,
            ...     account="ABCDEFG-ABC12345",
            ...     password=...,
            ...     database="SNOWFLAKE_SAMPLE_DATA",
            ...     schema="TPCDS_SF100TCL"
            ... )
            >>> ds = ray.data.read_parquet("s3://anonymous@ray-example-data/iris.parquet")
            >>> ds.write_snowflake("MY_DATABASE.MY_SCHEMA.IRIS", connection_parameters)

        Args:
            table: The name of the table to write to, optionally qualified as
                ``schema.table`` or ``database.schema.table``. Unquoted names aren't
                case-sensitive, and double-quoted names are, as in Snowflake SQL.
                Column names are case-sensitive.
            connection_parameters: Keyword arguments to pass to
                ``snowflake.connector.connect``. To view supported parameters, read
                https://docs.snowflake.com/developer-guide/python-connector/python-connector-api#functions.
            ray_remote_args: Keyword arguments passed to :func:`ray.remote` in the
                write tasks.
            concurrency: The maximum number of Ray tasks to run concurrently. Set this
                to control number of tasks to run concurrently. This doesn't change the
                total number of tasks run. By default, concurrency is dynamically
                decided based on the available resources.
        """  # noqa: E501
        self.write_datasink(
            SnowflakeDatasink(table=table, connection_parameters=connection_parameters),
            ray_remote_args=ray_remote_args,
            concurrency=concurrency,
        )

    @PublicAPI(stability="alpha", api_group=IOC_API_GROUP)
    @ConsumptionAPI
    def write_mongo(
        self,
        uri: str,
        database: str,
        collection: str,
        ray_remote_args: Optional[Dict[str, Any]] = None,
        concurrency: Optional[int] = None,
    ) -> None:
        """Writes the :class:`~ray.data.Dataset` to a MongoDB database.

        This method is only supported for datasets convertible to pyarrow tables.

        The number of parallel writes is determined by the number of blocks in the
        dataset. To control the number of number of blocks, call
        :meth:`~ray.data.Dataset.repartition`.

        .. warning::
            This method supports only a subset of the PyArrow's types, due to the
            limitation of pymongoarrow which is used underneath. Writing unsupported
            types fails on type checking. See all the supported types at:
            https://mongo-arrow.readthedocs.io/en/stable/api/types.html.

        .. note::
            The records are inserted into MongoDB as new documents. If a record has
            the _id field, this _id must be non-existent in MongoDB, otherwise the write
            is rejected and fail (hence preexisting documents are protected from
            being mutated). It's fine to not have _id field in record and MongoDB will
            auto generate one at insertion.

        Examples:

            >>> import ray  # doctest: +SKIP_EXAMPLE
            >>> ds = ray.data.range(100)
            >>> ds.write_mongo(
            ...     uri="mongodb://username:password@mongodb0.example.com:27017/?authSource=admin",
            ...     database="my_db",
            ...     collection="my_collection"
            ... )

        Args:
            uri: The URI to the destination MongoDB where the dataset is
                written to. For the URI format, see details in the
                `MongoDB docs <https://www.mongodb.com/docs/manual/reference\
                    /connection-string/>`_.
            database: The name of the database. This database must exist otherwise
                a ValueError is raised.
            collection: The name of the collection in the database. This collection
                must exist otherwise a ValueError is raised.
            ray_remote_args: kwargs passed to :func:`ray.remote` in the write tasks.
            concurrency: The maximum number of Ray tasks to run concurrently. Set this
                to control number of tasks to run concurrently. This doesn't change the
                total number of tasks run. By default, concurrency is dynamically
                decided based on the available resources.

        Raises:
            ValueError: if ``database`` doesn't exist.
            ValueError: if ``collection`` doesn't exist.
        """
        datasink = MongoDatasink(
            uri=uri,
            database=database,
            collection=collection,
        )
        self.write_datasink(
            datasink,
            ray_remote_args=ray_remote_args,
            concurrency=concurrency,
        )

    @ConsumptionAPI
    def write_bigquery(
        self,
        project_id: str,
        dataset: str,
        max_retry_cnt: int = 10,
        overwrite_table: Optional[bool] = True,
        ray_remote_args: Optional[Dict[str, Any]] = None,
        concurrency: Optional[int] = None,
    ) -> None:
        """Write the dataset to a BigQuery dataset table.

        To control the number of parallel write tasks, use ``.repartition()``
        before calling this method.

        Examples:
            >>> import ray  # doctest: +SKIP_EXAMPLE
            >>> import pandas as pd
            >>> docs = [{"title": "BigQuery Datasource test"} for key in range(4)]
            >>> ds = ray.data.from_pandas(pd.DataFrame(docs))
            >>> ds.write_bigquery(
            ...     project_id="my_project_id",
            ...     dataset="my_dataset_table",
            ...     overwrite_table=True
            ... )

        Args:
            project_id: The name of the associated Google Cloud Project that hosts
                the dataset to read. For more information, see details in
                `Creating and managing projects <https://cloud.google.com/resource-manager/docs/creating-managing-projects>`_.
            dataset: The name of the dataset in the format of ``dataset_id.table_id``.
                The dataset is created if it doesn't already exist.
            max_retry_cnt: The maximum number of retries that an individual block write
                is retried due to BigQuery rate limiting errors. This isn't
                related to Ray fault tolerance retries. The default number of retries
                is 10.
            overwrite_table: Whether the write will overwrite the table if it already
                exists. The default behavior is to overwrite the table.
                ``overwrite_table=False`` will append to the table if it exists.
            ray_remote_args: Kwargs passed to :func:`ray.remote` in the write tasks.
            concurrency: The maximum number of Ray tasks to run concurrently. Set this
                to control number of tasks to run concurrently. This doesn't change the
                total number of tasks run. By default, concurrency is dynamically
                decided based on the available resources.
        """  # noqa: E501
        if ray_remote_args is None:
            ray_remote_args = {}

        # Each write task will launch individual remote tasks to write each block
        # To avoid duplicate block writes, the write task should not be retried
        if ray_remote_args.get("max_retries", 0) != 0:
            warnings.warn(
                "The max_retries of a BigQuery Write Task should be set to 0"
                " to avoid duplicate writes."
            )
        else:
            ray_remote_args["max_retries"] = 0

        datasink = BigQueryDatasink(
            project_id=project_id,
            dataset=dataset,
            max_retry_cnt=max_retry_cnt,
            overwrite_table=overwrite_table,
        )
        self.write_datasink(
            datasink,
            ray_remote_args=ray_remote_args,
            concurrency=concurrency,
        )

    @ConsumptionAPI
    def write_clickhouse(
        self,
        table: str,
        dsn: str,
        *,
        mode: SinkMode = SinkMode.CREATE,
        schema: Optional["pyarrow.Schema"] = None,
        client_settings: Optional[Dict[str, Any]] = None,
        client_kwargs: Optional[Dict[str, Any]] = None,
        table_settings: Optional[ClickHouseTableSettings] = None,
        max_insert_block_rows: Optional[int] = None,
        ray_remote_args: Optional[Dict[str, Any]] = None,
        concurrency: Optional[int] = None,
    ) -> None:
        """Write the dataset to a ClickHouse dataset table.

        To control the number of parallel write tasks, use ``.repartition()``
        before calling this method.

        Examples:
            >>> import ray  # doctest: +SKIP_EXAMPLE
            >>> import pyarrow as pa
            >>> import pandas as pd
            >>> docs = [{"title": "ClickHouse Datasink test"} for key in range(4)]
            >>> ds = ray.data.from_pandas(pd.DataFrame(docs))
            >>> user_schema = pa.schema(
            ...     [
            ...         ("id", pa.int64()),
            ...         ("title", pa.string()),
            ...     ]
            ... )
            >>> ds.write_clickhouse(
            ...     table="default.my_table",
            ...     dsn="clickhouse+http://user:pass@localhost:8123/default",
            ...     mode=ray.data.SinkMode.OVERWRITE,
            ...     schema=user_schema,
            ...     table_settings=ray.data.ClickHouseTableSettings(
            ...         engine="ReplacingMergeTree()",
            ...         order_by="id",
            ...     ),
            ... )

        Args:
            table: Fully qualified table identifier (e.g., "default.my_table").
                The table is created if it doesn't already exist.
            dsn: A string in DSN (Data Source Name) HTTP format
                (e.g., "clickhouse+http://username:password@host:8123/default").
                For more information, see `ClickHouse Connection String doc
                <https://clickhouse.com/docs/en/integrations/sql-clients/cli#connection_string>`_.
            mode: One of SinkMode.CREATE, SinkMode.APPEND, or
                SinkMode.OVERWRITE:

                * SinkMode.CREATE: Create a new table; fail if it already exists. If the table
                    does not exist, you must provide a schema (either via the `schema`
                    argument or as part of the dataset's first block).

                * SinkMode.APPEND: If the table exists, append data to it; if not, create
                    the table using the provided or inferred schema. If the table does
                    not exist, you must supply a schema.

                * SinkMode.OVERWRITE: Drop any existing table of this name, then create
                    a new table and write data to it. You **must** provide a schema in
                    this case, as the table is being re-created.

            schema: Optional :class:`pyarrow.Schema` specifying column definitions.
                This is mandatory if you are creating a new table (i.e., table doesn't
                exist in CREATE or APPEND mode) or overwriting an existing table (OVERWRITE).
                When appending to an existing table, a schema is optional, though you can
                provide one to enforce column types or cast data as needed. If omitted
                (and the table already exists), the existing table definition will be used.
                If omitted and the table must be created, the schema is inferred from
                the first block in the dataset.
            client_settings: Optional ClickHouse server settings to be used with the
                session/every request. For more information, see
                `ClickHouse Client Settings doc
                <https://clickhouse.com/docs/en/integrations/python#settings-argument>`_.
            client_kwargs: Optional keyword arguments to pass to the
                ClickHouse client. For more information, see
                `ClickHouse Core Settings doc
                <https://clickhouse.com/docs/en/integrations/python#additional-options>`_.
            table_settings: An optional :class:`ClickHouseTableSettings` dataclass
                that specifies additional table creation instructions, including:

                * engine (default: `"MergeTree()"`):
                    Specifies the engine for the `CREATE TABLE` statement.

                * order_by:
                    Sets the `ORDER BY` clause in the `CREATE TABLE` statement, iff not provided.
                    When overwriting an existing table, its previous `ORDER BY` (if any) is reused.
                    Otherwise, a "best" column is selected automatically (favoring a timestamp column,
                    then a non-string column, and lastly the first column).

                * partition_by:
                    If present, adds a `PARTITION BY <value>` clause to the `CREATE TABLE` statement.

                * primary_key:
                    If present, adds a `PRIMARY KEY (<value>)` clause.

                * settings:
                    Appends a `SETTINGS <value>` clause to the `CREATE TABLE` statement, allowing
                    custom ClickHouse settings.

            max_insert_block_rows: If you have extremely large blocks, specifying
                a limit here will chunk the insert into multiple smaller insert calls.
                Defaults to None (no chunking).
            ray_remote_args: Kwargs passed to :func:`ray.remote` in the write tasks.
            concurrency: The maximum number of Ray tasks to run concurrently. Set this
                to control number of tasks to run concurrently. This doesn't change the
                total number of tasks run. By default, concurrency is dynamically
                decided based on the available resources.
        """  # noqa: E501
        datasink = ClickHouseDatasink(
            table=table,
            dsn=dsn,
            mode=mode,
            schema=schema,
            client_settings=client_settings,
            client_kwargs=client_kwargs,
            table_settings=table_settings,
            max_insert_block_rows=max_insert_block_rows,
        )

        self.write_datasink(
            datasink,
            ray_remote_args=ray_remote_args,
            concurrency=concurrency,
        )

    @ConsumptionAPI
    def write_turbopuffer(
        self,
        *,
        namespace: Optional[str] = None,
        namespace_column: Optional[str] = None,
        region: Optional[str] = None,
        base_url: Optional[str] = None,
        api_key: Optional[str] = None,
        schema: Optional[Dict[str, Any]] = None,
        id_column: str = "id",
        vector_column: str = "vector",
        batch_size: int = 10000,
        distance_metric: str = "cosine_distance",
        ray_remote_args: Optional[Dict[str, Any]] = None,
        concurrency: Optional[int] = None,
    ) -> None:
        """Write the dataset to a Turbopuffer vector database namespace.

        Supports two modes:

        * **Single namespace** -- pass ``namespace`` to write all rows into
          one Turbopuffer namespace.
        * **Multi-namespace** -- pass ``namespace_column`` to route each row
          to the namespace whose name is stored in that column.  The column
          is dropped before the data is sent to Turbopuffer.

        Exactly one of ``namespace`` or ``namespace_column`` must be supplied.

        To control the number of parallel write tasks, use ``.repartition()``
        before calling this method.

        Examples:

            Write to a single namespace:

            >>> import ray  # doctest: +SKIP_EXAMPLE
            >>> ds = ray.data.range(100)
            >>> ds = ds.map_batches(
            ...     lambda batch: {
            ...         "id": batch["id"],
            ...         "vector": ...,
            ...     }
            ... )
            >>> ds.write_turbopuffer(
            ...     namespace="my-namespace",
            ...     api_key="<YOUR_API_KEY>",
            ...     region="gcp-us-central1",
            ... )

            Write to multiple namespaces driven by a column:

            >>> ds.write_turbopuffer(
            ...     namespace_column="tenant",
            ...     api_key="<YOUR_API_KEY>",
            ...     region="gcp-us-central1",
            ... )

        Args:
            namespace: Name of the Turbopuffer namespace to write into.
                Mutually exclusive with ``namespace_column``.
            namespace_column: Name of a column whose values determine the
                target namespace for each row.  Rows are grouped by this
                column and each group is written to its corresponding
                namespace.  The column is removed from the data before
                writing.  Mutually exclusive with ``namespace``.
            region: Turbopuffer region identifier (for example,
                ``"gcp-us-central1"``).  Mutually exclusive with
                ``base_url``.  Exactly one of ``region`` or ``base_url``
                must be supplied.
            base_url: Base URL for the Turbopuffer API (for example,
                ``"https://gcp-us-central1.turbopuffer.com"``).  Mutually
                exclusive with ``region``.  Exactly one of ``region`` or
                ``base_url`` must be supplied.
            api_key: Turbopuffer API key. If omitted, the value is read from
                the ``TURBOPUFFER_API_KEY`` environment variable.
            schema: Optional Turbopuffer schema definition to pass along with
                writes. If provided, it is forwarded as the ``schema`` argument
                to ``namespace.write``.
            id_column: Name of the column to treat as the document identifier.
                Rows with null IDs are dropped before writing. Defaults to
                ``"id"``.
            vector_column: Name of the column containing embedding vectors. If
                this differs from ``"vector"``, it is renamed to ``"vector"``
                before writing. Defaults to ``"vector"``.
            batch_size: Maximum number of rows to include in a single
                Turbopuffer write call (logical row batching; subject to
                Turbopuffer's 256MiB request-size limit). Defaults to ``10000``.
            distance_metric: Name of the distance metric to use for the
                Turbopuffer namespace. Defaults to ``"cosine_distance"``.
            ray_remote_args: Kwargs passed to :func:`ray.remote` in the write
                tasks.
            concurrency: The maximum number of Ray tasks to run concurrently.
                Set this to control number of tasks to run concurrently. This
                doesn't change the total number of tasks run. By default,
                concurrency is dynamically decided based on the available
                resources.
        """
        datasink = TurbopufferDatasink(
            namespace=namespace,
            namespace_column=namespace_column,
            region=region,
            base_url=base_url,
            api_key=api_key,
            schema=schema,
            id_column=id_column,
            vector_column=vector_column,
            batch_size=batch_size,
            distance_metric=distance_metric,
        )

        self.write_datasink(
            datasink,
            ray_remote_args=ray_remote_args,
            concurrency=concurrency,
        )

    @ConsumptionAPI
    def write_lance(
        self,
        path: str,
        *,
        schema: Optional["pyarrow.Schema"] = None,
        mode: SaveMode = SaveMode.CREATE,
        min_rows_per_file: int = 1024 * 1024,
        max_rows_per_file: int = 64 * 1024 * 1024,
        data_storage_version: Optional[str] = None,
        storage_options: Optional[Dict[str, Any]] = None,
        table_id: Optional[List[str]] = None,
        namespace_impl: Optional[str] = None,
        namespace_properties: Optional[Dict[str, str]] = None,
        ray_remote_args: Optional[Dict[str, Any]] = None,
        concurrency: Optional[int] = None,
    ) -> None:
        """Write the dataset to a Lance dataset.

        Examples:
            >>> import os
            >>> import tempfile
            >>> import pandas as pd
            >>> import ray
            >>> from ray.data import SaveMode
            >>> lance_dir = tempfile.TemporaryDirectory()
            >>> docs = [{"title": "Lance data sink test"} for key in range(4)]
            >>> ds = ray.data.from_pandas(pd.DataFrame(docs))
            >>> ds.write_lance(
            ...     os.path.join(lance_dir.name, "lance_data"), mode=SaveMode.OVERWRITE
            ... )
            >>> lance_dir.cleanup()

        Args:
            path: The path to the destination Lance dataset. Ignored when namespace
                parameters are provided; the namespace-resolved location is used.
            schema: The schema of the dataset. If not provided, it is inferred from the data.
            mode: The write mode using SaveMode enum:
                SaveMode.CREATE, SaveMode.APPEND, or SaveMode.OVERWRITE.
                Namespace-backed writes currently support only SaveMode.CREATE.
            min_rows_per_file: The minimum number of rows per file.
            max_rows_per_file: The maximum number of rows per file.
            data_storage_version: The version of the data storage format to use. Newer versions are more
                efficient but require newer versions of lance to read.  The default is
                "legacy" which will use the legacy v1 version.  See the user guide
                for more details.
            storage_options: The storage options for the writer. Default is None.
            table_id: The table identifier as a list of strings, used with namespace params.
            namespace_impl: The namespace implementation type (e.g., "rest", "dir").
            namespace_properties: Properties for connecting to the namespace.
                When namespace params are provided, only SaveMode.CREATE is
                currently supported.
            ray_remote_args: Kwargs passed to :func:`ray.remote` in the write tasks.
            concurrency: The maximum number of Ray tasks to run concurrently. Set this
                to control number of tasks to run concurrently. This doesn't change the
                total number of tasks run. By default, concurrency is dynamically
                decided based on the available resources.
        """
        datasink = LanceDatasink(
            path,
            schema=schema,
            mode=mode,
            min_rows_per_file=min_rows_per_file,
            max_rows_per_file=max_rows_per_file,
            data_storage_version=data_storage_version,
            storage_options=storage_options,
            table_id=table_id,
            namespace_impl=namespace_impl,
            namespace_properties=namespace_properties,
        )

        self.write_datasink(
            datasink,
            ray_remote_args=ray_remote_args,
            concurrency=concurrency,
        )

    @ConsumptionAPI
    @PublicAPI(stability="alpha", api_group=IOC_API_GROUP)
    def write_kafka(
        self,
        topic: str,
        bootstrap_servers: str,
        key_field: Optional[str] = None,
        key_serializer: str = "string",
        value_serializer: str = "json",
        producer_config: Optional[Dict[str, Any]] = None,
        *,
        ray_remote_args: Optional[Dict[str, Any]] = None,
        concurrency: Optional[int] = None,
    ) -> None:
        """Convenience method to write Ray Dataset to Kafka.

        Examples:
            >>> import ray  # doctest: +SKIP_EXAMPLE
            >>> ds = ray.data.range(100)
            >>> ds.write_kafka("my-topic", "localhost:9092")

        Args:
            topic: Kafka topic name
            bootstrap_servers: Comma-separated Kafka broker addresses
            key_field: Optional field name to use as message key
            key_serializer: Key serialization format ('json', 'string', or 'bytes')
            value_serializer: Value serialization format ('json', 'string', or 'bytes')
            producer_config: Additional Kafka producer configuration (confluent-kafka/librdkafka format)
            ray_remote_args: Kwargs passed to :func:`ray.remote` in the write tasks.
            concurrency: The maximum number of Ray tasks to run concurrently. Set this
                to control number of tasks to run concurrently. This doesn't change the
                total number of tasks run. By default, concurrency is dynamically
                decided based on the available resources.
        """
        sink = KafkaDatasink(
            topic=topic,
            bootstrap_servers=bootstrap_servers,
            key_field=key_field,
            key_serializer=key_serializer,
            value_serializer=value_serializer,
            producer_config=producer_config,
        )
        self.write_datasink(
            sink,
            ray_remote_args=ray_remote_args,
            concurrency=concurrency,
        )

    @ConsumptionAPI(pattern="Time complexity:")
    def write_datasink(
        self,
        datasink: Datasink,
        *,
        ray_remote_args: Optional[Dict[str, Any]] = None,
        concurrency: Optional[int] = None,
    ) -> None:
        """Writes the dataset to a custom :class:`~ray.data.Datasink`.

        Time complexity: O(dataset size / parallelism)

        Args:
            datasink: The :class:`~ray.data.Datasink` to write to.
            ray_remote_args: Kwargs passed to :func:`ray.remote` in the write tasks.
            concurrency: The maximum number of Ray tasks to run concurrently. Set this
                to control number of tasks to run concurrently. This doesn't change the
                total number of tasks run. By default, concurrency is dynamically
                decided based on the available resources.
        """  # noqa: E501
        if ray_remote_args is None:
            ray_remote_args = {}

        if not datasink.supports_distributed_writes:
            if ray.util.client.ray.is_connected():
                raise ValueError(
                    "If you're using Ray Client, Ray Data won't schedule write tasks "
                    "on the driver's node."
                )
            label_selector = ray_remote_args.get("label_selector", {})
            label_selector[
                ray._raylet.RAY_NODE_ID_KEY
            ] = ray.get_runtime_context().get_node_id()
            ray_remote_args["label_selector"] = label_selector
            ray_remote_args.pop("scheduling_strategy", None)

            _validate_head_node_resources_for_local_scheduling(
                ray_remote_args,
                op_description="Writing to a local:// path",
            )

        write_op = Write(
            datasink,
            input_dependencies=[self._logical_plan.dag],
            ray_remote_args=ray_remote_args,
            compute=TaskPoolStrategy(concurrency),
        )
        logical_plan = LogicalPlan(write_op, self.context)

        try:
            # Call on_write_start for _FileDatasink before execution to handle
            # SaveMode checks (ERROR raises, OVERWRITE deletes contents, IGNORE skips)
            # and directory creation. For other datasinks, on_write_start is called
            # automatically by the Write operator when the first input bundle arrives.
            if isinstance(datasink, _FileDatasink):
                datasink.on_write_start()
                # TODO (https://github.com/ray-project/ray/issues/59326): There should be no special handling for skipping writes.
                if datasink._skip_write:
                    logger.info(
                        f"Ignoring write because {datasink.path} already exists"
                    )
                    return

            self._write_ds = Dataset._from_parent(self, logical_plan).materialize()

            iter_, stats, _ = self._write_ds._execute_to_iterator()
            write_results = []

            for bundle in iter_:
                res = ray.get(bundle.block_refs)
                # Generate write result report
                write_results.append(_gen_datasink_write_result(res))

            combined_write_result = WriteResult.combine(*write_results)

            logger.info(
                "Data sink %s finished. %d rows and %s data written.",
                datasink.get_name(),
                combined_write_result.num_rows,
                memory_string(combined_write_result.size_bytes),
            )
            datasink.on_write_complete(combined_write_result)

        except Exception as e:
            datasink.on_write_failed(e)
            raise

    @ConsumptionAPI(
        delegate=(
            "Calling any of the consumption methods on the returned ``DataIterator``"
        ),
        pattern="Returns:",
    )
    @PublicAPI(api_group=CD_API_GROUP)
    def iterator(self) -> DataIterator:
        """Return a :class:`~ray.data.DataIterator` over this dataset.

        Don't call this method directly. Use it internally.

        Returns:
            A :class:`~ray.data.DataIterator` over this dataset.
        """
        return DataIteratorImpl(self)

    @ConsumptionAPI
    @PublicAPI(api_group=CD_API_GROUP)
    def iter_rows(self) -> Iterable[Dict[str, Any]]:
        """Return an iterable over the rows in this dataset.

        Examples:
            >>> import ray
            >>> for row in ray.data.range(3).iter_rows():
            ...     print(row)
            {'id': 0}
            {'id': 1}
            {'id': 2}

        Time complexity: O(1)

        Returns:
            An iterable over the rows in this dataset.
        """
        return self.iterator().iter_rows()

    @ConsumptionAPI
    @PublicAPI(api_group=CD_API_GROUP)
    def iter_batches(
        self,
        *,
        prefetch_batches: int = 1,
        batch_size: Optional[int] = 256,
        batch_format: Optional[str] = "default",
        drop_last: bool = False,
        local_shuffle_buffer_size: Optional[int] = None,
        local_shuffle_seed: Optional[int] = None,
        _collate_fn: Optional[Callable[[DataBatch], CollatedData]] = None,
    ) -> Iterable[DataBatch]:
        """Return an iterable over batches of data.

        This method is useful for model training.

        Examples:

            >>> import ray
            >>> ds = ray.data.read_images("s3://anonymous@ray-example-data/image-datasets/simple")
            >>> for batch in ds.iter_batches(batch_size=2, batch_format="numpy"):
            ...     print(batch)
            {'image': array([[[[...]]]], dtype=uint8)}
            {'image': array([[[[...]]]], dtype=uint8)}

        .. note::

            Breaking out of the for-loop above shuts the streaming executor
            down so it stops producing blocks into the object store. If you
            keep your own reference to the iterator (``it = iter(...)``),
            cleanup is deferred until that reference is dropped — call
            ``it.close()`` to release resources eagerly.

            Some libraries (for example PyTorch Lightning's
            ``limit_train_batches``) hold an ``iter()`` reference
            internally to cap how many batches are consumed. In those
            cases prefer ``ds.limit(n)`` on the dataset so iteration ends
            naturally after ``n`` rows.

        Time complexity: O(1)

        Args:
            prefetch_batches: The number of batches to fetch ahead of the current batch.
                Ray Data prepares batches in background threads while your code consumes
                the current one. If greater than 0, a thread pool formats the batches.
                The pool has ``prefetch_batches`` threads, up to a limit of 4. To change
                the limit, set the ``RAY_DATA_MAX_FORMAT_THREADPOOL_NUM_WORKERS``
                environment variable. If 0, Ray Data doesn't prefetch blocks and formats
                each batch without the thread pool. Defaults to 1.
            batch_size: The number of rows in each batch, or ``None`` to use entire
                blocks as batches (blocks may contain different numbers of rows).
                The final batch may include fewer than ``batch_size`` rows if
                ``drop_last`` is ``False``. Defaults to 256.
            batch_format: If ``"default"`` or ``"numpy"``, batches are
                ``Dict[str, numpy.ndarray]``. If ``"pandas"``, batches are
                ``pandas.DataFrame``. If ``"pyarrow"``, batches are
                ``pyarrow.Table``. If ``"cudf"`` [Experimental], batches are
                ``cudf.DataFrame``.
            drop_last: Whether to drop the last batch if it's incomplete.
            local_shuffle_buffer_size: If not ``None``, Ray Data randomly shuffles the
                data using a local in-memory shuffle buffer, and this value serves as
                the minimum number of rows that must be in the buffer to yield a batch.
                When there are no more rows to add to the buffer, Ray Data drains the
                remaining rows. A larger buffer makes the shuffle more random but might
                increase the latency to the first batch. If this value is smaller than
                ``batch_size``, Ray Data rounds it up to ``batch_size``. Local shuffling
                raises a ``ValueError`` if ``batch_size`` is ``None``.
            local_shuffle_seed: The seed to use for the local random shuffle.
            _collate_fn: A custom function to collate each batch of data.

        Returns:
            An iterable over batches of data.
        """
        batch_format = _apply_batch_format(batch_format)
        return self.iterator()._iter_batches(
            prefetch_batches=prefetch_batches,
            batch_size=batch_size,
            batch_format=batch_format,
            drop_last=drop_last,
            local_shuffle_buffer_size=local_shuffle_buffer_size,
            local_shuffle_seed=local_shuffle_seed,
            _collate_fn=_collate_fn,
        )

    @ConsumptionAPI
    @PublicAPI(api_group=CD_API_GROUP)
    def iter_torch_batches(
        self,
        *,
        prefetch_batches: int = 1,
        batch_size: Optional[int] = 256,
        dtypes: Optional[Union["torch.dtype", Dict[str, "torch.dtype"]]] = None,
        device: Union[TorchDeviceType, Literal["auto"]] = "auto",
        collate_fn: Optional[
            Union[Callable[[Dict[str, np.ndarray]], CollatedData], CollateFn]
        ] = None,
        drop_last: bool = False,
        local_shuffle_buffer_size: Optional[int] = None,
        local_shuffle_seed: Optional[int] = None,
        pin_memory: bool = False,
    ) -> Iterable[TorchBatchType]:
        """Return an iterable over batches of data represented as Torch tensors.

        This iterable yields batches of type ``Dict[str, torch.Tensor]``.
        For more flexibility, call :meth:`~Dataset.iter_batches` and manually convert
        your data to Torch tensors.

        Examples:
            >>> import ray
            >>> for batch in ray.data.range(
            ...     12,
            ... ).iter_torch_batches(batch_size=4):
            ...     print(batch)
            {'id': tensor([0, 1, 2, 3])}
            {'id': tensor([4, 5, 6, 7])}
            {'id': tensor([ 8,  9, 10, 11])}

            Use the ``collate_fn`` to customize how the tensor batch is created.

            >>> from typing import Any, Dict
            >>> import torch
            >>> import numpy as np
            >>> import ray
            >>> def collate_fn(batch: Dict[str, np.ndarray]) -> Any:
            ...     return torch.stack(
            ...         [torch.as_tensor(array) for array in batch.values()],
            ...         axis=1
            ...     )
            >>> dataset = ray.data.from_items([
            ...     {"col_1": 1, "col_2": 2},
            ...     {"col_1": 3, "col_2": 4}])
            >>> for batch in dataset.iter_torch_batches(collate_fn=collate_fn):
            ...     print(batch)
            tensor([[1, 2],
                    [3, 4]])


        Time complexity: O(1)

        Args:
            prefetch_batches: The number of batches to fetch ahead of the current batch.
                Ray Data prepares batches in background threads while your code consumes
                the current one. If greater than 0, a thread pool formats the batches
                and applies ``collate_fn``. The pool has ``prefetch_batches`` threads,
                up to a limit of 4. To change the limit, set the
                ``RAY_DATA_MAX_FORMAT_THREADPOOL_NUM_WORKERS`` environment variable. If
                0, Ray Data doesn't prefetch blocks and formats and collates each batch
                without the thread pool. Defaults to 1.
            batch_size: The number of rows in each batch, or ``None`` to use entire
                blocks as batches (blocks may contain different number of rows).
                The final batch may include fewer than ``batch_size`` rows if
                ``drop_last`` is ``False``. Defaults to 256.
            dtypes: The Torch dtype(s) for the created tensor(s); if ``None``, the dtype
                is inferred from the tensor data. You can't use this parameter with
                ``collate_fn``.
            device: The device on which the tensor should be placed. Defaults to
                "auto" which moves the tensors to the appropriate device when the
                Dataset is passed to Ray Train, and to CPU otherwise. When used
                together with ``collate_fn``, the device transfer only applies if
                the ``collate_fn`` output is a `TensorBatchType`; for other output
                types, you must handle the device transfer manually.
            collate_fn: A function to convert a Numpy batch to a PyTorch tensor batch.
                If the output of ``collate_fn`` is a `TensorBatchType`, it is
                automatically moved to the target device (see ``device``);
                otherwise, you must handle the device transfer manually.
                This is useful for further processing the data after it has been
                batched. Potential use cases include collating along a dimension other
                than the first, padding sequences of various lengths, or generally
                handling batches of different length tensors. If not provided, the
                default collate function is used which simply converts the batch of
                numpy arrays to a batch of PyTorch tensors. This API is still
                experimental and is subject to change. You can't use this parameter in
                conjunction with ``dtypes``.
            drop_last: Whether to drop the last batch if it's incomplete.
            local_shuffle_buffer_size: If not ``None``, Ray Data randomly shuffles the
                data using a local in-memory shuffle buffer, and this value serves as
                the minimum number of rows that must be in the buffer to yield a batch.
                When there are no more rows to add to the buffer, Ray Data drains the
                remaining rows. A larger buffer makes the shuffle more random but might
                increase the latency to the first batch. If this value is smaller than
                ``batch_size``, Ray Data rounds it up to ``batch_size``. Local shuffling
                raises a ``ValueError`` if ``batch_size`` is ``None``.
            local_shuffle_seed: The seed to use for the local random shuffle.
            pin_memory: [Alpha] Pin memory if True and the `collate_fn` output is a
                `TensorBatchType`. It is recommended to use this flag to pin
                memory instead of manually pinning memory in the `collate_fn`.

        Returns:
            An iterable over Torch Tensor batches.

        .. seealso::
            :meth:`Dataset.iter_batches`
                Call this method to manually convert your data to Torch tensors.
        """  # noqa: E501
        return self.iterator().iter_torch_batches(
            prefetch_batches=prefetch_batches,
            batch_size=batch_size,
            dtypes=dtypes,
            device=device,
            collate_fn=collate_fn,
            drop_last=drop_last,
            local_shuffle_buffer_size=local_shuffle_buffer_size,
            local_shuffle_seed=local_shuffle_seed,
            pin_memory=pin_memory,
        )

    @ConsumptionAPI
    @PublicAPI(stability="alpha", api_group=CD_API_GROUP)
    def iter_jax_batches(
        self,
        *,
        prefetch_batches: int = 1,
        batch_size: int = 256,
        dtypes: Optional[
            Union["jax.typing.DTypeLike", Dict[str, "jax.typing.DTypeLike"]]
        ] = None,
        collate_fn: Optional[CollateFn] = None,
        drop_last: bool = False,
        local_shuffle_buffer_size: Optional[int] = None,
        local_shuffle_seed: Optional[int] = None,
        synchronize_batches: bool = False,
        paddings: Optional[
            Union[int, float, bool, Dict[str, Union[int, float, bool]]]
        ] = None,
    ) -> Iterable[Any]:
        """Return an iterable over batches of data represented as JAX arrays.

        This iterable yields batches of type ``Union["jax.Array", Dict[str, "jax.Array"]]``.
        The returned batches will be the global view of the 1D data parallel JAX arrays (sharded along
        the batch dimension) put on all the jax devices.
        Data types are inferred from the underlying NumPy arrays,
        unless specified via ``dtypes``.
        For more flexibility, call :meth:`~Dataset.iter_batches` and manually convert
        your data to JAX arrays.

        .. note::
            The returned JAX Arrays are sharded using an internal 1D mesh created by
            Ray Data. If you are using these arrays within a `jax.set_mesh` context that
            defines a different mesh (e.g., a multi-dimensional mesh or a different device
            ordering), JAX may perform an implicit resharding (communication) when
            the arrays are first used in a JAX operation. To minimize this overhead,
            ensure your training loop's device ordering aligns with the one produced
            by `jax.experimental.mesh_utils.create_device_mesh`.

        Examples:

            >>> import ray
            >>> ds = ray.data.read_csv("s3://anonymous@air-example-data/iris.csv")
            >>> jax_dataset = ds.iter_jax_batches(batch_size=2)
            >>> for batch in jax_dataset:
            ...     print(batch["sepal length (cm)"], batch["target"])
            ...     break
            [5.1 4.9] [0 0]

        Args:
            prefetch_batches: The number of batches to fetch ahead of the current batch.
                Ray Data prepares batches in background threads while your code consumes
                the current one. If greater than 0, a thread pool formats the batches
                and applies ``collate_fn``. The pool has ``prefetch_batches`` threads,
                up to a limit of 4. To change the limit, set the
                ``RAY_DATA_MAX_FORMAT_THREADPOOL_NUM_WORKERS`` environment variable. If
                0, Ray Data doesn't prefetch blocks and formats and collates each batch
                without the thread pool. Defaults to 1.
            batch_size: The number of rows in each batch. Must be divisible
                by the number of local devices. Defaults to 256.
            dtypes: The JAX dtype(s) for the created array(s); if None, the dtype
                will be inferred from the NumPy ndarray data.
            collate_fn: [Alpha] A function to customize how data batches are collated
                before being passed to the model. This is useful for last-mile data
                formatting such as padding, masking, or packaging tensors into custom
                data structures. The input to `collate_fn` may be:

                1. pyarrow.Table, where you should provide a callable class that
                   subclasses `ArrowBatchCollateFn` (recommended for best performance).
                2. Dict[str, np.ndarray], where you should provide a callable class that
                   subclasses `NumpyBatchCollateFn`
                3. pd.DataFrame, where you should provide a callable class that
                   subclasses `PandasBatchCollateFn`

                The output must be a `np.ndarray` or `Dict[str, np.ndarray]`, and will be
                automatically sharded across JAX-addressable devices.
                Note: This function is called in a multi-threaded context; avoid using
                thread-unsafe code.
            drop_last: Whether to drop the last batch if it's incomplete. Defaults to False.
            local_shuffle_buffer_size: If not ``None``, Ray Data randomly shuffles the
                data using a local in-memory shuffle buffer, and this value serves as
                the minimum number of rows that must be in the buffer to yield a batch.
                When there are no more rows to add to the buffer, Ray Data drains the
                remaining rows. A larger buffer makes the shuffle more random but might
                increase the latency to the first batch. If this value is smaller than
                ``batch_size``, Ray Data rounds it up to ``batch_size``. Local shuffling
                raises a ``ValueError`` if ``batch_size`` is ``None``.
            local_shuffle_seed: The seed to use for the local random shuffle.
            synchronize_batches: Whether to synchronize batch shapes across all hosts.
                Setting this to False can improve performance if you guarantee that all
                hosts produce identical batch shapes and counts beforehand.
                Setting this to True can help catch bugs where different hosts
                produce different batch shapes.
            paddings: The value to use for padding the last batch to `batch_size`.
                If a dictionary is provided, it must map column names to padding values.
                If not None, uneven batches will be padded with this value.
                Must be castable to the user-provided dtypes.

        Returns:
            An iterable over JAX Array batches.

        """  # noqa: E501
        return self.iterator().iter_jax_batches(
            prefetch_batches=prefetch_batches,
            batch_size=batch_size,
            dtypes=dtypes,
            collate_fn=collate_fn,
            drop_last=drop_last,
            local_shuffle_buffer_size=local_shuffle_buffer_size,
            local_shuffle_seed=local_shuffle_seed,
            synchronize_batches=synchronize_batches,
            paddings=paddings,
        )

    @ConsumptionAPI
    @Deprecated
    def iter_tf_batches(
        self,
        *,
        prefetch_batches: int = 1,
        batch_size: Optional[int] = 256,
        dtypes: Optional[
            Union["tf.dtypes.DType", Dict[str, "tf.dtypes.DType"]]
        ] = None,  # noqa: F821
        drop_last: bool = False,
        local_shuffle_buffer_size: Optional[int] = None,
        local_shuffle_seed: Optional[int] = None,
    ) -> Iterable[TensorFlowTensorBatchType]:
        """Return an iterable over batches of data represented as TensorFlow tensors.

        This iterable yields batches of type ``Dict[str, tf.Tensor]``.
        For more flexibility, call :meth:`~Dataset.iter_batches` and manually convert
        your data to TensorFlow tensors.

        .. tip::
            If you don't need the additional flexibility provided by this method,
            consider using :meth:`~ray.data.Dataset.to_tf` instead. It's easier
            to use.

        Examples:

            >>> import ray
            >>> ds = ray.data.read_csv("s3://anonymous@air-example-data/iris.csv")
            >>> tf_dataset = ds.iter_tf_batches(batch_size=2)
            >>> for batch in tf_dataset:
            ...     print(batch["sepal length (cm)"], batch["target"])
            ...     break
            tf.Tensor([5.1 4.9], shape=(2,), dtype=float64) tf.Tensor([0 0], shape=(2,), dtype=int64)

        Time complexity: O(1)

        Args:
            prefetch_batches: The number of batches to fetch ahead of the current batch.
                Ray Data prepares batches in background threads while your code consumes
                the current one. If greater than 0, a thread pool formats the batches.
                The pool has ``prefetch_batches`` threads, up to a limit of 4. To change
                the limit, set the ``RAY_DATA_MAX_FORMAT_THREADPOOL_NUM_WORKERS``
                environment variable. If 0, Ray Data doesn't prefetch blocks and formats
                each batch without the thread pool. Defaults to 1.
            batch_size: The number of rows in each batch, or ``None`` to use entire
                blocks as batches (blocks may contain different numbers of rows).
                The final batch may include fewer than ``batch_size`` rows if
                ``drop_last`` is ``False``. Defaults to 256.
            dtypes: The TensorFlow dtype(s) for the created tensor(s); if ``None``, the
                dtype is inferred from the tensor data.
            drop_last: Whether to drop the last batch if it's incomplete.
            local_shuffle_buffer_size: If not ``None``, Ray Data randomly shuffles the
                data using a local in-memory shuffle buffer, and this value serves as
                the minimum number of rows that must be in the buffer to yield a batch.
                When there are no more rows to add to the buffer, Ray Data drains the
                remaining rows. A larger buffer makes the shuffle more random but might
                increase the latency to the first batch. If this value is smaller than
                ``batch_size``, Ray Data rounds it up to ``batch_size``. Local shuffling
                raises a ``ValueError`` if ``batch_size`` is ``None``.
            local_shuffle_seed: The seed to use for the local random shuffle.

        Returns:
            An iterable over TensorFlow Tensor batches.

        .. seealso::
            :meth:`Dataset.iter_batches`
                Call this method to manually convert your data to TensorFlow tensors.
        """  # noqa: E501
        warnings.warn(
            "`iter_tf_batches` is deprecated and will be removed after May 2025. Use "
            "`to_tf` instead.",
            DeprecationWarning,
        )
        return self.iterator().iter_tf_batches(
            prefetch_batches=prefetch_batches,
            batch_size=batch_size,
            dtypes=dtypes,
            drop_last=drop_last,
            local_shuffle_buffer_size=local_shuffle_buffer_size,
            local_shuffle_seed=local_shuffle_seed,
        )

    @ConsumptionAPI
    @PublicAPI(api_group=IOC_API_GROUP)
    def to_tf(
        self,
        feature_columns: Union[str, List[str]],
        label_columns: Union[str, List[str]],
        *,
        additional_columns: Optional[Union[str, List[str]]] = None,
        prefetch_batches: int = 1,
        batch_size: int = 1,
        drop_last: bool = False,
        local_shuffle_buffer_size: Optional[int] = None,
        local_shuffle_seed: Optional[int] = None,
        feature_type_spec: Optional[
            Union["tf.TypeSpec", Dict[str, "tf.TypeSpec"]]
        ] = None,
        label_type_spec: Optional[
            Union["tf.TypeSpec", Dict[str, "tf.TypeSpec"]]
        ] = None,
        additional_type_spec: Optional[
            Union["tf.TypeSpec", Dict[str, "tf.TypeSpec"]]
        ] = None,
    ) -> "tf.data.Dataset":
        """Return a `TensorFlow Dataset <https://www.tensorflow.org/api_docs/python/tf/data/Dataset/>`_
        over this :class:`~ray.data.Dataset`.

        .. warning::
            If your :class:`~ray.data.Dataset` contains ragged tensors, this method errors.
            To prevent errors, :ref:`resize your tensors <transforming_tensors>`.

        Examples:
            >>> import ray
            >>> ds = ray.data.read_csv("s3://anonymous@air-example-data/iris.csv")
            >>> ds
            shape: (?, 5)
            ╭───────────────────┬──────────────────┬───────────────────┬──────────────────┬────────╮
            │ sepal length (cm) ┆ sepal width (cm) ┆ petal length (cm) ┆ petal width (cm) ┆ target │
            │ ---               ┆ ---              ┆ ---               ┆ ---              ┆ ---    │
            │ double            ┆ double           ┆ double            ┆ double           ┆ int64  │
            ╰───────────────────┴──────────────────┴───────────────────┴──────────────────┴────────╯
            (Dataset isn't materialized)

            If your model accepts a single tensor as input, specify a single feature column.

            >>> ds.to_tf(feature_columns="sepal length (cm)", label_columns="target")
            <_OptionsDataset element_spec=(TensorSpec(shape=(None,), dtype=tf.float64, name='sepal length (cm)'), TensorSpec(shape=(None,), dtype=tf.int64, name='target'))>

            If your model accepts a dictionary as input, specify a list of feature columns.

            >>> ds.to_tf(["sepal length (cm)", "sepal width (cm)"], "target")
            <_OptionsDataset element_spec=({'sepal length (cm)': TensorSpec(shape=(None,), dtype=tf.float64, name='sepal length (cm)'), 'sepal width (cm)': TensorSpec(shape=(None,), dtype=tf.float64, name='sepal width (cm)')}, TensorSpec(shape=(None,), dtype=tf.int64, name='target'))>

            If your dataset contains multiple features but your model accepts a single
            tensor as input, combine features with
            :class:`~ray.data.preprocessors.Concatenator`.

            >>> from ray.data.preprocessors import Concatenator
            >>> columns_to_concat = ["sepal length (cm)", "sepal width (cm)", "petal length (cm)", "petal width (cm)"]
            >>> preprocessor = Concatenator(columns=columns_to_concat, output_column_name="features")
            >>> ds = preprocessor.transform(ds)
            >>> ds
            Concatenator
            +- ReadFilesCsvV2
               +- Dataset(num_rows=?, schema=...)
            >>> ds.to_tf("features", "target")
            <_OptionsDataset element_spec=(TensorSpec(shape=(None, 4), dtype=tf.float64, name='features'), TensorSpec(shape=(None,), dtype=tf.int64, name='target'))>

            If your model accepts different types, shapes, or names of tensors as input, specify the type spec.
            If type specs are not specified, they are automatically inferred from the schema of the dataset.

            >>> import tensorflow as tf
            >>> ds.to_tf(
            ...     feature_columns="features",
            ...     label_columns="target",
            ...     feature_type_spec=tf.TensorSpec(shape=(None, 4), dtype=tf.float32, name="features"),
            ...     label_type_spec=tf.TensorSpec(shape=(None,), dtype=tf.float32, name="label")
            ... )
            <_OptionsDataset element_spec=(TensorSpec(shape=(None, 4), dtype=tf.float32, name='features'), TensorSpec(shape=(None,), dtype=tf.float32, name='label'))>

            If your model accepts additional metadata aside from features and label, specify a single additional column or a list of additional columns.
            A common use case is to include sample weights in the data samples and train a ``tf.keras.Model`` with ``tf.keras.Model.fit``.

            >>> import pandas as pd
            >>> ds = ds.add_column("sample weights", lambda df: pd.Series([1] * len(df)))
            >>> ds.to_tf(feature_columns="features", label_columns="target", additional_columns="sample weights")
            <_OptionsDataset element_spec=(TensorSpec(shape=(None, 4), dtype=tf.float64, name='features'), TensorSpec(shape=(None,), dtype=tf.int64, name='target'), TensorSpec(shape=(None,), dtype=tf.int64, name='sample weights'))>

            If your model accepts different types, shapes, or names for the additional metadata, specify the type spec of the additional column.

            >>> ds.to_tf(
            ...     feature_columns="features",
            ...     label_columns="target",
            ...     additional_columns="sample weights",
            ...     additional_type_spec=tf.TensorSpec(shape=(None,), dtype=tf.float32, name="weight")
            ... )
            <_OptionsDataset element_spec=(TensorSpec(shape=(None, 4), dtype=tf.float64, name='features'), TensorSpec(shape=(None,), dtype=tf.int64, name='target'), TensorSpec(shape=(None,), dtype=tf.float32, name='weight'))>

        Args:
            feature_columns: Columns that correspond to model inputs. If this is a
                string, the input data is a tensor. If this is a list, the input data
                is a ``dict`` that maps column names to their tensor representation.
            label_columns: Columns that correspond to model targets. If this is a
                string, the target data is a tensor. If this is a list, the target data
                is a ``dict`` that maps column names to their tensor representation.
            additional_columns: Columns that correspond to sample weights or other metadata.
                If this is a string, the weight data is a tensor. If this is a list, the
                weight data is a ``dict`` that maps column names to their tensor representation.
            prefetch_batches: The number of batches to fetch ahead of the current batch.
                Ray Data prepares batches in background threads while your code consumes
                the current one. If greater than 0, a thread pool formats the batches.
                The pool has ``prefetch_batches`` threads, up to a limit of 4. To change
                the limit, set the ``RAY_DATA_MAX_FORMAT_THREADPOOL_NUM_WORKERS``
                environment variable. If 0, Ray Data doesn't prefetch blocks and formats
                each batch without the thread pool. Defaults to 1.
            batch_size: Record batch size. Defaults to 1.
            drop_last: Set to True to drop the last incomplete batch,
                if the dataset size is not divisible by the batch size. If
                False and the size of the stream is not divisible by the batch
                size, then the last batch is smaller. Defaults to False.
            local_shuffle_buffer_size: If not ``None``, Ray Data randomly shuffles the
                data using a local in-memory shuffle buffer, and this value serves as
                the minimum number of rows that must be in the buffer to yield a batch.
                When there are no more rows to add to the buffer, Ray Data drains the
                remaining rows. A larger buffer makes the shuffle more random but might
                increase the latency to the first batch. If this value is smaller than
                ``batch_size``, Ray Data rounds it up to ``batch_size``. Local shuffling
                raises a ``ValueError`` if ``batch_size`` is ``None``.
            local_shuffle_seed: The seed to use for the local random shuffle.
            feature_type_spec: The `tf.TypeSpec` of `feature_columns`. If there is
                only one column, specify a `tf.TypeSpec`. If there are multiple columns,
                specify a ``dict`` that maps column names to their `tf.TypeSpec`.
                Default is `None` to automatically infer the type of each column.
            label_type_spec: The `tf.TypeSpec` of `label_columns`. If there is
                only one column, specify a `tf.TypeSpec`. If there are multiple columns,
                specify a ``dict`` that maps column names to their `tf.TypeSpec`.
                Default is `None` to automatically infer the type of each column.
            additional_type_spec: The `tf.TypeSpec` of `additional_columns`. If there
                is only one column, specify a `tf.TypeSpec`. If there are multiple
                columns, specify a ``dict`` that maps column names to their `tf.TypeSpec`.
                Default is `None` to automatically infer the type of each column.

        Returns:
            A `TensorFlow Dataset`_ that yields inputs and targets.

        .. seealso::

            :meth:`~ray.data.Dataset.iter_tf_batches`
                Call this method if you need more flexibility.
        """  # noqa: E501

        return self.iterator().to_tf(
            feature_columns=feature_columns,
            label_columns=label_columns,
            additional_columns=additional_columns,
            prefetch_batches=prefetch_batches,
            drop_last=drop_last,
            batch_size=batch_size,
            local_shuffle_buffer_size=local_shuffle_buffer_size,
            local_shuffle_seed=local_shuffle_seed,
            feature_type_spec=feature_type_spec,
            label_type_spec=label_type_spec,
            additional_type_spec=additional_type_spec,
        )

    @ConsumptionAPI(pattern="Time complexity:")
    @PublicAPI(api_group=IOC_API_GROUP)
    def to_daft(self) -> "daft.DataFrame":
        """Convert this :class:`~ray.data.Dataset` into a
        `Daft DataFrame <https://docs.daft.ai/en/stable/api/dataframe/>`_.

        This will convert all the data inside the Ray Dataset into a Daft DataFrame in a zero-copy way
        (using Arrow as the intermediate data format).

        Time complexity: O(dataset size / parallelism)

        Returns:
            A `Daft DataFrame`_ created from this dataset.
        """
        import daft

        return daft.from_ray_dataset(self)

    @ConsumptionAPI(pattern="Time complexity:")
    @PublicAPI(api_group=IOC_API_GROUP)
    def to_dask(
        self,
        meta: Union[
            "pandas.DataFrame",
            "pandas.Series",
            Dict[str, Any],
            Iterable[Any],
            Tuple[Any],
            None,
        ] = None,
        verify_meta: bool = True,
    ) -> "dask.dataframe.DataFrame":
        """Convert this :class:`~ray.data.Dataset` into a
        `Dask DataFrame <https://docs.dask.org/en/stable/generated/dask.dataframe.DataFrame.html#dask.dataframe.DataFrame>`_.

        This is only supported for datasets convertible to Arrow records.

        Note that this function will set the Dask scheduler to Dask-on-Ray
        globally, via the config.

        Time complexity: O(dataset size / parallelism)

        Args:
            meta: An empty `pandas DataFrame`_ or `Series`_ that matches the dtypes and column
                names of the stream. This metadata is necessary for many algorithms in
                dask dataframe to work. For ease of use, some alternative inputs are
                also available. Instead of a DataFrame, a dict of ``{name: dtype}`` or
                iterable of ``(name, dtype)`` can be provided (note that the order of
                the names should match the order of the columns). Instead of a series, a
                tuple of ``(name, dtype)`` can be used.
                By default, this is inferred from the underlying Dataset schema,
                with this argument supplying an optional override.
            verify_meta: If True, Dask will check that the partitions have consistent
                metadata. Defaults to True.

        Returns:
            A `Dask DataFrame`_ created from this dataset.

        .. _pandas DataFrame: https://pandas.pydata.org/docs/reference/api/pandas.DataFrame.html
        .. _Series: https://pandas.pydata.org/docs/reference/api/pandas.Series.html
        """  # noqa: E501
        import dask
        import dask.dataframe as dd
        import pandas as pd
        import pyarrow as pa

        from ray.data._internal.pandas_block import PandasBlockSchema
        from ray.util.client.common import ClientObjectRef
        from ray.util.dask import ray_dask_get

        dask.config.set(scheduler=ray_dask_get)

        @dask.delayed
        def block_to_df(block_ref: ObjectRef[Block]) -> pd.DataFrame:
            if isinstance(block_ref, (ray.ObjectRef, ClientObjectRef)):
                raise ValueError(
                    "Dataset.to_dask() must be used with Dask-on-Ray, please "
                    "set the Dask scheduler to ray_dask_get (located in "
                    "ray.util.dask)."
                )
            return _block_to_df(block_ref)

        if meta is None:
            from ray.data.extensions import TensorDtype

            # Infer Dask metadata from Dataset schema.
            schema = self.schema(fetch_if_missing=True)
            if isinstance(schema, PandasBlockSchema):
                meta = pd.DataFrame(
                    {
                        col: pd.Series(
                            dtype=(
                                dtype
                                if not isinstance(dtype, TensorDtype)
                                else np.object_
                            )
                        )
                        for col, dtype in zip(schema.names, schema.types)
                    }
                )
            elif isinstance(schema, pa.Schema):
                arrow_tensor_ext_types = get_arrow_extension_fixed_shape_tensor_types()

                if any(
                    isinstance(type_, arrow_tensor_ext_types) for type_ in schema.types
                ):
                    meta = pd.DataFrame(
                        {
                            col: pd.Series(
                                dtype=(
                                    dtype.to_pandas_dtype()
                                    if not isinstance(dtype, arrow_tensor_ext_types)
                                    else np.object_
                                )
                            )
                            for col, dtype in zip(schema.names, schema.types)
                        }
                    )
                else:
                    meta = _create_empty_table(schema).to_pandas()

        dfs = []
        for ref_bundle in self.iter_internal_ref_bundles():
            for block_ref in ref_bundle.block_refs:
                dfs.append(block_to_df(block_ref))

        ddf = dd.from_delayed(
            dfs,
            meta=meta,
            verify_meta=verify_meta,
        )
        return ddf

    @ConsumptionAPI(pattern="Time complexity:")
    @PublicAPI(api_group=IOC_API_GROUP)
    def to_mars(self) -> "mars.dataframe.DataFrame":
        """Convert this :class:`~ray.data.Dataset` into a
        `Mars DataFrame <https://mars-project.readthedocs.io/en/latest/reference/dataframe/index.html>`_.

        Time complexity: O(dataset size / parallelism)

        Returns:
            A `Mars DataFrame`_ created from this dataset.
        """  # noqa: E501
        import pandas as pd
        import pyarrow as pa
        from mars.dataframe.datasource.read_raydataset import DataFrameReadRayDataset
        from mars.dataframe.utils import parse_index

        from ray.data._internal.pandas_block import PandasBlockSchema

        refs = self.to_pandas_refs()
        # remove this when https://github.com/mars-project/mars/issues/2945 got fixed
        schema = self.schema()
        if isinstance(schema, Schema):
            schema = schema.base_schema
        if isinstance(schema, PandasBlockSchema):
            dtypes = pd.Series(schema.types, index=schema.names)
        elif isinstance(schema, pa.Schema):
            dtypes = _create_empty_table(schema).to_pandas().dtypes
        else:
            raise NotImplementedError(f"Unsupported format of schema {schema}")
        index_value = parse_index(pd.RangeIndex(-1))
        columns_value = parse_index(dtypes.index, store_data=True)
        op = DataFrameReadRayDataset(refs=refs)
        return op(index_value=index_value, columns_value=columns_value, dtypes=dtypes)

    @ConsumptionAPI(pattern="Time complexity:")
    @PublicAPI(api_group=IOC_API_GROUP)
    def to_modin(self) -> "modin.pandas.dataframe.DataFrame":
        """Convert this :class:`~ray.data.Dataset` into a
        `Modin DataFrame <https://modin.readthedocs.io/en/stable/flow/modin/pandas/dataframe.html>`_.

        This works by first converting this dataset into a distributed set of
        Pandas DataFrames (using :meth:`Dataset.to_pandas_refs`).
        See caveats there. Then the individual DataFrames are used to
        create the Modin DataFrame using
        ``modin.distributed.dataframe.pandas.partitions.from_partitions()``.

        This is only supported for datasets convertible to Arrow records.
        This function induces a copy of the data. For zero-copy access to the
        underlying data, consider using :meth:`.to_arrow_refs` or
        :meth:`.iter_internal_ref_bundles`.

        Time complexity: O(dataset size / parallelism)

        Returns:
            A `Modin DataFrame`_ created from this dataset.
        """  # noqa: E501

        from modin.distributed.dataframe.pandas.partitions import from_partitions

        pd_objs = self.to_pandas_refs()
        return from_partitions(pd_objs, axis=0)

    @ConsumptionAPI(pattern="Time complexity:")
    @PublicAPI(api_group=IOC_API_GROUP)
    def to_spark(self, spark: "pyspark.sql.SparkSession") -> "pyspark.sql.DataFrame":
        """Convert this :class:`~ray.data.Dataset` into a
        `Spark DataFrame <https://spark.apache.org/docs/latest/api/python/reference/pyspark.sql/api/pyspark.sql.DataFrame.html>`_.

        Time complexity: O(dataset size / parallelism)

        Args:
            spark: A `SparkSession`_, which must be created by RayDP (Spark-on-Ray).

        Returns:
            A `Spark DataFrame`_ created from this dataset.

        .. _SparkSession: https://spark.apache.org/docs/latest/api/python/reference/pyspark.sql/api/pyspark.sql.SparkSession.html
        """  # noqa: E501
        import raydp

        schema = self.schema()
        if isinstance(schema, Schema):
            schema = schema.base_schema

        ref_bundles = self.iter_internal_ref_bundles()
        block_refs = _ref_bundles_iterator_to_block_refs_list(ref_bundles)
        return raydp.spark.ray_dataset_to_spark_dataframe(spark, schema, block_refs)

    @ConsumptionAPI(pattern="Time complexity:")
    @PublicAPI(api_group=IOC_API_GROUP)
    def to_pandas(self, limit: Optional[int] = None) -> "pandas.DataFrame":
        """Convert this :class:`~ray.data.Dataset` to a single pandas DataFrame.

        This method errors if the number of rows exceeds the provided ``limit``.
        To truncate the dataset beforehand, call :meth:`.limit`.

        Examples:
            >>> import ray
            >>> ds = ray.data.from_items([{"a": i} for i in range(3)])
            >>> ds.to_pandas()
               a
            0  0
            1  1
            2  2

        Time complexity: O(dataset size)

        Args:
            limit: The maximum number of rows to return. An error is
                raised if the dataset has more rows than this limit. Defaults to
                ``None``, which means no limit.

        Returns:
            A pandas DataFrame created from this dataset, containing a limited
            number of rows.

        Raises:
            ValueError: if the number of rows in the :class:`~ray.data.Dataset` exceeds
                ``limit``.
        """
        if limit is not None:
            count = self.count()
            if count > limit:
                raise ValueError(
                    f"the dataset has more than the given limit of {limit} "
                    f"rows: {count}. If you are sure that a DataFrame with "
                    f"{count} rows will fit in local memory, set "
                    "ds.to_pandas(limit=None) to disable limits."
                )

        builder = PandasBlockBuilder()
        for batch in self.iter_batches(batch_format="pandas", batch_size=None):
            builder.add_block(batch)
        block = builder.build()

        # `PandasBlockBuilder` creates a dataframe with internal extension types like
        # 'TensorDtype'. We use the `to_pandas` method to convert these extension
        # types to regular types.
        df = BlockAccessor.for_block(block).to_pandas()

        # An empty dataset yields no batches above, so the builder produces a
        # DataFrame with no columns. Restore the columns and dtypes from the
        # dataset schema so the result still matches the dataset's structure
        # (issue #59946).
        if df.shape[1] == 0:
            import pyarrow as pa

            schema = self.schema(fetch_if_missing=True)
            if schema is not None and schema.names:
                base_schema = schema.base_schema
                if isinstance(base_schema, pa.Schema):
                    # Route the empty Arrow table through the same
                    # `BlockAccessor.to_pandas()` path used for non-empty blocks
                    # so the two agree on column types (types_mapper, tensor
                    # casting, etc.).
                    df = BlockAccessor.for_block(
                        _create_empty_table(base_schema)
                    ).to_pandas()
                else:
                    import pandas

                    # Pandas-backed schema: preserve per-column dtypes.
                    types = base_schema.types
                    assert len(types) == len(schema.names), (types, schema.names)
                    try:
                        empty_block = pandas.DataFrame(
                            {
                                name: pandas.Series([], dtype=dtype)
                                for name, dtype in zip(schema.names, types)
                            }
                        )
                    except (TypeError, ValueError):
                        # A dtype that can't back an empty Series (e.g. an
                        # exotic extension type): keep the columns at least.
                        df = pandas.DataFrame(columns=list(schema.names))
                    else:
                        # Route through the same `BlockAccessor.to_pandas()`
                        # conversion used for non-empty blocks so internal
                        # extension dtypes (e.g. TensorDtype) are converted
                        # identically.
                        df = BlockAccessor.for_block(empty_block).to_pandas()

        return df

    @ConsumptionAPI(pattern="Time complexity:")
    @DeveloperAPI
    def to_pandas_refs(self) -> List[ObjectRef["pandas.DataFrame"]]:
        """Converts this :class:`~ray.data.Dataset` into a distributed set of Pandas
        dataframes.

        One DataFrame is created for each block in this Dataset.

        This function induces a copy of the data. For zero-copy access to the
        underlying data, consider using :meth:`Dataset.to_arrow_refs` or
        :meth:`Dataset.iter_internal_ref_bundles`.

        Examples:
            >>> import ray
            >>> ds = ray.data.range(10, override_num_blocks=2)
            >>> refs = ds.to_pandas_refs()
            >>> len(refs)
            2

        Time complexity: O(dataset size / parallelism)

        Returns:
            A list of remote pandas DataFrames created from this dataset.
        """

        block_to_df = cached_remote_fn(_block_to_df)
        label_selector = self.context.execution_options.label_selector
        if label_selector:
            block_to_df = block_to_df.options(label_selector=label_selector)
        pandas_refs = []
        for bundle in self.iter_internal_ref_bundles():
            for block_ref in bundle.block_refs:
                pandas_refs.append(block_to_df.remote(block_ref))
        return pandas_refs

    @DeveloperAPI
    def to_numpy_refs(
        self, *, column: Optional[str] = None
    ) -> List[ObjectRef[np.ndarray]]:
        """Converts this :class:`~ray.data.Dataset` into a distributed set of NumPy
        ndarrays or dictionary of NumPy ndarrays.

        This is only supported for datasets convertible to NumPy ndarrays.
        This function induces a copy of the data. For zero-copy access to the
        underlying data, consider using :meth:`Dataset.to_arrow_refs` or
        :meth:`Dataset.iter_internal_ref_bundles`.

        Examples:
            >>> import ray
            >>> ds = ray.data.range(10, override_num_blocks=2)
            >>> refs = ds.to_numpy_refs()
            >>> len(refs)
            2

        Time complexity: O(dataset size / parallelism)

        Args:
            column: The name of the column to convert to numpy. If ``None``, all columns
                are used. If multiple columns are specified, each returned
                future represents a dict of ndarrays. Defaults to None.

        Returns:
            A list of remote NumPy ndarrays created from this dataset.
        """
        block_to_ndarray = cached_remote_fn(_block_to_ndarray)
        label_selector = self.context.execution_options.label_selector
        if label_selector:
            block_to_ndarray = block_to_ndarray.options(label_selector=label_selector)
        numpy_refs = []
        for bundle in self.iter_internal_ref_bundles():
            for block_ref in bundle.block_refs:
                numpy_refs.append(block_to_ndarray.remote(block_ref, column=column))
        return numpy_refs

    @ConsumptionAPI(pattern="Time complexity:")
    @DeveloperAPI
    def to_arrow_refs(self) -> List[ObjectRef["pyarrow.Table"]]:
        """Convert this :class:`~ray.data.Dataset` into a distributed set of PyArrow
        tables.

        One PyArrow table is created for each block in this Dataset.

        This method is only supported for datasets convertible to PyArrow tables.
        This function is zero-copy if the existing data is already in PyArrow
        format. Otherwise, the data is converted to PyArrow format.

        Examples:
            >>> import ray
            >>> ds = ray.data.range(10, override_num_blocks=2)
            >>> refs = ds.to_arrow_refs()
            >>> len(refs)
            2

        Time complexity: O(1) unless conversion is required.

        Returns:
            A list of remote PyArrow tables created from this dataset.
        """
        import pyarrow as pa

        ref_bundle: RefBundle = self._execute()
        block_refs: List[
            ObjectRef["pyarrow.Table"]
        ] = _ref_bundles_iterator_to_block_refs_list([ref_bundle])
        # Schema is safe to call since we have already triggered execution with
        # self._execute(), which will cache the schema
        schema = self.schema(fetch_if_missing=True)
        if isinstance(schema, Schema):
            schema = schema.base_schema
        if isinstance(schema, pa.Schema):
            # Zero-copy path.
            return block_refs

        block_to_arrow = cached_remote_fn(_block_to_arrow)
        label_selector = self.context.execution_options.label_selector
        if label_selector:
            block_to_arrow = block_to_arrow.options(label_selector=label_selector)
        return [block_to_arrow.remote(block) for block in block_refs]

    @Deprecated(
        message="`to_random_access_dataset()` is unmaintained and will be removed in a future release.",
        warning=True,
    )
    def to_random_access_dataset(
        self,
        key: str,
        num_workers: Optional[int] = None,
    ) -> RandomAccessDataset:
        """Convert this dataset into a distributed RandomAccessDataset (EXPERIMENTAL).

        RandomAccessDataset partitions the dataset across the cluster by the given
        sort key, providing efficient random access to records via binary search. A
        number of worker actors are created, each of which has zero-copy access to the
        underlying sorted data blocks of the dataset.

        Note that the key must be unique in the dataset. If there are duplicate keys,
        an arbitrary value is returned.

        This is only supported for Arrow-format datasets.

        Args:
            key: The key column over which records can be queried.
            num_workers: The number of actors to use to serve random access queries.
                By default, this is determined by multiplying the number of Ray nodes
                in the cluster by four. As a rule of thumb, you can expect each worker
                to provide ~3000 records / second via ``get_async()``, and
                ~10000 records / second via ``multiget()``.

        Returns:
            A :class:`~ray.data.random_access_dataset.RandomAccessDataset` that
            provides efficient distributed random access to records in the dataset
            by the specified key.
        """
        if num_workers is None:
            num_workers = 4 * len(ray.nodes())
        return RandomAccessDataset(self, key, num_workers=num_workers)

    @ConsumptionAPI(pattern="store memory.", insert_after=True)
    @PublicAPI(api_group=E_API_GROUP)
    def materialize(self) -> "MaterializedDataset":
        """Execute and materialize this dataset into object store memory.

        This can be used to read all blocks into memory. By default, Dataset
        doesn't read blocks from the datasource until the first transform.

        Note that this does not mutate the original Dataset. Only the blocks of the
        returned MaterializedDataset class are pinned in memory.

        Examples:
            >>> import ray
            >>> ds = ray.data.range(10)
            >>> materialized_ds = ds.materialize()
            >>> materialized_ds
            shape: (10, 1)
            ╭───────╮
            │ id    │
            │ ---   │
            │ int64 │
            ╞═══════╡
            │ 0     │
            │ 1     │
            │ 2     │
            │ 3     │
            │ 4     │
            │ 5     │
            │ 6     │
            │ 7     │
            │ 8     │
            │ 9     │
            ╰───────╯
            (Showing 10 of 10 rows)

        Returns:
            A MaterializedDataset holding the materialized data blocks.
        """
        copy = Dataset.copy(self, _deep_copy=True, _as=MaterializedDataset)

        bundle: RefBundle = copy._execute()
        blocks_with_metadata = bundle.blocks

        # TODO(hchen): Here we generate the same number of blocks as
        # the original Dataset. Because the old code path does this, and
        # some unit tests implicily depend on this behavior.
        # After we remove the old code path, we should consider merging
        # some blocks for better perf.
        ref_bundles = [
            RefBundle(
                blocks=[block_with_metadata],
                owns_blocks=False,
                schema=bundle.schema,
            )
            for block_with_metadata in blocks_with_metadata
        ]
        logical_plan = LogicalPlan(InputData(input_data=ref_bundles), self.context)
        output = MaterializedDataset(
            logical_plan,
            copy.context,
            copy._raw_stats(),
        )
        # Metrics are tagged with `copy`s uuid, update the output uuid with
        # this so the user can access the metrics label.
        output.set_name(copy.name)
        output._set_uuid(copy._get_uuid())
        output._execute()  # Populates the cache from the InputData source operator.
        return output

    @PublicAPI(api_group=IM_API_GROUP)
    def stats(self) -> str:
        """Returns a string containing execution timing information.

        Note that this does not trigger execution, so if the dataset has not yet
        executed, an empty string is returned.

        Examples:

        >>> import ray
        >>> ds = ray.data.range(10)
        >>> ds.stats()
        ''
        >>> ds = ds.materialize()
        >>> print(ds.stats())
        Operator 1 ReadRange...: ... tasks executed, ... blocks produced in ...
        * Remote wall time: ...

        Returns:
            A string containing execution timing information, or an empty string if
            the dataset has not been executed.
        """
        return self.get_stats_summary().to_string()

    @PublicAPI(api_group=IM_API_GROUP, stability="alpha")
    def explain(self) -> None:
        """Show the logical plan and physical plan of the dataset.

        Examples:

        >>> import ray
        >>> from ray.data import Dataset
        >>> ds: Dataset = ray.data.range(10,  override_num_blocks=10)
        >>> ds = ds.map(lambda x: x + 1)
        >>> ds.explain()
        <BLANKLINE>
        -------- Logical Plan --------
        MapRows[Map(<lambda>)]
        +- Read[ReadRange]
        <BLANKLINE>
        -------- Logical Plan (Optimized) --------
        MapRows[Map(<lambda>)]
        +- Read[ReadRange]
        <BLANKLINE>
        -------- Physical Plan --------
        TaskPoolMapOperator[Map(<lambda>)]
        +- TaskPoolMapOperator[ReadRange]
           +- InputDataBuffer[Input]
        <BLANKLINE>
        -------- Physical Plan (Optimized) --------
        TaskPoolMapOperator[ReadRange->Map(<lambda>)]
        +- InputDataBuffer[Input]
        <BLANKLINE>
        """
        print(explain_plan(self._logical_plan))

    def _get_stats_summary(self) -> DatasetStatsSummary:
        return self._raw_stats().to_summary()

    @DeveloperAPI
    def get_stats_summary(self, detail: bool = False) -> DatasetStatsSummary:
        """Get stats summary from dataset, handling both streaming and plan stats.

        After materialize() with streaming execution, stats are stored in
        _current_executor. This method returns the correct stats summary
        regardless of execution mode.

        Args:
            detail: If True, also collect scheduling overhead statistics
                via the Ray State API.

        Returns:
            DatasetStatsSummary object containing execution statistics.
        """
        if self._current_executor:
            summary = self._current_executor.get_stats().to_summary()
        elif self._write_ds is not None and self._write_ds._has_computed_output():
            summary = self._write_ds.get_stats_summary(detail=detail)
        else:
            summary = self._raw_stats().to_summary()

        if detail:
            from ray.data._internal.scheduling_overhead import (
                collect_scheduling_overhead,
            )

            op_names = [op.operator_name for op in summary.operators_stats]
            overhead_by_op = collect_scheduling_overhead(op_names)
            for op in summary.operators_stats:
                if op.operator_name in overhead_by_op:
                    op.scheduling_overhead = overhead_by_op[op.operator_name]

        return summary

    @ConsumptionAPI(pattern="Examples:")
    @DeveloperAPI
    def iter_internal_ref_bundles(self) -> Iterator[RefBundle]:
        """Get an iterator over ``RefBundles``
        belonging to this Dataset. Calling this function doesn't keep
        the data materialized in-memory.

        Examples:
            >>> import ray
            >>> ds = ray.data.range(1)
            >>> for ref_bundle in ds.iter_internal_ref_bundles():
            ...     for entry in ref_bundle.blocks:
            ...         block = ray.get(entry.ref)

        Returns:
            An iterator over this Dataset's ``RefBundles``.
        """
        # We don't capture executor here so we can keep it alive post
        # Dataset clean up.
        iter_ref_bundles, _, _ = self._execute_to_iterator(capture_executor=False)
        self._synchronize_progress_bar()
        return iter_ref_bundles

    @DeveloperAPI
    def has_serializable_lineage(self) -> bool:
        """Whether this dataset's lineage is able to be serialized for storage and
        later deserialized, possibly on a different cluster.

        Only datasets that are created from data that we know will still exist at
        deserialization time, e.g. data external to this Ray cluster such as persistent
        cloud object stores, support lineage-based serialization. All of the
        ray.data.read_*() APIs support lineage-based serialization.

        Examples:

            >>> import ray
            >>> ray.data.from_items(list(range(10))).has_serializable_lineage()
            False
            >>> ray.data.read_csv("s3://anonymous@ray-example-data/iris.csv").has_serializable_lineage()
            True

        Returns:
            ``True`` if the dataset's lineage can be serialized and later deserialized,
            possibly on a different cluster; ``False`` otherwise.
        """  # noqa: E501
        return all(
            op.is_lineage_serializable()
            for op in self._logical_plan.dag.post_order_iter()
        )

    @DeveloperAPI
    def serialize_lineage(self) -> bytes:
        """Serialize this dataset's lineage, not the actual data or the existing data
        futures, to bytes that can be stored and later deserialized, possibly on a
        different cluster.

        Note that this uses pickle and will drop all computed data, and that everything
        is recomputed from scratch after deserialization.

        Use :py:meth:`Dataset.deserialize_lineage` to deserialize the serialized
        bytes returned from this method into a Dataset.

        .. note::
            Unioned and zipped datasets, produced by :py:meth`Dataset.union` and
            :py:meth:`Dataset.zip`, are not lineage-serializable.

        Examples:

            >>> import ray
            >>> ds = ray.data.read_csv("s3://anonymous@ray-example-data/iris.csv")
            >>> serialized_ds = ds.serialize_lineage()
            >>> ds = ray.data.Dataset.deserialize_lineage(serialized_ds)
            >>> print(ds)
            shape: (?, 5)
            ╭───────────────────┬──────────────────┬───────────────────┬──────────────────┬────────╮
            │ sepal length (cm) ┆ sepal width (cm) ┆ petal length (cm) ┆ petal width (cm) ┆ target │
            │ ---               ┆ ---              ┆ ---               ┆ ---              ┆ ---    │
            │ double            ┆ double           ┆ double            ┆ double           ┆ int64  │
            ╰───────────────────┴──────────────────┴───────────────────┴──────────────────┴────────╯
            (Dataset isn't materialized)


        Returns:
            Serialized bytes containing the lineage of this dataset.
        """
        if not self.has_serializable_lineage():
            raise ValueError(
                "Lineage-based serialization is not supported for this stream, which "
                "means that it cannot be used as a tunable hyperparameter. "
                "Lineage-based serialization is explicitly NOT supported for unioned "
                "or zipped datasets (see docstrings for those methods), and is only "
                "supported for datasets created from data that we know will still "
                "exist at deserialization time, e.g. external data in persistent cloud "
                "object stores or in-memory data from long-lived clusters. Concretely, "
                "all ray.data.read_*() APIs should support lineage-based "
                "serialization, while all of the ray.data.from_*() APIs do not. To "
                "allow this stream to be serialized to storage, write the data to an "
                "external store (such as AWS S3, GCS, or Azure Blob Storage) using the "
                "Dataset.write_*() APIs, and serialize a new dataset reading "
                "from the external store using the ray.data.read_*() APIs."
            )
        # Copy Dataset and clear the cache so only the lineage is serialized.
        ds = Dataset.copy(self, _deep_copy=True)
        ds._cache.clear()
        ds._set_uuid(self._get_uuid())

        def _reduce_remote_fn(rf: ray.remote_function.RemoteFunction):
            # Custom reducer for Ray remote function handles that allows for
            # cross-cluster serialization.
            # This manually unsets the last export session and job to force re-exporting
            # of the function when the handle is deserialized on a new cluster.
            # TODO(Clark): Fix this in core Ray, see issue:
            # https://github.com/ray-project/ray/issues/24152.
            reconstructor, args, state = rf.__reduce__()
            state["_last_export_session_and_job"] = None
            return reconstructor, args, state

        context = ray._private.worker.global_worker.get_serialization_context()
        try:
            context._register_cloudpickle_reducer(
                ray.remote_function.RemoteFunction, _reduce_remote_fn
            )
            serialized = pickle.dumps(ds)
        finally:
            context._unregister_cloudpickle_reducer(ray.remote_function.RemoteFunction)
        return serialized

    @staticmethod
    @DeveloperAPI
    def deserialize_lineage(serialized_ds: bytes) -> "Dataset":
        """Deserialize the provided lineage-serialized Dataset.

        This uses pickle, and assumes that the provided serialized bytes were
        serialized using :py:meth:`Dataset.serialize_lineage`.

        Examples:

            >>> import ray
            >>> ds = ray.data.read_csv("s3://anonymous@ray-example-data/iris.csv")
            >>> serialized_ds = ds.serialize_lineage()
            >>> ds = ray.data.Dataset.deserialize_lineage(serialized_ds)
            >>> print(ds)
            shape: (?, 5)
            ╭───────────────────┬──────────────────┬───────────────────┬──────────────────┬────────╮
            │ sepal length (cm) ┆ sepal width (cm) ┆ petal length (cm) ┆ petal width (cm) ┆ target │
            │ ---               ┆ ---              ┆ ---               ┆ ---              ┆ ---    │
            │ double            ┆ double           ┆ double            ┆ double           ┆ int64  │
            ╰───────────────────┴──────────────────┴───────────────────┴──────────────────┴────────╯
            (Dataset isn't materialized)

        Args:
            serialized_ds: The serialized Dataset that we wish to deserialize.

        Returns:
            A deserialized ``Dataset`` instance.
        """
        return pickle.loads(serialized_ds)

    @property
    @DeveloperAPI
    def context(self) -> DataContext:
        """Return the DataContext used to create this Dataset."""
        return self._context

    def _aggregate_on(
        self, agg_cls: type, on: Optional[Union[str, List[str]]], *args, **kwargs
    ):
        """Helper for aggregating on a particular subset of the dataset.

        This validates the `on` argument, and converts a list of column names
        or lambdas to a multi-aggregation. A null `on` results in a
        multi-aggregation on all columns for an Arrow Dataset, and a single
        aggregation on the entire row for a simple Dataset.
        """
        aggs = self._build_multicolumn_aggs(agg_cls, on, *args, **kwargs)
        return self.aggregate(*aggs)

    def _build_multicolumn_aggs(
        self,
        agg_cls: type,
        on: Optional[Union[str, List[str]]],
        *args,
        skip_cols: Optional[List[str]] = None,
        **kwargs,
    ):
        """Build set of aggregations for applying a single aggregation to
        multiple columns.
        """
        # Expand None into an aggregation for each column.
        if on is None:
            schema = self.schema(fetch_if_missing=True)
            if schema is not None and not isinstance(schema, type):
                if not skip_cols:
                    skip_cols = []
                if len(schema.names) > 0:
                    on = [col for col in schema.names if col not in skip_cols]

        if not isinstance(on, list):
            on = [on]

        if len(on) == 0:
            raise ValueError("At least 1 column to aggregate on has to be provided")

        return [agg_cls(on_, *args, **kwargs) for on_ in on]

    def _aggregate_result(self, result: Union[Tuple, Mapping]) -> U:
        if result is not None and len(result) == 1:
            if isinstance(result, tuple):
                return result[0]
            else:
                # NOTE (kfstorm): We cannot call `result[0]` directly on
                # `PandasRow` because indexing a column with position is not
                # supported by pandas.
                return list(result.values())[0]
        else:
            return result

    @repr_with_fallback(["ipywidgets", "8"])
    def _repr_mimebundle_(self, **kwargs: Any) -> Dict[str, Any]:
        """Return a mimebundle with an ipywidget repr and a simple text repr.

        Depending on the frontend where the data is being displayed,
        different mimetypes are used from this bundle.
        See https://ipython.readthedocs.io/en/stable/config/integrating.html
        for information about this method, and
        https://ipywidgets.readthedocs.io/en/latest/embedding.html
        for more information about the jupyter widget mimetype.

        Args:
            **kwargs: Additional arguments passed to the widget's _repr_mimebundle_ method.

        Returns:
            A mimebundle containing an ipywidget repr and a simple text repr.
        """
        import ipywidgets

        title = ipywidgets.HTML(f"<h2>{self.__class__.__name__}</h2>")
        tab = self._tab_repr_()
        widget = ipywidgets.VBox([title, tab], layout=ipywidgets.Layout(width="100%"))

        # Get the widget mime bundle, but replace the plaintext
        # with the Datastream repr
        bundle = widget._repr_mimebundle_(**kwargs)
        bundle.update(
            {
                "text/plain": repr(self),
            }
        )
        return bundle

    def _tab_repr_(self):
        from ipywidgets import HTML, Tab

        metadata = {
            "num_blocks": self._logical_plan.initial_num_blocks(),
            "num_rows": self._meta_count(),
        }
        # Show metadata if available, but don't trigger execution.
        schema = self.schema(fetch_if_missing=False)
        if schema is None:
            schema_repr = Template("rendered_html_common.html.j2").render(
                content="<h5>Unknown schema</h5>"
            )
        elif isinstance(schema, type):
            schema_repr = Template("rendered_html_common.html.j2").render(
                content=f"<h5>Data type: <code>{html.escape(str(schema))}</code></h5>"
            )
        else:
            schema_data = {}
            for sname, stype in zip(schema.names, schema.types):
                schema_data[sname] = getattr(stype, "__name__", str(stype))

            schema_repr = Template("scrollableTable.html.j2").render(
                table=tabulate(
                    tabular_data=schema_data.items(),
                    tablefmt="html",
                    showindex=False,
                    headers=["Name", "Type"],
                ),
                max_height="300px",
            )

        children = []
        children.append(
            HTML(
                Template("scrollableTable.html.j2").render(
                    table=tabulate(
                        tabular_data=metadata.items(),
                        tablefmt="html",
                        showindex=False,
                        headers=["Field", "Value"],
                    ),
                    max_height="300px",
                )
            )
        )
        children.append(HTML(schema_repr))
        return Tab(children, titles=["Metadata", "Schema"])

    def __repr__(self) -> str:
        return self._tabular_repr()

    def _tabular_repr(self) -> str:
        schema = self.schema(fetch_if_missing=False)
        if schema is None or not isinstance(schema, Schema):
            return build_dataset_summary_repr(self)

        is_materialized = isinstance(self, MaterializedDataset)
        return build_dataset_ascii_repr(self, schema, is_materialized)

    def __str__(self) -> str:
        return repr(self)

    def __bool__(self) -> bool:
        # Prevents `__len__` from being called to check if it is None
        # see: issue #25152
        return True

    def __len__(self) -> int:
        raise AttributeError(
            "Use `ds.count()` to compute the length of a distributed Dataset. "
            "This may be an expensive operation."
        )

    def __iter__(self):
        raise TypeError(
            "`Dataset` objects aren't iterable. To iterate records, call "
            "`ds.iter_rows()` or `ds.iter_batches()`. For more information, read "
            "https://docs.ray.io/en/latest/data/iterating-over-data.html."
        )

    def _block_num_rows(self) -> List[int]:
        get_num_rows = cached_remote_fn(_get_num_rows)
        label_selector = self.context.execution_options.label_selector
        if label_selector:
            get_num_rows = get_num_rows.options(label_selector=label_selector)
        num_rows = []
        for ref_bundle in self.iter_internal_ref_bundles():
            for block_ref in ref_bundle.block_refs:
                num_rows.append(get_num_rows.remote(block_ref))
        return ray.get(num_rows)

    def _raw_stats(self) -> DatasetStats:
        """Return the DatasetStats object for this dataset's execution.

        If the dataset hasn't been executed, returns an empty stats object.
        """
        stats = self._cache.get_stats()
        if not stats:
            return DatasetStats(metadata={}, parent=None)
        return stats

    def _has_computed_output(self) -> bool:
        """Whether this dataset has cached output from a prior execution."""
        return self._cache.get_bundle(self._logical_plan.dag) is not None

    def _meta_count(self) -> Optional[int]:
        """Get the number of rows after applying all plan optimizations, if possible.

        This method will never trigger any computation.

        Returns:
            The number of records of the result Dataset, or None.
        """
        dag = self._logical_plan.dag
        num_rows = self._cache.get_num_rows(dag)
        if num_rows is None:
            num_rows = dag.infer_metadata().num_rows
        return num_rows

    def _get_uuid(self) -> str:
        return self._uuid

    def _set_uuid(self, uuid: str) -> None:
        self._uuid = uuid
        self._in_stats.dataset_uuid = uuid

    def _synchronize_progress_bar(self):
        """Flush progress bar output by shutting down the current executor.

        This should be called at the end of all blocking APIs (e.g., `take`), but not
        async APIs (e.g., `iter_batches`).

        The streaming executor runs in a separate generator / thread, so it is
        possible the shutdown logic runs even after a call to retrieve rows from the
        stream has finished. Explicit shutdown avoids this, which can clobber console
        output (https://github.com/ray-project/ray/issues/32414).
        """
        if self._current_executor:
            # NOTE: This method expected to have executor fully shutdown upon returning
            #       from this method
            self._current_executor.shutdown(force=True)
            self._current_executor = None

    def _create_executor(self, has_external_consumer: bool) -> "StreamingExecutor":
        """Create a StreamingExecutor for this dataset.

        Increments _run_index and tags the executor with get_dataset_id().

        Args:
            has_external_consumer: Whether an external consumer (an iterator or
                ``streaming_split``) pulls the output, rather than this dataset's
                caller collecting every output bundle itself. No default: each
                caller states which kind of execution it starts.

        Returns:
            The ``StreamingExecutor`` for this dataset.

        NOTE: Executor will be shutdown upon either of the 2 following conditions:

            - Iterator is fully exhausted (ie until StopIteration is raised)
            - Executor instances is garbage-collected
        """
        from ray.data._internal.execution.streaming_executor import (
            get_streaming_executor_cls,
        )

        self._run_index += 1
        return get_streaming_executor_cls(self._context)(
            self._context,
            self.get_dataset_id(),
            has_external_consumer=has_external_consumer,
        )

    def _initial_stats(self) -> DatasetStats:
        """The initial stats to seed a fresh executor for this dataset.

        For Datasets created from `read_xxx`, `self._in_stats` is empty/unused and
        we return a fresh empty stats object — `read_xxx` operators are translated
        into physical operators that emit their own stats.

        For Datasets created from `from_xxx`, the input data isn't visible to the
        executor (it's wrapped in `InputDataBuffer`, which is skipped when stats
        are generated). We must seed `_in_stats` so the from-side metadata isn't
        lost.
        """
        if self._cache.get_bundle(self._logical_plan.dag) is not None:
            return self._cache.get_stats()
        if self._logical_plan.has_lazy_input():
            return DatasetStats(metadata={}, parent=None)
        return self._in_stats

    def _execute_dag(
        self,
        executor: "Executor",
        preserve_order: bool = False,
    ) -> "OutputIterator":
        """Optimize the logical plan and start the executor.

        Returns the executor's output iterator over RefBundles. Used by both
        `_execute()` (which drains the iterator into a single RefBundle) and
        `_build_bundle_iterator()` (which streams the iterator to the caller).
        """
        from ray.data._internal.logical.optimizers import get_execution_plan

        record_operators_usage(self._logical_plan.dag)

        # Enforce ordering for plans that require it (Zip, Sort). Do this before
        # planning: planners read it, e.g. ListFiles sorts nested listings.
        if preserve_order or self._logical_plan.require_preserve_order():
            executor._options.preserve_order = True

        physical_plan, callbacks = get_execution_plan(self._logical_plan)
        dag = physical_plan.dag
        stats = self._initial_stats()

        return executor.execute(dag, initial_stats=stats, callbacks=callbacks)

    def _build_bundle_iterator(
        self,
        executor: "Executor",
        preserve_order: bool = False,
    ) -> "OutputIterator":
        """Build a metadata-collecting bundle iterator over `executor`'s output.

        The returned iterator writes num_rows / size_bytes / schema back to
        `self._cache` once it is fully exhausted. Used by both eager dataset
        iteration (`_execute_to_iterator`) and streaming-split iteration
        (`StreamSplitDataIterator`).
        """
        bundle_iter = self._execute_dag(executor, preserve_order=preserve_order)
        return _CacheMetadataIterator(bundle_iter, executor._topology, self)

    @omit_traceback_stdout
    def _execute(self, preserve_order: bool = False) -> RefBundle:
        """Execute this dataset eagerly, returning a RefBundle.

        Returns the cached RefBundle if execution has already happened against
        the current logical plan; otherwise runs the StreamingExecutor end-to-end,
        captures stats and memory-spill metrics, and writes them back to the cache.
        """
        if not ray.available_resources().get("CPU"):
            if log_once("cpu_warning"):
                logger.warning(
                    "Warning: The Ray cluster currently does not have any "
                    "available CPUs. The Dataset job will hang unless more CPUs "
                    "are freed up. A common reason is that cluster resources are "
                    "used by Actors or Tune trials; see the following link for "
                    "more details: "
                    "https://docs.ray.io/en/latest/data/data-internals.html#ray-data-and-tune"
                )

        if self._cache.get_bundle(self._logical_plan.dag) is None:
            if (
                isinstance(self._logical_plan.dag, SourceOperator)
                and self._logical_plan.dag.output_data() is not None
            ):
                # Already-materialized source (e.g., `from_pandas`): skip
                # execution and return the output data directly. Avoids
                # recording empty-plan execution metrics.
                stats = self._initial_stats()
                output_bundles = self._logical_plan.dag.output_data()
                owns_blocks = all(b.owns_blocks for b in output_bundles)
                schema = _take_first_non_empty_schema(b.schema for b in output_bundles)
                bundle = RefBundle(
                    [entry for bundle in output_bundles for entry in bundle.blocks],
                    owns_blocks=owns_blocks,
                    schema=schema,
                )
            else:
                # Every output bundle is collected below, not pulled by a
                # consumer outside the executor.
                with self._create_executor(has_external_consumer=False) as executor:
                    bundles = self._execute_dag(executor, preserve_order=preserve_order)
                    bundle = RefBundle.merge_ref_bundles(list(bundles))
                    executor.get_stats().set_uuid_recursive(self._uuid)
                stats = executor.get_stats()
                stats_summary_string = stats.to_summary().to_string(
                    include_parent=False
                )
                if self._context.enable_auto_log_stats:
                    logger.info(stats_summary_string)

            # Retrieve cluster-wide memory-spill stats.
            try:
                reply = get_memory_info_reply(
                    get_state_from_address(ray.get_runtime_context().gcs_address)
                )
                if reply.store_stats.spill_time_total_s > 0:
                    stats.global_bytes_spilled = int(
                        reply.store_stats.spilled_bytes_total
                    )
                if reply.store_stats.restore_time_total_s > 0:
                    stats.global_bytes_restored = int(
                        reply.store_stats.restored_bytes_total
                    )
            except Exception as e:
                logger.debug(
                    "Skipping recording memory spilled and restored statistics due "
                    f"to exception: {e}"
                )

            stats.dataset_bytes_spilled = 0

            def collect_stats(cur_stats):
                stats.dataset_bytes_spilled += cur_stats.extra_metrics.get(
                    "obj_store_mem_spilled", 0
                )
                for parent in cur_stats.parents:
                    collect_stats(parent)

            collect_stats(stats)

            stats.dataset_uuid = self._uuid
            self._cache.set_bundle(self._logical_plan.dag, bundle)
            self._cache.set_stats(stats)

        bundle = self._cache.get_bundle(self._logical_plan.dag)
        assert bundle is not None
        return bundle

    @omit_traceback_stdout
    def _execute_to_iterator(
        self, capture_executor: bool = True
    ) -> Tuple[Iterator[RefBundle], DatasetStats, Optional["StreamingExecutor"]]:
        """Execute this dataset and return a streaming iterator over RefBundles.

        Args:
            capture_executor: If True, store the executor on `self._current_executor`
                so it can be shut down on Dataset GC. Set False when an intermediate
                Dataset is about to be unreferenced (e.g.,
                ``ds.map_batches(...).iter_internal_ref_bundles()``).

        Returns:
            Tuple ``(bundle_iterator, stats, executor)``. Executor is ``None`` on
            cache-hit.
        """
        cached_bundle = self._cache.get_bundle(self._logical_plan.dag)
        if cached_bundle is not None:
            if capture_executor:
                self._current_executor = None
            return iter([cached_bundle]), self._cache.get_stats(), None

        executor = self._create_executor(has_external_consumer=True)
        bundle_iter = self._build_bundle_iterator(executor)

        # Force execution of the first bundle so executor.get_stats() is populated
        # before we cache it (executor returns a generator that is lazy until next()).
        gen = iter(bundle_iter)
        try:
            bundle_iter = itertools.chain([next(gen)], gen)
        except StopIteration:
            pass

        self._cache.set_stats(executor.get_stats())

        if capture_executor:
            # Capture current executor to be able to clean it up properly,
            # once dataset is garbage-collected
            self._current_executor = executor

        return bundle_iter, self._cache.get_stats(), executor

    def __getstate__(self):
        # Note: excludes _current_executor which is not serializable.
        return {
            "uuid": self._uuid,
            "logical_plan": self._logical_plan,
            "dataset_name": self._dataset_name,
            "in_stats": self._in_stats,
            "context": self._context,
        }

    def __setstate__(self, state):
        self._logical_plan = state["logical_plan"]
        self._dataset_name = state.get("dataset_name")
        self._in_stats = state["in_stats"]
        self._context = state["context"]
        if self._context.use_legacy_dataset_ids:
            self._set_uuid(state["uuid"])
        else:
            self._set_uuid(generate_dataset_ulid())
        self._cache = _ExecutionCache()
        self._run_index = -1
        self._current_executor = None
        self._write_ds = None

    def __del__(self):
        if not self._current_executor:
            return

        # When Python shuts down, `ray` might evaluate to `<module None from None>`.
        # This value is truthy and not `None`, so we use a try-catch in addition to
        # `if ray is not None`. For more information, see #42382.
        try:
            if ray is not None and ray.is_initialized():
                # NOTE: Upon garbage-collection we're allowing running tasks
                #       to be terminated asynchronously (ie avoid unnecessary
                #       synchronization on their completion)
                self._current_executor.shutdown(force=False)
        except TypeError:
            pass


@PublicAPI
class MaterializedDataset(Dataset, Generic[T]):
    """A Dataset materialized in Ray memory, e.g., via `.materialize()`.

    The blocks of a MaterializedDataset object are materialized into Ray object store
    memory, which means that this class can be shared or iterated over by multiple Ray
    tasks without re-executing the underlying computations for producing the stream.
    """

    def num_blocks(self) -> int:
        """Return the number of blocks of this :class:`MaterializedDataset`.

        Examples:
            >>> import ray
            >>> ds = ray.data.range(100).repartition(10).materialize()
            >>> ds.num_blocks()
            10

        Time complexity: O(1)

        Returns:
            The number of blocks of this :class:`Dataset`.
        """
        return self._logical_plan.initial_num_blocks()


@PublicAPI(stability="beta")
class Schema:
    """Dataset schema.

    Attributes:
        base_schema: The underlying Arrow or Pandas schema.
    """

    def __init__(
        self,
        base_schema: Union["pyarrow.lib.Schema", "PandasBlockSchema"],
        *,
        data_context: Optional[DataContext] = None,
    ):
        """Initialize a :class:`Schema` wrapper around an Arrow or Pandas schema.

        Args:
            base_schema: The underlying Arrow or Pandas schema.
            data_context: The data context to use for this schema.
        """
        self.base_schema = base_schema

        # Snapshot the current context, so that the config of Datasets is always
        # determined by the config at the time it was created.
        self._context = data_context or copy.deepcopy(DataContext.get_current())

    @property
    def names(self) -> List[str]:
        """Lists the columns of this Dataset."""
        from ray.data._internal.arrow_block import _is_user_visible_column

        # ``__bsp_stub`` is a physical placeholder the read path injects
        # into zero-column blocks so ``pa.concat_tables`` doesn't collapse
        # the row count. It's not part of the user-visible schema.
        return [
            name for name in self.base_schema.names if _is_user_visible_column(name)
        ]

    @property
    def types(self) -> List[Union[type[object], "pyarrow.lib.DataType"]]:
        """Lists the types of this Dataset in Arrow format

        For non-Arrow compatible types, we return "object".
        """
        import pandas as pd
        import pyarrow as pa
        from pandas.core.dtypes.dtypes import BaseMaskedDtype

        from ray.data._internal.arrow_block import _is_user_visible_column
        from ray.data._internal.tensor_extensions.arrow import (
            create_arrow_fixed_shape_tensor_type,
        )
        from ray.data.extensions import TensorDtype

        def _convert_to_pa_type(
            dtype: Union[np.dtype, pd.ArrowDtype, BaseMaskedDtype],
        ) -> pa.DataType:
            if isinstance(dtype, pd.ArrowDtype):
                return dtype.pyarrow_dtype
            elif isinstance(dtype, pd.StringDtype):
                # StringDtype is not a BaseMaskedDtype, handle separately
                return pa.string()
            elif isinstance(dtype, BaseMaskedDtype):
                dtype = dtype.numpy_dtype
            return pa.from_numpy_dtype(dtype)

        if isinstance(self.base_schema, pa.lib.Schema):
            return [
                t
                for name, t in zip(self.base_schema.names, self.base_schema.types)
                if _is_user_visible_column(name)
            ]

        arrow_types = []
        for name, dtype in zip(self.base_schema.names, self.base_schema.types):
            if not _is_user_visible_column(name):
                continue
            if isinstance(dtype, TensorDtype):
                pa_dtype = _convert_to_pa_type(dtype._dtype)
                if any(dim is None for dim in dtype._shape):
                    tensor_type = ArrowVariableShapedTensorType(
                        pa_dtype, len(dtype._shape)
                    )
                else:
                    tensor_type = create_arrow_fixed_shape_tensor_type(
                        shape=dtype._shape, dtype=pa_dtype
                    )
                arrow_types.append(tensor_type)

            else:
                try:
                    arrow_types.append(_convert_to_pa_type(dtype))
                except pa.ArrowNotImplementedError:
                    arrow_types.append(object)
                except Exception:
                    logger.exception(f"Error converting dtype {dtype} to Arrow.")
                    arrow_types.append(None)
        return arrow_types

    def __eq__(self, other):
        return (
            isinstance(other, Schema)
            and other.types == self.types
            and other.names == self.names
        )

    def __repr__(self):
        column_width = max([len(name) for name in self.names] + [len("Column")])
        padding = 2

        output = "Column"
        output += " " * ((column_width + padding) - len("Column"))
        output += "Type\n"

        output += "-" * len("Column")
        output += " " * ((column_width + padding) - len("Column"))
        output += "-" * len("Type") + "\n"

        for name, type in zip(self.names, self.types):
            output += name
            output += " " * ((column_width + padding) - len(name))
            output += f"{type}\n"

        output = output.rstrip()
        return output


def _block_to_df(block: Block) -> "pandas.DataFrame":
    block = BlockAccessor.for_block(block)
    return block.to_pandas()


def _block_to_ndarray(block: Block, column: Optional[str]):
    block = BlockAccessor.for_block(block)
    return block.to_numpy(column)


def _block_to_arrow(block: Block):
    block = BlockAccessor.for_block(block)
    return block.to_arrow()


class _CacheMetadataIterator(OutputIterator):
    """Wrap a bundle iterator and write metadata back to the dataset cache.

    Collects num_rows / size_bytes / schema as bundles flow past, and writes
    them to ``dataset._cache`` once the iterator is fully exhausted
    (``StopIteration``). Used by both eager dataset iteration and
    streaming-split iteration.
    """

    def __init__(
        self,
        base_iterator: OutputIterator,
        topology: "Topology",
        dataset: "Dataset",
    ):
        self._base_iterator = base_iterator
        self._num_rows = 0
        self._size_bytes = 0
        self._topology = topology
        self._dataset = dataset

    def get_next(self, output_split_idx: Optional[int] = None) -> RefBundle:
        try:
            bundle = self._base_iterator.get_next(output_split_idx)
            self._num_rows += bundle.num_rows()
            self._size_bytes += bundle.size_bytes()
            return bundle
        except StopIteration:
            # Get the last operator from the topology and retrieve the schema.
            schema = (
                next(reversed(self._topology.values()))._schema
                if self._topology
                else None
            )

            dag = self._dataset._logical_plan.dag
            self._dataset._cache.set_num_rows(dag, self._num_rows)
            self._dataset._cache.set_size_bytes(dag, self._size_bytes)
            if schema:
                config = self._dataset._logical_plan.context.checkpoint_config
                self._dataset._cache.set_schema(
                    dag,
                    schema,
                    generated_id=(
                        config.generated_id_column if config is not None else None
                    ),
                )
            raise


class _ExecutionCache:
    """Consolidated cache for Dataset execution results.

    Caches the output bundle, execution stats, and lightweight metadata
    (schema, num_rows, size_bytes), and tracks which operator produced
    the cached data.

    There are two "layers" of cache:
      1. Bundle layer: the full RefBundle from eager execution (execute()).
         Valid only when _operator matches the current DAG.
      2. Metadata layer: schema, num_rows, size_bytes cached as scalars.
         Populated when a streaming iterator is fully exhausted
         (_CacheMetadataIterator).

    Getters check the bundle layer first, then the metadata layer.
    """

    def __init__(self):
        # --- Bundle layer (from eager execution) ---
        self._operator: Optional["LogicalOperator"] = None
        self._bundle: Optional[RefBundle] = None

        # --- Metadata layer (from streaming iteration) ---
        self._num_rows: Optional[int] = None
        self._size_bytes: Optional[int] = None
        # Note schema can be cached via other means as well.
        self._schema: Optional["Schema"] = None
        # The ``CheckpointConfig.generated_id_column`` binding in effect when
        # ``_schema`` was written; ``None`` if no column was configured.
        self._schema_generated_id: Optional[str] = None

        # --- Other ---
        self._stats: Optional[DatasetStats] = None

    # --- Consolidated Getters ---

    def _cache_is_fresh(self, dag: "LogicalOperator") -> bool:
        # This _ExecutionCache is only fresh if the current logical
        # plan dag ends with the same operator. Otherwise, the plan
        # has changed, so there may have been a change in schema,
        # count, etc.
        return self._operator == dag

    def get_bundle(self, dag: "LogicalOperator") -> Optional[RefBundle]:
        if self._cache_is_fresh(dag):
            return self._bundle
        return None

    def get_stats(self) -> Optional[DatasetStats]:
        # We don't check for cache freshness just for stats for behaviorial
        # backwards compatibility.
        return self._stats

    def get_schema(
        self, dag: "LogicalOperator", *, generated_id: Optional[str] = None
    ) -> Optional["Schema"]:
        """Return the cached schema, or ``None`` on a miss.

        ``generated_id`` is the ``CheckpointConfig.generated_id_column``
        currently in effect. The column appears and disappears with the
        config (Ray Train sets ``checkpoint_config`` on built datasets), so
        a cached schema is valid only under the binding it was computed
        with; any other binding is a miss.
        """
        if not self._cache_is_fresh(dag):
            return None
        if self._bundle is not None and self._bundle.schema is not None:
            # A materialized bundle is exactly what iteration returns — no
            # re-execution happens — so its schema holds regardless of any
            # config set afterwards.
            return self._bundle.schema
        if generated_id != self._schema_generated_id:
            return None
        return self._schema

    def get_num_rows(self, dag: "LogicalOperator") -> Optional[int]:
        if self._cache_is_fresh(dag):
            if self._bundle is not None and self._bundle.num_rows() is not None:
                return self._bundle.num_rows()
            return self._num_rows
        return None

    def get_size_bytes(self, dag: "LogicalOperator") -> Optional[int]:
        if self._cache_is_fresh(dag):
            if self._bundle is not None:
                return self._bundle.size_bytes()
            return self._size_bytes
        return None

    # --- Setters ---

    def set_stats(self, stats: DatasetStats) -> None:
        # stats are cached independently
        self._stats = stats

    def set_num_rows(self, dag: "LogicalOperator", num_rows: int) -> None:
        if dag != self._operator:
            self._clear_dag_dependent_cache()
        self._operator = dag
        self._num_rows = num_rows

    def set_size_bytes(self, dag: "LogicalOperator", size_bytes: int) -> None:
        if dag != self._operator:
            self._clear_dag_dependent_cache()
        self._operator = dag
        self._size_bytes = size_bytes

    def set_schema(
        self,
        dag: "LogicalOperator",
        schema: "Schema",
        *,
        generated_id: Optional[str] = None,
    ) -> None:
        if dag != self._operator:
            self._clear_dag_dependent_cache()
        self._operator = dag
        self._schema = schema
        self._schema_generated_id = generated_id

    def set_bundle(self, dag: "LogicalOperator", bundle: RefBundle) -> None:
        if dag != self._operator:
            self._clear_dag_dependent_cache()
        self._operator = dag
        self._bundle = bundle

    # --- Lifecycle ---

    def clear(self) -> None:
        self._stats = None
        self._clear_dag_dependent_cache()

    def _clear_dag_dependent_cache(self) -> None:
        self._operator = None
        self._bundle = None
        self._schema = None
        self._schema_generated_id = None
        self._num_rows = None
        self._size_bytes = None

    def copy(self) -> "_ExecutionCache":
        new = _ExecutionCache()
        new._operator = self._operator
        new._bundle = self._bundle
        new._stats = self._stats
        new._schema = self._schema
        new._schema_generated_id = self._schema_generated_id
        new._num_rows = self._num_rows
        new._size_bytes = self._size_bytes
        return new

    def deep_copy(self) -> "_ExecutionCache":
        new = _ExecutionCache()
        new._operator = copy.copy(self._operator)
        new._bundle = copy.copy(self._bundle)
        new._stats = copy.copy(self._stats)
        new._schema = copy.copy(self._schema)
        new._schema_generated_id = self._schema_generated_id
        new._num_rows = self._num_rows
        new._size_bytes = self._size_bytes
        return new
