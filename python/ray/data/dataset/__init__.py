"""The Ray Data :class:`Dataset` API.

``Dataset`` is composed of one mixin per family of operations, each in its own
module of this package. This module composes them, then binds ``Dataset`` and
``MaterializedDataset`` into each mixin module so that their methods can build
and check datasets without a circular import. README.md says which module a new
method goes in.
"""

import sys
from typing import Generic

from ray.data._internal.datasource.clickhouse_datasink import (
    ClickHouseTableSettings,
    SinkMode,
)
from ray.data.block import DataBatch, T, U
from ray.data.dataset.aggregate import _AggregateMixin
from ray.data.dataset.columns import _ColumnsMixin
from ray.data.dataset.combine import _CombineMixin
from ray.data.dataset.consume import (
    CollatedData,
    TensorflowFeatureTypeSpec,
    TensorFlowTensorBatchType,
    TorchBatchType,
    TorchDeviceType,
    _ConsumeMixin,
)
from ray.data.dataset.convert import _ConvertMixin
from ray.data.dataset.execution import _ExecutionMixin
from ray.data.dataset.expressions import _ExpressionsMixin
from ray.data.dataset.filter import _FilterMixin
from ray.data.dataset.map import _MapMixin
from ray.data.dataset.metadata import _MetadataMixin
from ray.data.dataset.schema import Schema
from ray.data.dataset.shuffle import _ShuffleMixin
from ray.data.dataset.split import _SplitMixin
from ray.data.dataset.write_databases import _WriteDatabasesMixin
from ray.data.dataset.write_files import _WriteFilesMixin
from ray.data.dataset.write_ml_files import _WriteMLFilesMixin
from ray.data.dataset.write_tables import _WriteTablesMixin
from ray.data.datasource import SaveMode
from ray.util.annotations import PublicAPI

__all__ = [
    "Dataset",
    "MaterializedDataset",
    "Schema",
    # Type aliases used in Dataset and DataIterator signatures.
    "CollatedData",
    "TensorFlowTensorBatchType",
    "TensorflowFeatureTypeSpec",
    "TorchBatchType",
    "TorchDeviceType",
    # Imported from here by ray.data and by code outside Ray.
    "ClickHouseTableSettings",
    "DataBatch",
    "SaveMode",
    "SinkMode",
    "T",
    "U",
]


@PublicAPI
class Dataset(
    _MapMixin,
    _ColumnsMixin,
    _ExpressionsMixin,
    _FilterMixin,
    _ShuffleMixin,
    _SplitMixin,
    _CombineMixin,
    _AggregateMixin,
    _ConsumeMixin,
    _MetadataMixin,
    _ConvertMixin,
    _WriteFilesMixin,
    _WriteMLFilesMixin,
    _WriteTablesMixin,
    _WriteDatabasesMixin,
    _ExecutionMixin,
):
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


def _bind_into_mixin_modules() -> None:
    # Mixin methods build and check plain ``Dataset`` and ``MaterializedDataset``
    # objects: for example, a transformation of a MaterializedDataset returns a
    # Dataset. Their modules can't import these classes, which are built from
    # them, so bind the classes into each mixin module. A copy of this file that
    # runs under another name, as pytest's doctest collection under Bazel imports
    # it, matches no mixin module and binds nothing.
    for cls in Dataset.__mro__:
        if cls.__module__.startswith(__name__ + "."):
            module = sys.modules[cls.__module__]
            module.Dataset = Dataset
            module.MaterializedDataset = MaterializedDataset


_bind_into_mixin_modules()
