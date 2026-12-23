"""The state every Dataset carries, its identity and its lifecycle.

Every mixin in this package subclasses ``_DatasetBase``. Put a method here
only if it manages that state (logical plan, context, stats, execution cache,
name and ids) or a Python protocol that isn't an operation, such as pickling.
"""

import copy
from typing import TYPE_CHECKING, Optional

import ray
from ray._common.usage import usage_lib
from ray.data._internal.dataset_id import generate_dataset_ulid
from ray.data._internal.execution.interfaces import RefBundle
from ray.data._internal.logical.interfaces import LogicalPlan
from ray.data._internal.stats import DatasetStats, _StatsManager
from ray.data.context import DataContext
from ray.data.dataset.schema import Schema
from ray.util.annotations import Deprecated, DeveloperAPI

if TYPE_CHECKING:
    from ray.data._internal.execution.interfaces import Executor
    from ray.data._internal.logical.interfaces.logical_operator import LogicalOperator

# ray.data.dataset builds Dataset and MaterializedDataset from the mixins in this
# package, then binds them into this module so that methods can use them.
if TYPE_CHECKING:
    from ray.data.dataset import Dataset


class _DatasetBase:
    """The state that every :class:`~ray.data.Dataset` mixin works on.

    Mixins add methods only. Every instance attribute is set here, in
    ``__init__`` and ``__setstate__``, and a transformation returns
    ``Dataset._from_parent(self, logical_plan)``.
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
    def _from_parent(
        cls, parent: "_DatasetBase", logical_plan: LogicalPlan
    ) -> "Dataset":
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
        ds: "_DatasetBase", _deep_copy: bool = False, _as: Optional[type] = None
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

    @property
    @DeveloperAPI
    def context(self) -> DataContext:
        """Return the DataContext used to create this Dataset."""
        return self._context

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

    def _get_uuid(self) -> str:
        return self._uuid

    def _set_uuid(self, uuid: str) -> None:
        self._uuid = uuid
        self._in_stats.dataset_uuid = uuid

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
