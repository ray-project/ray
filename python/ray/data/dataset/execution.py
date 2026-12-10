"""Running a Dataset: ``materialize``, lineage serialization and the executor plumbing.

API group: Execution. The private ``_execute*`` methods here are how every
consuming operation runs the logical plan.
"""

import itertools
import logging
from typing import TYPE_CHECKING, Iterator, List, Optional, Tuple

import ray
import ray.cloudpickle as pickle
from ray._private.internal_api import get_memory_info_reply, get_state_from_address
from ray.data._internal.execution.interfaces import RefBundle
from ray.data._internal.execution.interfaces.executor import OutputIterator
from ray.data._internal.logical.interfaces import LogicalPlan, SourceOperator
from ray.data._internal.logical.operators import InputData
from ray.data._internal.remote_fn import cached_remote_fn
from ray.data._internal.split import _get_num_rows
from ray.data._internal.stats import DatasetStats
from ray.data._internal.usage.util import record_operators_usage
from ray.data._internal.util import ConsumptionAPI
from ray.data.block import _take_first_non_empty_schema
from ray.data.dataset.api_groups import E_API_GROUP
from ray.data.dataset.base import _DatasetBase
from ray.data.exceptions import omit_traceback_stdout
from ray.util.annotations import DeveloperAPI, PublicAPI
from ray.util.debug import log_once

if TYPE_CHECKING:
    from ray.data._internal.execution.interfaces import Executor
    from ray.data._internal.execution.streaming_executor import StreamingExecutor
    from ray.data._internal.execution.streaming_executor_state import Topology

# ray.data.dataset builds Dataset and MaterializedDataset from the mixins in this
# package, then binds them into this module so that methods can use them.
if TYPE_CHECKING:
    from ray.data.dataset import Dataset, MaterializedDataset


logger = logging.getLogger(__name__)


class _ExecutionMixin(_DatasetBase):
    """Executes, materializes and serializes a Dataset."""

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
