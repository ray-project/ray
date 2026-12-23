"""Operations that turn one Dataset into several.

API group: Splitting, Merging, Joining Datasets.
"""

import collections
import itertools
import time
from typing import TYPE_CHECKING, Any, Dict, List, Literal, Optional, Tuple, Union

import numpy as np

import ray
from ray.data._internal.equalize import _equalize
from ray.data._internal.execution.interfaces import RefBundle
from ray.data._internal.execution.interfaces.ref_bundle import BlockEntry
from ray.data._internal.iterator.stream_split_iterator import StreamSplitDataIterator
from ray.data._internal.logical.interfaces import LogicalPlan
from ray.data._internal.logical.operators import InputData
from ray.data._internal.split import _split_at_indices
from ray.data._internal.stats import DatasetStats
from ray.data._internal.util import ConsumptionAPI, create_streaming_split_dataset
from ray.data.block import Block
from ray.data.dataset.api_groups import SMJ_API_GROUP
from ray.data.dataset.base import _DatasetBase
from ray.data.iterator import DataIterator
from ray.types import ObjectRef
from ray.util.annotations import PublicAPI

if TYPE_CHECKING:
    from ray.data._internal.execution.interfaces import NodeIdStr

# ray.data.dataset builds Dataset and MaterializedDataset from the mixins in this
# package, then binds them into this module so that methods can use them.
if TYPE_CHECKING:
    from ray.data.dataset import Dataset, MaterializedDataset


# Special column name for train/test split to avoid collision with user columns
_TRAIN_TEST_SPLIT_COLUMN = "__ray_train_test_split_is_train__"


class _SplitMixin(_DatasetBase):
    """Splits a Dataset into several."""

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
