"""Transformations that reorder rows or move them between blocks.

API group: Sorting, Shuffling and Repartitioning. These plan all-to-all
logical operators such as ``Sort``, ``RandomShuffle`` and ``Repartition``.
"""

import warnings
from typing import TYPE_CHECKING, List, Optional, Union

import numpy as np

from ray.data._internal.compute import TaskPoolStrategy
from ray.data._internal.logical.interfaces import LogicalPlan
from ray.data._internal.logical.operators import (
    RandomizeBlocks,
    RandomShuffle,
    Repartition,
    ShuffleBatches,
    Sort,
    StreamingRepartition,
)
from ray.data._internal.planner.exchange.sort_task_spec import SortKey
from ray.data._internal.random_config import RandomSeedConfig, get_timestamp_seed
from ray.data._internal.util import AllToAllAPI
from ray.data.dataset.api_groups import SSR_API_GROUP
from ray.data.dataset.base import _DatasetBase
from ray.util.annotations import PublicAPI

# ray.data.dataset builds Dataset and MaterializedDataset from the mixins in this
# package, then binds them into this module so that methods can use them.
if TYPE_CHECKING:
    from ray.data.dataset import Dataset


class _ShuffleMixin(_DatasetBase):
    """Sorts, shuffles and repartitions rows."""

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
