"""DataConfig variant that shards datasets with the push-based split.

Drop-in replacement for :class:`ray.train.DataConfig`::

    trainer = TorchTrainer(
        ...,
        datasets={"train": ds},
        dataset_config=PushBasedDataConfig(),
    )

Split datasets are served by a ``PushSplitCoordinator`` that pushes blocks
to each train worker (see
``ray/data/_internal/iterator/push_split_iterator.py``). Each returned
``PushBasedDataIterator`` registers its train worker with the coordinator on
first iteration; deliveries arrive through the ``PushSplitReceiverMixin``
methods that ``RayTrainWorker`` mixes in.
"""

from typing import TYPE_CHECKING, Dict, List, Literal, Optional, Union

from ray.train._internal.data_config import DataConfig

if TYPE_CHECKING:
    from ray.data import DataIterator, Dataset, ExecutionOptions, NodeIdStr
    from ray.data.checkpoint.interfaces import DatasetCheckpointConfig


class PushBasedDataConfig(DataConfig):
    """Shard Train datasets via the push-based streaming split."""

    _consumers_per_split: int = 1
    _equal: bool = True

    def __init__(
        self,
        datasets_to_split: Union[Literal["all"], List[str]] = "all",
        execution_options: Optional[
            Union["ExecutionOptions", Dict[str, "ExecutionOptions"]]
        ] = None,
        enable_shard_locality: bool = True,
        dataset_checkpoint_configs: Optional[
            Dict[str, "DatasetCheckpointConfig"]
        ] = None,
        equal: bool = True,
        *,
        consumers_per_split: int = 1,
    ):
        """Construct a PushBasedDataConfig.

        Args:
            datasets_to_split: Same as :class:`~ray.train.DataConfig`.
            execution_options: Same as :class:`~ray.train.DataConfig`.
            enable_shard_locality: Same as :class:`~ray.train.DataConfig`.
            dataset_checkpoint_configs: Same as :class:`~ray.train.DataConfig`.
                Requires ``consumers_per_split=1``.
            equal: Whether every train worker gets the same number of rows.
                An equal split slices a few blocks at the end of each epoch in
                tasks Ray Data lineage reconstruction doesn't track, so losing
                one of those fails the dataset. With
                ``equal=False``, workers can get different numbers of batches,
                so a training loop that runs collectives every step must stop
                every worker at the same batch count.
            consumers_per_split: Number of consecutive worker ranks that read
                the same shard. Must be a positive integer, including NumPy
                integer scalars, and divide the number of workers. Replicated
                shards require matching block order. With Ray Data reconstruction
                enabled, a lost push fails the epoch for all readers.
        """
        from ray.data._internal.util import normalize_consumers_per_split

        consumers_per_split = normalize_consumers_per_split(consumers_per_split)
        if consumers_per_split > 1 and dataset_checkpoint_configs:
            # The shared input is restored before rows are split among readers.
            raise ValueError("Dataset checkpointing requires consumers_per_split=1")
        self._consumers_per_split = consumers_per_split
        super().__init__(
            datasets_to_split=datasets_to_split,
            execution_options=execution_options,
            enable_shard_locality=enable_shard_locality,
            dataset_checkpoint_configs=dataset_checkpoint_configs,
        )
        self._equal = equal

    def _streaming_split(
        self,
        ds: "Dataset",
        world_size: int,
        locality_hints: Optional[List["NodeIdStr"]],
    ) -> List["DataIterator"]:
        from ray.data._internal.iterator.push_split_iterator import (
            streaming_split_push_based,
        )

        k = self._consumers_per_split
        if world_size % k:
            raise ValueError("consumers_per_split must divide the number of workers")
        # Prefer the first worker's node in each contiguous TP group.
        return list(
            streaming_split_push_based(
                ds,
                world_size // k,
                equal=self._equal,
                consumers_per_split=k,
                locality_hints=locality_hints[::k]
                if locality_hints is not None
                else None,
            )
        )
