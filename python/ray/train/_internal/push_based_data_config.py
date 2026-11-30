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


class PushBasedDataConfig(DataConfig):
    """Shard Train datasets via the push-based streaming split."""

    _consumers_per_split: int = 1

    def __init__(
        self,
        datasets_to_split: Union[Literal["all"], List[str]] = "all",
        execution_options: Optional[
            Union["ExecutionOptions", Dict[str, "ExecutionOptions"]]
        ] = None,
        enable_shard_locality: bool = True,
        *,
        consumers_per_split: int = 1,
    ):
        """Construct a PushBasedDataConfig.

        Args:
            datasets_to_split: Same as :class:`~ray.train.DataConfig`.
            execution_options: Same as :class:`~ray.train.DataConfig`.
            enable_shard_locality: Same as :class:`~ray.train.DataConfig`.
            consumers_per_split: Number of consecutive worker ranks that read
                the same shard. Must divide the number of workers.
        """
        from ray.data._internal.util import validate_consumers_per_split

        validate_consumers_per_split(consumers_per_split)
        self._consumers_per_split = consumers_per_split
        super().__init__(
            datasets_to_split=datasets_to_split,
            execution_options=execution_options,
            enable_shard_locality=enable_shard_locality,
        )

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
                equal=True,
                consumers_per_split=k,
                locality_hints=locality_hints[::k]
                if locality_hints is not None
                else None,
            )
        )
