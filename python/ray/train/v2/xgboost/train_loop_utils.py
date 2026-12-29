from typing import TYPE_CHECKING, Any, Callable, Optional

import xgboost
from packaging.version import Version

from ray.util.annotations import PublicAPI

if TYPE_CHECKING:
    from ray.data import DataIterator


class _ShardIter(xgboost.DataIter):
    """Feeds XGBoost one Ray Data batch per ``next`` call."""

    def __init__(
        self,
        shard: "DataIterator",
        label: str,
        batch_size: Optional[int],
        cache_prefix: Optional[str],
    ):
        super().__init__(cache_prefix=cache_prefix)
        self._shard = shard
        self._label = label
        self._batch_size = batch_size
        self.reset()

    def reset(self) -> None:
        # The read starts at the first `next`, so XGBoost's reset after its
        # last pass doesn't start another one.
        self._batches = iter(
            self._shard.iter_batches(
                batch_size=self._batch_size, batch_format="pyarrow"
            )
        )

    def next(self, input_data: Callable) -> bool:
        batch = next(self._batches, None)
        if batch is None:
            return False
        input_data(
            data=batch.drop_columns([self._label]),
            label=batch[self._label].to_numpy(),
        )
        return True


@PublicAPI(stability="alpha")
def ext_mem_quantile_dmatrix(
    shard: "DataIterator",
    label: str,
    *,
    batch_size: Optional[int] = None,
    cache_prefix: Optional[str] = None,
    **kwargs: Any,
) -> "xgboost.ExtMemQuantileDMatrix":
    """Builds an ``xgboost.ExtMemQuantileDMatrix`` from a dataset shard.

    XGBoost reads the shard in batches and keeps its training data in a cache
    on disk, so the shard doesn't need to fit in the worker's memory. XGBoost
    reads the shard several times while it builds the matrix and needs the
    same batches every time, so the shard's dataset must run with
    ``preserve_order=True``, for example through
    ``ray.train.DataConfig(execution_options=ExecutionOptions(preserve_order=True))``.

    Use the matrix with the ``hist`` tree method on CPU. Requires
    ``xgboost>=3.0``.

    Examples:
        >>> import xgboost
        >>> import ray.data
        >>> import ray.train
        >>> from ray.data import ExecutionOptions
        >>> from ray.train.xgboost import (
        ...     XGBoostTrainer,
        ...     ext_mem_quantile_dmatrix,
        ... )
        >>> def train_fn_per_worker():
        ...     dtrain = ext_mem_quantile_dmatrix(
        ...         ray.train.get_dataset_shard("train"), label="y"
        ...     )
        ...     dvalid = ext_mem_quantile_dmatrix(
        ...         ray.train.get_dataset_shard("validation"), label="y", ref=dtrain
        ...     )
        ...     xgboost.train(
        ...         {"tree_method": "hist", "objective": "reg:squarederror"},
        ...         dtrain,
        ...         evals=[(dvalid, "validation")],
        ...         num_boost_round=10,
        ...     )
        >>> train_ds = ray.data.from_items([{"x": x, "y": 2 * x} for x in range(64)])
        >>> valid_ds = ray.data.from_items([{"x": x, "y": 2 * x} for x in range(16)])
        >>> trainer = XGBoostTrainer(
        ...     train_fn_per_worker,
        ...     datasets={"train": train_ds, "validation": valid_ds},
        ...     dataset_config=ray.train.DataConfig(
        ...         execution_options=ExecutionOptions(preserve_order=True)
        ...     ),
        ...     scaling_config=ray.train.ScalingConfig(num_workers=2),
        ... )
        >>> result = trainer.fit()

    Args:
        shard: The worker's dataset shard, from
            :func:`ray.train.get_dataset_shard`.
        label: The name of the label column. Every other column is a feature.
        batch_size: The number of rows XGBoost reads at a time. ``None`` reads
            one block at a time. XGBoost recommends large batches. See its
            `external memory guide
            <https://xgboost.readthedocs.io/en/stable/tutorials/external_memory.html>`__.
        cache_prefix: Where XGBoost writes its cache files. Use a path on a local
            disk, because XGBoost doesn't support network file systems. Defaults
            to the worker's working directory, which Ray Train places on local
            disk.
        **kwargs: Keyword arguments for ``xgboost.ExtMemQuantileDMatrix``, such
            as ``ref``, ``max_bin``, ``missing``, or ``enable_categorical``.

    Returns:
        The ``xgboost.ExtMemQuantileDMatrix`` for the shard.

    Raises:
        ImportError: If the installed XGBoost is older than 3.0.
        ValueError: If the shard's dataset doesn't run with
            ``preserve_order=True``.
    """
    if Version(xgboost.__version__) < Version("3.0.0"):
        raise ImportError(
            "`ext_mem_quantile_dmatrix` requires xgboost>=3.0, but xgboost "
            f"{xgboost.__version__} is installed."
        )
    if not shard.get_context().execution_options.preserve_order:
        raise ValueError(
            "`ext_mem_quantile_dmatrix` reads the shard several times and needs "
            "the same batches every time. Run the dataset with "
            "`preserve_order=True`, for example by passing "
            "`dataset_config=ray.train.DataConfig(execution_options="
            "ExecutionOptions(preserve_order=True))` to the trainer."
        )
    return xgboost.ExtMemQuantileDMatrix(
        _ShardIter(shard, label, batch_size, cache_prefix), **kwargs
    )
