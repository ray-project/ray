"""Operations that return rows or batches to the caller.

API group: Consuming Data. These run the Dataset and hand its data to Python,
one row or batch at a time or all at once.
"""

import logging
import warnings
from typing import (
    TYPE_CHECKING,
    Any,
    Callable,
    Dict,
    Iterable,
    Iterator,
    List,
    Literal,
    Optional,
    TypeVar,
    Union,
)

import numpy as np

import ray
from ray.data._internal.execution.interfaces import RefBundle
from ray.data._internal.iterator.iterator_impl import DataIteratorImpl
from ray.data._internal.util import ConsumptionAPI
from ray.data.block import DataBatch, _apply_batch_format
from ray.data.collate_fn import CollateFn
from ray.data.dataset.api_groups import CD_API_GROUP
from ray.data.dataset.base import _DatasetBase
from ray.data.iterator import DataIterator
from ray.util.annotations import Deprecated, DeveloperAPI, PublicAPI

if TYPE_CHECKING:
    import jax
    import tensorflow as tf
    import torch
    import torch.utils.data


logger = logging.getLogger(__name__)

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


class _ConsumeMixin(_DatasetBase):
    """Returns rows and batches to the caller."""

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
