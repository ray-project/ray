"""``NumpyReader``: decodes each ``.npy`` file into rows along its first axis.

The array is decoded straight from the stream, so a read holds the decoded
array but never the file's bytes next to it. Only the ``.npy`` format is read,
and never a pickle: ``read_numpy(allow_pickle=True)`` stays on the V1 reader.
"""

from typing import Any, Dict, Iterator, Optional, Tuple

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
from numpy.lib import format as npy_format
from pyarrow.fs import FileSystem, LocalFileSystem
from typing_extensions import override

from ray.data._internal.arrow_block import _BATCH_SIZE_PRESERVING_STUB_COL_NAME
from ray.data._internal.datasource_v2.common.file_stream_reader import (
    FileStreamReader,
)
from ray.data._internal.datasource_v2.common.open_stream import open_file_stream
from ray.data._internal.tensor_extensions.arrow import (
    get_arrow_extension_fixed_shape_tensor_types,
    get_arrow_extension_variable_shape_tensor_types,
    unify_tensor_arrays,
)
from ray.data._internal.untrusted_unpickling import allow_unsafe_unpickling
from ray.data.block import BlockAccessor, BlockType
from ray.util.annotations import DeveloperAPI

DATA_COLUMN_NAME = "data"

# Enough for any header ``np.save`` writes, without buffering array data.
HEADER_BUFFER_SIZE = 64 * 1024


def _header_args(max_header_size: Optional[int]) -> Dict[str, Any]:
    # Passed only when set: older NumPy versions don't have the argument.
    return {} if max_header_size is None else {"max_header_size": max_header_size}


def _check_readable(shape: Tuple[int, ...], dtype: np.dtype) -> None:
    if dtype.hasobject:
        raise ValueError(
            "Object arrays cannot be loaded when allow_pickle=False. If you trust "
            "the source of this data, use `read_numpy(..., allow_pickle=True)`."
        )
    if len(shape) == 0:
        raise ValueError("a 0-dimensional array has no rows")


def read_npy_header(
    stream: pa.NativeFile, max_header_size: Optional[int] = None
) -> Tuple[Tuple[int, ...], np.dtype]:
    """Read the shape and dtype of a ``.npy`` file from the start of its stream.

    Args:
        stream: The file, positioned at its first byte.
        max_header_size: ``np.load``'s argument of the same name.

    Returns:
        The array's shape and dtype.

    Raises:
        ValueError: If the header is invalid, or describes an array that has no
            rows to read (0 dimensions) or that needs unpickling.
    """
    version = npy_format.read_magic(stream)
    # Versions 2.0 and 3.0 differ only in how field names are encoded.
    read_header = (
        npy_format.read_array_header_1_0
        if version == (1, 0)
        else npy_format.read_array_header_2_0
    )
    shape, _, dtype = read_header(stream, **_header_args(max_header_size))
    _check_readable(shape, dtype)
    return shape, dtype


def array_to_table(array: np.ndarray) -> pa.Table:
    """Convert an array to the ``data`` column, one row per first-axis entry."""
    # Arrow takes the buffer as is, so bytes in another order would be misread.
    array = array.astype(array.dtype.newbyteorder("="), copy=False)
    return BlockAccessor.batch_to_block(
        {DATA_COLUMN_NAME: array}, block_type=BlockType.ARROW
    )


def infer_npy_schema(shape: Tuple[int, ...], dtype: np.dtype) -> pa.Schema:
    """Return the schema :func:`array_to_table` gives an array, from its header."""
    return array_to_table(np.zeros((1, *shape[1:]), dtype=dtype)).schema


def open_npy_header(
    path: str, filesystem: FileSystem, open_stream_args: Dict[str, Any]
) -> pa.NativeFile:
    """Open ``path`` to read its header: the default buffer would fetch
    megabytes of array data."""
    open_args = {**open_stream_args, "buffer_size": HEADER_BUFFER_SIZE}
    return open_file_stream(path, filesystem, open_args)


def _is_number(dtype: pa.DataType) -> bool:
    return pa.types.is_integer(dtype) or pa.types.is_floating(dtype)


def _cast_column(column: pa.ChunkedArray, target: pa.DataType) -> pa.ChunkedArray:
    """Cast ``column`` to the planned type if no value or shape changes.

    Args:
        column: The column a file decoded to.
        target: The planned type.

    Returns:
        The column as ``target``.

    Raises:
        ValueError: If the cast isn't possible or would change a value.
    """
    source = column.type
    if source == target:
        return column
    if (
        isinstance(source, get_arrow_extension_fixed_shape_tensor_types())
        and isinstance(target, get_arrow_extension_variable_shape_tensor_types())
        and source.value_type == target.value_type
        and len(source.shape) == target.ndim
    ):
        empty = pa.nulls(0, type=target)
        return pa.chunked_array(
            [unify_tensor_arrays([chunk, empty])[0] for chunk in column.chunks],
            type=target,
        )
    if (
        (_is_number(source) and _is_number(target))
        or (pa.types.is_timestamp(source) and pa.types.is_timestamp(target))
        or (pa.types.is_duration(source) and pa.types.is_duration(target))
    ):
        return pc.cast(column, target, safe=True)
    raise ValueError(f"{source} can't be converted to {target}")


@DeveloperAPI
class NumpyReader(FileStreamReader):
    """Reads the files a manifest assigns to one task, one table per file."""

    def __init__(self, *, max_header_size: Optional[int] = None, **kwargs: Any):
        """Initialize the reader.

        Args:
            max_header_size: ``np.load``'s argument of the same name.
            **kwargs: The :class:`FileStreamReader` arguments.
        """
        super().__init__(**kwargs)
        self._max_header_size = max_header_size

    @override
    def _open_stream(self, path: str) -> pa.NativeFile:
        if self._wants(DATA_COLUMN_NAME):
            return super()._open_stream(path)
        return open_npy_header(
            path, self._filesystem or LocalFileSystem(), self._open_stream_args
        )

    @override
    def _read_stream(self, stream: pa.NativeFile, path: str) -> Iterator[pa.Table]:
        try:
            if not self._wants(DATA_COLUMN_NAME):
                # ``data`` is projected away: the header has the row count.
                shape, _ = read_npy_header(stream, self._max_header_size)
                yield pa.table(
                    {_BATCH_SIZE_PRESERVING_STUB_COL_NAME: pa.nulls(shape[0])}
                )
                return
            array = npy_format.read_array(
                stream, allow_pickle=False, **_header_args(self._max_header_size)
            )
            _check_readable(array.shape, array.dtype)
        except ValueError as e:
            raise ValueError(f"Failed to read NumPy file {path!r}: {e}") from e
        if len(array) == 0:
            return
        yield self._match_planned_type(array_to_table(array), path)

    def _match_planned_type(self, table: pa.Table, path: str) -> pa.Table:
        """Cast ``data`` to the type the plan inferred from the sampled files."""
        if self._schema is None:
            return table
        planned = self._schema.field(DATA_COLUMN_NAME).type
        column = table.column(DATA_COLUMN_NAME)
        try:
            column = _cast_column(column, planned)
        except ValueError as e:
            raise ValueError(
                f"Column {DATA_COLUMN_NAME!r} of NumPy file {path!r} has type "
                f"{column.type}, but the dataset's schema, inferred from the first "
                f"files, has {planned}: {e}. Read files of different types or "
                "shapes separately."
            ) from e
        return pa.table({DATA_COLUMN_NAME: column})

    @override
    def _finish(self, table: pa.Table, path: str, rows_before: int) -> pa.Table:
        # Ray stores a dtype Arrow has no type for, such as complex, as a
        # pickled-object column. Those pickles were made here from a decoded
        # array, not read from the file, so the check for them doesn't apply.
        with allow_unsafe_unpickling():
            return super()._finish(table, path, rows_before)
