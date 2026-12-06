import io
import logging
from typing import TYPE_CHECKING, Any, Dict, Iterator, List, Optional, Union

import pandas as pd

from ray.data._internal.pandas_block import PandasBlockAccessor
from ray.data.context import DataContext
from ray.data.datasource.file_based_datasource import FileBasedDatasource

if TYPE_CHECKING:
    import pyarrow

logger = logging.getLogger(__name__)


def read_with_python_json(
    buffer: "pyarrow.Buffer", path: str
) -> Optional["pyarrow.Table"]:
    """Read a whole JSON document with ``json.load``.

    The fallback for input ``pyarrow.json`` rejects, such as a top-level
    array. Decode errors are re-raised with ``path`` in the message.

    Args:
        buffer: The JSON document.
        path: The file it came from, for error messages.

    Returns:
        The document as a table, or ``None`` when ``buffer`` is empty.
    """
    import json

    import pyarrow as pa

    if buffer.size == 0:
        return None
    try:
        parsed_json = json.load(io.BytesIO(buffer))
    except json.JSONDecodeError as json_error:
        raise json.JSONDecodeError(
            (
                f"Failed to read JSON file: {path}. "
                "Please check that the file contains valid JSON. "
                f"{json_error.msg}"
            ),
            json_error.doc,
            json_error.pos,
        ) from json_error
    except UnicodeDecodeError as decode_error:
        raise UnicodeDecodeError(
            decode_error.encoding,
            decode_error.object,
            decode_error.start,
            decode_error.end,
            (
                f"{decode_error.reason}. "
                f"Failed to read JSON file: {path}. "
                "Please check that the file uses a valid text encoding."
            ),
        ) from decode_error
    if (
        isinstance(parsed_json, list)
        and parsed_json
        and all(isinstance(row, dict) for row in parsed_json)
    ):
        # Arrow takes the table's column names from the first row. Include keys
        # introduced by later rows in the order they appear in the document.
        fields = dict.fromkeys(key for row in parsed_json for key in row)
        if not fields:
            # A zero-column table built from a list of empty dicts loses its rows.
            return pa.Table.from_struct_array(pa.array(parsed_json, type=pa.struct([])))
        first_row = parsed_json[0]
        parsed_json[0] = {key: first_row.get(key) for key in fields}
    return pa.Table.from_pylist(parsed_json)


JSON_FILE_EXTENSIONS = [
    "json",
    "jsonl",
    # gzip-compressed files
    "json.gz",
    "jsonl.gz",
    # Brotli-compressed fi;es
    "json.br",
    "jsonl.br",
    # Zstandard-compressed files
    "json.zst",
    "jsonl.zst",
    # lz4-compressed files
    "json.lz4",
    "jsonl.lz4",
]


class ArrowJSONDatasource(FileBasedDatasource):
    """JSON datasource, for reading and writing JSON and JSONL files."""

    def __init__(
        self,
        paths: Union[str, List[str]],
        *,
        arrow_json_args: Optional[Dict[str, Any]] = None,
        **file_based_datasource_kwargs,
    ):
        from pyarrow import json

        super().__init__(paths, **file_based_datasource_kwargs)

        if arrow_json_args is None:
            arrow_json_args = {}

        self.read_options = arrow_json_args.pop(
            "read_options", json.ReadOptions(use_threads=False)
        )
        self.arrow_json_args = arrow_json_args

    def _read_with_pyarrow_read_json(self, buffer: "pyarrow.lib.Buffer"):
        """Read with PyArrow JSON reader, trying to auto-increase the
        read block size in the case of the read object
        straddling block boundaries."""
        import pyarrow as pa
        import pyarrow.json as pajson

        # When reading large files, the default block size configured in PyArrow can be
        # too small, resulting in the following error: `pyarrow.lib.ArrowInvalid:
        # straddling object straddles two block boundaries (try to increase block
        # size?)`. More information on this issue can be found here:
        # https://github.com/apache/arrow/issues/25674
        # The read will be retried with geometrically increasing block size
        # until the size reaches `DataContext.get_current().target_max_block_size`.
        # The initial block size will start at the PyArrow default block size
        # or it can be manually set through the `read_options` parameter as follows.
        # >>> import pyarrow.json as pajson
        # >>> block_size = 10 << 20 # Set block size to 10MB
        # >>> ray.data.read_json(  # doctest: +SKIP
        # ...     "s3://anonymous@ray-example-data/log.json",
        # ...     read_options=pajson.ReadOptions(block_size=block_size)
        # ... )

        init_block_size = self.read_options.block_size
        max_block_size = DataContext.get_current().target_max_block_size
        while True:
            try:
                yield pajson.read_json(
                    io.BytesIO(buffer),
                    read_options=self.read_options,
                    **self.arrow_json_args,
                )
                self.read_options.block_size = init_block_size
                break
            except pa.ArrowInvalid as e:
                if "straddling object straddles two block boundaries" in str(e):
                    if (
                        max_block_size is None
                        or self.read_options.block_size < max_block_size
                    ):
                        # Increase the block size in case it was too small.
                        logger.debug(
                            f"JSONDatasource read failed with "
                            f"block_size={self.read_options.block_size}. Retrying with "
                            f"block_size={self.read_options.block_size * 2}."
                        )
                        self.read_options.block_size *= 2
                    else:
                        raise pa.ArrowInvalid(
                            f"{e} - Auto-increasing block size to "
                            f"{self.read_options.block_size} bytes failed. "
                            f"Please try manually increasing the block size through "
                            f"the `read_options` parameter to a larger size. "
                            f"For example: `read_json(..., read_options="
                            f"pyarrow.json.ReadOptions(block_size=10 << 25))`"
                            f"More information on this issue can be found here: "
                            f"https://github.com/apache/arrow/issues/25674"
                        )
                else:
                    # unrelated error, simply reraise
                    raise e

    # TODO(ekl) The PyArrow JSON reader doesn't support streaming reads.
    def _read_stream(self, f: "pyarrow.NativeFile", path: str):
        import pyarrow as pa

        buffer: pa.lib.Buffer = f.read_buffer()

        try:
            yield from self._read_with_pyarrow_read_json(buffer)
        except pa.ArrowInvalid as e:
            # If read with PyArrow fails, try falling back to native json.load().
            logger.warning(
                f"Error reading {path} with pyarrow.json.read_json(). "
                f"Falling back to native json.load(), which may be slower. "
                f"PyArrow error was:\n{e}"
            )
            table = read_with_python_json(buffer, path)
            if table is not None:
                yield table


# Buffer size in bytes for reading files. Default is 1MB.
#
# pandas reads data in small chunks (~8 KiB), which leads to many costly
# small read requests when accessing cloud storage. To reduce overhead and
# improve performance, we wrap the file in a larger buffered reader that
# reads bigger blocks at once.
_BUFFER_SIZE = 1024**2

# In the case of zipped json files, we cannot infer the chunk_size.
_DEFAULT_CHUNK_SIZE = 10000


def iter_json_lines_frames(
    f: "pyarrow.NativeFile", path: str, target_output_size_bytes: Optional[int]
) -> Iterator[pd.DataFrame]:
    """Parse JSON Lines with ``pandas.read_json``, a block of about
    ``target_output_size_bytes`` at a time.

    Args:
        f: The open file. Seekable files get a chunksize sampled from their
            first row; others get ``_DEFAULT_CHUNK_SIZE`` rows.
        path: The file's path, for error messages.
        target_output_size_bytes: The size of each yielded frame, or ``None``
            for one frame per file.

    Yields:
        pd.DataFrame: The file's rows.
    """
    try:
        chunksize = _estimate_chunksize(f, target_output_size_bytes)

        with StrictBufferedReader(f, buffer_size=_BUFFER_SIZE) as stream:
            if chunksize is None:
                # When chunksize=None, pandas returns DataFrame directly
                # (no context manager).
                df = pd.read_json(stream, chunksize=chunksize, lines=True)
                yield _cast_range_index_to_string(df)
            else:
                # When chunksize is a number, pandas returns JsonReader
                # (supports context manager).
                with pd.read_json(stream, chunksize=chunksize, lines=True) as reader:
                    for df in reader:
                        yield _cast_range_index_to_string(df)
    except UnicodeDecodeError as decode_error:
        raise UnicodeDecodeError(
            decode_error.encoding,
            decode_error.object,
            decode_error.start,
            decode_error.end,
            (
                f"{decode_error.reason}. "
                f"Failed to read JSON file: {path}. "
                "Please check that the file uses a valid text encoding."
            ),
        ) from decode_error
    except ValueError as e:
        raise ValueError(
            f"Failed to parse line-delimited JSON from file: {path}. "
            f"Original error: {e}"
        ) from e


def _estimate_chunksize(
    f: "pyarrow.NativeFile", target_output_size_bytes: Optional[int]
) -> Optional[int]:
    """Estimate the chunksize by sampling the first row.

    This is necessary to avoid OOMs while reading the file.
    """

    if not f.seekable():
        return _DEFAULT_CHUNK_SIZE

    # Defensive: `FileBasedDatasource` opens a fresh handle for every read
    # attempt, but a caller may still hand us an advanced one.
    f.seek(0)

    if target_output_size_bytes is None:
        return None

    try:
        with StrictBufferedReader(f, buffer_size=_BUFFER_SIZE) as stream:
            with pd.read_json(stream, chunksize=1, lines=True) as reader:
                try:
                    df = _cast_range_index_to_string(next(reader))
                except StopIteration:
                    return 1

        block_accessor = PandasBlockAccessor.for_block(df)
        if block_accessor.num_rows() == 0:
            chunksize = 1
        else:
            bytes_per_row = block_accessor.size_bytes() / block_accessor.num_rows()
            chunksize = max(round(target_output_size_bytes / bytes_per_row), 1)

        return chunksize
    finally:
        # Sampling consumed part of the file. Rewind so the actual read
        # starts at the first row.
        f.seek(0)


class PandasJSONDatasource(FileBasedDatasource):
    def __init__(
        self,
        paths: Union[str, List[str]],
        target_output_size_bytes: int,
        **file_based_datasource_kwargs,
    ):
        super().__init__(paths, **file_based_datasource_kwargs)

        self._target_output_size_bytes = target_output_size_bytes

    def _read_stream(self, f: "pyarrow.NativeFile", path: str):
        yield from iter_json_lines_frames(f, path, self._target_output_size_bytes)

    def _open_input_source(
        self,
        filesystem: "pyarrow.fs.FileSystem",
        path: str,
        **open_args,
    ) -> "pyarrow.NativeFile":

        compression = self.resolve_compression(path, open_args)

        if compression is None:
            # We use a seekable file to estimate chunksize.
            return filesystem.open_input_file(path)

        return super()._open_input_source(filesystem, path, **open_args)


def _cast_range_index_to_string(df: pd.DataFrame):
    # NOTE: PandasBlockAccessor doesn't support RangeIndex, so we need to convert
    # to string.
    if isinstance(df.columns, pd.RangeIndex):
        df.columns = df.columns.astype(str)
    return df


class StrictBufferedReader(io.RawIOBase):
    """Wrapper that prevents premature file closure and ensures full-buffered reads.

    This is necessary for two reasons:
    1. The datasource reads the file twice -- first to sample and determine the chunk size,
       and again to load the actual data. Since pandas assumes ownership of the file and
       may close it, we prevent that by explicitly detaching the underlying file before
       closing the buffer.

    2. pandas wraps the file in a TextIOWrapper to decode bytes into text. TextIOWrapper
       prefers calling read1(), which doesn't prefetch for random-access files
       (e.g., from PyArrow). This wrapper forces all reads through the full buffer to
       avoid inefficient small-range S3 GETs.
    """

    def __init__(self, file: io.RawIOBase, buffer_size: int):
        self._file = io.BufferedReader(file, buffer_size=buffer_size)

    def read(self, size=-1, /):
        return self._file.read(size)

    def readable(self) -> bool:
        return True

    def close(self):
        if not self.closed:
            self._file.detach()
            super().close()
