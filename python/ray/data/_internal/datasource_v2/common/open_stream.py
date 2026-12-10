"""Open a file as a byte stream, honoring ``arrow_open_stream_args``."""

import io
from typing import Any, Dict, Optional

import pyarrow as pa
from pyarrow.fs import FileSystem, HadoopFileSystem

from ray.data._internal.util import infer_compression
from ray.data.context import DataContext


def resolve_compression(path: str, open_stream_args: Dict[str, Any]) -> Optional[str]:
    """Return the codec ``open_file_stream`` decompresses ``path`` with.

    Args:
        path: File to open.
        open_stream_args: Arguments for ``open_input_stream``. A ``compression``
            given here wins over the file extension.

    Returns:
        The pyarrow codec name, or ``None`` if the file isn't compressed.
    """
    compression = open_stream_args.get("compression")
    if compression is None:
        return infer_compression(path)
    return compression


def open_file_stream(
    path: str,
    filesystem: FileSystem,
    open_stream_args: Optional[Dict[str, Any]] = None,
) -> pa.NativeFile:
    """Open ``path`` for sequential reading, as V1's ``_open_input_source`` does.

    Args:
        path: File to open.
        filesystem: Filesystem ``path`` resolves against.
        open_stream_args: Arguments for ``open_input_stream``. A ``compression``
            given here wins over the file extension; unset or ``None`` infers the
            codec from the extension. An unset or ``None`` ``buffer_size`` takes
            ``DataContext.streaming_read_buffer_size``.

    Returns:
        A stream of the file's decompressed bytes. A Snappy file is
        decompressed whole into memory, since Arrow can't stream it.
    """
    open_args = dict(open_stream_args or {})
    compression = resolve_compression(path, open_args)
    # Read in blocks of this size, as the V1 reader does. An HTTP server
    # without range requests (such as ``python -m http.server``) then
    # returns a file up to this size in one request; fsspec's own 5 MiB
    # blocks would need a range request for anything larger.
    if open_args.get("buffer_size") is None:
        ctx = DataContext.get_current()
        open_args["buffer_size"] = ctx.streaming_read_buffer_size
    if compression == "snappy":
        open_args["compression"] = None
        with filesystem.open_input_stream(path, **open_args) as file:
            return pa.BufferReader(decompress_snappy(file, filesystem))
    open_args["compression"] = compression
    return filesystem.open_input_stream(path, **open_args)


def decompress_snappy(file: pa.NativeFile, filesystem: FileSystem) -> pa.Buffer:
    """Decompress a snappy stream; HDFS writes the hadoop framing."""
    import snappy

    stream = io.BytesIO()
    unwrap = getattr(filesystem, "unwrap", None)
    base = unwrap() if callable(unwrap) else filesystem
    decompressor_cls = (
        snappy.HadoopStreamDecompressor
        if isinstance(base, HadoopFileSystem)
        else snappy.StreamDecompressor
    )
    snappy.stream_decompress(src=file, dst=stream, decompressor_cls=decompressor_cls)
    return pa.py_buffer(stream.getbuffer())
