"""Format-independent helpers shared by DataSource V2 readers and indexers."""

from typing import Optional

from ray.data._internal.util import infer_compression


def resolve_compression(path: str, compression: Optional[str]) -> Optional[str]:
    """Return ``compression`` if given, else the codec the path's extension names.

    ``None`` infers from the extension, as V1's ``arrow_open_stream_args`` do.

    Args:
        path: The file path.
        compression: The codec to use, or ``None`` to infer it.

    Returns:
        The pyarrow codec name, or ``None`` if uncompressed.
    """
    return compression if compression is not None else infer_compression(path)
