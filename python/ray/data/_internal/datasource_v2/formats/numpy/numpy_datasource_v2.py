"""Concrete ``DataSourceV2`` for ``.npy`` files, behind ``read_numpy``."""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from typing import TYPE_CHECKING, Any, Dict, List, Literal, Optional, Tuple, Union

import numpy as np
import pyarrow as pa
from typing_extensions import override

from ray.data._internal.datasource_v2.common.file_stream_datasource_v2 import (
    FileStreamDatasourceV2,
)
from ray.data._internal.datasource_v2.common.schema_inference import (
    infer_schema_from_files,
)
from ray.data._internal.datasource_v2.formats.numpy.numpy_reader import (
    infer_npy_schema,
    open_npy_header,
    read_npy_header,
)
from ray.data._internal.datasource_v2.formats.numpy.numpy_scanner import NumpyScanner
from ray.data._internal.datasource_v2.interfaces.file_manifest import FileManifest
from ray.data.datasource.file_based_datasource import FileShuffleConfig
from ray.data.datasource.partitioning import Partitioning
from ray.util.annotations import DeveloperAPI

if TYPE_CHECKING:
    from pyarrow.fs import FileSystem

_Header = Tuple[Tuple[int, ...], np.dtype]


@DeveloperAPI
class NumpyDatasourceV2(FileStreamDatasourceV2):
    """V2 datasource that lists ``.npy`` files and reads each whole.

    The schema is ``data``, the partition columns found in the sampled paths,
    and ``path`` for ``include_paths``. The type of ``data`` comes from the
    headers of the sampled files: files that differ only in row shape make it a
    variable-shaped tensor, and 1-D files of different numeric dtypes promote.

    Read tasks are sized by bytes on disk, which for an uncompressed ``.npy``
    file is the decoded array plus a small header.
    """

    def __init__(
        self,
        paths: List[str],
        *,
        numpy_load_args: Optional[Dict[str, Any]] = None,
        filesystem: Optional["FileSystem"] = None,
        open_stream_args: Optional[Dict[str, Any]] = None,
        partitioning: Optional[Partitioning] = None,
        file_extensions: Optional[List[str]] = None,
        ignore_missing_paths: bool = False,
        include_paths: bool = False,
        shuffle: Optional[Union[Literal["files"], FileShuffleConfig]] = None,
    ):
        super().__init__(
            paths,
            name="NumpyV2",
            filesystem=filesystem,
            open_stream_args=open_stream_args,
            partitioning=partitioning,
            file_extensions=file_extensions,
            ignore_missing_paths=ignore_missing_paths,
            include_paths=include_paths,
            shuffle=shuffle,
        )
        load_args = dict(numpy_load_args or {})
        self._max_header_size: Optional[int] = load_args.pop("max_header_size", None)
        if load_args.pop("mmap_mode", None) is not None:
            raise ValueError("`read_numpy` reads a stream and can't use `mmap_mode`.")
        # These two only affect unpickling, which this reader never does.
        load_args.pop("fix_imports", None)
        load_args.pop("encoding", None)
        if load_args:
            raise TypeError(
                f"`read_numpy` got arguments `np.load` doesn't take: {list(load_args)}"
            )

    def _read_header(self, path: str) -> _Header:
        with open_npy_header(path, self._filesystem, self._open_stream_args) as stream:
            try:
                return read_npy_header(stream, self._max_header_size)
            except ValueError as e:
                raise ValueError(f"Failed to read NumPy file {path!r}: {e}") from e

    @override
    def _infer_file_schema(self, sample: Optional[FileManifest]) -> pa.Schema:
        """Infer the type of ``data`` from the sampled files' headers.

        A file whose header can't be read is left to fail its own read task,
        unless no sampled file has a readable one.
        """
        paths = list(dict.fromkeys(sample.paths.tolist())) if sample else []
        if not paths:
            return pa.schema([])

        headers: Dict[str, _Header] = {}
        first_error: Optional[Exception] = None
        with ThreadPoolExecutor(max_workers=min(len(paths), 16)) as executor:
            futures = [executor.submit(self._read_header, path) for path in paths]
        for path, future in zip(paths, futures):
            try:
                headers[path] = future.result()
            except (ValueError, OSError) as e:
                first_error = first_error or e
        if first_error is not None and not headers:
            raise first_error
        # A file without rows adds no block, so its type only counts when no
        # sampled file has rows.
        headers = {p: h for p, h in headers.items() if h[0][0] > 0} or headers

        first_path, (first_shape, _) = next(iter(headers.items()))
        for path, (shape, _) in headers.items():
            if len(shape) != len(first_shape):
                raise ValueError(
                    "NumPy files read together must have the same number of "
                    f"dimensions, but {first_path!r} has shape {first_shape} and "
                    f"{path!r} has shape {shape}."
                )
        return infer_schema_from_files(
            list(headers),
            lambda path: infer_npy_schema(*headers[path]),
            format_name="NumPy",
        )

    @override
    def create_scanner(
        self,
        schema: pa.Schema,
        filesystem: Optional["FileSystem"] = None,
        **options: Any,
    ) -> NumpyScanner:
        return NumpyScanner(
            max_header_size=self._max_header_size,
            **self._scanner_kwargs(schema, filesystem, options),
        )
