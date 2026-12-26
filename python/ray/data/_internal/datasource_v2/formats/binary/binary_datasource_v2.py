"""Concrete ``DataSourceV2`` for binary files, behind ``read_binary_files``.

Built on the shared ``FileStream*`` bases in ``common/``: column pruning, the
per-task row limit and partition pruning are implemented; filter pushdown is
not.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any, List, Optional

import pyarrow as pa
from typing_extensions import override

from ray.data._internal.datasource_v2.common.file_stream_datasource_v2 import (
    FileStreamDatasourceV2,
)
from ray.data._internal.datasource_v2.formats.binary.binary_reader import (
    BINARY_SCHEMA,
)
from ray.data._internal.datasource_v2.formats.binary.binary_scanner import (
    BinaryScanner,
)
from ray.data._internal.datasource_v2.interfaces.file_manifest import FileManifest
from ray.util.annotations import DeveloperAPI

if TYPE_CHECKING:
    from pyarrow.fs import FileSystem


@DeveloperAPI
class BinaryDatasourceV2(FileStreamDatasourceV2):
    """V2 datasource that lists files and reads each whole into a ``bytes`` row.

    The schema is fixed: ``bytes``, the partition columns found in the sampled
    paths, and ``path`` for ``include_paths``.
    """

    def __init__(self, paths: List[str], **file_stream_kwargs: Any):
        super().__init__(paths, name="BinaryV2", **file_stream_kwargs)

    @override
    def _infer_file_schema(self, sample: Optional[FileManifest]) -> pa.Schema:
        return BINARY_SCHEMA

    @override
    def create_scanner(
        self,
        schema: pa.Schema,
        filesystem: Optional["FileSystem"] = None,
        **options: Any,
    ) -> BinaryScanner:
        return BinaryScanner(**self._scanner_kwargs(schema, filesystem, options))
