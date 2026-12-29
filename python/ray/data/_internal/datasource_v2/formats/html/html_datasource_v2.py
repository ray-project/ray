"""Concrete ``DataSourceV2`` for HTML files, behind ``read_html``.

The scanner supports column pruning, a per-task row limit and partition
pruning; not filter pushdown.
"""

from typing import TYPE_CHECKING, Any, List, Optional

import pyarrow as pa
from typing_extensions import override

from ray.data._internal.datasource_v2.common.file_stream_datasource_v2 import (
    FileStreamDatasourceV2,
)
from ray.data._internal.datasource_v2.formats.html.html_reader import HTML_SCHEMA
from ray.data._internal.datasource_v2.formats.html.html_scanner import HTMLScanner
from ray.data._internal.datasource_v2.interfaces.file_manifest import FileManifest
from ray.util.annotations import DeveloperAPI

if TYPE_CHECKING:
    from pyarrow.fs import FileSystem


@DeveloperAPI
class HTMLDatasourceV2(FileStreamDatasourceV2):
    """V2 datasource that lists HTML files and extracts their text.

    The schema is fixed, so planning opens no file. Read tasks are sized by
    bytes on disk: a page's text is a subset of its characters, so it's
    smaller than the file unless a legacy encoding takes more bytes in UTF-8.
    """

    def __init__(self, paths: List[str], **kwargs: Any):
        """Initialize the datasource.

        Args:
            paths: HTML files or directories to read.
            **kwargs: :class:`FileStreamDatasourceV2` arguments.
        """
        super().__init__(paths, name="HTML", **kwargs)

    @override
    def _infer_file_schema(self, sample: Optional[FileManifest]) -> pa.Schema:
        return HTML_SCHEMA

    @override
    def create_scanner(
        self,
        schema: pa.Schema,
        filesystem: Optional["FileSystem"] = None,
        **options: Any,
    ) -> HTMLScanner:
        return HTMLScanner(**self._scanner_kwargs(schema, filesystem, options))
