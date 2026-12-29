"""Concrete ``DataSourceV2`` for XML files, behind ``read_xml``.

The scanner supports column pruning, a per-task row limit and partition
pruning; not filter pushdown.
"""

from typing import TYPE_CHECKING, Any, List, Optional

import pyarrow as pa
from typing_extensions import override

from ray.data._internal.datasource_v2.common.file_stream_datasource_v2 import (
    FileStreamDatasourceV2,
)
from ray.data._internal.datasource_v2.formats.xml.xml_scanner import XMLScanner
from ray.data._internal.datasource_v2.interfaces.file_manifest import FileManifest
from ray.util.annotations import DeveloperAPI

if TYPE_CHECKING:
    from pyarrow.fs import FileSystem


@DeveloperAPI
class XMLDatasourceV2(FileStreamDatasourceV2):
    """V2 datasource that lists XML files and streams their records into rows.

    Each block's columns come from its records, so planning opens no file and
    plans only the partition and ``path`` columns. Read tasks are sized by
    bytes on disk: the values of a file are smaller than its markup.
    """

    def __init__(
        self,
        paths: List[str],
        *,
        record_tag: str,
        list_tags: Optional[List[str]] = None,
        **kwargs: Any,
    ):
        """Initialize the datasource.

        Args:
            paths: XML files or directories to read.
            record_tag: The tag of the elements to read as rows.
            list_tags: Tags whose columns are lists even where they occur once.
            **kwargs: :class:`FileStreamDatasourceV2` arguments.
        """
        if not isinstance(record_tag, str) or not record_tag:
            raise ValueError(
                "`record_tag` must be the tag of the elements to read as rows, "
                f"such as 'book', but got {record_tag!r}."
            )
        if isinstance(list_tags, str):
            raise ValueError(
                "`list_tags` must be a list of tags, such as ['author'], but got "
                f"the string {list_tags!r}."
            )
        super().__init__(paths, name="XML", **kwargs)
        self._record_tag = record_tag
        self._list_tags = frozenset(list_tags or ())

    @override
    def _infer_file_schema(self, sample: Optional[FileManifest]) -> pa.Schema:
        return pa.schema([])

    @override
    def create_scanner(
        self,
        schema: pa.Schema,
        filesystem: Optional["FileSystem"] = None,
        **options: Any,
    ) -> XMLScanner:
        return XMLScanner(
            **self._scanner_kwargs(schema, filesystem, options),
            record_tag=self._record_tag,
            list_tags=self._list_tags,
        )
