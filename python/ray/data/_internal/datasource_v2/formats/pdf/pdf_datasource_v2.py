"""``PDFDatasourceV2``: ``read_pdfs`` on DataSource V2.

Each file is one read unit, read whole and parsed with pypdf by
:class:`PDFPageReader` (one row per page) or :class:`PDFDocumentReader` (one
row per file). The schema is fixed, so no file is opened while planning. Read
tasks are sized by bytes on disk: the text a PDF holds is usually smaller than
the file, and a read holds one file in memory at a time.

The scanner supports column pruning, a per-task row limit and partition
pruning; not filter pushdown.
"""

from typing import TYPE_CHECKING, Any, List, Literal, Optional

import pyarrow as pa
from typing_extensions import override

from ray.data._internal.datasource_v2.common.file_stream_datasource_v2 import (
    FileStreamDatasourceV2,
)
from ray.data._internal.datasource_v2.formats.pdf.pdf_reader import (
    DOCUMENT_SCHEMA,
    PAGE_SCHEMA,
)
from ray.data._internal.datasource_v2.formats.pdf.pdf_scanner import PDFScanner
from ray.data._internal.datasource_v2.interfaces.file_manifest import FileManifest
from ray.data._internal.util import _check_import
from ray.util.annotations import DeveloperAPI

if TYPE_CHECKING:
    from pyarrow.fs import FileSystem

GRANULARITIES = ("page", "document")


@DeveloperAPI
class PDFDatasourceV2(FileStreamDatasourceV2):
    """V2 datasource for PDF files, read with pypdf."""

    def __init__(
        self,
        paths: List[str],
        *,
        granularity: Literal["page", "document"] = "page",
        **kwargs: Any,
    ):
        """Initialize the datasource.

        Args:
            paths: PDF files or directories to read.
            granularity: ``"page"`` for one row per page, ``"document"`` for
                one row per file.
            **kwargs: :class:`FileStreamDatasourceV2` arguments.
        """
        if granularity not in GRANULARITIES:
            raise ValueError(
                f"Unsupported granularity {granularity!r}. Use one of "
                f"{list(GRANULARITIES)}."
            )
        _check_import(self, module="pypdf", package="pypdf")
        super().__init__(paths, name="PDF", **kwargs)
        self._granularity = granularity

    @override
    def _infer_file_schema(self, sample: Optional[FileManifest]) -> pa.Schema:
        return DOCUMENT_SCHEMA if self._granularity == "document" else PAGE_SCHEMA

    @override
    def create_scanner(
        self,
        schema: pa.Schema,
        filesystem: Optional["FileSystem"] = None,
        **options: Any,
    ) -> PDFScanner:
        return PDFScanner(
            **self._scanner_kwargs(schema, filesystem, options),
            granularity=self._granularity,
        )
