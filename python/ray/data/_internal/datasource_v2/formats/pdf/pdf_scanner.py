"""The PDF ``Scanner``: the read's options plus the optimizer's pushdowns."""

from dataclasses import dataclass
from typing import Literal, Union

from typing_extensions import override

from ray.data._internal.datasource_v2.common.file_stream_scanner import (
    FileStreamScanner,
)
from ray.data._internal.datasource_v2.formats.pdf.pdf_reader import (
    PDFDocumentReader,
    PDFPageReader,
)
from ray.util.annotations import DeveloperAPI


@DeveloperAPI
@dataclass(frozen=True)
class PDFScanner(FileStreamScanner):
    """Scanner for PDF files on DataSource V2.

    Supports column pruning, a per-task row limit and partition pruning, as
    :class:`FileStreamScanner` does; not filter pushdown.

    Attributes:
        granularity: ``"page"`` for one row per page, ``"document"`` for one
            row per file.
    """

    granularity: Literal["page", "document"] = "page"

    @override
    def create_reader(self) -> Union[PDFPageReader, PDFDocumentReader]:
        if self.granularity == "document":
            return PDFDocumentReader(**self._reader_kwargs())
        return PDFPageReader(**self._reader_kwargs())
