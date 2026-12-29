"""The PDF ``Reader``s: extract each file's text with pypdf."""

import io
from typing import TYPE_CHECKING, Dict, Iterator, List, Tuple

import pyarrow as pa
from typing_extensions import override

from ray.data._internal.datasource_v2.common.file_stream_reader import (
    FileStreamReader,
    FixedRowsPerFileMetadata,
)
from ray.util.annotations import DeveloperAPI

if TYPE_CHECKING:
    import pypdf

TEXT_COLUMN_NAME = "text"
PAGE_NUMBER_COLUMN_NAME = "page_number"
NUM_PAGES_COLUMN_NAME = "num_pages"

PAGE_SCHEMA = pa.schema(
    [
        pa.field(TEXT_COLUMN_NAME, pa.string()),
        pa.field(PAGE_NUMBER_COLUMN_NAME, pa.int64()),
    ]
)
DOCUMENT_SCHEMA = pa.schema(
    [
        pa.field(TEXT_COLUMN_NAME, pa.string()),
        pa.field(NUM_PAGES_COLUMN_NAME, pa.int64()),
    ]
)

# Separates the pages' text in a ``PDFDocumentReader`` row.
PAGE_SEPARATOR = "\n\n"


def _open_pdf(stream: pa.NativeFile, path: str) -> Tuple["pypdf.PdfReader", int]:
    """Parse one PDF file and return its reader and page count.

    The file is read into memory, since pypdf needs to seek. pypdf opens a
    file encrypted with an empty user password, as files that only restrict
    printing or copying are. A file that needs a password, or that pypdf can't
    parse, raises an error naming it.
    """
    import pypdf
    from pypdf.errors import FileNotDecryptedError

    # Read outside the ``try`` so I/O errors keep their type and message, which
    # ``FileStreamReader`` matches to decide whether to retry.
    data = stream.read()
    try:
        reader = pypdf.PdfReader(io.BytesIO(data))
        return reader, len(reader.pages)
    except FileNotDecryptedError as e:
        raise ValueError(
            f"Failed to read PDF file {path!r}: it is encrypted with a password."
        ) from e
    except Exception as e:
        raise ValueError(f"Failed to read PDF file {path!r}: {e}") from e


def _page_text(reader: "pypdf.PdfReader", index: int, path: str) -> str:
    """Return the text of the page at ``index``."""
    try:
        return reader.pages[index].extract_text()
    except Exception as e:
        raise ValueError(
            f"Failed to extract the text of page {index + 1} of PDF file "
            f"{path!r}: {e}"
        ) from e


@DeveloperAPI
class PDFPageReader(FileStreamReader):
    """Reads PDF files with pypdf, one row per page.

    The columns are ``text``, ``""`` for a page with no text layer such as a
    scanned page, and ``page_number``, which starts at 1. When the projection
    drops ``text``, as ``count()`` does, pages are counted without extracting
    their text. A file's pages make one table, which ends at the per-task row
    limit, so a limit stops extraction early.
    """

    @override
    def _read_stream(self, stream: pa.NativeFile, path: str) -> Iterator[pa.Table]:
        reader, num_pages = _open_pdf(stream, path)
        with_text = self._wants(TEXT_COLUMN_NAME)
        rows: Dict[str, List] = {PAGE_NUMBER_COLUMN_NAME: []}
        if with_text:
            rows = {TEXT_COLUMN_NAME: [], **rows}
        for index in range(num_pages):
            if with_text:
                rows[TEXT_COLUMN_NAME].append(_page_text(reader, index, path))
            # Always kept, so a table has rows even when the projection keeps
            # no column, as for ``count()``.
            rows[PAGE_NUMBER_COLUMN_NAME].append(index + 1)
            # The base class stops reading once the limit is met.
            if self._limit is not None and index + 1 == self._limit:
                break
        if rows[PAGE_NUMBER_COLUMN_NAME]:
            yield pa.table(rows)


@DeveloperAPI
class PDFDocumentReader(FileStreamReader, FixedRowsPerFileMetadata):
    """Reads PDF files with pypdf, one row per file.

    The columns are ``text``, the pages' text separated by blank lines, and
    ``num_pages``. Every file is one row, so ``count()`` opens no file.
    """

    @override
    def _read_stream(self, stream: pa.NativeFile, path: str) -> Iterator[pa.Table]:
        reader, num_pages = _open_pdf(stream, path)
        columns: Dict[str, pa.Array] = {}
        if self._wants(TEXT_COLUMN_NAME):
            text = PAGE_SEPARATOR.join(
                _page_text(reader, index, path) for index in range(num_pages)
            )
            columns[TEXT_COLUMN_NAME] = pa.array([text], type=pa.string())
        columns[NUM_PAGES_COLUMN_NAME] = pa.array([num_pages], type=pa.int64())
        yield pa.table(columns)
