"""The PDF ``Reader``s: extract each file's text with pypdf.

Each file is read whole into memory, since pypdf needs to seek, and parsed
with ``pypdf.PdfReader``. A file encrypted with an empty user password, as
files that only restrict printing or copying are, is decrypted; a file that
needs a password, or that pypdf can't parse, raises an error naming it.

:class:`PDFPageReader` yields one row per page: ``text`` and ``page_number``
(1-based). It collects pages into tables of about
``DataContext.target_max_block_size`` bytes of text, or of the per-task row
limit, so a limit stops extraction early. When the projection drops ``text``,
as ``count()`` does, pages are counted without extracting their text.

:class:`PDFDocumentReader` yields one row per file: ``text``, the pages' text
joined by blank lines, and ``num_pages``. Every file is one row, so
``count()`` opens no file.

A page with no text layer, such as a scanned page, has the text ``""``::

    file --read into memory--> pypdf.PdfReader --extract_text() per page-->
        rows --batched to the target block size--> Arrow tables
"""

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
    """Parse one PDF file and return its reader and page count."""
    import pypdf

    # Read outside the ``try`` so I/O errors keep their type and message, which
    # ``FileStreamReader`` matches to decide whether to retry.
    data = stream.read()
    try:
        reader = pypdf.PdfReader(io.BytesIO(data))
        decrypted = not reader.is_encrypted or bool(reader.decrypt(""))
        num_pages = len(reader.pages) if decrypted else 0
    except Exception as e:
        raise ValueError(f"Failed to read PDF file {path!r}: {e}") from e
    if not decrypted:
        raise ValueError(
            f"Failed to read PDF file {path!r}: it is encrypted with a password."
        )
    return reader, num_pages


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
    """Reads PDF files with pypdf, one row per page."""

    @override
    def _read_stream(self, stream: pa.NativeFile, path: str) -> Iterator[pa.Table]:
        from ray.data.context import DataContext

        reader, num_pages = _open_pdf(stream, path)
        with_text = self._wants(TEXT_COLUMN_NAME)
        target_bytes = DataContext.get_current().target_max_block_size
        limit = self._limit

        rows: Dict[str, List] = {PAGE_NUMBER_COLUMN_NAME: []}
        if with_text:
            rows[TEXT_COLUMN_NAME] = []
        num_bytes = 0
        for index in range(num_pages):
            if with_text:
                text = _page_text(reader, index, path)
                rows[TEXT_COLUMN_NAME].append(text)
                num_bytes += len(text.encode("utf-8"))
            # Always kept, so a table has rows even when the projection keeps
            # no column, as for ``count()``.
            rows[PAGE_NUMBER_COLUMN_NAME].append(index + 1)
            # The base class stops reading once the limit is met, so a table
            # at the limit ends extraction there.
            if (target_bytes is not None and num_bytes >= target_bytes) or (
                limit is not None and len(rows[PAGE_NUMBER_COLUMN_NAME]) >= limit
            ):
                yield _page_table(rows)
                rows = {name: [] for name in rows}
                num_bytes = 0
        if rows[PAGE_NUMBER_COLUMN_NAME]:
            yield _page_table(rows)


def _page_table(rows: Dict[str, List]) -> pa.Table:
    """Build a table of the collected page rows, in ``PAGE_SCHEMA`` order."""
    return pa.table(
        {
            field.name: pa.array(rows[field.name], type=field.type)
            for field in PAGE_SCHEMA
            if field.name in rows
        }
    )


@DeveloperAPI
class PDFDocumentReader(FileStreamReader, FixedRowsPerFileMetadata):
    """Reads PDF files with pypdf, one row per file."""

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
