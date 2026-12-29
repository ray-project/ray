"""``HTMLReader``: extracts each HTML file's text, title and meta description."""

import codecs
import re
from html.parser import HTMLParser
from typing import Iterator, List, Optional, Tuple

import pyarrow as pa
from typing_extensions import override

from ray.data._internal.datasource_v2.common.file_stream_reader import (
    FileStreamReader,
    FixedRowsPerFileMetadata,
)
from ray.util.annotations import DeveloperAPI

TEXT_COLUMN_NAME = "text"
TITLE_COLUMN_NAME = "title"
DESCRIPTION_COLUMN_NAME = "description"

HTML_SCHEMA = pa.schema(
    [
        pa.field(TEXT_COLUMN_NAME, pa.string()),
        pa.field(TITLE_COLUMN_NAME, pa.string()),
        pa.field(DESCRIPTION_COLUMN_NAME, pa.string()),
    ]
)

# Elements that browsers lay out inline, so text on either side of their tags
# joins up on one line. Every other tag starts a new line.
_INLINE_TAGS = frozenset(
    "a abbr b bdi bdo big cite code data del dfn em font i img ins kbd label "
    "mark nobr q s samp small span strike strong sub sup time tt u var wbr".split()
)
# Elements whose text isn't part of the page's text.
_NON_TEXT_TAGS = frozenset({"script", "style", "title"})

# The HTML standard requires a ``<meta charset>`` to fit in the first 1024
# bytes, and browsers look for it only there.
_CHARSET_PRESCAN_BYTES = 1024
_CONTENT_TYPE_CHARSET = re.compile(r"charset\s*=\s*[\"']?([^\s\"';]+)", re.IGNORECASE)
_WHITESPACE = re.compile(r"\s+")


def _collapse_whitespace(text: str) -> str:
    return " ".join(text.split())


class _PageParser(HTMLParser):
    """Collects a page's text, first ``<title>``, first
    ``<meta name="description">`` and declared charset."""

    def __init__(self):
        super().__init__(convert_charrefs=True)
        self._text_parts: List[str] = []
        # One string per ``<title>``. Inline SVG can hold more after the page's.
        self._titles: List[str] = []
        self._non_text_tag: Optional[str] = None
        self.description: Optional[str] = None
        self.charset: Optional[str] = None

    @property
    def text(self) -> str:
        """The text outside ``script``, ``style`` and ``title``: one line per
        block of text, with runs of whitespace collapsed to one space."""
        lines = "".join(self._text_parts).split("\n")
        return "\n".join(filter(None, map(_collapse_whitespace, lines)))

    @property
    def title(self) -> Optional[str]:
        return _collapse_whitespace(self._titles[0]) if self._titles else None

    def handle_starttag(self, tag: str, attrs: List[Tuple[str, Optional[str]]]):
        if tag not in _INLINE_TAGS:
            self._text_parts.append("\n")
        if tag in _NON_TEXT_TAGS:
            self._non_text_tag = tag
            if tag == "title":
                self._titles.append("")
        elif tag == "meta":
            self._read_meta(dict(attrs))

    def handle_endtag(self, tag: str):
        if tag not in _INLINE_TAGS:
            self._text_parts.append("\n")
        if tag == self._non_text_tag:
            self._non_text_tag = None

    def handle_data(self, data: str):
        if self._non_text_tag is None:
            # Line breaks in the source are spaces; only tags break lines.
            self._text_parts.append(_WHITESPACE.sub(" ", data))
        elif self._non_text_tag == "title":
            self._titles[-1] += data

    def _read_meta(self, attrs: dict):
        if self.charset is None:
            if attrs.get("charset"):
                self.charset = attrs["charset"]
            elif (attrs.get("http-equiv") or "").lower() == "content-type":
                match = _CONTENT_TYPE_CHARSET.search(attrs.get("content") or "")
                self.charset = match.group(1) if match else None
        if (
            self.description is None
            and (attrs.get("name") or "").lower() == "description"
            and attrs.get("content") is not None
        ):
            self.description = _collapse_whitespace(attrs["content"])


def _decode(data: bytes) -> str:
    """Decode an HTML file with the encoding it declares, or else UTF-8.

    A byte order mark wins over a ``<meta>`` declaration, as in browsers.
    Bytes invalid in the encoding become U+FFFD, and an encoding Python
    doesn't know falls back to UTF-8.
    """
    if data.startswith(codecs.BOM_UTF8):
        return data[len(codecs.BOM_UTF8) :].decode("utf-8", "replace")
    if data.startswith((codecs.BOM_UTF16_LE, codecs.BOM_UTF16_BE)):
        return data.decode("utf-16", "replace")
    # Latin-1 maps every byte to a character, so the ASCII markup of the
    # declaration parses whatever the real encoding is.
    prescan = _PageParser()
    prescan.feed(data[:_CHARSET_PRESCAN_BYTES].decode("latin-1"))
    try:
        return data.decode(prescan.charset or "utf-8", "replace")
    except (LookupError, UnicodeError):
        # An unknown name, or a codec such as ``idna`` that can't replace.
        return data.decode("utf-8", "replace")


@DeveloperAPI
class HTMLReader(FileStreamReader, FixedRowsPerFileMetadata):
    """Reads HTML files, one row per file.

    The columns are ``text``, the page's text outside ``script``, ``style``
    and ``title`` elements, ``title`` and ``description``, the content of the
    first ``<meta name="description">``. ``title`` and ``description`` are null
    when the page has none. Every file is one row, so ``count()`` opens no file.
    """

    @override
    def _read_stream(self, stream: pa.NativeFile, path: str) -> Iterator[pa.Table]:
        # Read outside the ``try`` so I/O errors keep their type and message,
        # which ``FileStreamReader`` matches to decide whether to retry.
        data = stream.read()
        try:
            page = _PageParser()
            page.feed(_decode(data))
            page.close()
        except Exception as e:
            # Older Python patch releases' ``html.parser`` raises
            # ``AssertionError`` on some malformed markup, such as ``<![ x``.
            raise ValueError(f"Failed to parse HTML file {path!r}: {e}") from e
        yield pa.table(
            {
                TEXT_COLUMN_NAME: [page.text],
                TITLE_COLUMN_NAME: [page.title],
                DESCRIPTION_COLUMN_NAME: [page.description],
            },
            schema=HTML_SCHEMA,
        )
