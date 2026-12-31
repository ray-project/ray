"""``XMLReader``: streams the records of XML files into rows with the standard
library's ``iterparse``."""

import xml.etree.ElementTree as ET
from typing import Any, Dict, FrozenSet, Iterator, List, Set, Tuple

import pyarrow as pa
from typing_extensions import override

from ray.data._internal.arrow_block import _BATCH_SIZE_PRESERVING_STUB_COL_NAME
from ray.data._internal.datasource_v2.common.file_stream_reader import (
    FileStreamReader,
)
from ray.data.context import DataContext
from ray.util.annotations import DeveloperAPI

# The column of a record's own text. No XML name starts with ``#``, so no
# other column can have this name.
TEXT_COLUMN_NAME = "#text"

# Where a value sits in a record: the tags of the elements below the record
# that lead to it, then ``@<name>`` for an attribute. ``()`` is the record's
# own text.
_Key = Tuple[str, ...]


class _CountingStream:
    """The file object ``iterparse`` reads, counting the bytes it hands out.

    A read returns all the bytes asked for unless the file ends first, so the
    count at each record, and with it where each table ends, is the same on
    every attempt. ``FileStreamReader`` relies on that: it retries a file by
    replaying its tables and skipping the ones it already yielded.
    """

    def __init__(self, stream: pa.NativeFile):
        self._stream = stream
        self.num_bytes = 0

    def read(self, size: int = -1) -> bytes:
        # A negative size reads to the end, as for a Python file.
        data = self._stream.read(size if size >= 0 else None)
        # A stream can return fewer bytes than asked, such as an HTTP body.
        while 0 < len(data) < size:
            more = self._stream.read(size - len(data))
            if not more:
                break
            data += more
        self.num_bytes += len(data)
        return data


def _iter_records(source: _CountingStream, record_tag: str) -> Iterator[ET.Element]:
    """Yield each ``record_tag`` element that isn't inside another one, once
    it is complete, then free it.

    Elements outside every record are freed as they end too, so the parsed
    tree never holds more than the current record and the parser's lookahead.
    """
    open_elements: List[ET.Element] = []
    depth = 0  # How many open elements of the current record, 0 outside one.
    for event, element in ET.iterparse(source, events=("start", "end")):
        if event == "start":
            open_elements.append(element)
            if depth or element.tag == record_tag:
                depth += 1
            continue
        open_elements.pop()
        if depth > 1:
            depth -= 1
            continue
        if depth == 1:
            depth = 0
            yield element
        element.clear()
        if open_elements:
            open_elements[-1].remove(element)


def _flatten(element: ET.Element, path: _Key, repeated: Set[_Key]) -> Dict[_Key, Any]:
    """Return the values under ``element``, keyed by where they sit in it.

    Args:
        element: The element to flatten.
        path: The tags from the record down to ``element``.
        repeated: Collects the paths, from the record, of the tags that occur
            more than once under one parent.

    Returns:
        The values. Each tag level of a key holds a list with one item per
        element of that tag under the same parent, in document order, and
        ``None`` where one of them lacks the value. So item ``i`` of every
        value under a tag comes from the same element.
    """
    values: Dict[_Key, Any] = {}
    text = element.text or ""
    if len(element):
        # The text between child elements is the element's too.
        text += "".join(child.tail or "" for child in element)
    text = text.strip()
    if text:
        values[()] = text
    for name, value in element.attrib.items():
        values[("@" + name,)] = value
    groups: Dict[str, List[ET.Element]] = {}
    for child in element:
        groups.setdefault(child.tag, []).append(child)
    for tag, children in groups.items():
        child_path = path + (tag,)
        if len(children) == 1:
            # The common case, without the key union and lookups below.
            for key, value in _flatten(children[0], child_path, repeated).items():
                values[(tag, *key)] = [value]
            continue
        repeated.add(child_path)
        flats = [_flatten(child, child_path, repeated) for child in children]
        for key in dict.fromkeys(key for flat in flats for key in flat):
            values[(tag, *key)] = [flat.get(key) for flat in flats]
    return values


def _unwrap(value: Any, keep: Tuple[bool, ...]) -> Any:
    """Replace each list level of ``value`` that ``keep`` doesn't keep with
    its only item."""
    if value is None or not keep:
        return value
    if keep[0]:
        return [_unwrap(item, keep[1:]) for item in value]
    return _unwrap(value[0], keep[1:])


@DeveloperAPI
class XMLReader(FileStreamReader):
    """Reads XML files, one row per record element.

    Each file is parsed as a stream with ``xml.etree.ElementTree.iterparse``
    and each record is freed once it is a row, so no file is held in memory
    whole. A table ends once the records in it span
    ``DataContext.target_max_block_size`` bytes of the file. Its columns and
    their types come from its records: a tag that occurs more than once under
    one parent in any of them, or that ``list_tags`` names, makes its columns
    lists in every row of the table. A row limit doesn't end a table early,
    so it can't change the types: ``Dataset.schema()`` reads with a limit of
    one row and must show the types a full read gives.
    """

    def __init__(
        self,
        *,
        record_tag: str,
        list_tags: FrozenSet[str] = frozenset(),
        **kwargs: Any,
    ):
        """Initialize the reader.

        Args:
            record_tag: The tag of the elements to read as rows.
            list_tags: Tags whose columns are lists even where they occur once.
            **kwargs: Arguments of :class:`FileStreamReader`.
        """
        super().__init__(**kwargs)
        self._record_tag = record_tag
        self._list_tags = list_tags

    @override
    def _read_stream(self, stream: pa.NativeFile, path: str) -> Iterator[pa.Table]:
        target = DataContext.get_current().target_max_block_size
        source = _CountingStream(stream)
        columns: Dict[_Key, List[Any]] = {}
        repeated: Set[_Key] = set()
        num_rows = start = 0
        try:
            for record in _iter_records(source, self._record_tag):
                for key, value in _flatten(record, (), repeated).items():
                    column = columns.setdefault(key, [])
                    column.extend([None] * (num_rows - len(column)))
                    column.append(value)
                num_rows += 1
                if target is not None and source.num_bytes - start >= target:
                    yield self._table(columns, num_rows, repeated)
                    columns, repeated, num_rows = {}, set(), 0
                    start = source.num_bytes
            if num_rows:
                yield self._table(columns, num_rows, repeated)
        # ``iterparse`` raises ``ValueError`` for an encoding it can't decode.
        # I/O errors pass through unchanged, so the base class can retry them.
        except (ET.ParseError, ValueError) as e:
            raise ValueError(f"Failed to read XML file {path!r}: {e}") from e

    def _table(
        self, columns: Dict[_Key, List[Any]], num_rows: int, repeated: Set[_Key]
    ) -> pa.Table:
        """Build a table of ``num_rows`` records from their flattened values.

        A tag level of a key that ``repeated`` or ``list_tags`` names stays a
        list in every row; any other level holds one item, which replaces the
        list.
        """
        arrays: Dict[str, pa.Array] = {}
        names: Set[str] = set()
        for key, values in columns.items():
            name = ".".join(key) if key else TEXT_COLUMN_NAME
            if name in names:
                raise ValueError(
                    f"two different elements or attributes map to the column "
                    f"{name!r}, because a tag name contains a dot."
                )
            names.add(name)
            if not self._wants(name):
                continue
            tags = key[:-1] if key and key[-1].startswith("@") else key
            keep = tuple(
                tags[: i + 1] in repeated or tags[i] in self._list_tags
                for i in range(len(tags))
            )
            column_type = pa.string()
            for _ in range(sum(keep)):
                column_type = pa.list_(column_type)
            values.extend([None] * (num_rows - len(values)))
            arrays[name] = pa.array(
                [_unwrap(value, keep) for value in values], type=column_type
            )
        if not arrays:
            # No wanted column, as for ``count()``; a stub keeps the row count.
            return pa.table({_BATCH_SIZE_PRESERVING_STUB_COL_NAME: pa.nulls(num_rows)})
        return pa.table(arrays)
