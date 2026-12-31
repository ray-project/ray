"""``FileReader`` for CSV on DataSource V2, splitting large files at newlines."""

import copy
from codecs import BOM_UTF8
from typing import Any, Dict, Iterator, List, Optional, Tuple

import pyarrow as pa
import pyarrow.csv as pcsv
import pyarrow.dataset as pds
from typing_extensions import override

from ray.data._internal.datasource_v2.common.file_reader import FileFormat
from ray.data._internal.datasource_v2.common.line_chunkable_file_reader import (
    LineChunkableFileReader,
    one_block_size,
)
from ray.data._internal.datasource_v2.common.open_stream import open_file_stream
from ray.data._internal.datasource_v2.interfaces.file_manifest import FileManifest
from ray.data._internal.datasource_v2.interfaces.read_units import ReadUnitFragment
from ray.data._internal.util import KiB


def csv_file_format(
    read_options: pcsv.ReadOptions,
    parse_options: pcsv.ParseOptions,
    convert_options: pcsv.ConvertOptions,
) -> pds.CsvFileFormat:
    return pds.CsvFileFormat(
        read_options=read_options,
        parse_options=parse_options,
        convert_options=convert_options,
    )


# Chunk metadata key for the schema of a split file's first block, as IPC bytes.
FIRST_BLOCK_SCHEMA_KEY = "first_block_schema"

# Keep copies small while skipping long quote-free runs in few iterations.
_QUOTE_SCAN_BUFFER_BYTES = 64 * KiB
_MULTILINE_CSV_HINT = (
    "Pass parse_options=pyarrow.csv.ParseOptions(newlines_in_values=True) "
    "to read the file without byte-range splitting."
)
_COLUMN_TYPES_HINT = (
    "The pieces of a split file share the column types of the file's first block. "
    "If a column's type shows only later, for instance because the column starts "
    "empty, pass it in convert_options=pyarrow.csv.ConvertOptions(column_types={...})."
)


def _chunk_ends_in_quoted_value(
    lines: memoryview, parse_options: pcsv.ParseOptions
) -> bool:
    """Return whether a newline-aligned CSV chunk ends inside a quoted field.

    Scan backwards in bounded buffers. An even run of doubled quotes preserves
    quote state. An odd run toggles it at a field's start, or leaves it outside
    otherwise. The latter determines the answer without scanning earlier bytes.

    Files with an escape character are read whole and bypass this check.

    Args:
        lines: The chunk's newline-aligned bytes.
        parse_options: The CSV delimiter, quote character and doubled-quote settings.

    Returns:
        Whether the chunk ends before its quoted field closes.
    """
    if not parse_options.quote_char:
        return False
    quote = parse_options.quote_char.encode("ascii")
    quote_byte = ord(quote)
    separators = (ord(parse_options.delimiter), ord("\r"), ord("\n"))
    double_quote = parse_options.double_quote
    toggled = False
    end = len(lines)
    while end:
        start = max(0, end - _QUOTE_SCAN_BUFFER_BYTES)
        block = lines[start:end].tobytes()
        if quote not in block:
            end = start
            continue
        if double_quote and quote not in block.replace(quote * 2, b""):
            # Every quote run is even, so this buffer preserves quote state.
            end = start
            continue
        position = len(block)
        while position:
            last = block.rfind(quote, 0, position)
            if last < 0:
                break
            first = last
            while first and block[first - 1] == quote_byte:
                first -= 1
            run_length = last - first + 1
            crossed_buffer = False
            # A quote run can cross the scan-buffer boundary. Read backwards
            # until its start is known, without copying the whole chunk.
            while first == 0 and start > 0 and lines[start - 1] == quote_byte:
                end = start
                start = max(0, end - _QUOTE_SCAN_BUFFER_BYTES)
                block = lines[start:end].tobytes()
                prefix = block.rstrip(quote)
                run_length += len(block) - len(prefix)
                first = len(prefix)
                crossed_buffer = True
            position = first
            if double_quote and run_length % 2 == 0:
                if crossed_buffer and quote not in block[:position].replace(
                    quote * 2, b""
                ):
                    break
                continue
            if (not double_quote and run_length > 1) or (
                start + first > 0 and lines[start + first - 1] not in separators
            ):
                # A non-opening quote leaves the parser outside a quoted field,
                # whether it closes one or is literal data such as 5" pipe.
                return toggled
            toggled = not toggled
        end = start
    return toggled


def invalid_csv_error(path: str, error: Exception) -> ValueError:
    """Return V1 ``read_csv``'s error for a file pyarrow can't parse.

    Args:
        path: The file that failed.
        error: The error pyarrow raised, shown in the message.

    Returns:
        The error to raise.
    """
    return ValueError(
        f"Failed to read CSV file: {path}. "
        "Please check the CSV file has correct format, or filter out non-CSV "
        "file with 'partition_filter' field. See read_csv() documentation for "
        f"more details. Original error: {error}"
    )


def invalid_csv_chunk_error(path: str, error: Exception) -> ValueError:
    """Return the error for a piece of a split file that pyarrow can't parse.

    Args:
        path: The split file.
        error: The error pyarrow raised, shown in the message.

    Returns:
        The error to raise.
    """
    message = f"Failed to read a chunk of CSV file: {path}. Original error: {error}. "
    if "Expected" in str(error) and "columns" in str(error):
        message += (
            "The file is split at newline bytes, so a newline inside a quoted or "
            "escaped value that the piece can't see can cause a row with a "
            f"different number of columns. {_MULTILINE_CSV_HINT} "
        )
    elif "conversion error" in str(error):
        message += f"{_COLUMN_TYPES_HINT} "
    return ValueError(message + "See read_csv() documentation for more details.")


class CsvFileReader(LineChunkableFileReader):
    """Reads CSV files whole or in byte-range chunks.

    A chunk after the first has no header. It is parsed with its file's own
    column names, and every chunk with the types of its file's first block, as V1
    reads the file. ``CsvFileIndexer`` read both while listing and stored them in
    the chunk's metadata. By default, the reader rejects boundaries between
    chunks that fall inside a quoted value. PyArrow handles the final record.
    """

    def __init__(
        self,
        *,
        read_options: pcsv.ReadOptions,
        parse_options: pcsv.ParseOptions,
        convert_options: pcsv.ConvertOptions,
        validate_chunk_boundaries: bool = True,
        **line_chunkable_kwargs: Any,
    ):
        super().__init__(FileFormat.CSV, **line_chunkable_kwargs)
        # Re-init invalid row handler: https://issues.apache.org/jira/browse/ARROW-17641
        if hasattr(parse_options, "invalid_row_handler"):
            parse_options.invalid_row_handler = parse_options.invalid_row_handler
        self._validate_chunk_boundaries = validate_chunk_boundaries
        self._read_options = read_options
        self._parse_options = parse_options
        # pyarrow's dataset scan appends the projection to ``include_columns``,
        # which duplicates a column named in both, so ``include_columns`` is
        # applied as the projection instead.
        self._include_columns = list(convert_options.include_columns)
        self._convert_options = copy.copy(convert_options)
        self._convert_options.include_columns = []
        self._first_block_schemas: Dict[str, pa.Schema] = {}

    @override
    def _make_format(self) -> pds.CsvFileFormat:
        return csv_file_format(
            self._read_options, self._parse_options, self._convert_options
        )

    @override
    def _get_fragments_to_read(
        self,
        dataset: pds.Dataset,
        manifest: FileManifest,
    ) -> List[ReadUnitFragment]:
        self._first_block_schemas = {
            path: pa.ipc.read_schema(pa.py_buffer(metadata[FIRST_BLOCK_SCHEMA_KEY]))
            for path, metadata in zip(manifest.paths, manifest.file_chunk_metadatas)
            if metadata is not None
        }
        return super()._get_fragments_to_read(dataset, manifest)

    @override
    def _iter_unit_tables(
        self,
        fragment_to_read: ReadUnitFragment,
        scanner_kwargs: dict,
    ) -> Iterator[pa.Table]:
        unit = fragment_to_read.unit
        if self._include_columns and scanner_kwargs.get("columns") is None:
            scanner_kwargs = {**scanner_kwargs, "columns": self._include_columns}
        try:
            yield from super()._iter_unit_tables(fragment_to_read, scanner_kwargs)
        except pa.ArrowInvalid as e:
            if self._is_whole_file_unit(unit):
                raise invalid_csv_error(unit.source, e) from e
            raise invalid_csv_chunk_error(unit.source, e) from e

    @override
    def _iter_streamed_unit_tables(
        self,
        fragment_to_read: ReadUnitFragment,
        scanner_kwargs: dict,
    ) -> Iterator[pa.Table]:
        """Stream the file with ``pcsv.open_csv``, as V1 does.

        pyarrow's dataset scan of a CSV stream reads ahead of its consumer
        without bound, so a file larger than memory would fill it. ``open_csv``
        reads a bounded number of blocks ahead of its consumer and converts only
        the projected columns. Each block is scanned as an in-memory fragment, the
        way a chunk is.
        """
        path = fragment_to_read.unit.source
        convert_options = self._streamed_convert_options(
            path, scanner_kwargs.get("columns")
        )
        assert self._filesystem is not None
        with open_file_stream(path, self._filesystem, self._open_stream_args) as file:
            for batch in self._open_csv(file, convert_options):
                # An in-memory dataset of one record batch has one fragment.
                for fragment in pds.dataset(batch).get_fragments():
                    yield from self._iter_fragment_tables(fragment, scanner_kwargs)

    def _open_csv(
        self, file: pa.NativeFile, convert_options: pcsv.ConvertOptions
    ) -> pcsv.CSVStreamingReader:
        return pcsv.open_csv(
            file,
            read_options=self._read_options,
            parse_options=self._parse_options,
            convert_options=convert_options,
        )

    def _streamed_convert_options(
        self, path: str, columns: Optional[List[str]]
    ) -> pcsv.ConvertOptions:
        """Return the options that make ``open_csv`` convert only ``columns``.

        A column the file lacks is read as ``null``, which the scan would fill
        anyway. A file column named like a requested partition key is also read,
        so ``_apply_partition_values`` can check it against the path value;
        asking ``open_csv`` for the key itself would invent that column in
        every file, so the file's own columns are looked up first.
        """
        if not columns:
            return self._convert_options
        include = list(columns)
        if self._partition_keys.intersection(self._columns or ()):
            assert self._filesystem is not None
            with open_file_stream(
                path, self._filesystem, self._open_stream_args
            ) as file:
                names = self._open_csv(file, self._convert_options).schema.names
            include = self._with_file_partition_keys(include, names)
        options = copy.copy(self._convert_options)
        options.include_columns = include
        options.include_missing_columns = True
        return options

    @override
    def _read_chunk_lines(
        self, fragment_to_read: ReadUnitFragment
    ) -> Tuple[memoryview, bool]:
        lines, reaches_eof = super()._read_chunk_lines(fragment_to_read)
        if not lines:
            return lines, reaches_eof
        scan_lines = lines
        if lines[: len(BOM_UTF8)] == BOM_UTF8:
            if fragment_to_read.unit.index == 0:
                scan_lines = lines[len(BOM_UTF8) :]
            else:
                # Arrow strips a BOM from every fragment. Supply a signature
                # so the field's leading U+FEFF survives parsing.
                lines = memoryview(BOM_UTF8 + lines)
        if (
            self._validate_chunk_boundaries
            and not reaches_eof
            and _chunk_ends_in_quoted_value(scan_lines, self._parse_options)
        ):
            raise ValueError(
                f"A chunk of CSV file {fragment_to_read.unit.source!r} ends inside "
                f"a quoted value. {_MULTILINE_CSV_HINT}"
            )
        return lines, reaches_eof

    @override
    def _make_chunk_fragment(
        self, lines: memoryview, *, starts_at_file_start: bool, path: str
    ) -> pds.Fragment:
        read_options = copy.copy(self._read_options)
        read_options.block_size = one_block_size(lines)
        convert_options = self._convert_options
        # A whole file has no entry and infers its types from all its lines.
        first_block = self._first_block_schemas.get(path)
        if first_block is not None:
            if not starts_at_file_start:
                read_options.column_names = first_block.names
                read_options.autogenerate_column_names = False
            # A chunk's own rows can look narrower than their column: text such as
            # ``02139`` or ``NA`` would turn into 2139 or null. The schema holds the
            # caller's ``column_types`` too, since it was inferred with them.
            # Only the columns this read returns get them: pyarrow converts every column
            # of a chunk to get its schema, so a value of another column could raise.
            columns = self._columns
            if columns is None:
                columns = self._include_columns or first_block.names
            to_read = set(columns)
            convert_options = copy.copy(convert_options)
            convert_options.column_types = {
                field.name: field.type for field in first_block if field.name in to_read
            }
        return csv_file_format(
            read_options, self._parse_options, convert_options
        ).make_fragment(pa.py_buffer(lines))
