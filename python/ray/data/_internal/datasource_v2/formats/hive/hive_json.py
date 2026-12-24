"""Read Hive TextInputFormat JSON records with the declared Arrow schema."""

import codecs
import copy
import io
import json
import re
from dataclasses import dataclass
from typing import Iterator, Optional

import pyarrow as pa
import pyarrow.dataset as pds
import pyarrow.json as pajson
from pyarrow.fs import FileSystem
from typing_extensions import override

from ray.data._internal.datasource_v2.common.arrow_file_scanner import ArrowFileScanner
from ray.data._internal.datasource_v2.common.file_reader import (
    _ARROW_DEFAULT_BATCH_SIZE,
    FileFormat,
)
from ray.data._internal.datasource_v2.common.line_chunkable_datasource_v2 import (
    LineChunkableDatasourceV2,
)
from ray.data._internal.datasource_v2.common.line_chunkable_file_reader import (
    LineChunkableFileReader,
)
from ray.data._internal.datasource_v2.common.line_chunking import iter_line_pieces
from ray.data._internal.datasource_v2.formats.json.json_file_reader import (
    open_json_stream,
    parse_json,
)
from ray.data._internal.datasource_v2.interfaces.read_units import ReadUnitFragment
from ray.data.context import DataContext

_POSITIONAL_FIELD = re.compile(r"_col[0-9]+\Z", re.IGNORECASE | re.ASCII)
# Arrow can treat a blank line as whitespace or parse multiple records on one
# line. Hive's TextInputFormat and JsonSerDe expect one object per line.
_INVALID_RECORD_LINE = re.compile(rb"(?m)^(?![ \t]*\{[^\r\n]*\}[ \t]*\r?$)")
_NONSTANDARD_NUMBER = re.compile(rb"\b(?:nan|inf(?:inity)?)\b", re.IGNORECASE)


def validate_json_schema(dtype: pa.DataType, path: str) -> None:
    """Validate the types and field names supported by the native parser."""
    if pa.types.is_struct(dtype):
        names = [field.name.lower() for field in dtype]
        if len(set(names)) != len(names):
            raise ValueError(
                f"Hive JSON direct-read requires unambiguous names at {path}"
            )
        for field in dtype:
            field_path = f"{path}.{field.name}" if path else field.name
            if _POSITIONAL_FIELD.fullmatch(field.name):
                raise ValueError(
                    f"Hive JSON direct-read does not support positional field {field_path!r}"
                )
            validate_json_schema(field.type, field_path)
    elif pa.types.is_list(dtype):
        validate_json_schema(dtype.value_type, f"{path}[]")
    elif not (
        pa.types.is_boolean(dtype)
        or pa.types.is_signed_integer(dtype)
        or pa.types.is_floating(dtype)
        or pa.types.is_string(dtype)
    ):
        raise ValueError(f"Hive JSON direct-read does not support {dtype} at {path}")


def _validate_unexpected_names(value, dtype: pa.DataType, path: str) -> None:
    """Reject aliases Hive could resolve to declared fields, including in arrays."""
    if pa.types.is_struct(dtype) and isinstance(value, dict):
        names = {field.name.lower() for field in dtype}
        for name, child in value.items():
            field = dtype.get_field_index(name)
            if field >= 0:
                _validate_unexpected_names(child, dtype[field].type, path)
            elif name.lower() in names or _POSITIONAL_FIELD.fullmatch(name):
                raise ValueError(
                    f"Hive JSON direct-read does not support field alias {name!r} in {path}"
                )
    elif pa.types.is_list(dtype) and isinstance(value, list):
        for child in value:
            _validate_unexpected_names(child, dtype.value_type, path)


def _reject_nonstandard_number(token: str):
    raise ValueError(f"nonstandard JSON number {token!r}")


def _validate_records(data: bytes, path: str, schema: Optional[pa.Schema]) -> None:
    dtype = pa.struct(list(schema)) if schema is not None else None
    for line in io.BytesIO(data):
        try:
            record = json.loads(line, parse_constant=_reject_nonstandard_number)
        except (ValueError, RecursionError) as invalid:
            raise ValueError(
                f"Invalid Hive JSON record in {path}: {invalid}"
            ) from invalid
        if dtype is not None:
            _validate_unexpected_names(record, dtype, path)


class _HiveJsonFileReader(LineChunkableFileReader):
    def __init__(
        self,
        *,
        read_options: pajson.ReadOptions,
        parse_options: pajson.ParseOptions,
        target_block_size: Optional[int],
        **options,
    ):
        super().__init__(FileFormat.JSON, **options)
        self._read_options = read_options
        self._parse_options = parse_options
        self._target_block_size = target_block_size

    @override
    def _make_format(self) -> pds.JsonFileFormat:
        return pds.JsonFileFormat()

    @override
    def _make_chunk_fragment(
        self, lines: memoryview, *, starts_at_file_start: bool, path: str
    ) -> Optional[pds.Fragment]:
        data = bytes(lines)
        if starts_at_file_start:
            data = data.removeprefix(codecs.BOM_UTF8)
        if not data:
            return None
        if not data.isascii():
            try:
                data.decode("utf-8")
            except UnicodeDecodeError as exc:
                raise ValueError(f"Invalid UTF-8 in Hive JSON file {path}") from exc
        # Exclude the terminal LF so the check does not see a fictitious row.
        end = len(data) - data.endswith(b"\n")
        if _INVALID_RECORD_LINE.search(data, 0, end):
            raise ValueError(f"Expected one Hive JSON object per line in {path}")

        def parse(options):
            return parse_json(
                pa.py_buffer(data),
                path,
                read_options=self._read_options,
                parse_options=options,
                python_fallback=False,
            )

        try:
            table = parse(self._parse_options)
        except ValueError as exc:
            if "unexpected field" not in str(exc.__cause__).lower():
                raise
            # Check for Hive's case-insensitive and positional names before Arrow
            # ignores extra fields. Files with only declared fields parse once.
            _validate_records(data, path, self._parse_options.explicit_schema)
            options = copy.deepcopy(self._parse_options)
            options.unexpected_field_behavior = "ignore"
            table = parse(options)
        else:
            # Some Arrow versions accept NaN and Infinity as JSON numbers.
            if _NONSTANDARD_NUMBER.search(data):
                _validate_records(data, path, None)

        assert table is not None
        if table.num_rows != data.count(b"\n") + (end == len(data)):
            raise ValueError(f"Expected one Hive JSON object per line in {path}")
        return next(iter(pds.dataset(table.combine_chunks()).get_fragments()), None)

    @override
    def _iter_streamed_unit_tables(
        self, fragment_to_read: ReadUnitFragment, scanner_kwargs: dict
    ) -> Iterator[pa.Table]:
        path = fragment_to_read.unit.source
        with open_json_stream(path, self._filesystem) as stream:
            for index, piece in enumerate(
                iter_line_pieces(stream, self._target_block_size or self._chunk_size)
            ):
                fragment = self._make_chunk_fragment(
                    memoryview(piece), starts_at_file_start=index == 0, path=path
                )
                if fragment is not None:
                    yield from self._iter_fragment_tables(fragment, scanner_kwargs)

    @override
    def _iter_fragment_tables(self, fragment, scanner_kwargs) -> Iterator[pa.Table]:
        for table in super()._iter_fragment_tables(fragment, scanner_kwargs):
            if (
                self._target_block_size is not None
                and table.nbytes > self._target_block_size
            ):
                rows = max(table.num_rows * self._target_block_size // table.nbytes, 1)
                for batch in table.to_batches(max_chunksize=rows):
                    yield pa.Table.from_batches([batch])
            else:
                yield table


@dataclass(frozen=True)
class _HiveJsonScanner(ArrowFileScanner):
    chunk_size: int = 0
    target_block_size: Optional[int] = None

    @override
    def create_reader(self) -> _HiveJsonFileReader:
        return _HiveJsonFileReader(
            chunk_size=self.chunk_size,
            batch_size=self.batch_size or _ARROW_DEFAULT_BATCH_SIZE,
            columns=list(self.columns) if self.columns is not None else None,
            predicate=self.predicate,
            limit=self.limit,
            filesystem=self.filesystem,
            partitioning=self.partitioning,
            ignore_prefixes=self.ignore_prefixes,
            schema=self.schema,
            read_options=pajson.ReadOptions(use_threads=False),
            parse_options=pajson.ParseOptions(
                explicit_schema=self.schema,
                newlines_in_values=False,
                unexpected_field_behavior="error",
            ),
            target_block_size=self.target_block_size,
        )


class HiveJsonDatasource(LineChunkableDatasourceV2):
    """Index Hive JSON Lines files by their contents contract, independent of suffix."""

    def __init__(self, location: str, filesystem: Optional[FileSystem]):
        super().__init__([location], filesystem=filesystem, name="HiveJson")

    @override
    def create_scanner(self, schema, filesystem=None, **options) -> _HiveJsonScanner:
        return _HiveJsonScanner(
            schema=schema,
            filesystem=filesystem or self.filesystem,
            batch_size=options.get("batch_size"),
            partitioning=options.get("partitioning"),
            ignore_prefixes=options.get("ignore_prefixes"),
            chunk_size=self._chunk_size,
            target_block_size=options.get(
                "target_block_size", DataContext.get_current().target_max_block_size
            ),
        )
