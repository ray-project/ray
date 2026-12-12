"""ORC layouts from the footer already parsed by an Arrow file reader."""

from dataclasses import dataclass
from typing import Optional, Sequence, Tuple, cast

import pyarrow as pa
from pyarrow import orc
from pyarrow.fs import FileSystem, LocalFileSystem

from ray._common.retry import call_with_retry
from ray.data._internal.datasource_v2.formats.orc.orc_batch_size_estimator import (
    DecodeError,
    Message,
    _estimate_projected_size,
    _file_tail_message_type,
    _FileTailFields,
    _FooterFields,
    _optional_int,
)
from ray.data.context import DataContext


@dataclass(frozen=True)
class OrcStripeMetadata:
    index: int
    num_rows: int
    row_offset: int
    size_bytes: int
    bytes_offset: int


@dataclass(frozen=True)
class OrcFileMetadata:
    path: str
    size: int
    num_rows: int
    # None means the file has no supported layout interface, not an empty file.
    stripes: Optional[Tuple[OrcStripeMetadata, ...]]
    estimated_max_stripe_bytes: Optional[int] = None


def orc_read_unit_id(path: str, stripe_index: int) -> str:
    return f"{path}#stripe{stripe_index}"


def physical_columns(schema: pa.Schema, columns: Optional[Sequence[str]]):
    """Size and decode the same ORC columns, preferring a literal dotted name."""
    names = schema.names
    if columns is None:
        return names
    requested = set(columns)
    nested = requested.difference(names)
    return [
        name
        for name in names
        if name in requested or any(column.startswith(name + ".") for column in nested)
    ]


def _required_int(message: Message, name: str) -> int:
    value = _optional_int(message, name)
    if value is None:
        raise ValueError(f"Missing ORC footer field {name}")
    return value


def read_orc_layout(
    reader: orc.ORCFile,
    path: str,
    size: int,
    *,
    for_listing: bool = False,
    columns: Optional[Sequence[str]] = None,
) -> OrcFileMetadata:
    """Inspect the open decoder's footer without opening or reading its input."""
    try:
        data = reader.reader.serialized_file_tail()
    except (AttributeError, NotImplementedError) as error:
        if for_listing:
            return OrcFileMetadata(path, size, reader.nrows, None)
        raise RuntimeError(f"ORC stripe layout is unavailable for {path}") from error
    try:
        if not isinstance(data, bytes):
            raise ValueError("Serialized ORC footer must be bytes")
        tail = _file_tail_message_type().FromString(data)
        if not tail.HasField("footer"):
            raise ValueError("Missing ORC footer")
        footer = cast(_FileTailFields, tail).footer
        stripes = []
        row = 0
        byte_end = 3  # ORC magic
        for index, stripe in enumerate(cast(_FooterFields, footer).stripes):
            offset = _required_int(stripe, "offset")
            # Optional protobuf integers omitted on the wire default to zero.
            length = sum(
                _optional_int(stripe, name) or 0
                for name in ("index_length", "data_length", "footer_length")
            )
            rows = _optional_int(stripe, "number_of_rows") or 0
            if offset < byte_end or length < 0 or offset + length > size:
                raise ValueError(f"Invalid stripe {index} byte range")
            stripes.append(OrcStripeMetadata(index, rows, row, length, offset))
            row += rows
            byte_end = offset + length
        if (
            row != (_optional_int(footer, "number_of_rows") or 0)
            or row != reader.nrows
            or len(stripes) != reader.nstripes
        ):
            raise ValueError("Stripe rows/count disagree with the ORC file")
        estimate = None
        if for_listing and row and reader.writer_version != "ORIGINAL":
            schema = reader.schema
            file_bytes = _estimate_projected_size(
                footer,
                schema,
                physical_columns(schema, columns),
                collection_counts_valid=reader.row_index_stride > 0,
            )
            if file_bytes is not None:
                max_rows = max((stripe.num_rows for stripe in stripes), default=0)
                estimate = (file_bytes * max_rows + row - 1) // row
        return OrcFileMetadata(path, size, row, tuple(stripes), estimate)
    except (DecodeError, ValueError, pa.ArrowInvalid) as error:
        raise pa.ArrowInvalid(f"Invalid ORC layout for {path}: {error}") from error


def read_orc_metadata(
    path: str, filesystem: Optional[FileSystem], columns: Optional[Sequence[str]] = None
) -> OrcFileMetadata:
    """Read layout and estimate projected stripe sizes without decoding rows."""

    def read():
        try:
            with (filesystem or LocalFileSystem()).open_input_file(path) as source:
                return read_orc_layout(
                    orc.ORCFile(source),
                    path,
                    source.size(),
                    for_listing=True,
                    columns=columns,
                )
        except (pa.ArrowInvalid, OSError) as error:
            raise type(error)(f"Failed to read ORC file {path}: {error}") from error

    return call_with_retry(
        read,
        description=f"read ORC file {path}",
        match=DataContext.get_current().retried_io_errors,
        max_attempts=DataContext.get_current().io_retry_max_attempts,
    )
