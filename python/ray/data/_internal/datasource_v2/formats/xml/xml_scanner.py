"""The XML ``Scanner``: the read's options plus the optimizer's pushdowns."""

from dataclasses import dataclass, field
from typing import Optional

import pyarrow as pa
from typing_extensions import override

from ray.data._internal.datasource_v2.common.file_stream_scanner import (
    FileStreamScanner,
)
from ray.data._internal.datasource_v2.formats.xml.xml_reader import XMLReader
from ray.util.annotations import DeveloperAPI


@DeveloperAPI
@dataclass(frozen=True)
class XMLScanner(FileStreamScanner):
    """Scanner for XML files on DataSource V2.

    Supports column pruning, a per-task row limit and partition pruning; not
    filter pushdown.

    Attributes:
        record_tag: The tag of the elements to read as rows.
    """

    record_tag: str = field(kw_only=True)

    @override
    def read_schema(self) -> Optional[pa.Schema]:
        """Return ``None``: each block's columns come from its records, so the
        plan can't list them, and a block is read to get the schema."""
        return None

    @override
    def create_reader(self) -> XMLReader:
        return XMLReader(record_tag=self.record_tag, **self._reader_kwargs())
