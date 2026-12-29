"""The HTML ``Scanner``: the read's options plus the optimizer's pushdowns."""

from dataclasses import dataclass

from typing_extensions import override

from ray.data._internal.datasource_v2.common.file_stream_scanner import (
    FileStreamScanner,
)
from ray.data._internal.datasource_v2.formats.html.html_reader import HTMLReader
from ray.util.annotations import DeveloperAPI


@DeveloperAPI
@dataclass(frozen=True)
class HTMLScanner(FileStreamScanner):
    """Scanner for HTML files on DataSource V2.

    Supports column pruning, a per-task row limit and partition pruning; not
    filter pushdown.
    """

    @override
    def create_reader(self) -> HTMLReader:
        return HTMLReader(**self._reader_kwargs())
