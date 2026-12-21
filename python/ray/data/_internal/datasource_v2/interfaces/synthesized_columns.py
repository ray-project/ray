"""Columns a reader appends to each batch instead of reading them.

``include_paths=True`` adds a ``path`` column (or a custom name with DSV2),
and ``include_row_hash=True`` adds ``row_hash``; a checkpoint ID column is the
next one. Each used to be a boolean on the reader plus four hand-written steps:
advertise the column in the schema, keep pyarrow from looking for it in
the file, respect a projection that dropped it, and build it per batch. A
:class:`SynthesizedColumn` replaces the boolean, and the reader performs the
four steps once for whatever columns it is given.

A column is computed from a :class:`ReadUnitPosition`: the read unit the
rows came from and their offset within it. A column whose values depend on that
offset (``row_hash``, a checkpoint ID) sets
:attr:`SynthesizedColumn.requires_read_unit_boundaries` so the reader never
lets one batch span two row groups.
"""

from abc import ABC, abstractmethod
from dataclasses import dataclass
from typing import TYPE_CHECKING, Optional, Tuple

import pyarrow as pa

from ray.data._internal.datasource_v2.interfaces.read_units import ReadUnit
from ray.util.annotations import DeveloperAPI


@DeveloperAPI
@dataclass(frozen=True)
class ReadUnitPosition:
    """Where one table of yielded rows sits within its read unit; the input
    to :meth:`SynthesizedColumn.compute`.

    The reader attaches one to every table it yields. A unit usually comes
    out as several tables, so ``rows_before`` is a cursor that advances by
    each table's row count: a row group read as tables of 1000, 1000 and 500
    rows gets positions with ``rows_before`` 0, 1000 and 2000.

    Attributes:
        unit: The read unit the rows came from. ``unit.source`` is the file
            path for file readers.
        rows_before: Rows the reader already yielded from ``unit`` before
            this table, counted after any pushed-down filter. Row ``i`` of
            the table is row ``rows_before + i`` of the unit's output.
        unit_start_row: Pre-filter index in ``unit.source`` of the unit's
            first row; ``0`` when the unit is the whole file. Constant for a
            unit, copied from :class:`~ray.data._internal.datasource_v2.interfaces.read_units.ReadUnitFragment`.
            ``unit_start_row + rows_before`` places the table in its file,
            which is what ``row_hash`` hashes.
    """

    unit: ReadUnit
    rows_before: int = 0
    unit_start_row: int = 0


@DeveloperAPI
class SynthesizedColumn(ABC):
    """A column the reader appends to every batch rather than reading it.

    The reader owns the plumbing: it advertises :attr:`name`/:attr:`type` in
    the schema, excludes the name from what pyarrow reads, skips the column
    when a projection dropped it, and replaces any same-named column that
    the file happens to contain. ``PathColumn`` and ``RowHashColumn`` are
    the built-in columns.

    Subclass this to add a column that is computed rather than decoded, such
    as a file modification time. Your subclass should:

        1. Set :attr:`name` and :attr:`type`.
        2. Set :attr:`requires_read_unit_boundaries` to ``True`` if a value
           depends on the row's position within its read unit.
        3. Implement :meth:`compute`.

    Attributes:
        name: Column name as it appears in the output schema.
        type: Arrow type of the column; :meth:`compute` must return it.
        requires_read_unit_boundaries: Whether values depend on a row's
            position within its read unit. ``True`` makes the reader scan
            each unit (row group) separately and report a precise
            :attr:`ReadUnitPosition.unit` /
            :attr:`ReadUnitPosition.rows_before`.
            ``False`` (the default) lets it scan a file's row groups
            together, and the unit is the whole file.
    """

    if TYPE_CHECKING:
        # Accept both mutable fields and frozen dataclass fields. Keep this
        # property out of runtime so dataclass initializers can assign name.
        @property
        @abstractmethod
        def name(self) -> str:
            """Column name as it appears in the output schema."""

    else:
        name: str

    type: pa.DataType
    requires_read_unit_boundaries: bool = False

    @abstractmethod
    def compute(self, position: ReadUnitPosition, num_rows: int) -> pa.Array:
        """Build the column for ``num_rows`` rows read at ``position``."""
        ...


@DeveloperAPI
@dataclass(frozen=True)
class SupportsGeneratedIds(ABC):
    """Mixin for scanners whose reader can stamp checkpoint row IDs.

    ``CheckpointConfig(generated_id_column=...)`` works on any read whose
    scanner mixes this in. Your scanner should:

    1. Be a frozen dataclass with ``schema``, ``columns`` and
       ``synthesized_columns`` fields; ``BindGeneratedIdColumn`` copies it with
       the ID column added to each.
    2. Hand its reader the synthesized columns, and split every file into the
       same read units on every run, so a row gets the same ID again.
    """

    if TYPE_CHECKING:
        # Fields of the scanner; properties here so a dataclass can define them.
        @property
        def schema(self) -> pa.Schema:
            ...

        @property
        def columns(self) -> Optional[Tuple[str, ...]]:
            ...

        @property
        def synthesized_columns(self) -> Tuple[SynthesizedColumn, ...]:
            ...

        def read_schema(self) -> pa.Schema:
            ...

    def check_generated_id_resume(self) -> None:
        """Warn or raise if a resumed job could give this read's rows other IDs.

        Called when a job that checkpoints with generated IDs is planned. The
        default does nothing: plain files don't change between runs.
        """
