"""Answer ``min()`` and ``max()`` from a column's statistics instead of its rows.

A format that records a column's min, max and whether it holds nulls for a unit
of data (a Parquet row group, an Iceberg data file) puts them in a
``MinMaxNulls``. Its ``stand_in_values`` gives three values with the same min,
max and nulls as the unit's rows: the min, the max, and a null if the unit has
nulls, else the min again. A reader builds a block from those values in place of
the unit's rows.

Each format decides when its statistics are exact (no NaN, no rounded or
truncated bounds) and normalizes them; this module only holds the shared shape.
"""

from typing import Any, List, NamedTuple


class MinMaxNulls(NamedTuple):
    """A column's min, max and whether it has nulls in one unit of data.

    ``min`` and ``max`` are ``None`` when every row is null.
    """

    min: Any
    max: Any
    has_nulls: bool

    def stand_in_values(self) -> List[Any]:
        """Three values whose min, max and nulls equal the unit's rows'."""
        return [self.min, self.max, None if self.has_nulls else self.min]
