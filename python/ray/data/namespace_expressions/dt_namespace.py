from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING, Literal

import pyarrow as pa
import pyarrow.compute as pc

from ray.data.datatype import DataType
from ray.data.expressions import _create_pyarrow_compute_udf, pyarrow_udf

if TYPE_CHECKING:
    from ray.data.expressions import Expr, PyArrowComputeUDFExpr, UDFExpr

TemporalUnit = Literal[
    "year",
    "quarter",
    "month",
    "week",
    "day",
    "hour",
    "minute",
    "second",
    "millisecond",
    "microsecond",
    "nanosecond",
]


@dataclass
class _DatetimeNamespace:
    """Datetime namespace for operations on datetime-typed expression columns."""

    _expr: "Expr"

    # extractors

    def year(self) -> "PyArrowComputeUDFExpr":
        """Extract year component."""
        return _create_pyarrow_compute_udf(pc.year, DataType.int32())(self._expr)

    def month(self) -> "PyArrowComputeUDFExpr":
        """Extract month component."""
        return _create_pyarrow_compute_udf(pc.month, DataType.int32())(self._expr)

    def day(self) -> "PyArrowComputeUDFExpr":
        """Extract day component."""
        return _create_pyarrow_compute_udf(pc.day, DataType.int32())(self._expr)

    def hour(self) -> "PyArrowComputeUDFExpr":
        """Extract hour component."""
        return _create_pyarrow_compute_udf(pc.hour, DataType.int32())(self._expr)

    def minute(self) -> "PyArrowComputeUDFExpr":
        """Extract minute component."""
        return _create_pyarrow_compute_udf(pc.minute, DataType.int32())(self._expr)

    def second(self) -> "PyArrowComputeUDFExpr":
        """Extract second component."""
        return _create_pyarrow_compute_udf(pc.second, DataType.int32())(self._expr)

    # formatting

    def strftime(self, fmt: str) -> "PyArrowComputeUDFExpr":
        """Format timestamps with a strftime pattern."""
        return _create_pyarrow_compute_udf(pc.strftime, DataType.string())(
            self._expr, format=fmt
        )

    # rounding

    def ceil(self, unit: TemporalUnit) -> "PyArrowComputeUDFExpr":
        """Ceil timestamps to the next multiple of the given unit."""
        return _create_pyarrow_compute_udf(pc.ceil_temporal, self._expr.data_type)(
            self._expr, multiple=1, unit=unit
        )

    def floor(self, unit: TemporalUnit) -> "PyArrowComputeUDFExpr":
        """Floor timestamps to the previous multiple of the given unit."""
        return _create_pyarrow_compute_udf(pc.floor_temporal, self._expr.data_type)(
            self._expr, multiple=1, unit=unit
        )

    def round(self, unit: TemporalUnit) -> "PyArrowComputeUDFExpr":
        """Round timestamps to the nearest multiple of the given unit."""
        return _create_pyarrow_compute_udf(pc.round_temporal, self._expr.data_type)(
            self._expr, multiple=1, unit=unit
        )

    # timezone

    def assume_timezone(
        self,
        timezone: str,
        *,
        ambiguous: Literal["raise", "earliest", "latest"] = "raise",
        nonexistent: Literal["raise", "earliest", "latest"] = "raise",
    ) -> "PyArrowComputeUDFExpr":
        """Interpret timezone-naive timestamps as local times in the given timezone.

        Args:
            timezone: Timezone of the timestamps, for example ``"America/New_York"``
                or ``"+05:30"``.
            ambiguous: What to do with local times that occur twice, when clocks
                are set back: raise an error, or use the earliest or latest instant.
            nonexistent: What to do with local times that don't exist, when clocks
                are set forward: raise an error, or use the latest instant before
                the gap (``"earliest"``) or the earliest one after it (``"latest"``).

        Returns:
            An expression that evaluates to timezone-aware timestamps.

        Example:
            >>> from ray.data.expressions import col
            >>> expr = col("ts").dt.assume_timezone("America/New_York")
        """
        return _create_pyarrow_compute_udf(
            pc.assume_timezone, self._timestamp_dtype(timezone)
        )(self._expr, timezone=timezone, ambiguous=ambiguous, nonexistent=nonexistent)

    def tz_convert(self, timezone: str) -> "UDFExpr":
        """Convert timezone-aware timestamps to another timezone.

        The timestamps still refer to the same instants. Use
        :meth:`assume_timezone` first if they're timezone-naive.

        Args:
            timezone: Timezone to convert to, for example ``"Europe/London"``
                or ``"+05:30"``.

        Returns:
            An expression that evaluates to timestamps in the given timezone.

        Example:
            >>> from ray.data.expressions import col
            >>> expr = col("ts").dt.tz_convert("Europe/London")
        """

        # Not a compute UDF: the cast needs the input's unit, which a pushed-down
        # PyArrow expression doesn't know.
        @pyarrow_udf(return_dtype=self._timestamp_dtype(timezone))
        def _tz_convert(arr: pa.Array) -> pa.Array:
            # PyArrow would cast naive timestamps as if they were UTC.
            if not pa.types.is_timestamp(arr.type) or arr.type.tz is None:
                raise TypeError(
                    "dt.tz_convert() requires timezone-aware timestamps, but got "
                    f"{arr.type}. Use dt.assume_timezone() to localize "
                    "timezone-naive timestamps."
                )
            return pc.cast(arr, pa.timestamp(arr.type.unit, tz=timezone))

        return _tz_convert(self._expr)

    def _timestamp_dtype(self, timezone: str) -> DataType:
        """Check ``timezone`` and return the timestamp type with it, if known."""
        # PyArrow's cast accepts any string, and its kernels accept offsets like
        # "+0530" that ``as_py`` can't read back.
        try:
            pc.assume_timezone(pa.scalar(0, pa.timestamp("s")), timezone).as_py()
        except (pa.ArrowInvalid, LookupError) as e:
            raise ValueError(
                f"Unknown timezone {timezone!r}. Use a name like 'America/New_York' "
                "or an offset like '+05:30'."
            ) from e
        # Column types aren't known yet, so columns resolve to None here.
        arrow_type = self._expr.get_type(pa.schema([]))
        if arrow_type is None or not pa.types.is_timestamp(arrow_type):
            return DataType(object)
        return DataType.from_arrow(pa.timestamp(arrow_type.unit, tz=timezone))
