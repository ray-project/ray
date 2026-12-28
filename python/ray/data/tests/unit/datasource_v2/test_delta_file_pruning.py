"""Unit tests for skipping Delta data files with log statistics."""

import datetime
import math
import random
import sys
from decimal import Decimal
from typing import List, Optional

import pyarrow as pa
import pytest

from ray.data._internal.datasource_v2.formats.delta.delta_file_pruning import (
    statistics_keep_mask,
)
from ray.data.expressions import Expr, col, lit


def _actions(**stats) -> pa.Table:
    """Add actions for files of 10 rows, with the given ``min.``, ``max.`` and
    ``null_count.`` columns."""
    num_files = len(next(iter(stats.values())))
    columns = {
        "path": [f"f{i}" for i in range(num_files)],
        "num_records": [10] * num_files,
    }
    for name, values in stats.items():
        columns[name.replace("__", ".")] = values
    return pa.table(columns)


# x is in [0, 9] in f0, [10, 19] or null in f1, [20, 29] in f2 and all null in f3.
_INT_ACTIONS = _actions(
    min__x=[0, 10, 20, None], max__x=[9, 19, 29, None], null_count__x=[0, 2, 0, 10]
)


def _kept(actions: pa.Table, predicate: Expr) -> List[str]:
    keep = statistics_keep_mask(actions, predicate)
    if keep is None:
        return actions["path"].to_pylist()
    return actions.filter(keep)["path"].to_pylist()


@pytest.mark.parametrize(
    "predicate, expected",
    [
        (col("x") > 19, ["f2"]),
        (col("x") >= 19, ["f1", "f2"]),
        (col("x") < 10, ["f0"]),
        (col("x") <= 10, ["f0", "f1"]),
        (col("x") == 15, ["f1"]),
        (col("x") == 100, []),
        # The column on the right.
        (lit(19) < col("x"), ["f2"]),
        (col("x").is_in([5, 25]), ["f0", "f2"]),
        ((col("x") > 5) & (col("x") < 12), ["f0", "f1"]),
        ((col("x") < 5) | (col("x") > 25), ["f0", "f2"]),
        # A null fails both ``x > 19`` and its negation.
        (~(col("x") > 19), ["f0", "f1"]),
        # The null count rules out f3, or the files without a null.
        (col("x") > 5, ["f0", "f1", "f2"]),
        (col("x") != 15, ["f0", "f1", "f2"]),
        (col("x").is_not_null(), ["f0", "f1", "f2"]),
        (col("x").is_null(), ["f1", "f3"]),
        (col("x").is_in([5, None]), ["f0", "f1", "f3"]),
        (col("x").is_null() | (col("x") > 25), ["f1", "f2", "f3"]),
        ((col("x") > 25) | (col("x") != 3), ["f0", "f1", "f2"]),
        (col("x") == lit(None), ["f0", "f1", "f2"]),
        # An AND side that rules nothing out leaves the other side's answer.
        ((col("x") > 25) & (col("y") > 3), ["f2"]),
        # Nothing the statistics can rule out.
        (col("x") > col("y"), ["f0", "f1", "f2", "f3"]),
        (col("missing") > 5, ["f0", "f1", "f2", "f3"]),
        # ``not_in`` is true for a null.
        (col("x").not_in([15]), ["f0", "f1", "f2", "f3"]),
        # An OR side that rules nothing out could match anywhere.
        ((col("x") > 25) | (col("y") > 3), ["f0", "f1", "f2", "f3"]),
    ],
    ids=str,
)
def test_int_statistics(predicate, expected):
    assert _kept(_INT_ACTIONS, predicate) == expected


def test_null_statistics_keep_the_file():
    """A file without bounds is kept when nothing says the column is all null."""
    actions = _actions(min__x=[0, None, 20], max__x=[9, None, None])

    assert _kept(actions, col("x") > 25) == ["f1", "f2"]
    assert _kept(actions, col("x") < 5) == ["f0", "f1"]


def test_empty_add_actions():
    actions = pa.table(
        {"path": pa.array([], pa.string()), "min.x": pa.array([], pa.int64())}
    )

    assert statistics_keep_mask(actions, col("x") > 1) is None


def test_incomparable_literal_keeps_every_file():
    assert _kept(_INT_ACTIONS, col("x") > "abc") == ["f0", "f1", "f2", "f3"]


def test_string_statistics_use_only_the_minimum():
    """Writers truncate long strings: a truncated maximum isn't an upper bound,
    but a truncated minimum is still a lower bound."""
    actions = _actions(min__s=["a", "m", "x"], max__s=["c", "o", "z"])

    # Ruled out by the minimum.
    assert _kept(actions, col("s") < "m") == ["f0"]
    # The maximum would rule out f0 and f1, but isn't trusted.
    assert _kept(actions, col("s") > "y") == ["f0", "f1", "f2"]
    assert _kept(actions, col("s") == "b") == ["f0"]


@pytest.mark.parametrize("tz", [None, "UTC"], ids=["timestamp_ntz", "timestamp"])
def test_timestamp_statistics_get_a_millisecond_margin(tz):
    """Spark and Databricks log timestamps cut to milliseconds: f0 holds a row
    at 12:00:00.000500, logged as 12:00:00.000."""
    tzinfo = datetime.timezone.utc if tz else None

    def at(hour: int, micros: int = 0) -> datetime.datetime:
        return datetime.datetime(2024, 1, 1, hour, 0, 0, micros, tzinfo=tzinfo)

    logged = pa.array([at(12), at(13), at(14)], pa.timestamp("us", tz=tz))
    actions = _actions(min__ts=logged, max__ts=logged)

    # The logged maximum alone would rule out f0.
    assert _kept(actions, col("ts") > at(12, 100)) == ["f0", "f1", "f2"]
    assert _kept(actions, col("ts") > at(12, 2000)) == ["f1", "f2"]
    assert _kept(actions, col("ts") < at(12, 500)) == ["f0"]


def test_a_timestamp_past_what_python_holds():
    """Tables mark a row as current with a year-9999 timestamp. The margin moves
    it to year 10000, which ``datetime`` can't hold."""
    logged = pa.array(
        [
            datetime.datetime(2024, 1, 1),
            datetime.datetime(2024, 6, 1),
            datetime.datetime(9999, 12, 31, 23, 59, 59, 999000),
        ],
        pa.timestamp("us"),
    )
    actions = _actions(min__valid_to=logged, max__valid_to=logged)

    predicate = col("valid_to") >= datetime.datetime(2024, 3, 1)
    assert _kept(actions, predicate) == ["f1", "f2"]


def _date(day: int) -> datetime.date:
    return datetime.date(2024, 1, day)


@pytest.mark.parametrize(
    "minimums, maximums, value",
    [
        (
            pa.array([_date(1), _date(11), _date(21)], pa.date32()),
            pa.array([_date(9), _date(19), _date(29)], pa.date32()),
            _date(15),
        ),
        (pa.array([0.0, 10.0, 20.0]), pa.array([9.0, 19.0, 29.0]), 15.0),
        (pa.array([False, True, True]), pa.array([False, True, True]), True),
    ],
    ids=["date", "float", "bool"],
)
def test_exact_statistic_types(minimums, maximums, value):
    actions = _actions(min__v=minimums, max__v=maximums)

    assert _kept(actions, col("v") == value) == (
        ["f1", "f2"] if value is True else ["f1"]
    )


@pytest.mark.parametrize("precision, exact", [(15, True), (16, False), (38, False)])
def test_decimal_statistics_are_used_up_to_15_digits(precision, exact):
    """``deltalake`` writes decimal statistics through float64, which rounds a
    decimal of more than 15 digits and clamps one beyond the int64 range."""
    decimal = pa.decimal128(precision, 0)
    actions = _actions(
        min__d=pa.array([Decimal(v) for v in (0, 10, 20)], decimal),
        max__d=pa.array([Decimal(v) for v in (9, 19, 29)], decimal),
    )

    assert _kept(actions, col("d") == Decimal(15)) == (
        ["f1"] if exact else ["f0", "f1", "f2"]
    )


def test_nan_bounds_keep_the_file():
    """A float column holding NaN can have NaN statistics."""
    actions = _actions(min__f=[0.0, math.nan, 20.0], max__f=[9.0, math.nan, 29.0])

    assert _kept(actions, col("f") > 25.0) == ["f1", "f2"]
    assert _kept(actions, col("f") < 5.0) == ["f0", "f1"]


def _matches(value: Optional[int], op: str, literal: int) -> bool:
    if value is None:
        return op == "is null"
    return {
        "is null": False,
        "is not null": True,
        ">": value > literal,
        ">=": value >= literal,
        "<": value < literal,
        "<=": value <= literal,
        "==": value == literal,
        "!=": value != literal,
    }[op]


def _predicate(op: str, literal: int) -> Expr:
    return {
        "is null": col("x").is_null(),
        "is not null": col("x").is_not_null(),
        ">": col("x") > literal,
        ">=": col("x") >= literal,
        "<": col("x") < literal,
        "<=": col("x") <= literal,
        "==": col("x") == literal,
        "!=": col("x") != literal,
    }[op]


@pytest.mark.parametrize("seed", range(20))
def test_never_drops_a_file_with_a_matching_row(seed):
    """Random files and predicates: every file holding a matching row is kept."""
    rng = random.Random(seed)
    files = [
        [
            None if rng.random() < 0.2 else rng.randint(-20, 19)
            for _ in range(rng.randint(1, 6))
        ]
        for _ in range(11)
    ]
    files.append([None] * 3)

    def logged(value: Optional[int]) -> Optional[int]:
        # Drop some statistics, as files written without them have none.
        return value if rng.random() > 0.2 else None

    def bound(values, fn) -> Optional[int]:
        return logged(fn((v for v in values if v is not None), default=None))

    actions = pa.table(
        {
            "path": [f"f{i}" for i in range(len(files))],
            "num_records": pa.array([logged(len(f)) for f in files], pa.int64()),
            "min.x": pa.array([bound(f, min) for f in files], pa.int64()),
            "max.x": pa.array([bound(f, max) for f in files], pa.int64()),
            "null_count.x": pa.array(
                [logged(f.count(None)) for f in files], pa.int64()
            ),
        }
    )
    for _ in range(30):
        op_a = rng.choice([">", ">=", "<", "<=", "==", "!=", "is null", "is not null"])
        op_b = rng.choice("><")
        a, b = rng.randint(-25, 25), rng.randint(-25, 25)
        combine = rng.choice(["and", "or", "single"])
        predicate = _predicate(op_a, a)
        if combine == "and":
            predicate = predicate & _predicate(op_b, b)
        elif combine == "or":
            predicate = predicate | _predicate(op_b, b)

        kept = set(_kept(actions, predicate))

        for i, values in enumerate(files):
            matching = any(
                _matches(v, op_a, a)
                if combine == "single"
                else (
                    _matches(v, op_a, a) and _matches(v, op_b, b)
                    if combine == "and"
                    else _matches(v, op_a, a) or _matches(v, op_b, b)
                )
                for v in values
            )
            if matching:
                assert f"f{i}" in kept, (predicate, values)


if __name__ == "__main__":
    sys.exit(pytest.main(["-v", __file__]))
