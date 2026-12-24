import functools
import operator
import os
import re
import tempfile
from dataclasses import replace
from datetime import date
from typing import Any, List

import lance
import pandas as pd
import pyarrow as pa
import pyarrow.orc as orc
import pyarrow.parquet as pq
import pytest
from hypothesis import HealthCheck, example, given, settings, strategies as st
from packaging.version import Version
from pytest_lazy_fixtures import lf as lazy_fixture

import ray
from ray.data import Dataset
from ray.data._internal.datasource_v2.formats.parquet.parquet_scanner import (
    ParquetScanner,
)
from ray.data._internal.logical.interfaces import LogicalPlan
from ray.data._internal.logical.operators import (
    Filter,
    Limit,
    ListFiles,
    Project,
    ReadFiles,
    Repartition,
    Sort,
)
from ray.data._internal.logical.optimizers import LogicalOptimizer
from ray.data._internal.planner.plan_expression.expression_evaluator import eval_expr
from ray.data._internal.planner.plan_expression.expression_visitors import (
    get_column_references,
)
from ray.data._internal.util import _resolve_custom_scheme, rows_same
from ray.data.datasource.partitioning import Partitioning, PartitionStyle
from ray.data.datasource.path_util import _unwrap_protocol
from ray.data.datatype import DataType
from ray.data.expressions import col, lit, udf
from ray.data.tests.conftest import *  # noqa
from ray.data.tests.test_execution_optimizer_limit_pushdown import (
    _check_valid_plan_and_result,
)
from ray.data.tests.test_util import (
    get_operator_types,
    get_operators_of_type,
    plan_has_operator,
    plan_operator_comes_before,
)
from ray.tests.conftest import *  # noqa

# Pattern to match read operators in logical plans.
# Matches V1 ``Read[Read<Format>]`` or the V2 ``ListFiles → ReadFiles``
# chain where the consumer is named ``ReadFiles<Format>`` (e.g.
# ``ReadFilesParquetV2``).
READ_OPERATOR_PATTERN = (
    r"^(Read\[Read\w+\]" r"|ListFiles\[ListFiles\] -> ReadFiles\[ReadFiles\w*\])"
)


@pytest.mark.parametrize(
    "partitioning",
    [None, Partitioning(PartitionStyle.HIVE, field_names=["path"])],
    ids=["none", "hive"],
)
@pytest.mark.parametrize("match_path", [True, False], ids=["path", "directory"])
def test_synthesized_path_filters_use_output_values(
    ray_start_regular_shared, tmp_path, monkeypatch, partitioning, match_path
):
    directory = tmp_path / "path=foo"
    directory.mkdir()
    file = directory / "data with spaces.parquet"
    pq.write_table(pa.table({"id": [1, 2]}), file)
    monkeypatch.setattr(ray.data.DataContext.get_current(), "use_datasource_v2", True)
    ds = ray.data.read_parquet(
        str(tmp_path), include_paths=True, partitioning=partitioning
    )
    rows = ds.filter(
        expr=col("path") == (str(file) if match_path else "foo")
    ).take_all()
    expected = [{"id": i, "path": str(file)} for i in [1, 2]] if match_path else []
    assert sorted(rows, key=lambda row: row["id"]) == expected


@pytest.mark.parametrize("use_datasource_v2", [True, False], ids=["v2", "v1"])
@pytest.mark.parametrize(
    "values,predicate",
    [
        ([40.0, float("nan")], col("x") != 40.0),
        ([40.0, float("nan")], ~(col("x") >= 30.0)),
        ([40.0, float("nan")], (col("x") >= 30.0) == lit(False)),
        ([40.0, float("nan")], col("x").is_in([float("nan")])),
        ([-0.0, 0.0], col("x").is_in([0.0])),
        ([40.0, float("nan")], col("x").not_in([40.0])),
        ([40.0, float("nan")], (col("x") != 40.0) & (col("id") >= 0)),
        ([40.0, float("nan")], col("x") > 30.0),
        (pa.array([100, 1], pa.int8()), (col("x") + 100) > 120),
    ],
    ids=[
        "ne",
        "not_ge",
        "ge_is_false",
        "is_in_nan",
        "is_in_zero",
        "not_in",
        "ne_and_int",
        "gt",
        "int8_add",
    ],
)
def test_pushed_filter_matches_in_memory_filter(
    ray_start_regular_shared,
    tmp_path,
    monkeypatch,
    use_datasource_v2,
    values,
    predicate,
):
    """A pushed-down filter returns the rows the same filter keeps in memory."""
    path = str(tmp_path / "data.parquet")
    table = pa.table({"id": [0, 1], "x": values})
    pq.write_table(table, path)
    monkeypatch.setattr(
        ray.data.DataContext.get_current(), "use_datasource_v2", use_datasource_v2
    )
    pushed = ray.data.read_parquet(path).filter(expr=predicate).take_all()
    # The written table is the reference, so only the pushed filter reads files.
    in_memory = ray.data.from_arrow(table).filter(expr=predicate).take_all()
    assert [row["id"] for row in pushed] == [row["id"] for row in in_memory]


_ARITHMETIC = {
    "+": operator.add,
    "-": operator.sub,
    "*": operator.mul,
    "/": operator.truediv,
    "//": operator.floordiv,
    "%": operator.mod,
}


@st.composite
def _arithmetic_filter_case(draw):
    """Rows of an int8 column ``x`` and a partition ``p``, and arithmetic filters."""
    size = draw(st.integers(1, 6))
    rows = {
        name: draw(st.lists(st.integers(-100, 100), min_size=size, max_size=size))
        for name in ("x", "p")
    }
    conjuncts = []
    for _ in range(draw(st.integers(1, 2))):
        name = draw(st.sampled_from(["x", "p"]))
        operation = _ARITHMETIC[draw(st.sampled_from(list(_ARITHMETIC)))]
        # 100 takes ``x`` past int8; 0.5 makes the result a float.
        number = draw(st.sampled_from([2, -3, 100, 0.5]))
        compare = draw(st.sampled_from([operator.eq, operator.lt, operator.ge]))
        # A row's own result, so a wrapped or truncated value flips that row.
        threshold = operation(draw(st.sampled_from(rows[name])), number)
        conjuncts.append(compare(operation(col(name), number), threshold))
    return rows, functools.reduce(operator.and_, conjuncts)


@pytest.mark.parametrize(
    "file_format,use_datasource_v2",
    [("parquet", False), ("parquet", True), ("orc", True)],
)
@settings(
    max_examples=1,
    derandomize=True,
    deadline=None,
    suppress_health_check=[HealthCheck.function_scoped_fixture],
)
@given(case=_arithmetic_filter_case())
# A root file stores p=7, which PyArrow's truncating 7 / 2 would drop.
@example(case=({"x": [1], "p": [7]}, (col("p") / 2) == 3.5))
# PyArrow alone wraps int8 100 + 100 to -56 and truncates -7 // 2 to -3.
@example(case=({"x": [100], "p": [0]}, (col("x") + 100) == 200))
@example(case=({"x": [-7], "p": [0]}, (col("x") // 2) == -4))
def test_arithmetic_filter_matches_in_memory_filter(
    ray_start_regular_shared,
    tmp_path,
    monkeypatch,
    file_format,
    use_datasource_v2,
    case,
):
    """A V2 read takes the whole arithmetic filter and keeps Ray's rows."""
    rows, predicate = case
    monkeypatch.setattr(
        ray.data.DataContext.get_current(), "use_datasource_v2", use_datasource_v2
    )
    root = tempfile.mkdtemp(dir=tmp_path)
    write = pq.write_table if file_format == "parquet" else orc.write_table
    for value in set(rows["p"]):
        os.makedirs(f"{root}/p={value}")
        x = [x for x, p in zip(rows["x"], rows["p"]) if p == value]
        write(pa.table({"x": pa.array(x, pa.int8())}), f"{root}/p={value}/data")
    has_root_file = file_format == "parquet" and use_datasource_v2
    if has_root_file:
        # A root file stores ``p`` itself, so the reader applies the ``p`` filter.
        root_rows = {"x": pa.array(rows["x"], pa.int8()), "p": rows["p"]}
        write(pa.table(root_rows), f"{root}/root")
    read = ray.data.read_parquet if file_format == "parquet" else ray.data.read_orc
    ds = read(
        root,
        partitioning=Partitioning("hive", field_types={"p": int}),
        file_extensions=None,
    )

    pushed = ds.filter(expr=predicate)
    # Every written row, read back with ``p`` as an int64 partition column.
    copies = 2 if has_root_file else 1
    written = pa.table(
        {
            "x": pa.array(rows["x"] * copies, pa.int8()),
            "p": pa.array(rows["p"] * copies, pa.int64()),
        }
    )
    in_memory = ray.data.from_arrow(written).filter(expr=predicate)
    assert sorted((row["x"], row["p"]) for row in pushed.take_all()) == sorted(
        (row["x"], row["p"]) for row in in_memory.take_all()
    )
    keeps_filter = "Filter" in _get_optimized_plan(pushed)
    assert keeps_filter == (not use_datasource_v2)


@pytest.mark.parametrize(
    "table,predicate,error",
    [
        # 5 // 0 raises.
        (
            pa.table({"n": [-6, 5], "m": [2, 0]}),
            (col("n") // col("m")) == -3,
            "divide by zero",
        ),
        # 2**53 + 4 has no exact float64.
        (
            pa.table({"n": [2**53 + 4, 2**53 + 5, 7]}),
            (col("n") // 3) == (2**53 + 4) // 3,
            None,
        ),
        # The pushed read keeps float32, as the in-memory filter does.
        (
            pa.table(
                {
                    "n": pa.array([-0.3, 0.25], pa.float32()),
                    "m": pa.array([0.1, 0.1], pa.float32()),
                }
            ),
            (col("n") % col("m")) > 0.05,
            None,
        ),
    ],
    ids=["zero_divisor", "beyond_float64", "float32_mod"],
)
def test_floordiv_mod_filter_matches_in_memory_filter(
    ray_start_regular_shared, tmp_path, monkeypatch, table, predicate, error
):
    """An ORC read takes ``//`` and ``%`` filters and keeps Ray's rows or error."""
    monkeypatch.setattr(ray.data.DataContext.get_current(), "use_datasource_v2", True)
    path = str(tmp_path / "data.orc")
    orc.write_table(table, path)
    pushed = ray.data.read_orc(path).filter(expr=predicate)
    in_memory = ray.data.from_arrow(table).filter(expr=predicate)

    assert "Filter" not in _get_optimized_plan(pushed)
    if error:
        for ds in (pushed, in_memory):
            with pytest.raises(Exception, match=error):
                ds.take_all()
    else:
        assert sorted(row["n"] for row in pushed.take_all()) == sorted(
            row["n"] for row in in_memory.take_all()
        )


@settings(
    max_examples=1,
    derandomize=True,
    deadline=None,
    suppress_health_check=[HealthCheck.function_scoped_fixture],
)
@given(
    symbol=st.sampled_from(["+", "-", "*"]),
    narrow=st.integers(-100, 100),
    wide=st.integers(-100, 100),
)
# int8 100 * 100 wraps to 16, but the read widens ``x`` to int64 first.
@example(symbol="*", narrow=100, wide=100)
def test_arithmetic_filter_on_files_of_different_widths(
    ray_start_regular_shared, tmp_path, monkeypatch, symbol, narrow, wide
):
    """A file's own integer width doesn't decide a pushed filter."""
    monkeypatch.setattr(ray.data.DataContext.get_current(), "use_datasource_v2", True)
    root = tempfile.mkdtemp(dir=tmp_path)
    for name, value, width in (
        ("narrow", narrow, pa.int8()),
        ("wide", wide, pa.int64()),
    ):
        pq.write_table(pa.table({"x": pa.array([value], width)}), f"{root}/{name}")
    operation = _ARITHMETIC[symbol]
    predicate = operation(col("x"), col("x")) == operation(narrow, narrow)

    pushed = ray.data.read_parquet(root, file_extensions=None).filter(expr=predicate)
    # Both files' values as int64, the width the read gives ``x``.
    widened = pa.table({"x": pa.array([narrow, wide], pa.int64())})
    in_memory = ray.data.from_arrow(widened).filter(expr=predicate)
    assert sorted(row["x"] for row in pushed.take_all()) == sorted(
        row["x"] for row in in_memory.take_all()
    )


def _num_listed_pieces(ds: ray.data.Dataset) -> int:
    """How many files or row groups listing keeps under ``ds``'s pushed filter."""
    optimized_plan = LogicalOptimizer().optimize(ds._logical_plan)
    (list_files,) = get_operators_of_type(optimized_plan, ListFiles)
    listed = list_files.file_indexer.list_files(
        pa.array(list_files.paths),
        filesystem=list_files.filesystem,
        predicate=list_files.predicate,
    )
    return sum(len(manifest) for manifest in listed)


def test_arithmetic_filter_skips_files_without_a_user_schema(
    ray_start_regular_shared, tmp_path, monkeypatch
):
    """Listing gets the inferred read schema, so arithmetic skips files."""
    monkeypatch.setattr(ray.data.DataContext.get_current(), "use_datasource_v2", True)
    for value in (1, 100):
        pq.write_table(
            pa.table({"x": pa.array([value], pa.int8())}),
            tmp_path / f"{value}.parquet",
        )
    ds = ray.data.read_parquet(str(tmp_path)).filter(expr=(col("x") + 100) == 200)

    assert _num_listed_pieces(ds) == 1
    assert ds.take_all() == [{"x": 100}]


_INT64_MAX = 2**63 - 1


@pytest.mark.parametrize(
    "predicate",
    [
        (col("x") + 100) >= 200,
        (col("x") - 3) < 10,
        (100 + col("x")) <= -28,
        lit(0) < (col("x") + _INT64_MAX),
        col("s").str.starts_with("a\U0010ffff"),
        col("s").str.starts_with("\ud7ff", ignore_case=False),
    ],
    ids=["add", "sub", "literal_first", "wraps", "max_code_point", "surrogates"],
)
def test_derived_predicate_rewrite_keeps_rows(
    ray_start_regular_shared, tmp_path, monkeypatch, predicate
):
    """Skipping on rewritten comparisons and prefix matches keeps Ray's rows."""
    monkeypatch.setattr(ray.data.DataContext.get_current(), "use_datasource_v2", True)
    strings = ["a", "a\U0010ffff", "a\U0010ffffz", "b", "\ud7ff", "\ud7ffx", "\ue000"]
    # An int8 file next to an int64 file whose values make int64 ``x + c`` wrap.
    narrow = pa.table(
        {
            "id": list(range(7)),
            "x": pa.array([-128, 0, 12, 13, 100, 127, None], pa.int8()),
            "s": strings[:6] + [None],
        }
    )
    wide = pa.table(
        {
            "id": list(range(7, 14)),
            "x": pa.array(
                [
                    -_INT64_MAX - 1,
                    -_INT64_MAX,
                    -1,
                    31000,
                    _INT64_MAX - 1,
                    _INT64_MAX,
                    None,
                ]
            ),
            "s": strings[1:] + [None],
        }
    )
    # One row per row group, so a range that misses a value skips its row.
    pq.write_table(narrow, tmp_path / "narrow.parquet", row_group_size=1)
    pq.write_table(wide, tmp_path / "wide.parquet", row_group_size=1)
    table = pa.concat_tables([narrow.cast(wide.schema), wide])

    for expr in (predicate, ~predicate):
        expected = table.filter(eval_expr(expr=expr, block=table))["id"].to_pylist()
        rows = ray.data.read_parquet(str(tmp_path)).filter(expr=expr).take_all()
        assert sorted(row["id"] for row in rows) == sorted(expected), expr


@pytest.mark.parametrize(
    "predicate",
    [(col("x") + 1) >= 901, col("s").str.starts_with("s9")],
    ids=["shifted", "prefix"],
)
def test_derived_predicate_skips_row_groups(
    ray_start_regular_shared, tmp_path, monkeypatch, predicate
):
    """Listing skips row groups on a shifted comparison or a prefix match."""
    monkeypatch.setattr(ray.data.DataContext.get_current(), "use_datasource_v2", True)
    x = list(range(1000))
    pq.write_table(
        pa.table({"column0": x, "column1": [f"s{value:03d}" for value in x]}),
        tmp_path / "data.parquet",
        row_group_size=200,
    )
    # Renamed before the filter, as Ray's TPC-H benchmark does with every table.
    ds = (
        ray.data.read_parquet(str(tmp_path))
        .rename_columns({"column0": "x", "column1": "s"})
        .filter(expr=predicate)
    )

    assert _num_listed_pieces(ds) == 1


@pytest.mark.parametrize("datasource_v2", [True], indirect=True)
@pytest.mark.parametrize(
    "write_statistics, expected_groups",
    [
        pytest.param(True, 1, id="with_stats"),
        pytest.param(False, 2, id="no_stats"),
    ],
)
def test_year_equality_skips_row_groups(
    ray_start_regular_shared, tmp_path, datasource_v2, write_statistics, expected_groups
):
    """A year comparison on a renamed column skips the same groups as its range."""
    table = pa.table(
        {
            "id": [0, 1, 2, 3],
            "d": [
                date(2023, 1, 1),
                date(2023, 12, 31),
                date(2024, 1, 1),
                date(2024, 2, 29),
            ],
        }
    )
    pq.write_table(
        table.rename_columns(["id", "raw_date"]),
        tmp_path / "data.parquet",
        row_group_size=2,
        write_statistics=write_statistics,
    )
    ds = ray.data.read_parquet(str(tmp_path)).rename_columns({"raw_date": "d"})
    expr = col("d").dt.year() == 2024
    in_year = (col("d") >= date(2024, 1, 1)) & (col("d") < date(2025, 1, 1))
    filtered = ds.filter(expr=expr)
    assert _num_listed_pieces(ds.filter(expr=in_year)) == expected_groups
    assert _num_listed_pieces(filtered) == expected_groups
    expected = table.filter(eval_expr(expr=expr, block=table))
    assert (
        sorted(filtered.take_all(), key=operator.itemgetter("id"))
        == expected.to_pylist()
    )


@pytest.mark.parametrize("datasource_v2", [True], indirect=True)
@pytest.mark.parametrize(
    "expr",
    [
        pytest.param(col("d").dt.year() == 2024, id="year"),
        pytest.param(~(col("d").dt.year() == 2024), id="not_year"),
    ],
)
def test_year_equality_extreme_dates(
    ray_start_regular_shared, tmp_path, datasource_v2, expr
):
    """An extreme date32 group can match even when its entire range is outside 2024."""
    dates = pa.array(
        [
            23956255,
            23956256,
            -23916809,
            -23916808,
            None,
            date(2023, 12, 31),
            date(2024, 1, 1),
            date(2025, 1, 1),
        ],
        pa.date32(),
    )
    table = pa.table({"id": range(len(dates)), "d": dates})
    pq.write_table(table, tmp_path / "data.parquet", row_group_size=2)
    expected = table.filter(eval_expr(expr=expr, block=table))["id"].to_pylist()
    # Keep dates outside Python's supported range in Arrow.
    ds = ray.data.read_parquet(str(tmp_path)).filter(expr=expr).select_columns(["id"])
    assert ds.count() == len(expected)
    assert sorted(row["id"] for row in ds.limit(len(expected)).take_all()) == expected
    assert sorted(row["id"] for row in ds.take_all()) == expected


@pytest.mark.parametrize("datasource_v2", [True], indirect=True)
def test_year_equality_with_partition_or_and_missing_column(
    ray_start_regular_shared, tmp_path, datasource_v2
):
    """The Hive branch can match a file missing the date column."""
    dated, missing = tmp_path / "part=dated", tmp_path / "part=missing"
    dated.mkdir()
    missing.mkdir()
    pq.write_table(
        pa.table({"id": [0, 1], "d": [date(2023, 1, 1), date(2024, 1, 1)]}),
        dated / "data.parquet",
    )
    pq.write_table(pa.table({"id": [2]}), missing / "data.parquet")
    expr = (col("d").dt.year() == 2024) | (col("part") == "missing")
    ds = ray.data.read_parquet(str(tmp_path), merge_schema=True).filter(expr=expr)
    assert sorted(row["id"] for row in ds.take_all()) == [1, 2]


_COMPARISONS = {
    "<": operator.lt,
    "<=": operator.le,
    ">": operator.gt,
    ">=": operator.ge,
    "==": operator.eq,
    "!=": operator.ne,
}
# NaN and signed zeros are what Parquet min/max statistics hide.
_FLOAT_VALUES = [float("nan"), 0.0, -0.0, 1.0, -1.0, 2.0, 0.5, float("inf"), None]


@st.composite
def _float_arithmetic_filter_case(draw):
    """Rows of floats ``f``, ``g`` and an int ``i``, a filter, and whether it is pushed."""
    size = draw(st.integers(1, 4))
    floats = st.lists(st.sampled_from(_FLOAT_VALUES), min_size=size, max_size=size)
    ints = st.lists(st.sampled_from([0, 1, -2, None]), min_size=size, max_size=size)
    rows = {"f": draw(floats), "g": draw(floats), "i": draw(ints)}
    symbol = draw(st.sampled_from(list(_ARITHMETIC)))
    other = draw(st.sampled_from(["f", "g", "i", 0.0, 1, 2.0, -1.5]))
    operands = [
        col(draw(st.sampled_from(["f", "g"]))),
        col(other) if isinstance(other, str) else lit(other),
    ]
    float_column_first = draw(st.booleans())
    if not float_column_first:
        operands.reverse()
    # A float divisor tells -0.0 from 0.0, which the statistics don't.
    float_divisor = symbol in ("/", "//", "%") and (
        not float_column_first or other in ("f", "g")
    )
    comparison = draw(st.sampled_from(list(_COMPARISONS)))
    threshold = draw(st.sampled_from([0.0, 1.0, 3, col("g")]))
    predicate = _COMPARISONS[comparison](_ARITHMETIC[symbol](*operands), threshold)
    return rows, predicate, not float_divisor and comparison != "!="


@settings(
    max_examples=1,
    derandomize=True,
    deadline=None,
    suppress_health_check=[HealthCheck.function_scoped_fixture],
)
@given(case=_float_arithmetic_filter_case(), row_group_size=st.integers(1, 3))
# The statistics of [2.0, NaN] say 2.0 only, and 2.0 + 1 != 3 would skip the NaN row.
@example(
    case=(
        {"f": [2.0, float("nan")], "g": [1.0, 1.0], "i": [1, 1]},
        (col("f") + 1) != 3,
        False,
    ),
    row_group_size=2,
)
# The statistics of [0.0, -0.0] say -0.0 only, and 1 / -0.0 is -inf.
@example(
    case=(
        {"f": [0.0, -0.0], "g": [1.0, 1.0], "i": [1, 1]},
        (lit(1) / col("f")) > 0,
        False,
    ),
    row_group_size=2,
)
@example(
    case=({"f": [0.0], "g": [1.0], "i": [1]}, col("f").power(-1) > 0, False),
    row_group_size=1,
)
@example(
    case=(
        {"f": [2.0, float("nan")], "g": [1.0, 1.0], "i": [1, 1]},
        (col("f") + 1) == 3,
        True,
    ),
    row_group_size=2,
)
def test_float_arithmetic_filter_matches_in_memory_filter(
    ray_start_regular_shared, tmp_path, monkeypatch, case, row_group_size
):
    """Float arithmetic is pushed only where skipping row groups keeps Ray's rows."""
    rows, predicate, is_pushed = case
    monkeypatch.setattr(ray.data.DataContext.get_current(), "use_datasource_v2", True)
    root = tempfile.mkdtemp(dir=tmp_path)
    table = pa.table(
        {
            "f": pa.array(rows["f"], pa.float64()),
            "g": pa.array(rows["g"], pa.float32()),
            "i": pa.array(rows["i"], pa.int32()),
            "row": list(range(len(rows["f"]))),
        }
    )
    pq.write_table(table, f"{root}/data", row_group_size=row_group_size)
    pushed = ray.data.read_parquet(root, file_extensions=None).filter(expr=predicate)
    in_memory = ray.data.from_arrow(table).filter(expr=predicate)
    assert sorted(row["row"] for row in pushed.take_all()) == sorted(
        row["row"] for row in in_memory.take_all()
    )
    assert ("Filter" in _get_optimized_plan(pushed)) == (not is_pushed)


def test_synthesized_path_residual_preserves_read_constraints(
    ray_start_regular_shared, tmp_path, monkeypatch
):
    first = tmp_path / "first.parquet"
    matching = tmp_path / "matching.parquet"
    for file in (first, matching):
        pq.write_table(pa.table({"id": [2]}), file)
    ctx = ray.data.DataContext.get_current()
    monkeypatch.setattr(ctx, "use_datasource_v2", True)
    monkeypatch.setattr(ctx.execution_options, "preserve_order", True)
    ds = ray.data.read_parquet(
        [str(first), str(matching)],
        include_paths=True,
        partitioning=None,
        merge_schema=True,
        override_num_blocks=1,
    )
    selected = (
        ds.rename_columns({"path": "source_file"})
        .filter(expr=col("source_file") == str(matching))
        .filter(expr=col("id") == 2)
        .select_columns(["id"])
    )
    limited = selected.limit(1)
    plan = LogicalOptimizer().optimize(limited._logical_plan)
    assert isinstance(plan, LogicalPlan)
    (residual,) = get_operators_of_type(plan, Filter)
    (read,) = get_operators_of_type(plan, ReadFiles)

    assert isinstance(residual, Filter)
    assert isinstance(read, ReadFiles)
    assert residual.predicate_expr is not None
    assert isinstance(read.scanner, ParquetScanner)
    assert read.scanner.predicate is not None
    assert set(get_column_references(residual.predicate_expr)) == {"path"}
    assert set(get_column_references(read.scanner.predicate)) == {"id"}
    assert selected.count() == 1
    assert limited.take_all() == [{"id": 2}]


def _check_plan_with_flexible_read(
    ds: Dataset, expected_plan_suffix: str, expected_result: List[Any]
):
    """Check the logical plan with flexible read operator matching.

    This function allows flexibility in the read operator part of the plan
    by using a configurable pattern (READ_OPERATOR_PATTERN).

    Args:
        ds: The dataset to check.
        expected_plan_suffix: The expected plan after the read operator(s).
            If empty string, only the read operator is expected.
        expected_result: The expected result data.
    """
    # Optimize the logical plan before checking
    logical_plan = ds._logical_plan
    optimized_plan = LogicalOptimizer().optimize(logical_plan)
    actual_plan = optimized_plan.dag.dag_str

    match = re.match(READ_OPERATOR_PATTERN, actual_plan)
    assert match, f"Expected plan to start with read operator, got: {actual_plan}"

    # Check if there's a suffix expected
    if expected_plan_suffix:
        # The suffix should appear after the read operator
        expected_full_pattern = (
            f"{READ_OPERATOR_PATTERN} -> {re.escape(expected_plan_suffix)}"
        )
        assert re.match(expected_full_pattern, actual_plan), (
            f"Expected plan to match pattern with suffix '{expected_plan_suffix}', "
            f"got: {actual_plan}"
        )
    # If no suffix, the plan should be just the read operator
    else:
        assert actual_plan == match.group(
            1
        ), f"Expected plan to be just the read operator, got: {actual_plan}"

    # Check the result
    assert ds.take_all() == expected_result


@pytest.fixture(scope="module")
def iris() -> pa.Table:
    """The rows of iris.parquet, which iris.csv also holds, read without Ray.

    Expected results come from this copy, so each check reads the file once.
    """
    return pq.read_table(_resolve_custom_scheme("example://iris.parquet"))


@pytest.fixture
def parquet_ds(ray_start_regular_shared):
    """Fixture to load the Parquet dataset for testing."""
    return ray.data.read_parquet("example://iris.parquet")


@pytest.fixture
def csv_ds(ray_start_regular_shared):
    """Fixture to load the CSV dataset for testing."""
    return ray.data.read_csv("example://iris.csv")


@pytest.mark.parametrize(
    "ds", [lazy_fixture("parquet_ds"), lazy_fixture("csv_ds")], ids=["parquet", "csv"]
)
def test_iris_files_read_as_in_memory_copy(ds, iris):
    """Both iris files read back as the 150 rows the expected results come from."""
    assert len(iris) == 150
    assert ds.take_all() == iris.to_pylist()


@udf(return_dtype=DataType.bool())
def gt5(value: pa.Array) -> pa.Array:
    return pa.compute.greater(value, 5.0)


_UDF_RESIDUAL = "Filter[Filter(gt5(col('sepal.length')))]"
_OR_WITH_UDF = (col("sepal.width") > 3.0) | gt5(col("sepal.length"))
_OR_RESIDUAL = "Filter[Filter((col('sepal.width') > 3.0) | gt5(col('sepal.length')))]"


@pytest.mark.parametrize(
    "build,plan_suffix,keep",
    [
        pytest.param(
            lambda ds: ds.filter(lambda r: r["sepal.length"] > 5.0),
            "Filter[Filter(<lambda>)]",
            lambda r: r["sepal.length"] > 5.0,
            id="lambda_not_pushed",
        ),
        pytest.param(
            lambda ds: ds.filter(expr="sepal.length > 5.0"),
            "",
            lambda r: r["sepal.length"] > 5.0,
            id="string_expression_pushed",
        ),
        pytest.param(
            lambda ds: ds.filter(expr=col("sepal.length") > 1.0)
            .filter(expr=col("sepal.length") > 2.0)
            .filter(expr=col("sepal.length") > 3.0)
            .filter(expr=col("sepal.length") > 3.0)
            .filter(expr=col("sepal.length") > 5.0),
            "",
            lambda r: r["sepal.length"] > 5.0,
            id="chained_expressions_pushed",
        ),
        pytest.param(
            lambda ds: ds.filter(expr=gt5(col("sepal.length"))),
            _UDF_RESIDUAL,
            lambda r: r["sepal.length"] > 5.0,
            id="udf_expression_not_pushed",
        ),
        # The ``sepal.width > 3.0`` conjunct pushes into the Read either way.
        pytest.param(
            lambda ds: ds.filter(expr=gt5(col("sepal.length"))).filter(
                expr=col("sepal.width") > lit(3.0)
            ),
            _UDF_RESIDUAL,
            lambda r: r["sepal.length"] > 5.0 and r["sepal.width"] > 3.0,
            id="udf_then_expression",
        ),
        pytest.param(
            lambda ds: ds.filter(expr=col("sepal.width") > lit(3.0)).filter(
                expr=gt5(col("sepal.length"))
            ),
            _UDF_RESIDUAL,
            lambda r: r["sepal.length"] > 5.0 and r["sepal.width"] > 3.0,
            id="expression_then_udf",
        ),
        pytest.param(
            lambda ds: ds.filter(expr=_OR_WITH_UDF),
            _OR_RESIDUAL,
            lambda r: r["sepal.width"] > 3.0 or r["sepal.length"] > 5.0,
            id="or_with_udf_not_pushed",
        ),
        # ``sepal.length > 4.0`` pushes into the Read; the OR conjunct stays.
        pytest.param(
            lambda ds: ds.filter(expr=_OR_WITH_UDF & (col("sepal.length") > 4.0)),
            _OR_RESIDUAL,
            lambda r: (r["sepal.width"] > 3.0 or r["sepal.length"] > 5.0)
            and r["sepal.length"] > 4.0,
            id="and_wrapping_or_with_udf_splits",
        ),
        pytest.param(
            lambda ds: ds.filter(expr=~gt5(col("sepal.length"))),
            "Filter[Filter(~gt5(col('sepal.length')))]",
            lambda r: r["sepal.length"] <= 5.0,
            id="negated_udf_not_pushed",
        ),
    ],
)
def test_udf_and_expression_filter_pushdown(parquet_ds, iris, build, plan_suffix, keep):
    """Expression filters push into the Read; UDF filters stay above it.

    Expected rows come from the in-memory ``iris`` copy, so each case reads the
    file once.
    """
    _check_plan_with_flexible_read(
        build(parquet_ds), plan_suffix, [row for row in iris.to_pylist() if keep(row)]
    )


def test_filter_pushdown_source_and_op(ray_start_regular_shared, iris):
    """Test filtering when expressions are provided both in source and operator."""
    filter_expr = "sepal.width > 3.0"

    ds = (
        ray.data.read_parquet("example://iris.parquet")
        .filter(expr=col("sepal.length") > lit(5.0))
        .filter(expr=filter_expr)
    )
    expected = [
        r
        for r in iris.to_pylist()
        if r["sepal.length"] > 5.0 and r["sepal.width"] > 3.0
    ]
    _check_plan_with_flexible_read(
        ds,
        "",  # Both filters pushed down to read
        expected,
    )


@pytest.mark.parametrize(
    "fs,data_path",
    [
        (None, lazy_fixture("local_path")),
        (lazy_fixture("local_fs"), lazy_fixture("local_path")),
        # NOTE: an ``s3_fs`` parametrization was previously listed here, but
        # it didn't actually exercise S3 — the test uses ``_unwrap_protocol``
        # to derive a local FS path, which on the moto-mocked ``s3_path``
        # fixture returns a *relative* path (the fixture strips the leading
        # ``/`` so the first segment becomes a moto bucket name). The
        # resulting ``lance.write_dataset(<relative-path>)`` wrote into the
        # current working directory, polluting the repo on every run.
        # If S3 lance pushdown ever needs end-to-end coverage, add it
        # separately and pass an actual ``s3://`` URI plus storage options
        # through to ``lance.write_dataset``/``ray.data.read_lance``.
    ],
)
# Same pylance version gate as tests/datasource/test_lance.py
@pytest.mark.skipif(
    Version(lance.__version__) <= Version("0.3.19"),
    reason=f"pylance {lance.__version__} <= 0.3.19; API incompatible",
)
def test_pushdown_filter_lance(ray_start_regular_shared, fs, data_path):
    """Test that Lance predicate pushdown absorbs expression filters into Read."""

    df1 = pa.table({"a": [2, 1, 3, 4, 6, 5], "two": ["b", "a", "c", "e", "g", "f"]})
    setup_data_path = _unwrap_protocol(data_path)
    path = os.path.join(setup_data_path, "test.lance")
    lance.write_dataset(df1, path)
    # Both filters specified on read_lance() and .filter() should be applied
    lance_ds = ray.data.read_lance(path, filter="a <= 5")
    filtered_expr_ds = lance_ds.filter(expr=col("a") >= 1.0)

    filtered_expr_data = lance_ds.filter(
        lambda r: r["a"] <= 5.0 and r["a"] >= 1.0
    ).take_all()
    _check_plan_with_flexible_read(
        filtered_expr_ds,
        "",  # Pushed down to read, no additional Filter operator
        filtered_expr_data,
    )


@pytest.mark.parametrize(
    "filter_fn,expected_suffix",
    [
        (
            lambda ds: ds.filter(lambda r: r["sepal.length"] > 5.0),
            "Filter[Filter(<lambda>)]",  # UDF filter doesn't push down
        ),
        (
            lambda ds: ds.filter(expr=col("sepal.length") > 5.0),
            "Filter[Filter(col('sepal.length') > 5.0)]",  # CSV doesn't support predicate pushdown
        ),
    ],
)
def test_filter_pushdown_csv(csv_ds, iris, filter_fn, expected_suffix):
    """Test filtering on CSV files (CSV doesn't support predicate pushdown)."""
    expected = [r for r in iris.to_pylist() if r["sepal.length"] > 5.0]
    assert len(expected) == 118
    _check_plan_with_flexible_read(filter_fn(csv_ds), expected_suffix, expected)


def _sepal_length_between_4_and_5(iris: pa.Table) -> List[Any]:
    """The 22 iris rows the ``test_filter_mixed*`` filters keep."""
    rows = [r for r in iris.to_pylist() if 4.0 < r["sepal.length"] < 5.0]
    assert len(rows) == 22
    return rows


def test_filter_mixed(csv_ds, iris):
    """Test that mixed function and expressions work (CSV doesn't support predicate pushdown)."""
    csv_ds = csv_ds.filter(lambda r: r["sepal.length"] < 5.0)
    csv_ds = csv_ds.filter(expr="sepal.length > 3.0")
    csv_ds = csv_ds.filter(expr="sepal.length > 4.0")
    csv_ds = csv_ds.map(lambda x: x)
    csv_ds = csv_ds.filter(expr="sepal.length > 2.0")
    csv_ds = csv_ds.filter(expr="sepal.length > 1.0")
    # After optimization: expression filters before map get fused, expression filters after map get fused
    # CSV doesn't support predicate pushdown, so filters stay after Read
    _check_plan_with_flexible_read(
        csv_ds,
        "Filter[Filter(<lambda>)] -> Filter[Filter((col('sepal.length') > 4.0) & (col('sepal.length') > 3.0))] -> "
        "MapRows[Map(<lambda>)] -> Filter[Filter((col('sepal.length') > 1.0) & (col('sepal.length') > 2.0))]",
        _sepal_length_between_4_and_5(iris),
    )


def test_filter_mixed_expression_first_parquet(ray_start_regular_shared, iris):
    """Test that mixed functional and expressions work with Parquet (supports predicate pushdown)."""
    ds = ray.data.read_parquet("example://iris.parquet")
    ds = ds.filter(expr="sepal.length > 3.0")
    ds = ds.filter(expr="sepal.length > 4.0")
    ds = ds.filter(lambda r: r["sepal.length"] < 5.0)
    _check_plan_with_flexible_read(
        ds,
        "Filter[Filter(<lambda>)]",  # Expressions pushed down, UDF remains
        _sepal_length_between_4_and_5(iris),
    )


def test_filter_mixed_expression_first_csv(ray_start_regular_shared, iris):
    """Test that mixed functional and expressions work with CSV (doesn't support predicate pushdown)."""
    ds = ray.data.read_csv("example://iris.csv")
    ds = ds.filter(expr="sepal.length > 3.0")
    ds = ds.filter(expr="sepal.length > 4.0")
    ds = ds.filter(lambda r: r["sepal.length"] < 5.0)
    # CSV doesn't support predicate pushdown, so expression filters get fused but not pushed down
    _check_plan_with_flexible_read(
        ds,
        "Filter[Filter((col('sepal.length') > 4.0) & (col('sepal.length') > 3.0))] -> Filter[Filter(<lambda>)]",
        _sepal_length_between_4_and_5(iris),
    )


def test_filter_mixed_expression_not_readfiles(ray_start_regular_shared):
    """Test that mixed functional and expressions work."""
    ds = ray.data.range(100).filter(expr="id > 1.0")
    ds = ds.filter(expr="id > 2.0")
    ds = ds.filter(lambda r: r["id"] < 5.0)
    filtered_expr_data = ds.take_all()
    assert ds.count() == 2
    assert all(record["id"] < 5.0 for record in filtered_expr_data)
    assert all(record["id"] > 2.0 for record in filtered_expr_data)
    _check_valid_plan_and_result(
        ds,
        "Read[ReadRange] -> Filter[Filter((col('id') > 2.0) & (col('id') > 1.0))] -> "
        "Filter[Filter(<lambda>)]",
        filtered_expr_data,
    )


@pytest.mark.parametrize(
    "operations,output_rename_map,expected_filter_expr,test_id",
    [
        (
            # rename("sepal.length" -> a).filter(a)
            lambda ds: ds.rename_columns({"sepal.length": "a"}).filter(
                expr=col("a") > 2.0
            ),
            {"a": "sepal.length"},
            col("sepal.length") > 2.0,
            "rename_filter",
        ),
        (
            # rename("sepal.length" -> a).filter(a).rename(a -> b)
            lambda ds: (
                ds.rename_columns({"sepal.length": "a"})
                .filter(expr=col("a") > 2.0)
                .rename_columns({"a": "b"})
            ),
            {"b": "sepal.length"},
            col("sepal.length") > 2.0,
            "rename_filter_rename",
        ),
        (
            # rename("sepal.length" -> a).filter(a).rename(a -> b).filter(b)
            lambda ds: (
                ds.rename_columns({"sepal.length": "a"})
                .filter(expr=col("a") > 2.0)
                .rename_columns({"a": "b"})
                .filter(expr=col("b") < 5.0)
            ),
            {"b": "sepal.length"},
            (col("sepal.length") > 2.0) & (col("sepal.length") < 5.0),
            "rename_filter_rename_filter",
        ),
        (
            # rename("sepal.length" -> a).filter(a).rename(a -> b).filter(b).rename("sepal.width" -> a)
            # Here column a is referred multiple times in rename
            lambda ds: (
                ds.rename_columns({"sepal.length": "a"})
                .filter(expr=col("a") > 2.0)
                .rename_columns({"a": "b"})
                .filter(expr=col("b") < 5.0)
                .rename_columns({"sepal.width": "a"})
            ),
            {"b": "sepal.length", "a": "sepal.width"},
            (col("sepal.length") > 2.0) & (col("sepal.length") < 5.0),
            "rename_filter_rename_filter_rename",
        ),
    ],
    ids=lambda x: x if isinstance(x, str) else "",
)
def test_pushdown_with_rename_and_filter(
    ray_start_regular_shared,
    iris,
    operations,
    output_rename_map,
    expected_filter_expr,
    test_id,
):
    """Test predicate pushdown with various combinations of rename and filter operations."""
    ds = operations(ray.data.read_parquet("example://iris.parquet"))
    # The filter on the original names, kept in memory, then renamed. Both sides
    # come from ``take_all()``, so a null reads the same on each.
    rename = {old: new for new, old in output_rename_map.items()}
    expected = [
        {rename.get(name, name): value for name, value in row.items()}
        for row in ray.data.from_arrow(iris)
        .filter(expr=expected_filter_expr)
        .take_all()
    ]

    # Filters are pushed into the scan; renames stay as a ``Project`` of
    # ``AliasExpr``s above the pruned scan.
    _check_plan_with_flexible_read(ds, "Project[Project]", expected)


def _get_optimized_plan(ds: Dataset) -> str:
    """Get the optimized logical plan as a string."""
    logical_plan = ds._logical_plan
    optimized_plan = LogicalOptimizer().optimize(logical_plan)
    return optimized_plan.dag.dag_str


def _check_plan_matches_pattern(ds: Dataset, expected_pattern: str):
    """Check that the optimized plan matches the expected regex pattern."""
    actual_plan = _get_optimized_plan(ds)
    assert re.match(expected_pattern, actual_plan), (
        f"Plan mismatch:\n"
        f"Expected pattern: {expected_pattern}\n"
        f"Actual plan: {actual_plan}"
    )


class TestPredicatePushdownIntoRead:
    """Tests for pushing predicates into Read operators.

    When a data source supports predicate pushdown (like Parquet),
    the filter should be absorbed into the Read operator itself.
    """

    @pytest.fixture
    def parquet_ds(self, ray_start_regular_shared):
        return ray.data.read_parquet("example://iris.parquet")

    def test_complex_pipeline_filters_stop_at_limit(self, parquet_ds):
        """Only filters before the limit should be absorbed into Read.

        Pipeline: Read -> Filter -> Rename -> Filter -> Sort -> Repartition
                  -> Filter -> Limit -> Filter

        Filters before the limit can rebind through rename and push into Read.
        The final filter must stay after the limit to preserve which rows it sees.
        """
        parquet_ds.context.execution_options.preserve_order = True
        ds = (
            parquet_ds.filter(expr=col("sepal.length") > 4.0)
            .rename_columns({"sepal.length": "len", "sepal.width": "width"})
            .filter(expr=col("len") < 7.0)
            .sort("len")
            .repartition(3)
            .filter(expr=col("width") > 2.5)
            .limit(100)
            .filter(expr=col("len") > 4.5)
        )

        # Verify correctness: should apply all filters correctly
        expected = (
            parquet_ds.filter(
                expr=(col("sepal.length") > 4.0)
                & (col("sepal.length") < 7.0)
                & (col("sepal.width") > 2.5)
            )
            .rename_columns({"sepal.length": "len", "sepal.width": "width"})
            .sort("len")
            .repartition(3)
            .limit(100)
            .materialize()
            .filter(expr=col("len") > 4.5)
        )

        assert rows_same(ds.to_pandas(), expected.to_pandas())

        # Only the post-limit filter should remain outside the reader.
        optimized_plan = LogicalOptimizer().optimize(ds._logical_plan)
        assert len(get_operators_of_type(optimized_plan, Filter)) == 1
        assert plan_operator_comes_before(optimized_plan, Limit, Filter)


@pytest.mark.parametrize("source", ["range", "parquet"])
@pytest.mark.parametrize("num_blocks", [1, 3])
@pytest.mark.parametrize("threshold,expected_ids", [(1, [1, 2]), (3, [])])
def test_filter_does_not_push_through_limit(
    ray_start_regular_shared, tmp_path, source, num_blocks, threshold, expected_ids
):
    if source == "range":
        ds = ray.data.range(10, override_num_blocks=num_blocks)
    else:
        path = tmp_path / "data.parquet"
        pq.write_table(pa.table({"id": list(range(10))}), path)
        ds = ray.data.read_parquet(str(path), override_num_blocks=num_blocks)
    ds.context.execution_options.preserve_order = True

    # Renaming is safe to push through, but the limit must still be a barrier.
    filtered = (
        ds.limit(3)
        .rename_columns({"id": "value"})
        .filter(expr=col("value") >= threshold)
    )
    assert filtered.take_all() == [{"value": i} for i in expected_ids]
    optimized_plan = LogicalOptimizer().optimize(filtered._logical_plan)
    assert plan_operator_comes_before(optimized_plan, Limit, Filter)


class TestPassthroughBehavior:
    """Tests for PASSTHROUGH behavior operators.

    Operators: Sort, Repartition, RandomShuffle
    Predicates pass through unchanged - operators don't affect filtering.
    """

    @pytest.fixture
    def base_ds(self, ray_start_regular_shared):
        return ray.data.range(100)

    @pytest.mark.parametrize(
        "transform,expected_op_type",
        [
            (lambda ds: ds.sort("id"), "Sort"),
            (lambda ds: ds.repartition(10), "Repartition"),
            (
                lambda ds: ds.repartition(target_num_rows_per_block=10),
                "StreamingRepartition",
            ),
            (lambda ds: ds.random_shuffle(), "RandomShuffle"),
        ],
        ids=["sort", "repartition", "streaming_repartition", "random_shuffle"],
    )
    def test_filter_pushes_through_operator(self, base_ds, transform, expected_op_type):
        """Filter should push through passthrough operators."""
        ds = transform(base_ds).filter(expr=col("id") < 10)

        # Verify correctness against expected result
        expected = base_ds.filter(expr=col("id") < 10)
        assert rows_same(ds.to_pandas(), expected.to_pandas())

        # Filter pushed down, operator remains
        optimized_plan = LogicalOptimizer().optimize(ds._logical_plan)
        assert plan_has_operator(
            optimized_plan, Filter
        ), "Filter should exist after pushdown"

        # Verify the passthrough operator is still present
        op_types = get_operator_types(optimized_plan)
        assert expected_op_type in op_types, f"{expected_op_type} should remain in plan"

    def test_filter_pushes_through_multiple_ops(self, base_ds):
        """Filter should push through multiple passthrough operators."""
        ds = base_ds.sort("id").repartition(5).filter(expr=col("id") < 10)

        # Verify correctness against expected result
        expected = base_ds.filter(expr=col("id") < 10)
        assert rows_same(ds.to_pandas(), expected.to_pandas())

        # Verify plan: filter pushed down, all operators remain
        optimized_plan = LogicalOptimizer().optimize(ds._logical_plan)
        assert plan_has_operator(optimized_plan, Filter), "Filter should exist"
        assert plan_has_operator(optimized_plan, Sort), "Sort should remain"
        assert plan_has_operator(
            optimized_plan, Repartition
        ), "Repartition should remain"

    def test_multiple_filters_fuse_and_push_through(self, base_ds):
        """Multiple filters should fuse and push through passthrough operators."""
        ds = base_ds.filter(expr=col("id") > 5).sort("id").filter(expr=col("id") < 20)

        # Verify correctness against expected result
        expected = base_ds.filter(expr=(col("id") > 5) & (col("id") < 20))
        assert rows_same(ds.to_pandas(), expected.to_pandas())

        # Verify plan: filters fused and pushed, Sort remains
        optimized_plan = LogicalOptimizer().optimize(ds._logical_plan)
        filters = get_operators_of_type(optimized_plan, Filter)
        assert len(filters) == 1, "Multiple filters should be fused into one"
        assert plan_has_operator(optimized_plan, Sort), "Sort should remain"
        assert plan_operator_comes_before(
            optimized_plan, Filter, Sort
        ), "Fused filter should come before Sort"


class TestPassthroughWithSubstitutionBehavior:
    """Tests for PASSTHROUGH_WITH_SUBSTITUTION behavior operators.

    Operator: Project (used by rename_columns, select, with_column)
    Predicates push through but column names must be rebound.
    """

    @pytest.fixture
    def parquet_ds(self, ray_start_regular_shared):
        return ray.data.read_parquet("example://iris.parquet")

    def test_simple_rename_with_filter(self, parquet_ds, iris):
        """Filter after rename should rebind columns and push down."""
        ds = parquet_ds.rename_columns({"sepal.length": "len"}).filter(
            expr=col("len") > 5.0
        )

        # Verify correctness against expected result
        expected = (
            ray.data.from_arrow(iris)
            .filter(expr=col("sepal.length") > 5.0)
            .rename_columns({"sepal.length": "len"})
        )
        assert rows_same(ds.to_pandas(), expected.to_pandas())

        # Filter rebound and pushed to Read (no Filter operators should remain)
        optimized_plan = LogicalOptimizer().optimize(ds._logical_plan)
        assert not plan_has_operator(
            optimized_plan, Filter
        ), "Filter should be pushed into Read, no Filter operators should remain"

    def test_chained_renames_with_filter(self, parquet_ds, iris):
        """Multiple renames should track through filter pushdown."""
        ds = (
            parquet_ds.rename_columns({"sepal.length": "a"})
            .rename_columns({"a": "b"})
            .filter(expr=col("b") > 5.0)
        )

        # Verify correctness against expected result
        expected = (
            ray.data.from_arrow(iris)
            .filter(expr=col("sepal.length") > 5.0)
            .rename_columns({"sepal.length": "a"})
            .rename_columns({"a": "b"})
        )
        assert rows_same(ds.to_pandas(), expected.to_pandas())

        # Filter should be pushed into Read after column rebinding
        optimized_plan = LogicalOptimizer().optimize(ds._logical_plan)
        assert not plan_has_operator(
            optimized_plan, Filter
        ), "Filter should be pushed into Read after rebinding through renames"

    def test_multiple_filters_with_renames(self, parquet_ds, iris):
        """Multiple filters with renames should all rebind and push."""
        ds = (
            parquet_ds.rename_columns({"sepal.length": "a"})
            .filter(expr=col("a") > 2.0)
            .rename_columns({"a": "b"})
            .filter(expr=col("b") < 5.0)
        )

        # Verify correctness against expected result
        expected = (
            ray.data.from_arrow(iris)
            .filter(expr=(col("sepal.length") > 2.0) & (col("sepal.length") < 5.0))
            .rename_columns({"sepal.length": "a"})
            .rename_columns({"a": "b"})
        )
        assert rows_same(ds.to_pandas(), expected.to_pandas())

        # Multiple filters should be fused, rebound, and pushed into Read
        optimized_plan = LogicalOptimizer().optimize(ds._logical_plan)
        assert not plan_has_operator(
            optimized_plan, Filter
        ), "All filters should be fused, rebound, and pushed into Read"

    def test_rename_with_mixed_partition_filter(
        self, ray_start_regular_shared, tmp_path
    ):
        """A mixed partition/data filter below a rename is pushed in on-disk names.

        The read stage never renames columns (renaming is always carried by a
        ``Project`` above the read), so the predicate pushed into ``ReadFiles``
        must reference the original column names the scanner produces, not the
        renamed ones the user wrote.
        """
        table = pa.table(
            {
                "partition_col": [1, 1, 2, 2, 3, 3],
                "data1": [10, 20, 30, 40, 50, 60],
                "data2": [1.0, 2.0, 3.0, 4.0, 5.0, 6.0],
            }
        )
        pq.write_to_dataset(
            table, root_path=str(tmp_path), partition_cols=["partition_col"]
        )

        ds = (
            ray.data.read_parquet(
                str(tmp_path),
                partitioning=Partitioning("hive", field_types={"partition_col": int}),
            )
            .rename_columns({"data1": "D1", "data2": "D2"})
            .filter(
                expr=((col("D1") > 25) | (col("partition_col") == 1))
                & (col("D2") < 5.5)
            )
        )

        # Equivalent plan without the rename, to validate row-level correctness.
        expected = ray.data.read_parquet(
            str(tmp_path),
            partitioning=Partitioning("hive", field_types={"partition_col": int}),
        ).filter(
            expr=((col("data1") > 25) | (col("partition_col") == 1))
            & (col("data2") < 5.5)
        )

        # The dataset must execute without binding errors and produce the
        # expected rows (with renamed column names).
        result = ds.to_pandas().rename(columns={"D1": "data1", "D2": "data2"})
        assert rows_same(result, expected.to_pandas())

        # The Parquet reader evaluates partition columns, so nothing stays
        # above the read.
        optimized_plan = LogicalOptimizer().optimize(ds._logical_plan)
        assert not plan_has_operator(optimized_plan, Filter), optimized_plan.dag.dag_str
        (read,) = get_operators_of_type(optimized_plan, ReadFiles)
        assert set(get_column_references(read.get_current_predicate())) == {
            "data1",
            "data2",
            "partition_col",
        }


class TestProjectionWithFilterEdgeCases:
    """Tests for edge cases with select_columns and with_column followed by filters.

    These tests verify that filters correctly handle:
    - Columns that are kept by select (should push through)
    - Columns that are removed by select (should NOT push through)
    - Computed columns from with_column (should NOT push through)
    """

    @pytest.fixture
    def base_ds(self, ray_start_regular_shared):
        return ray.data.from_items(
            [
                {"a": 1, "b": 2, "c": 3},
                {"a": 2, "b": 5, "c": 8},
                {"a": 3, "b": 6, "c": 9},
            ]
        )

    def test_select_then_filter_on_selected_column(self, base_ds):
        """Filter on selected column should push through select."""
        ds = base_ds.select_columns(["a", "b"]).filter(expr=col("a") > 1)

        # Verify correctness
        result_df = ds.to_pandas()
        expected_df = pd.DataFrame(
            [
                {"a": 2, "b": 5},
                {"a": 3, "b": 6},
            ]
        )
        # Sort columns before comparison
        result_df = result_df[sorted(result_df.columns)]
        expected_df = expected_df[sorted(expected_df.columns)]
        assert rows_same(result_df, expected_df)

        # Verify plan: filter pushed through select
        optimized_plan = LogicalOptimizer().optimize(ds._logical_plan)
        assert plan_operator_comes_before(
            optimized_plan, Filter, Project
        ), "Filter should be pushed before Project"

    def test_select_then_filter_on_removed_column(self, base_ds):
        """Filter on removed column should fail, not push through."""
        ds = base_ds.select_columns(["a"])

        with pytest.raises((KeyError, ray.exceptions.RayTaskError)):
            ds.filter(expr=col("b") == 2).take_all()

    def test_with_column_then_filter_on_computed_column(self, base_ds):
        """Filter on computed column should not push through."""

        from ray.data.expressions import lit

        ds = base_ds.with_column("d", lit(4)).filter(expr=col("d") == 4)

        # Verify correctness - all rows should pass (d is always 4)
        result_df = ds.to_pandas()
        expected_df = pd.DataFrame(
            [
                {"a": 1, "b": 2, "c": 3, "d": 4},
                {"a": 2, "b": 5, "c": 8, "d": 4},
                {"a": 3, "b": 6, "c": 9, "d": 4},
            ]
        )
        # Sort columns before comparison
        result_df = result_df[sorted(result_df.columns)]
        expected_df = expected_df[sorted(expected_df.columns)]
        assert rows_same(result_df, expected_df)

        # Verify plan: filter should NOT push through (stays after with_column)
        optimized_plan = LogicalOptimizer().optimize(ds._logical_plan)
        assert plan_has_operator(
            optimized_plan, Filter
        ), "Filter should remain (not pushed through)"

    def test_rename_then_filter_on_old_column_name(self, base_ds):
        """Filter using old column name after rename should fail."""
        ds = base_ds.rename_columns({"b": "B"})

        with pytest.raises((KeyError, ray.exceptions.RayTaskError)):
            ds.filter(expr=col("b") == 2).take_all()

    @pytest.mark.parametrize(
        "ds_factory,rename_map,filter_col,filter_value,expected_rows",
        [
            # In-memory dataset: rename a->b, b->b_old
            (
                lambda: ray.data.from_items(
                    [
                        {"a": 1, "b": 2, "c": 3},
                        {"a": 2, "b": 5, "c": 8},
                        {"a": 3, "b": 6, "c": 9},
                    ]
                ),
                {"a": "b", "b": "b_old"},
                "b",
                1,
                [{"b": 2, "b_old": 5, "c": 8}, {"b": 3, "b_old": 6, "c": 9}],
            ),
            # Parquet dataset: rename sepal.length->sepal.width, sepal.width->old_width
            (
                lambda: ray.data.read_parquet("example://iris.parquet"),
                {"sepal.length": "sepal.width", "sepal.width": "old_width"},
                "sepal.width",
                5.0,
                None,  # Will verify via alternative computation
            ),
        ],
        ids=["in_memory", "parquet"],
    )
    def test_rename_chain_with_name_reuse(
        self,
        ray_start_regular_shared,
        ds_factory,
        rename_map,
        filter_col,
        filter_value,
        expected_rows,
    ):
        """Test rename chains where an output name matches another rename's input name.

        This tests the fix for a bug where rename(a->b, b->c) followed by filter(b>5)
        would incorrectly block pushdown, even though 'b' is a valid output column
        (created by a->b).

        Example: rename({'a': 'b', 'b': 'temp'}) creates 'b' from 'a' and 'temp' from 'b'.
        A filter on 'b' should be able to push through.
        """
        ds = ds_factory()

        # Apply rename and filter
        ds_renamed_filtered = ds.rename_columns(rename_map).filter(
            expr=col(filter_col) > filter_value
        )

        # Verify correctness
        if expected_rows is not None:
            # For in-memory, compare against expected rows
            result_df = ds_renamed_filtered.to_pandas()
            expected_df = pd.DataFrame(expected_rows)
            result_df = result_df[sorted(result_df.columns)]
            expected_df = expected_df[sorted(expected_df.columns)]
            assert rows_same(result_df, expected_df)
        else:
            # For parquet, compare against alternative computation
            # Filter on original column, then rename
            original_col = next(k for k, v in rename_map.items() if v == filter_col)
            expected = ds.filter(expr=col(original_col) > filter_value).rename_columns(
                rename_map
            )
            assert rows_same(ds_renamed_filtered.to_pandas(), expected.to_pandas())

        # Verify plan optimization
        optimized_plan = LogicalOptimizer().optimize(ds_renamed_filtered._logical_plan)

        # Determine if the data source supports predicate pushdown by checking
        # if the filter was completely eliminated (pushed into the read operator)
        has_filter = plan_has_operator(optimized_plan, Filter)
        has_project = plan_has_operator(optimized_plan, Project)

        # Three valid post-optimization shapes:
        #   1. ``has_filter=False, has_project=False`` — both pushed into a
        #      legacy Read (rare; happens when neither rename nor filter
        #      survives optimization).
        #   2. ``has_filter=False, has_project=True`` - file-based reads
        #      can push the filter into the scan and leave the rename
        #      ``Project`` above it.
        #   3. ``has_filter=True, has_project=True`` — source doesn't
        #      support predicate pushdown (e.g. in-memory); filter at
        #      least pushed below the rename ``Project``.
        if not has_filter and not has_project:
            # Filter was pushed into Read - this is the optimal case
            pass
        elif not has_filter and has_project:
            pass
        elif has_filter and has_project:
            # For in-memory datasets, filter should at least push through projection
            assert plan_operator_comes_before(
                optimized_plan, Filter, Project
            ), "Filter should be pushed before Project after rebinding through rename chain"
        else:
            # Unexpected state - either filter or project but not both
            raise AssertionError(
                f"Unexpected optimization state: has_filter={has_filter}, has_project={has_project}"
            )


class TestPyArrowComputeUDFPushdown:
    """Tests for predicate pushdown of PyArrow-compute-backed UDF expressions.

    String namespace methods (str.match_regex, str.starts_with, etc.) and
    numeric helpers (ceil, abs, etc.) produce PyArrowComputeUDFExpr nodes
    that should be pushed into Read operators just like plain comparison
    expressions.
    """

    @pytest.fixture
    def parquet_ds(self, ray_start_regular_shared):
        return ray.data.read_parquet("example://iris.parquet")

    @pytest.mark.parametrize(
        "build_filter,equivalent_fn",
        [
            pytest.param(
                lambda: ~col("variety").str.match_regex("Set.*"),
                lambda r: not bool(re.search("Set.*", r["variety"])),
                id="negated_match_regex",
            ),
            pytest.param(
                lambda: col("variety").str.starts_with("Vir"),
                lambda r: r["variety"].startswith("Vir"),
                id="starts_with",
            ),
            pytest.param(
                lambda: col("variety").str.contains("set"),
                lambda r: "set" in r["variety"],
                id="contains",
            ),
        ],
    )
    def test_string_udf_pushdown_into_parquet(
        self, parquet_ds, iris, build_filter, equivalent_fn
    ):
        """String UDF predicates should be pushed into the Parquet reader."""
        ds = parquet_ds.filter(expr=build_filter())
        expected = ray.data.from_arrow(iris).filter(fn=equivalent_fn)
        assert rows_same(ds.to_pandas(), expected.to_pandas())

        optimized_plan = LogicalOptimizer().optimize(ds._logical_plan)
        assert not plan_has_operator(
            optimized_plan, Filter
        ), "PyArrow-compute UDF filter should be pushed into Read"

    def test_udf_combined_with_comparison_pushdown(self, parquet_ds, iris):
        """UDF predicate combined with comparison should both push down."""
        ds = parquet_ds.filter(
            expr=col("variety").str.starts_with("Vir") & (col("sepal.length") > 6.0)
        )
        expected = ray.data.from_arrow(iris).filter(
            fn=lambda r: r["variety"].startswith("Vir") and r["sepal.length"] > 6.0
        )
        assert rows_same(ds.to_pandas(), expected.to_pandas())

        optimized_plan = LogicalOptimizer().optimize(ds._logical_plan)
        assert not plan_has_operator(
            optimized_plan, Filter
        ), "Combined UDF + comparison filter should be pushed into Read"

    def test_chained_udf_filters_fuse_and_push(self, parquet_ds, iris):
        """Multiple UDF filters should fuse and push into Read."""
        ds = parquet_ds.filter(expr=col("variety").str.contains("set")).filter(
            expr=col("sepal.length") > 5.0
        )
        expected = ray.data.from_arrow(iris).filter(
            fn=lambda r: "set" in r["variety"] and r["sepal.length"] > 5.0
        )
        assert rows_same(ds.to_pandas(), expected.to_pandas())

        optimized_plan = LogicalOptimizer().optimize(ds._logical_plan)
        assert not plan_has_operator(
            optimized_plan, Filter
        ), "Chained UDF filters should fuse and push into Read"

    @pytest.mark.parametrize(
        "table,build_filter,equivalent_fn",
        [
            pytest.param(
                pa.table(
                    {
                        "tags": [[1, 2, 3], [4, 5], [6], [7, 8, 9, 10]],
                        "value": [10, 20, 30, 40],
                    }
                ),
                lambda: col("tags").list.len() > 2,
                lambda r: len(r["tags"]) > 2,
                id="list_len",
            ),
            pytest.param(
                pa.table(
                    {
                        "info": pa.array(
                            [
                                {"name": "Alice", "age": 30},
                                {"name": "Bob", "age": 25},
                                {"name": "Carol", "age": 35},
                                {"name": "Dave", "age": 20},
                            ],
                            type=pa.struct(
                                [
                                    pa.field("name", pa.string()),
                                    pa.field("age", pa.int64()),
                                ]
                            ),
                        ),
                        "id": [1, 2, 3, 4],
                    }
                ),
                lambda: col("info").struct.field("age") > 25,
                lambda r: r["info"]["age"] > 25,
                id="struct_field",
            ),
        ],
    )
    def test_complex_type_udf_pushdown(
        self, ray_start_regular_shared, tmp_path, table, build_filter, equivalent_fn
    ):
        """List/struct UDF predicates should be pushed into the Parquet reader."""
        path = str(tmp_path / "data.parquet")
        pq.write_table(table, path)

        ds = ray.data.read_parquet(path).filter(expr=build_filter())
        expected = ray.data.from_arrow(table).filter(fn=equivalent_fn)
        assert rows_same(ds.to_pandas(), expected.to_pandas())

        optimized_plan = LogicalOptimizer().optimize(ds._logical_plan)
        assert not plan_has_operator(
            optimized_plan, Filter
        ), "Complex-type UDF filter should be pushed into Read"


class TestPushIntoBranchesBehavior:
    """Tests for PUSH_INTO_BRANCHES behavior operators.

    Operator: Union
    Predicates are duplicated and pushed into each branch.
    """

    def test_simple_union_with_filter(self, ray_start_regular_shared):
        """Filter after union should push into both branches."""
        ds1 = ray.data.range(100, parallelism=2)
        ds2 = ray.data.range(100, parallelism=2)
        ds = ds1.union(ds2).filter(expr=col("id") >= 50)

        # Verify correctness: should have duplicates from both branches
        base = ray.data.range(100)
        expected = base.filter(expr=col("id") >= 50).union(
            base.filter(expr=col("id") >= 50)
        )
        assert rows_same(ds.to_pandas(), expected.to_pandas())

    def test_multiple_unions_with_filter(self, ray_start_regular_shared, iris):
        """Filter should push into all branches of multiple unions."""
        ds1 = ray.data.read_parquet("example://iris.parquet")
        ds2 = ray.data.read_parquet("example://iris.parquet")
        ds3 = ray.data.read_parquet("example://iris.parquet")
        ds = ds1.union(ds2).union(ds3).filter(expr=col("sepal.length") > 5.0)

        # Verify correctness: should have 3x the filtered results
        single_filtered = ray.data.from_arrow(iris).filter(
            expr=col("sepal.length") > 5.0
        )
        expected = single_filtered.union(single_filtered).union(single_filtered)
        assert rows_same(ds.to_pandas(), expected.to_pandas())

    def test_branch_filters_plus_union_filter(self, ray_start_regular_shared, iris):
        """Individual branch filters plus union filter should all push."""
        parquet_ds = ray.data.read_parquet("example://iris.parquet")
        ds1 = parquet_ds.filter(expr=col("sepal.width") > 2.0)
        ds2 = parquet_ds.filter(expr=col("sepal.width") > 2.0)
        ds = ds1.union(ds2).filter(expr=col("sepal.length") < 5.0)

        # Verify correctness: both filters applied
        expected_single = ray.data.from_arrow(iris).filter(
            expr=(col("sepal.width") > 2.0) & (col("sepal.length") < 5.0)
        )
        expected = expected_single.union(expected_single)
        assert rows_same(ds.to_pandas(), expected.to_pandas())


@pytest.fixture
def write_year_folders(tmp_path):
    """Write ``year=<y>/data.parquet`` holding ``x = 0..49`` for each year."""

    def write(years):
        for year in years:
            (tmp_path / f"year={year}").mkdir()
            pq.write_table(
                pa.table({"x": list(range(50))}),
                tmp_path / f"year={year}" / "data.parquet",
            )
        return tmp_path

    return write


def test_limit_over_partition_filter(ray_start_regular_shared, write_year_folders):
    """A limit under a partition filter must be correct *and* still stop early.

    Listing prunes on row-group statistics, which cannot see partition columns
    -- those live in the directory name, not the file. So listing counted all
    50 rows of whichever file completed first, stopped, and the reader then
    dropped that file, returning 0 rows whenever the first-listed file was not
    ``year=2020``. Which file completed first is decided by an unordered actor
    pool, so the query was nondeterministically wrong.

    The fix gives listing the same path-based pruning the reader uses, so it
    drops ``year=2019`` before reading its footer. Every row it counts towards
    the limit now belongs to a file the reader keeps.
    """
    root = write_year_folders((2019, 2020))

    ds = ray.data.read_parquet(str(root)).filter(expr=col("year") == "2020")

    optimized_plan = LogicalOptimizer().optimize(ds.limit(5)._logical_plan)
    list_files = get_operators_of_type(optimized_plan, ListFiles)
    assert len(list_files) == 1
    # The limit survives -- pruning is what makes stopping early sound.
    assert list_files[0].limit == 5
    assert list_files[0].partition_pruner is not None

    # Racy on master: it passed only when ``year=2020`` happened to land first.
    assert len(ds.take(5)) == 5


def test_limit_over_mixed_partition_filter(
    ray_start_regular_shared, write_year_folders
):
    """The reader drops the rows a pushed mixed filter rejects before the limit."""
    root = write_year_folders((2019, 2020))

    ds = ray.data.read_parquet(str(root)).filter(
        expr=(col("year") == "2021") | (col("x") >= 45)
    )

    rows = sorted((row["year"], row["x"]) for row in ds.limit(10).take_all())
    assert rows == [(year, x) for year in ("2019", "2020") for x in range(45, 50)]


@pytest.mark.parametrize("datasource_v2", [True], indirect=True)
def test_mixed_partition_filter_skips_ruled_out_folders(
    ray_start_regular_shared, write_year_folders, datasource_v2
):
    """Folders no branch of a mixed ``OR`` names are never opened."""
    root = write_year_folders((2019, 2020, 2021))
    ds = ray.data.read_parquet(str(root)).filter(
        expr=((col("year") == "2019") & (col("x") >= 45)) | (col("year") == "2020")
    )

    (list_files,) = get_operators_of_type(
        LogicalOptimizer().optimize(ds._logical_plan), ListFiles
    )
    pruner = list_files.partition_pruner
    assert pruner is not None
    # Listing drops year=2021 before reading any file in it.
    assert [
        pruner.should_include(str(root / f"year={year}" / "data.parquet"))
        for year in (2019, 2020, 2021)
    ] == [True, True, False]

    rows = sorted((row["year"], row["x"]) for row in ds.take_all())
    assert rows == [("2019", x) for x in range(45, 50)] + [
        ("2020", x) for x in range(50)
    ]


def test_limit_over_partition_filter_prunes_before_listing(
    ray_start_regular_shared, write_year_folders
):
    """Listing reads footers only for files the partition filter keeps.

    Without pruning, a correct answer costs a footer read for every file in the
    dataset, because the limit has to be abandoned to stay correct. The
    ``ListFiles`` output row count is one row per file whose footer was read.
    """
    root = write_year_folders(range(2000, 2020))

    ds = ray.data.read_parquet(str(root)).filter(expr=col("year") >= "2010")

    # 10 of 20 partitions match, and a limit of 5 is satisfied by the first
    # file, so listing should stop far short of even those 10.
    assert len(ds.limit(5).take_all()) == 5

    # Without a limit, pruning alone still keeps listing to the 10 matches.
    assert ds.count() == 500


def test_limit_over_partition_filter_without_partitioning_spec(
    ray_start_regular_shared, tmp_path
):
    """With no partitioning spec, listing cannot prune, so it must not stop early.

    This is the conservative branch: ``pushed_partition_pruner`` returns
    ``None`` and planning drops the limit rather than risk truncating listing
    to files the reader discards.
    """
    from ray.data._internal.datasource_v2.common.pushdown_utils import (
        derive_list_files_pushdown,
    )
    from ray.data._internal.datasource_v2.formats.parquet.parquet_scanner import (
        ParquetScanner,
    )

    pq.write_table(pa.table({"x": [1, 2, 3]}), tmp_path / "a.parquet")
    ds = ray.data.read_parquet(str(tmp_path))
    reads = get_operators_of_type(
        LogicalOptimizer().optimize(ds._logical_plan), ReadFiles
    )
    scanner = reads[0].scanner
    assert isinstance(scanner, ParquetScanner)

    # A partition predicate but no partitioning spec to evaluate it against.
    scanner = replace(scanner, partition_predicate=col("year") == "2020")
    scanner = replace(scanner, partitioning=None)
    scanner = scanner.push_limit(5)

    assert scanner.pushed_partition_pruner() is None
    pushdown = derive_list_files_pushdown(scanner)
    assert pushdown.limit is None
    assert pushdown.partition_pruner is None


def _write_q7_tables(tmp_path, partition_nation_by_name: bool):
    """A ``nation`` table and a (supplier nation, customer nation) fact table; only
    the FRANCE<->GERMANY pairs (volumes 10 and 20) satisfy q7's filter.
    """
    nations = ["FRANCE", "GERMANY", "JAPAN", "BRAZIL"]
    nation_table = pa.table(
        {"n_nationkey": list(range(len(nations))), "n_name": nations}
    )
    nation_path = tmp_path / "nation"
    if partition_nation_by_name:
        pq.write_to_dataset(
            nation_table, root_path=str(nation_path), partition_cols=["n_name"]
        )
    else:
        nation_path.mkdir()
        pq.write_table(nation_table, nation_path / "nation.parquet")
    trade_path = tmp_path / "trade.parquet"
    pq.write_table(
        pa.table(
            {
                "supp_nation": [0, 1, 0, 2, 1, 3],
                "cust_nation": [1, 0, 0, 1, 1, 3],
                "volume": [10, 20, 30, 40, 50, 60],
            }
        ),
        trade_path,
    )
    return nation_path, trade_path


@pytest.mark.parametrize("hive_partitioned", [False, True], ids=["plain", "hive"])
def test_disjunction_over_two_joined_scans_prunes_both_reads(
    ray_start_regular_shared, tmp_path, hive_partitioned
):
    """TPC-H q7 on Parquet reads behind renames (#66832): the OR stays above the
    join, each nation scan gets the derived predicate rebound to its own column
    (into partition pruning when hive-partitioned).
    """
    from ray.data._internal.logical.interfaces import (
        LogicalOperatorSupportsPredicatePushdown,
    )
    from ray.data.tests.test_util import assert_plans_structurally_equal

    nation_path, trade_path = _write_q7_tables(tmp_path, hive_partitioned)
    read_kwargs = {"partitioning": Partitioning("hive")} if hive_partitioned else {}

    supp_nation = ray.data.read_parquet(str(nation_path), **read_kwargs).rename_columns(
        {"n_nationkey": "supp_nation", "n_name": "supp_nation_name"}
    )
    cust_nation = ray.data.read_parquet(str(nation_path), **read_kwargs).rename_columns(
        {"n_nationkey": "cust_nation", "n_name": "cust_nation_name"}
    )
    join_kwargs = dict(
        join_type="inner",
        num_partitions=2,
        aggregator_ray_remote_args={"num_cpus": 0.01},
    )
    ds = (
        ray.data.read_parquet(str(trade_path))
        .join(supp_nation, on=("supp_nation",), **join_kwargs)
        .join(cust_nation, on=("cust_nation",), **join_kwargs)
    )
    predicate = (
        (col("supp_nation_name") == "FRANCE") & (col("cust_nation_name") == "GERMANY")
    ) | ((col("supp_nation_name") == "GERMANY") & (col("cust_nation_name") == "FRANCE"))
    ds = ds.filter(expr=predicate)

    plan = LogicalOptimizer().optimize(ds._logical_plan)
    assert_plans_structurally_equal(LogicalOptimizer().optimize(plan), plan)

    assert isinstance(plan.dag, Filter)
    assert plan.dag.predicate_expr.structurally_equals(predicate)

    reads = [
        op
        for op in plan.dag.post_order_iter()
        if isinstance(op, LogicalOperatorSupportsPredicatePushdown)
        and op.supports_predicate_pushdown()
    ]
    assert len(reads) == 3, plan.dag.dag_str
    # The branches come out in the original order, so the two sides are mirrored.
    derived_supp = (col("n_name") == "FRANCE") | (col("n_name") == "GERMANY")
    derived_cust = (col("n_name") == "GERMANY") | (col("n_name") == "FRANCE")
    pruned = [
        read
        for read in reads
        if read.get_current_predicate() is not None
        and (
            read.get_current_predicate().structurally_equals(derived_supp)
            or read.get_current_predicate().structurally_equals(derived_cust)
        )
    ]
    unpruned = [read for read in reads if read.get_current_predicate() is None]
    assert len(pruned) == 2 and len(unpruned) == 1, plan.dag.dag_str

    result = sorted(ds.to_pandas()["volume"].tolist())
    assert result == [10, 20]


if __name__ == "__main__":
    import sys

    sys.exit(pytest.main(["-v", __file__]))
