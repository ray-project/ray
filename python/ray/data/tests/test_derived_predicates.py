"""End-to-end tests for the derived-predicate rewrite.

The rewrite changes the filter Ray evaluates, so each case pins the rows
three ways: through the query with the original derived predicate (pushed
into the read), through the same query with the predicate rewritten by
hand, and against a wrap-arithmetic oracle computed in Python.
"""

import operator
from typing import Callable, List, Optional, Tuple

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import ray
from ray.data._internal.logical.interfaces import (
    LogicalOperatorSupportsPredicatePushdown,
)
from ray.data._internal.logical.operators import Filter
from ray.data._internal.logical.optimizers import LogicalOptimizer
from ray.data._internal.logical.rules.derived_predicates import DerivePredicates
from ray.data.expressions import Expr, col
from ray.data.tests.conftest import *  # noqa
from ray.tests.conftest import *  # noqa

_INT64_MAX = (1 << 63) - 1
_INT64_MIN = -(1 << 63)

# Values at the int64 wrap points, the comparison boundaries, and a null.
_INT_VALUES: List[Optional[int]] = [
    None,
    _INT64_MAX,  # x + 1 wraps past the max
    _INT64_MIN,  # x - 1 wraps past the min
    _INT64_MAX - 4,
    _INT64_MAX - 2,  # inside the wrapped range of (x + 5) >= INT64_MIN + 2
    _INT64_MIN + 4,
    -3,
    30998,
    30999,  # (x + 1) == 31000
    31000,  # the (x + 1) >= 31001 boundary
    31001,
    31004,
]

_STR_VALUES: List[Optional[str]] = [
    None,
    "s0030",
    "s0031",
    "s0031z",
    "s0031\U0010ffff",
    "s0032",
    "a",
    "a\U0010ffff",
    "a\U0010ffffz",
    "b",
    "\ud7ff",  # just below the surrogate range
    "\ud7ff\ud7ff",
    "\ue000",  # just above the surrogate range
]


def _wrap64(value: int) -> int:
    """Ray's int64 wrap: the signed residue of the sum."""
    return ((value + (1 << 63)) % (1 << 64)) - (1 << 63)


def _keeps_if_add(
    op: Callable[[int, int], bool], offset: int, target: int
) -> Callable[[Optional[int]], bool]:
    def oracle(value: Optional[int]) -> bool:
        if value is None:
            return False
        return op(_wrap64(value + offset), target)

    return oracle


def _keeps_if_not(
    oracle: Callable[[Optional[int]], bool],
) -> Callable[[Optional[int]], bool]:
    # NOT of a null comparison is null, so nulls stay dropped either way.
    return lambda value: value is not None and not oracle(value)


_INT_CASES: List[Tuple[Expr, Expr, Callable[[Optional[int]], bool]]] = [
    (
        (col("x") + 1) >= 31001,
        (col("x") >= 31000) & (col("x") <= 9223372036854775806),
        _keeps_if_add(operator.ge, 1, 31001),
    ),
    (
        31001 <= (col("x") + 1),
        (col("x") >= 31000) & (col("x") <= 9223372036854775806),
        _keeps_if_add(operator.ge, 1, 31001),
    ),
    (
        (col("x") + 1) == 31000,
        (col("x") >= 30999) & (col("x") <= 30999),
        _keeps_if_add(operator.eq, 1, 31000),
    ),
    (
        (col("x") - 1) <= _INT64_MIN + 3,
        (col("x") >= _INT64_MIN + 1) & (col("x") <= _INT64_MIN + 4),
        _keeps_if_add(operator.le, -1, _INT64_MIN + 3),
    ),
    (
        (col("x") + 5) >= _INT64_MIN + 2,
        ((col("x") >= _INT64_MIN) & (col("x") <= _INT64_MAX - 5))
        | (col("x") >= _INT64_MAX - 2),
        _keeps_if_add(operator.ge, 5, _INT64_MIN + 2),
    ),
    (
        (col("x") + 2) != 30999,
        (col("x") < 30997) | (col("x") > 30997),
        _keeps_if_add(operator.ne, 2, 30999),
    ),
    (
        ~((col("x") + 1) >= 31001),
        ~((col("x") >= 31000) & (col("x") <= 9223372036854775806)),
        _keeps_if_not(_keeps_if_add(operator.ge, 1, 31001)),
    ),
    (
        ((col("x") + 1) >= 31001) | (col("x") < -2),
        ((col("x") >= 31000) & (col("x") <= 9223372036854775806)) | (col("x") < -2),
        lambda v: _keeps_if_add(operator.ge, 1, 31001)(v) or (v is not None and v < -2),
    ),
]

_INT_IDS = [
    "add_ge",
    "add_ge_mirrored",
    "add_eq",
    "sub_le_wrap",
    "add_ge_two_ranges",
    "add_ne",
    "not_add_ge",
    "or_add_ge",
]


def _keeps_prefix(prefix: str) -> Callable[[Optional[str]], bool]:
    return lambda value: value is not None and value.startswith(prefix)


_STR_CASES: List[Tuple[Expr, Expr, Callable[[Optional[str]], bool]]] = [
    (
        col("s").str.starts_with("s0031"),
        (col("s") >= "s0031") & (col("s") < "s0032"),
        _keeps_prefix("s0031"),
    ),
    (
        col("s").str.starts_with("a\U0010ffff"),
        (col("s") >= "a\U0010ffff") & (col("s") < "b"),
        _keeps_prefix("a\U0010ffff"),
    ),
    (
        col("s").str.starts_with("\ud7ff"),
        (col("s") >= "\ud7ff") & (col("s") < "\ue000"),
        _keeps_prefix("\ud7ff"),
    ),
    (
        ~col("s").str.starts_with("s0031"),
        ~((col("s") >= "s0031") & (col("s") < "s0032")),
        lambda v: v is not None and not v.startswith("s0031"),
    ),
]

_STR_IDS = [
    "prefix",
    "prefix_max_codepoint",
    "prefix_surrogate_jump",
    "not_prefix",
]


@pytest.mark.parametrize("use_datasource_v2", [True, False], ids=["v2", "v1"])
@pytest.mark.parametrize("predicate,rewritten,oracle", _INT_CASES, ids=_INT_IDS)
def test_derived_int_filter_matches_original(
    ray_start_regular_shared,
    tmp_path,
    monkeypatch,
    use_datasource_v2,
    predicate,
    rewritten,
    oracle,
):
    """The rewritten filter keeps the original's rows: pushed, in memory, by hand."""
    path = str(tmp_path / "data.parquet")
    pq.write_table(
        pa.table(
            {
                "id": list(range(len(_INT_VALUES))),
                "x": pa.array(_INT_VALUES, pa.int64()),
            }
        ),
        path,
    )
    monkeypatch.setattr(
        ray.data.DataContext.get_current(), "use_datasource_v2", use_datasource_v2
    )
    expected = [i for i, v in enumerate(_INT_VALUES) if oracle(v)]

    ds = ray.data.read_parquet(path)
    pushed = sorted(row["id"] for row in ds.filter(expr=predicate).take_all())
    by_hand = sorted(row["id"] for row in ds.filter(expr=rewritten).take_all())
    in_memory = sorted(
        row["id"] for row in ds.materialize().filter(expr=predicate).take_all()
    )

    assert pushed == expected
    assert by_hand == expected
    assert in_memory == expected


@pytest.mark.parametrize("use_datasource_v2", [True, False], ids=["v2", "v1"])
@pytest.mark.parametrize("predicate,rewritten,oracle", _STR_CASES, ids=_STR_IDS)
def test_derived_string_filter_matches_original(
    ray_start_regular_shared,
    tmp_path,
    monkeypatch,
    use_datasource_v2,
    predicate,
    rewritten,
    oracle,
):
    """The prefix range keeps the original's rows, across the prefix boundaries."""
    path = str(tmp_path / "data.parquet")
    pq.write_table(
        pa.table(
            {
                "id": list(range(len(_STR_VALUES))),
                "s": pa.array(_STR_VALUES, pa.string()),
            }
        ),
        path,
    )
    monkeypatch.setattr(
        ray.data.DataContext.get_current(), "use_datasource_v2", use_datasource_v2
    )
    expected = [i for i, v in enumerate(_STR_VALUES) if oracle(v)]

    ds = ray.data.read_parquet(path)
    pushed = sorted(row["id"] for row in ds.filter(expr=predicate).take_all())
    by_hand = sorted(row["id"] for row in ds.filter(expr=rewritten).take_all())

    assert pushed == expected
    assert by_hand == expected


def test_rewrite_shape_and_pushdown(ray_start_regular_shared, tmp_path):
    """The leaf becomes the two plain comparisons, which reach the reader."""
    path = str(tmp_path / "data.parquet")
    pq.write_table(pa.table({"x": [31000]}), path)
    ds = ray.data.read_parquet(path).filter(expr=(col("x") + 1) >= 31001)

    rewritten = DerivePredicates().apply(ds._logical_plan)
    expected = (col("x") >= 31000) & (col("x") <= 9223372036854775806)
    filter_op = rewritten.dag
    assert isinstance(filter_op, Filter)
    predicate = filter_op.predicate_expr
    assert predicate is not None
    assert predicate.structurally_equals(expected)

    optimized = LogicalOptimizer().optimize(ds._logical_plan)
    reads = [
        op
        for op in optimized.dag.post_order_iter()
        if isinstance(op, LogicalOperatorSupportsPredicatePushdown)
        and op.supports_predicate_pushdown()
    ]
    assert len(reads) == 1, optimized.dag.dag_str
    current = reads[0].get_current_predicate()
    assert current is not None
    assert current.structurally_equals(expected)


def _listed_files(ds) -> int:
    """Files the listing kept: one ListFiles output row per file."""
    node = ds._raw_stats()
    listed = 0
    while node:
        for name, blocks in node.metadata.items():
            if name == "ListFiles":
                listed += sum(block.num_rows for block in blocks)
        node = node.parents[0] if node.parents else None
    return listed


def test_derived_filter_reads_fewer_files(
    ray_start_regular_shared, tmp_path, monkeypatch
):
    """A derived filter on disjoint files reads only the files it can match.

    Each file holds a disjoint x range, so the rewritten comparisons drop
    the other files at listing: the filtered query keeps 3 of the 8 files,
    while the unfiltered one over the same files lists all 8.
    """
    monkeypatch.setattr(ray.data.DataContext.get_current(), "use_datasource_v2", True)
    for i in range(8):
        pq.write_table(
            pa.table({"x": list(range(i * 1000, i * 1000 + 10))}),
            tmp_path / f"f{i}.parquet",
        )

    ds = ray.data.read_parquet(str(tmp_path))
    matched = ds.filter(expr=(col("x") + 1) >= 5001).materialize()

    assert sorted(row["x"] for row in matched.take_all()) == (
        list(range(5000, 5010)) + list(range(6000, 6010)) + list(range(7000, 7010))
    )
    assert _listed_files(matched) == 3
    assert _listed_files(ds.materialize()) == 8


if __name__ == "__main__":
    import sys

    sys.exit(pytest.main(["-v", __file__]))
