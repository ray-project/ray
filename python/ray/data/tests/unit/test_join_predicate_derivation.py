from dataclasses import dataclass
from types import SimpleNamespace
from typing import Optional, Tuple, cast
from unittest.mock import Mock

import numpy as np
import pyarrow as pa
import pytest

from ray.data._internal.logical.interfaces import LogicalOperator
from ray.data._internal.logical.operators import Filter, Join, JoinSide, JoinType
from ray.data._internal.logical.rules.predicate_pushdown import PredicatePushdown
from ray.data.expressions import Expr, col, lit

# Left input produces ``a`` and ``b``; right input produces ``x`` and ``y``.
LEFT_COLUMNS = {"a": "a", "b": "b"}
RIGHT_COLUMNS = {"x": "x", "y": "y"}


@dataclass
class DerivationTestCase:
    """Test case for one-sided predicate derivation."""

    predicate: Expr
    expected_left: Optional[Expr]
    expected_right: Optional[Expr]
    description: str
    # ``(can push left, can push right)``, as the join type allows.
    allowed_sides: Tuple[bool, bool] = (True, True)


a, b, x, y = col("a"), col("b"), col("x"), col("y")

# fmt: off
TEST_CASES = [
    # ====================================================================
    # Predicates one side evaluates as is come back unchanged
    # ====================================================================
    DerivationTestCase(
        predicate=a == 1,
        expected_left=a == 1,
        expected_right=None,
        description="Left-only comparison",
    ),
    DerivationTestCase(
        predicate=x == 1,
        expected_left=None,
        expected_right=x == 1,
        description="Right-only comparison",
    ),
    DerivationTestCase(
        predicate=(a == 1) | (b == 2),
        expected_left=(a == 1) | (b == 2),
        expected_right=None,
        description="Left-only OR is accepted whole, not weakened",
    ),
    DerivationTestCase(
        predicate=a.is_null() & x.is_null(),
        expected_left=a.is_null(),
        expected_right=x.is_null(),
        description="Non-comparison leaves are accepted whole or not at all",
    ),
    # ====================================================================
    # AND keeps the conjuncts a side can use
    # ====================================================================
    DerivationTestCase(
        predicate=(a == 1) & (x == 1),
        expected_left=a == 1,
        expected_right=x == 1,
        description="AND splits per side",
    ),
    DerivationTestCase(
        predicate=(x == 1) & (y == 2),
        expected_left=None,
        expected_right=(x == 1) & (y == 2),
        description="AND with nothing for a side yields None, not an empty AND",
    ),
    DerivationTestCase(
        predicate=((a == 1) | (x == 1)) & (b == 2),
        expected_left=b == 2,
        expected_right=None,
        description="AND keeps the derivable conjunct when the OR yields nothing",
    ),
    # ====================================================================
    # OR needs every branch to yield something for the side
    # ====================================================================
    DerivationTestCase(
        predicate=((a == 1) & (x == 1)) | ((a == 2) & (x == 2)),
        expected_left=(a == 1) | (a == 2),
        expected_right=(x == 1) | (x == 2),
        description="OR of two-sided ANDs weakens per side (TPC-H q7 shape)",
    ),
    DerivationTestCase(
        predicate=((a == 1) & (x == 1)) | (x == 2),
        expected_left=None,
        expected_right=(x == 1) | (x == 2),
        description="OR branch with nothing for a side blocks that side",
    ),
    DerivationTestCase(
        predicate=a.is_null() | x.is_null(),
        expected_left=None,
        expected_right=None,
        description="OR over leaves of different sides derives nothing",
    ),
    DerivationTestCase(
        predicate=((a == 1) & (x == 1)) | ((a == 1) & (x == 2)),
        expected_left=a == 1,
        expected_right=(x == 1) | (x == 2),
        description="Identical OR branches collapse",
    ),
    DerivationTestCase(
        predicate=(((a == 1) & (x == 1)) | ((b == 1) & (y == 1))) & ((a == 3) | (x == 3)),
        expected_left=(a == 1) | (b == 1),
        expected_right=(x == 1) | (y == 1),
        description="Nested AND / OR / AND",
    ),
    # ====================================================================
    # Anything else is not weakened
    # ====================================================================
    DerivationTestCase(
        predicate=~((a == 1) & (x == 1)),
        expected_left=None,
        expected_right=None,
        description="NOT over a two-sided predicate",
    ),
    # ====================================================================
    # The join type decides which sides may be filtered early
    # ====================================================================
    DerivationTestCase(
        predicate=(a == 1) & (x == 1),
        expected_left=None,
        expected_right=x == 1,
        description="Protected side derives nothing from an AND",
        allowed_sides=(False, True),
    ),
    DerivationTestCase(
        predicate=((a == 1) & (x == 1)) | ((a == 2) & (x == 2)),
        expected_left=None,
        expected_right=(x == 1) | (x == 2),
        description="Protected side derives nothing from an OR",
        allowed_sides=(False, True),
    ),
]
# fmt: on


def _assert_predicate_matches(
    actual: Optional[Expr], expected: Optional[Expr], side: str, description: str
):
    if expected is None:
        assert (
            actual is None
        ), f"{description}: expected nothing for {side}, got {actual}"
    else:
        assert actual is not None, f"{description}: expected {expected} for {side}"
        assert actual.structurally_equals(
            expected
        ), f"{description}: {side} got {actual}, expected {expected}"


@pytest.mark.parametrize("test_case", TEST_CASES, ids=lambda tc: tc.description)
def test_derive_one_sided_predicate(test_case: DerivationTestCase):
    # Only ``allows_predicate_pushdown_to`` is consulted on the join.
    allowed = test_case.allowed_sides
    join = cast(
        Join, SimpleNamespace(allows_predicate_pushdown_to=lambda s: allowed[s.value])
    )
    output_to_input_by_side = (LEFT_COLUMNS, RIGHT_COLUMNS)

    for side, expected in (
        (JoinSide.LEFT, test_case.expected_left),
        (JoinSide.RIGHT, test_case.expected_right),
    ):
        actual = PredicatePushdown._derive_one_sided_predicate(
            test_case.predicate, join, output_to_input_by_side, side
        )
        _assert_predicate_matches(actual, expected, side.name, test_case.description)


@pytest.mark.parametrize(
    "predicate,expected",
    [
        (a == 1, x == 1),
        (lit(1) == a, x == 1),
        (a == np.int32(3), x == np.int32(3)),
        (lit(np.int64(-128)) == a, x == np.int64(-128)),
        (a == np.uint64(127), x == np.uint64(127)),
        (a == np.uint64(128), None),
        (a == np.int16(-129), None),
        (a == np.bool_(True), None),
        (a == np.timedelta64(1, "D"), None),
        (a == -128, x == -128),
        (a == 127, x == 127),
        (a == 128, None),
        (a == -129, None),
        (a == lit(True), None),
        (a == 1.0, None),
        (a == lit(None), None),
        (a > 1, None),
        (a == b, None),
        (b == 1, None),
        (x == 1, None),
        ((a + 1) == 2, None),
        ((a == 1) | (b == 2), None),
    ],
)
def test_infer_join_key_predicate(predicate, expected):
    join = _asymmetric_join()
    actual = PredicatePushdown._infer_join_key_predicates(
        join, (LEFT_COLUMNS, RIGHT_COLUMNS), [predicate]
    )
    if expected is None:
        assert not actual
    else:
        assert len(actual) == 1 and actual[0].structurally_equals(expected)


def _asymmetric_join(dtype=pa.int8(), **kwargs):
    left = pa.schema([("a", dtype), ("b", dtype)])
    right = pa.schema([("x", dtype), ("y", dtype)])
    return Join(
        left_input_op=Mock(spec=LogicalOperator, infer_schema=lambda: left),
        right_input_op=Mock(spec=LogicalOperator, infer_schema=lambda: right),
        join_type=kwargs.pop("join_type", JoinType.INNER),
        left_key_columns=kwargs.pop("left_key_columns", ("a",)),
        right_key_columns=kwargs.pop("right_key_columns", ("x",)),
        num_partitions=2,
        **kwargs,
    )


@pytest.mark.parametrize(
    "kwargs",
    [
        *({"join_type": t} for t in JoinType if t != JoinType.INNER),
        {"dtype": pa.float64()},
        {"dtype": pa.string()},
        {"dtype": pa.uint64()},
        {"condition": b == y},
        {"left_condition_key_columns": ("b",), "right_condition_key_columns": ("y",)},
        {"left_key_columns": ("a", "b"), "right_key_columns": ("x", "y")},
    ],
)
def test_skip_unsupported_join_key_inference(kwargs):
    assert not PredicatePushdown._infer_join_key_predicates(
        _asymmetric_join(**kwargs), (LEFT_COLUMNS, RIGHT_COLUMNS), [a == 1]
    )


@pytest.mark.parametrize("schema", [None, pa.schema([("x", pa.int16())])])
def test_skip_unknown_or_mismatched_key_types(schema):
    join = _asymmetric_join()
    join.input_dependencies[1].infer_schema = lambda: schema
    assert not PredicatePushdown._infer_join_key_predicates(
        join, (LEFT_COLUMNS, RIGHT_COLUMNS), [a == 1]
    )


def test_skip_ambiguous_output_key():
    assert not PredicatePushdown._infer_join_key_predicates(
        _asymmetric_join(), (LEFT_COLUMNS, {"a": "x"}), [a == 1]
    )


@pytest.mark.parametrize(
    "existing,options",
    [(x == 1, {}), (y == 2, {"ray_remote_args": {"num_cpus": 0.5}})],
)
def test_join_key_inference_preserves_right_filter(existing, options):
    join = _asymmetric_join()
    left, right = join.input_dependencies
    filtered = Filter(predicate_expr=existing, input_dependencies=[right], **options)
    join = join._with_new_input_dependencies([left, filtered])
    op = Filter(predicate_expr=a == 1, input_dependencies=[join])
    result = PredicatePushdown._push_filter_through_conditionally(op, join)
    assert result.input_dependencies[1] is filtered


def test_join_key_inference_adds_only_the_key_conjunct():
    join = _asymmetric_join()
    predicate = (a == 1) & (y > 2) & (b > y)
    op = Filter(predicate_expr=predicate, input_dependencies=[join])
    result = PredicatePushdown._push_filter_through_conditionally(op, join)
    assert result.predicate_expr.structurally_equals(b > y)
    left, right = result.input_dependencies[0].input_dependencies
    assert left.predicate_expr.structurally_equals(a == 1)
    assert right.predicate_expr.structurally_equals((y > 2) & (x == 1))


if __name__ == "__main__":
    import sys

    sys.exit(pytest.main(["-v", __file__]))
