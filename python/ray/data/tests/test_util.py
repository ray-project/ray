import pathlib
import sys
from typing import Any, Dict, List, Optional, Type

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.fs as pa_fs
import pytest
from typing_extensions import Hashable

import ray
from ray._common.retry import matches_error
from ray.data._internal.datasource.parquet_datasource import ParquetDatasource
from ray.data._internal.execution.interfaces import ExecutionResources
from ray.data._internal.execution.util import merge_label_selector
from ray.data._internal.logical.interfaces import LogicalPlan
from ray.data._internal.logical.interfaces.logical_operator import LogicalOperator
from ray.data._internal.logical.operators import Read
from ray.data._internal.memory_tracing import (
    leak_report,
    trace_allocation,
    trace_deallocation,
)
from ray.data._internal.planner.exchange.sort_task_spec import SortKey
from ray.data._internal.remote_fn import _make_hashable, cached_remote_fn
from ray.data._internal.usage.util import (
    _recorded_operators,
    _recorded_operators_lock,
)
from ray.data._internal.util import (
    NULL_SENTINEL,
    RetryingPyFileSystem,
    filesystem_for_sized_opens,
    find_insertion_index,
    find_partition_index,
    get_max_task_capacity,
    infer_compression,
    iterate_with_retry,
    merge_resources_to_ray_remote_args,
    rows_same,
    unify_block_metadata_schema,
)
from ray.data.tests.conftest import *  # noqa: F401, F403


def _check_usage_record(op_names: List[str], clear_after_check: Optional[bool] = True):
    """Check if operators with given names in `op_names` have been used.
    If `clear_after_check` is True, we clear the list of recorded operators
    (so that subsequent checks do not use existing records of operator usage)."""
    for op_name in op_names:
        assert op_name not in ("Unknown", "ReadCustom", "WriteCustom"), op_name
        with _recorded_operators_lock:
            assert _recorded_operators.get(op_name, 0) > 0, (
                op_name,
                _recorded_operators,
            )
    if clear_after_check:
        with _recorded_operators_lock:
            _recorded_operators.clear()


# Utilities for structural logical plan inspection
# These provide type-safe alternatives to string-based plan matching


def assert_plans_structurally_equal(actual: LogicalPlan, expected: LogicalPlan) -> None:
    """Assert the same operators in post order with structurally equal Filter and
    read predicates (``dag_str`` omits scanner predicates and truncates).
    """
    from ray.data._internal.logical.interfaces import (
        LogicalOperatorSupportsPredicatePushdown,
    )
    from ray.data._internal.logical.operators import Filter

    actual_ops = list(actual.dag.post_order_iter())
    expected_ops = list(expected.dag.post_order_iter())
    assert len(actual_ops) == len(expected_ops), (
        f"Different number of operators:\n{actual.dag.dag_str}\n"
        f"{expected.dag.dag_str}"
    )
    for actual_op, expected_op in zip(actual_ops, expected_ops):
        assert type(actual_op) is type(expected_op) and (
            actual_op.name == expected_op.name
        ), f"{actual_op} != {expected_op}"
        if isinstance(actual_op, Filter) and actual_op.predicate_expr is not None:
            assert expected_op.predicate_expr is not None
            assert actual_op.predicate_expr.structurally_equals(
                expected_op.predicate_expr
            ), f"{actual_op.predicate_expr!r} != {expected_op.predicate_expr!r}"
        if (
            isinstance(actual_op, LogicalOperatorSupportsPredicatePushdown)
            and actual_op.supports_predicate_pushdown()
        ):
            actual_pred = actual_op.get_current_predicate()
            expected_pred = expected_op.get_current_predicate()
            if actual_pred is None or expected_pred is None:
                assert (
                    actual_pred is None and expected_pred is None
                ), f"{actual_pred!r} != {expected_pred!r}"
            else:
                assert actual_pred.structurally_equals(
                    expected_pred
                ), f"{actual_pred!r} != {expected_pred!r}"


def plan_has_operator(plan: LogicalPlan, op_type: Type[LogicalOperator]) -> bool:
    """Check if plan contains at least one operator of given type.

    Args:
        plan: The logical plan to inspect
        op_type: The operator type to search for

    Returns:
        True if at least one operator of the given type exists in the plan
    """
    return any(isinstance(op, op_type) for op in plan.dag.post_order_iter())


def plan_operator_comes_before(
    plan: LogicalPlan,
    first_type: Type[LogicalOperator],
    second_type: Type[LogicalOperator],
) -> bool:
    """Check if any operator of first_type comes before any operator of second_type.

    Args:
        plan: The logical plan to inspect
        first_type: The operator type that should come first
        second_type: The operator type that should come second

    Returns:
        True if at least one operator of first_type appears before at least one
        operator of second_type in post-order traversal, False otherwise.
    """
    operators = list(plan.dag.post_order_iter())
    first_indices = [i for i, op in enumerate(operators) if isinstance(op, first_type)]
    second_indices = [
        i for i, op in enumerate(operators) if isinstance(op, second_type)
    ]

    if not first_indices or not second_indices:
        return False

    # Check if the earliest first_type comes before the earliest second_type
    return min(first_indices) < min(second_indices)


def get_operators_of_type(
    plan: LogicalPlan, op_type: Type[LogicalOperator]
) -> List[LogicalOperator]:
    """Get all operators of a specific type from the plan.

    Args:
        plan: The logical plan to inspect
        op_type: The operator type to search for

    Returns:
        List of all operators of the given type in post-order traversal
    """
    return [op for op in plan.dag.post_order_iter() if isinstance(op, op_type)]


def get_operator_types(plan: LogicalPlan) -> List[str]:
    """Get list of operator type names in post-order traversal.

    Args:
        plan: The logical plan to inspect

    Returns:
        List of operator class names in the order they appear in post-order traversal
    """
    return [type(op).__name__ for op in plan.dag.post_order_iter()]


def test_cached_remote_fn():
    def foo():
        pass

    cpu_only_foo = cached_remote_fn(foo, num_cpus=1)
    cached_cpu_only_foo = cached_remote_fn(foo, num_cpus=1)

    assert cpu_only_foo == cached_cpu_only_foo

    gpu_only_foo = cached_remote_fn(foo, num_gpus=1)

    assert cpu_only_foo != gpu_only_foo


def test_null_sentinel():
    """Check that NULL_SENTINEL sorts greater than any other value."""

    assert NULL_SENTINEL != NULL_SENTINEL
    assert NULL_SENTINEL < NULL_SENTINEL
    assert NULL_SENTINEL <= NULL_SENTINEL
    assert not NULL_SENTINEL > NULL_SENTINEL
    assert not NULL_SENTINEL >= NULL_SENTINEL

    # With NoneType
    assert None > NULL_SENTINEL
    assert None >= NULL_SENTINEL
    assert NULL_SENTINEL < None
    assert NULL_SENTINEL <= None
    assert NULL_SENTINEL != None  # noqa: E711

    # With np.nan
    assert np.nan > NULL_SENTINEL
    assert np.nan >= NULL_SENTINEL
    assert NULL_SENTINEL < np.nan
    assert NULL_SENTINEL <= np.nan
    assert NULL_SENTINEL != np.nan

    # Rest
    assert NULL_SENTINEL > 1000
    assert NULL_SENTINEL > "abc"
    assert NULL_SENTINEL != 1000
    assert NULL_SENTINEL != "abc"
    assert not NULL_SENTINEL < 1000
    assert not NULL_SENTINEL < "abc"
    assert not NULL_SENTINEL <= 1000
    assert not NULL_SENTINEL <= "abc"
    assert NULL_SENTINEL >= 1000
    assert NULL_SENTINEL >= "abc"


def test_make_hashable():
    valid_args = {
        "int": 0,
        "float": 1.2,
        "str": "foo",
        "dict": {
            0: 0,
            1.2: 1.2,
        },
        "list": list(range(10)),
        "tuple": tuple(range(3)),
        "type": Hashable,
    }

    hashable_args = _make_hashable(valid_args)

    assert hash(hashable_args) == hash(
        (
            ("dict", ((0, 0), (1.2, 1.2))),
            ("float", 1.2),
            ("int", 0),
            ("list", (0, 1, 2, 3, 4, 5, 6, 7, 8, 9)),
            ("str", "foo"),
            ("tuple", (0, 1, 2)),
            ("type", Hashable),
        )
    )

    # Invalid case # 1: can't mix up key types
    invalid_args = {0: 1, "bar": "baz"}

    with pytest.raises(TypeError) as exc_info:
        _make_hashable(invalid_args)

    assert (
        str(exc_info.value) == "'<' not supported between instances of 'str' and 'int'"
    )


@pytest.mark.parametrize("enabled", [False, True])
def test_memory_tracing(enabled):
    ctx = ray.data.context.DataContext.get_current()
    ctx.trace_allocations = enabled
    ref1 = ray.put(np.zeros(1024 * 1024))
    ref2 = ray.put(np.zeros(1024 * 1024))
    ref3 = ray.put(np.zeros(1024 * 1024))
    trace_allocation(ref1, "test1")
    trace_allocation(ref2, "test2")
    trace_allocation(ref3, "test5")
    trace_deallocation(ref1, "test3")
    trace_deallocation(ref2, "test4")
    # Objects are no longer eagerly freed; both remain retrievable. The
    # deallocation is only recorded for the leak report.
    ray.get(ref1)
    ray.get(ref2)
    report = leak_report()
    print(report)

    if enabled:
        # ref3 (test5) was never deallocated, so it's reported as leaked.
        assert "Leaked object, created at test5" in report, report
        # ref1/ref2 were deallocated, so they're reported as freed (not leaked).
        assert "Leaked object, created at test1" not in report, report
        assert "Freed object from test1 at test3" in report, report
        assert "Freed object from test2 at test4" in report, report
    else:
        assert "test1" not in report, report
        assert "test2" not in report, report
        assert "test3" not in report, report
        assert "test4" not in report, report
        assert "test5" not in report, report


def get_parquet_read_logical_op(
    ray_remote_args: Optional[Dict[str, Any]] = None,
    **read_kwargs,
) -> Read:
    datasource = ParquetDatasource(paths="example://iris.parquet")
    if "parallelism" not in read_kwargs:
        read_kwargs["parallelism"] = 10
    read_op = Read(
        datasource=datasource,
        datasource_or_legacy_reader=datasource,
        ray_remote_args=ray_remote_args,
        **read_kwargs,
    )
    return read_op


@ray.remote(num_cpus=0)
class ConcurrencyCounter:
    def __init__(self):
        self.concurrency = 0
        self.max_concurrency = 0

    def inc(self):
        self.concurrency += 1
        if self.concurrency > self.max_concurrency:
            self.max_concurrency = self.concurrency
        return self.concurrency

    def decr(self):
        self.concurrency -= 1
        return self.concurrency

    def get_max_concurrency(self):
        return self.max_concurrency


def test_iterate_with_retry():
    has_raised_error = False

    class MockIterable:
        """Iterate over the numbers 0, 1, 2, and raise an error on the first iteration
        attempt.
        """

        def __init__(self, fail_at_index=3):
            self._index = -1
            self._fail_at_index = fail_at_index

        def __iter__(self):
            return self

        def __next__(self):
            self._index += 1

            if self._index >= 10:
                raise StopIteration

            nonlocal has_raised_error
            if self._index == self._fail_at_index and not has_raised_error:
                has_raised_error = True
                raise RuntimeError("Transient error")

            return self._index

    expected = list(range(10))
    assert list(iterate_with_retry(MockIterable, description="get item")) == expected

    has_raised_error = False
    assert (
        list(iterate_with_retry(MockIterable, description="get item", max_attempts=2))
        == expected
    )


def test_iterate_with_retry_unwrap_cause():
    """unwrap_cause=True makes `match` patterns search e.__cause__ as well."""
    attempts = 0

    class MockIterable:
        def __init__(self):
            nonlocal attempts
            attempts += 1

        def __iter__(self):
            return self

        def __next__(self):
            try:
                raise RuntimeError("transient inner")
            except RuntimeError as inner:
                raise ValueError("outer wrapper") from inner

    # unwrap_cause=True: pattern matches the cause → all attempts consumed.
    attempts = 0
    with pytest.raises(ValueError, match="outer wrapper"):
        list(
            iterate_with_retry(
                MockIterable,
                description="get item",
                match=["transient inner"],
                max_attempts=2,
                unwrap_cause=True,
            )
        )
    assert attempts == 2

    # unwrap_cause=False: cause invisible → not retryable → only one attempt.
    attempts = 0
    with pytest.raises(ValueError, match="outer wrapper"):
        list(
            iterate_with_retry(
                MockIterable,
                description="get item",
                match=["transient inner"],
                max_attempts=2,
                unwrap_cause=False,
            )
        )
    assert attempts == 1


@pytest.mark.skipif(sys.version_info < (3, 11), reason="add_note is Python 3.11+")
@pytest.mark.parametrize("retryable", [False, True])
def test_iterate_with_retry_annotates_s3_permissions(monkeypatch, retryable):
    monkeypatch.setattr("time.sleep", lambda _: None)
    monkeypatch.setattr("random.random", lambda: 1)

    attempts = 0

    class MockIterable:
        def __init__(self):
            nonlocal attempts
            attempts += 1

        def __iter__(self):
            return self

        def __next__(self):
            raise OSError(
                "When testing for existence of bucket 'my-bucket': "
                "AWS Error ACCESS_DENIED during HeadBucket operation: No response body."
            )

    max_attempts = 3
    with pytest.raises(OSError) as exc_info:
        list(
            iterate_with_retry(
                MockIterable,
                description="get file info for ['data/file.parquet']",
                match=["ACCESS_DENIED"] if retryable else ["SLOW_DOWN"],
                max_attempts=max_attempts,
            )
        )

    if retryable:
        assert attempts == 3
        retry_line = (
            "Failed to get file info for ['data/file.parquet'] after 3/3 "
            "attempts (total backoff 6.0s)."
        )
    else:
        assert attempts == 1
        retry_line = (
            "Failed to get file info for ['data/file.parquet'] after 1/3 "
            "attempts (total backoff 0.0s)."
        )
    assert str(exc_info.value) == (
        "When testing for existence of bucket 'my-bucket': "
        "AWS Error ACCESS_DENIED during HeadBucket operation: No response body."
    )
    assert exc_info.value.__notes__ == [
        f"{retry_line}\n"
        "This looks like an AWS S3 permissions error. Make sure your "
        "credentials have the correct permissions. If this problem persists, "
        "try refreshing your credentials, or use s3fs with boto3 (pass "
        "`filesystem=s3fs.S3FileSystem()` to the read/write API).\n"
        "To change retry attempts, backoff, or which errors are retried, "
        "configure `ray.data.DataContext.get_current()` (`retried_io_errors` "
        "for I/O; `retried_map_errors` and `max_map_retries` for any task) "
        "if you believe this to be transient."
    ]


@pytest.mark.parametrize(
    "make_exc",
    [
        lambda: ValueError("boom"),
        # The third positional arg of an OSError is the filename.
        lambda: OSError(2, "No such file or directory"),
        # The constructor only accepts an ActorDiedErrorContext.
        lambda: ray.exceptions.ActorDiedError(),
    ],
)
def test_iterate_with_retry_raises_picklable_exception(make_exc):
    # A task's exception is pickled and rebuilt in the driver, so the retry
    # context must not change how the exception unpickles.
    def failing_iterable():
        raise make_exc()
        yield

    with pytest.raises(Exception) as exc_info:
        list(
            iterate_with_retry(
                failing_iterable, description="read data", match=[], max_attempts=1
            )
        )

    original = make_exc()
    rebuilt = ray.cloudpickle.loads(ray.cloudpickle.dumps(exc_info.value))
    assert type(rebuilt) is type(original)
    assert str(rebuilt) == str(original)
    assert getattr(rebuilt, "__notes__", None) == getattr(
        exc_info.value, "__notes__", None
    )


def test_iterate_with_retry_matches_class_name():
    """Patterns can match the exception class name (e.g., 'RateLimit')."""

    class RateLimitError(Exception):
        pass

    attempts = 0

    class MockIterable:
        def __init__(self):
            nonlocal attempts
            attempts += 1

        def __iter__(self):
            return self

        def __next__(self):
            raise RateLimitError("Error code: 429")

    attempts = 0
    with pytest.raises(RateLimitError):
        list(
            iterate_with_retry(
                MockIterable,
                description="get item",
                match=["RateLimit"],
                max_attempts=2,
            )
        )
    assert attempts == 2


@pytest.mark.parametrize(
    "pattern, error_message, expected",
    [
        # Plain substring match.
        ("transient", "transient network error", True),
        # Regex match when substring check fails.
        ("40[0-9]", "HTTP 404 not found", True),
        # Substring takes priority: literal "(503)" found before regex is tried.
        ("(503)", "error (503) returned", True),
        # Invalid regex falls back to False, not re.error.
        ("[unclosed", "some error message", False),
        # No match at all.
        ("rate limit", "connection refused", False),
        # PyArrow's S3FileSystem spelling of a transient credential-lookup
        # failure; retried by default via DEFAULT_RETRIED_IO_ERRORS (DATA-3602).
        (
            "AWS Error ACCESS_DENIED during HeadBucket operation",
            "OSError: When testing for existence of bucket "
            "'ray-data-write-benchmark': AWS Error ACCESS_DENIED during "
            "HeadBucket operation: No response body",
            True,
        ),
    ],
)
def test_matches_error(pattern, error_message, expected):
    """Retry helper matches substring first, then regex; invalid patterns do not raise."""
    assert matches_error(pattern, error_message) is expected


def test_unify_block_metadata_schema_all_empty_blocks():
    """Blocks are not filtered on num_rows when unifying schemas: an empty
    block still carries a valid schema (issue #59946)."""
    from ray.data.block import BlockMetadataWithSchema

    empty = pa.table({"apples": pa.array([], pa.int32())})
    empty_meta = BlockMetadataWithSchema.from_block(empty)
    assert unify_block_metadata_schema([empty_meta]) == empty.schema

    # Empty-block schemas participate in unification (int32 promotes to int64).
    non_empty = pa.table({"apples": pa.array([1], pa.int64())})
    non_empty_meta = BlockMetadataWithSchema.from_block(non_empty)
    assert unify_block_metadata_schema([empty_meta, non_empty_meta]) == non_empty.schema


def test_find_partition_index_single_column_ascending():
    table = pa.table({"value": [1, 2, 2, 3, 5]})
    sort_key = SortKey(key=["value"], descending=[False])
    assert find_partition_index(table, (0,), sort_key) == 0  # all entries > 0
    assert find_partition_index(table, (2,), sort_key) == 1  # first match index
    assert find_partition_index(table, (4,), sort_key) == 4  # belongs after 3, before 5
    assert find_partition_index(table, (6,), sort_key) == 5  # all entries < 6


def test_find_partition_index_single_column_descending():
    table = pa.table({"value": [5, 3, 2, 2, 1]})
    sort_key = SortKey(key=["value"], descending=[True])
    assert find_partition_index(table, (6,), sort_key) == 0  # belongs before 5
    assert find_partition_index(table, (3,), sort_key) == 2  # after the last 3
    assert find_partition_index(table, (2,), sort_key) == 4  # after the last 2
    assert find_partition_index(table, (0,), sort_key) == 5  # all entries > 0


def test_find_partition_index_multi_column():
    # Table sorted by col1 asc, then col2 desc.
    table = pa.table({"col1": [1, 1, 1, 2, 2], "col2": [3, 2, 1, 2, 1]})
    sort_key = SortKey(key=["col1", "col2"], descending=[False, True])
    # Insert value (1,3) -> belongs before (1,2)
    assert find_partition_index(table, (1, 3), sort_key) == 0
    # Insert value (1,2) -> belongs after the first (1,3) and before (1,2)
    # because col1 ties, col2 descending
    assert find_partition_index(table, (1, 2), sort_key) == 1
    # Insert value (2,2) -> belongs right before (2,2) that starts at index 3
    assert find_partition_index(table, (2, 2), sort_key) == 3
    # Insert value (0, 4) -> belongs at index 0 (all col1 > 0)
    assert find_partition_index(table, (0, 4), sort_key) == 0
    # Insert value (2,0) -> belongs after (2,1)
    assert find_partition_index(table, (2, 0), sort_key) == 5


def test_find_partition_index_with_nulls():
    # _NullSentinel is sorted greater, so they appear after all real values.
    table = pa.table({"value": [1, 2, 3, None, None]})
    sort_key = SortKey(key=["value"], descending=[False])
    # Insert (2,) -> belongs after 1, before 2 => index 1
    # (But the actual find_partition_index uses the table as-is.)
    assert find_partition_index(table, (2,), sort_key) == 1
    # Insert (4,) -> belongs before any null => index 3
    assert find_partition_index(table, (4,), sort_key) == 3
    # Insert (None,) -> always belongs at the end
    assert find_partition_index(table, (None,), sort_key) == 3


def test_find_partition_index_with_nan():
    # NaN sorts after regular values in Arrow (before nulls).
    table = pa.table({"value": [1.0, 2.0, 3.0, float("nan"), float("nan")]})
    sort_key = SortKey(key=["value"], descending=[False])
    assert find_partition_index(table, (2.0,), sort_key) == 1
    assert find_partition_index(table, (4.0,), sort_key) == 3


def test_find_partition_index_with_nan_and_nulls():
    # NaN sorts after regular values, nulls sort after NaN.
    table = pa.table({"value": [1.0, 2.0, 3.0, float("nan"), None]})
    sort_key = SortKey(key=["value"], descending=[False])
    assert find_partition_index(table, (2.0,), sort_key) == 1
    assert find_partition_index(table, (4.0,), sort_key) == 3
    assert find_partition_index(table, (None,), sort_key) == 3
    assert find_partition_index(table, (float("nan"),), sort_key) == 3


def test_find_insertion_index_missing_pivots():
    # Regression test for #68489: NaN/NaT/pd.NA pivots must be treated like None
    # on both object/string columns (avoiding str vs float TypeError) and
    # descending float columns (avoiding empty partition 0 collapse).
    str_col = np.array(["user_1", "user_2", "user_3", None, None], dtype=object)
    for missing in (None, float("nan"), np.float32("nan"), pd.NA):
        assert find_insertion_index([str_col], (missing,), [False]) == 3
        assert find_insertion_index([str_col], (missing,), [True]) == 3

    # Descending float column with NaN and None at the tail.
    desc_table = pa.table({"x": [3.0, 1.0, float("nan"), None]})
    desc_sort_key = SortKey(key=["x"], descending=[True])
    assert find_partition_index(desc_table, (float("nan"),), desc_sort_key) == 2
    assert find_partition_index(desc_table, (None,), desc_sort_key) == 2

    # Datetime column with NaT pivot.
    dt_col = np.array(
        ["2024-01-01", "2024-01-02", "NaT"], dtype="datetime64[ns]"
    )
    assert find_insertion_index([dt_col], (pd.NaT,), [False]) == 2
    assert find_insertion_index([dt_col], (np.datetime64("NaT", "ns"),), [True]) == 2


def test_find_partition_index_duplicates():
    table = pa.table({"value": [2, 2, 2, 2, 2]})
    sort_key = SortKey(key=["value"], descending=[False])
    # Insert (2,) in a table of all 2's -> first matching index is 0
    assert find_partition_index(table, (2,), sort_key) == 0
    # Insert (1,) -> belongs at index 0
    assert find_partition_index(table, (1,), sort_key) == 0
    # Insert (3,) -> belongs at index 5
    assert find_partition_index(table, (3,), sort_key) == 5


def test_find_partition_index_duplicates_descending():
    table = pa.table({"value": [2, 2, 2, 2, 2]})
    sort_key = SortKey(key=["value"], descending=[True])
    # Insert (2,) in a table of all 2's -> belongs at index 5
    assert find_partition_index(table, (2,), sort_key) == 5
    # Insert (1,) -> belongs at index 5
    assert find_partition_index(table, (1,), sort_key) == 5
    # Insert (3,) -> belongs at index 0
    assert find_partition_index(table, (3,), sort_key) == 0


def test_find_insertion_index_descending_uses_slice_view(monkeypatch):
    def disallow_arange(*args, **kwargs):
        raise AssertionError("np.arange should not be called in find_insertion_index")

    col1 = np.array([5, 5, 5, 3, 3, 1], dtype=np.int64)
    col2 = np.array([10, 20, 30, 30, 10, 5], dtype=np.int64)
    monkeypatch.setattr(np, "arange", disallow_arange)

    assert (
        find_insertion_index(
            key_columns=[col1, col2],
            pivot=(5, 20),
            descending=[True, False],
            has_nulls=[False, False],
        )
        == 2
    )
    assert (
        find_insertion_index(
            key_columns=[col1, col2],
            pivot=(3, 20),
            descending=[True, True],
            start_from_idx=3,
            has_nulls=[False, False],
        )
        == 4
    )


def test_merge_resources_to_ray_remote_args():
    ray_remote_args = {}
    ray_remote_args = merge_resources_to_ray_remote_args(1, 1, 1, ray_remote_args)
    assert ray_remote_args == {"num_cpus": 1, "num_gpus": 1, "memory": 1}

    ray_remote_args = {"other_resource": 1}
    ray_remote_args = merge_resources_to_ray_remote_args(1, 1, 1, ray_remote_args)
    assert ray_remote_args == {
        "num_cpus": 1,
        "num_gpus": 1,
        "memory": 1,
        "other_resource": 1,
    }


@pytest.mark.parametrize(
    "actual, expected, expected_equal",
    [
        (pd.DataFrame({"a": [1]}), pd.DataFrame({"a": [1]}), True),
        # Different value.
        (pd.DataFrame({"a": [1]}), pd.DataFrame({"a": [2]}), False),
        # Extra column.
        (pd.DataFrame({"a": [1]}), pd.DataFrame({"a": [1], "b": [2]}), False),
        # Different number of rows.
        (pd.DataFrame({"a": [1]}), pd.DataFrame({"a": [1, 1]}), False),
        # Same rows, but different order.
        (pd.DataFrame({"a": [1, 2]}), pd.DataFrame({"a": [2, 1]}), True),
    ],
)
def test_rows_same(actual: pd.DataFrame, expected: pd.DataFrame, expected_equal: bool):
    if expected_equal:
        assert rows_same(actual, expected)
    else:
        with pytest.raises(AssertionError):
            assert rows_same(actual, expected)


@pytest.mark.parametrize(
    "allocated,min_scheduling,expected",
    [
        (None, ExecutionResources(cpu=1, gpu=1), 0),
        (ExecutionResources(cpu=1, gpu=1), ExecutionResources(cpu=1, gpu=1), 1),
        (
            ExecutionResources(cpu=1, gpu=1),
            ExecutionResources(cpu=0, gpu=0),
            float("inf"),
        ),
        (ExecutionResources(cpu=1, gpu=1), ExecutionResources(cpu=0, gpu=1), 1),
        (ExecutionResources(cpu=1, gpu=1), ExecutionResources(cpu=1, gpu=0), 1),
    ],
)
def test_get_max_task_capacity(allocated, min_scheduling, expected):
    assert get_max_task_capacity(allocated, min_scheduling) == expected


class TestMergeLabelSelector:
    """Tests for ``merge_label_selector``.

    The helper merges a DataContext-level label_selector into a ray_remote_args
    dict. Operator-level entries win on key conflicts.
    """

    def test_ctx_none_returns_input_unchanged(self):
        args = {"num_cpus": 1}
        assert merge_label_selector(args, None) is args

    def test_ctx_empty_returns_input_unchanged(self):
        args = {"num_cpus": 1}
        assert merge_label_selector(args, {}) is args

    def test_ctx_only(self):
        args = {"num_cpus": 1}
        out = merge_label_selector(args, {"subcluster": "train"})
        assert out == {"num_cpus": 1, "label_selector": {"subcluster": "train"}}
        assert args == {"num_cpus": 1}  # input not mutated

    def test_op_only_no_ctx(self):
        args = {"label_selector": {"node": "X"}}
        assert merge_label_selector(args, None) is args

    def test_op_and_ctx_no_collision(self):
        args = {"label_selector": {"node": "X"}}
        out = merge_label_selector(args, {"subcluster": "train"})
        assert out["label_selector"] == {"subcluster": "train", "node": "X"}

    def test_op_wins_on_collision(self):
        args = {"label_selector": {"subcluster": "val"}}
        out = merge_label_selector(args, {"subcluster": "train"})
        assert out["label_selector"] == {"subcluster": "val"}

    def test_input_not_mutated(self):
        args = {"label_selector": {"node": "X"}}
        ctx = {"subcluster": "train"}
        merge_label_selector(args, ctx)
        assert args == {"label_selector": {"node": "X"}}
        assert ctx == {"subcluster": "train"}


def test_execution_options_label_selector_field():
    """Smoke test that ExecutionOptions exposes label_selector."""
    from ray.data._internal.execution.interfaces import ExecutionOptions

    options = ExecutionOptions()
    assert options.label_selector is None

    options = ExecutionOptions(label_selector={"subcluster": "train"})
    assert options.label_selector == {"subcluster": "train"}


@pytest.mark.parametrize("subtree", [False, True])
def test_filesystem_for_sized_opens_unwraps_only_s3(subtree):
    s3 = pa_fs.S3FileSystem(anonymous=True, region="us-east-1")
    local = pa_fs.LocalFileSystem()
    if subtree:
        s3 = pa_fs.SubTreeFileSystem("bucket/table", s3)
        local = pa_fs.SubTreeFileSystem("/tmp", local)
    assert (
        filesystem_for_sized_opens(RetryingPyFileSystem.wrap(s3, retryable_errors=[]))
        is s3
    )
    wrapped_local = RetryingPyFileSystem.wrap(local, retryable_errors=[])
    assert filesystem_for_sized_opens(wrapped_local) is wrapped_local


def test_filesystem_for_sized_opens_without_s3_support(monkeypatch):
    # A pyarrow build without S3 support has no ``pyarrow.fs.S3FileSystem``.
    monkeypatch.delattr(pa_fs, "S3FileSystem")
    local = RetryingPyFileSystem.wrap(pa_fs.LocalFileSystem(), retryable_errors=[])
    assert filesystem_for_sized_opens(local) is local


@pytest.mark.parametrize(
    "path,expected",
    [
        ("a.csv", None),
        ("a.csv.gz", "gzip"),
        ("a.CSV.GZ", "gzip"),
        ("a.csv.br", "brotli"),
        ("a.csv.BR", "brotli"),
        ("a.csv.zst", "zstd"),
        ("a.csv.snappy", "snappy"),
        (pathlib.Path("a.CSV.GZ"), "gzip"),
    ],
)
def test_infer_compression(path, expected):
    assert infer_compression(path) == expected


if __name__ == "__main__":
    import sys

    sys.exit(pytest.main(["-v", __file__]))
