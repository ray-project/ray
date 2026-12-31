"""Standalone microbenchmark for the sorted group boundaries optimization.

Measures the core algorithm before (``group_by().aggregate().sort_by()``) vs.
after (O(n) adjacent-row comparison) on already-sorted data. Only needs
pyarrow + numpy:

    python ray_data_group_boundaries_benchmark.py
"""

import time

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc


def _timeit(fn, number=5):
    """Best-of timing (seconds), to dodge scheduler noise."""
    best = float("inf")
    for _ in range(number):
        start = time.perf_counter()
        fn()
        best = min(best, time.perf_counter() - start)
    return best


def _group_boundaries_legacy(table, keys):
    ones = pa.array(np.ones(table.num_rows, dtype=np.int32))
    extended = table.append_column("__cnt", ones)
    aggregated = (
        extended.group_by(keys)
        .aggregate([("__cnt", "sum")])
        .sort_by([(k, "ascending") for k in keys])
    )
    return np.concatenate([[0], pc.cumulative_sum(aggregated["__cnt_sum"]).to_numpy()])


def _adjacent_rows_differ(column):
    num_rows = len(column)
    if num_rows <= 1:
        return np.zeros(0, dtype=bool)
    prev = column.slice(0, num_rows - 1)
    curr = column.slice(1, num_rows - 1)
    null_differ = pc.xor(pc.is_null(prev), pc.is_null(curr))
    if pa.types.is_null(column.type):
        return null_differ.to_numpy(zero_copy_only=False)
    value_differ = pc.fill_null(pc.not_equal(prev, curr), False)
    if pa.types.is_floating(column.type):
        both_nan = pc.fill_null(pc.and_(pc.is_nan(prev), pc.is_nan(curr)), False)
        value_differ = pc.and_(value_differ, pc.invert(both_nan))
    return pc.or_(null_differ, value_differ).to_numpy(zero_copy_only=False)


def _group_boundaries_linear(table, keys):
    if table.num_rows == 0:
        return np.array([], dtype=np.int32)
    if not keys:
        return np.array([0, table.num_rows])
    changed = np.zeros(table.num_rows - 1, dtype=bool)
    for key in keys:
        changed |= _adjacent_rows_differ(table[key])
    return np.concatenate([[0], np.nonzero(changed)[0] + 1, [table.num_rows]])


def bench_group_boundaries():
    print("== group boundaries on sorted data ==")
    for n, nkeys in [(1_000_000, 1_000), (1_000_000, 100_000), (5_000_000, 500_000)]:
        keys = np.sort(np.random.default_rng(0).integers(0, nkeys, n))
        table = pa.table({"k": pa.array(keys)})
        legacy = _timeit(lambda: _group_boundaries_legacy(table, ["k"]))
        linear = _timeit(lambda: _group_boundaries_linear(table, ["k"]))
        print(
            f"  n={n:>9} groups={nkeys:>7}  group_by+sort={legacy * 1e3:8.2f}ms  "
            f"O(n)={linear * 1e3:8.2f}ms  speedup={legacy / linear:6.1f}x"
        )


if __name__ == "__main__":
    bench_group_boundaries()
