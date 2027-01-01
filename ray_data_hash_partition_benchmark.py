"""Standalone microbenchmark for the nested-key hash partitioning optimization.

Measures the core algorithm before (Python per-row ``hash()``) vs. after
(vectorized recursive hash) for nested (struct) keys. Only needs pyarrow +
numpy + pandas:

    python ray_data_hash_partition_benchmark.py
"""

import time

import numpy as np
import pyarrow as pa


def _timeit(fn, number=5):
    """Best-of timing (seconds), to dodge scheduler noise."""
    best = float("inf")
    for _ in range(number):
        start = time.perf_counter()
        fn()
        best = min(best, time.perf_counter() - start)
    return best


def _hash_partition_python(table, num_partitions):
    partitions = np.zeros((table.num_rows,), dtype=np.int64)
    for i, _tuple in enumerate(zip(*table.columns)):
        partitions[i] = hash(_tuple) % num_partitions
    return partitions


def _hash_partition_vectorized(table, num_partitions):
    """Replicates the vectorized nested hash (struct -> pandas xxhash)."""
    import pandas as pd

    def _hash_leaf(column):
        return pd.util.hash_pandas_object(
            column.to_pandas(types_mapper=pd.ArrowDtype), index=False
        ).values.astype(np.uint64)

    result = None
    for column in table.columns:
        col = column.combine_chunks() if isinstance(column, pa.ChunkedArray) else column
        if pa.types.is_struct(col.type):
            h = np.zeros(len(col), dtype=np.uint64)
            for field in col.type:
                child = _hash_leaf(col.field(field.name))
                h = h ^ (child + 0x9E3779B97F4A7C15 + (h << np.uint64(6)) + (h >> np.uint64(2)))
        else:
            h = _hash_leaf(col)
        result = h if result is None else result ^ h
    return np.mod(result, num_partitions)


def bench_hash_partition():
    print("== hash partitioning of nested (struct) keys ==")
    for n in (100_000, 500_000, 1_000_000):
        keys = np.random.default_rng(0).integers(0, 1000, n)
        table = pa.table({"k": pa.array([{"a": int(k)} for k in keys])})
        python = _timeit(lambda: _hash_partition_python(table, 8))
        vectorized = _timeit(lambda: _hash_partition_vectorized(table, 8))
        print(
            f"  n={n:>9}  python-loop={python * 1e3:8.2f}ms  "
            f"vectorized={vectorized * 1e3:8.2f}ms  speedup={python / vectorized:6.1f}x"
        )


if __name__ == "__main__":
    bench_hash_partition()
