"""Standalone microbenchmark for the sort boundary sampling optimization.

Measures the core algorithm before (Python ``list.sort``) vs. after (native
Arrow ``sort_indices``) for non-numeric sort keys. Only needs pyarrow + numpy:

    python ray_data_sort_boundary_sampling_benchmark.py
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


def _boundary_indices(num_samples, num_reducers):
    return [
        int(q * (num_samples - 1)) for q in np.linspace(0, 1, num_reducers + 1)[1:-1]
    ]


def _legacy_boundaries(table, columns, descending, num_reducers):
    """Replicates the pre-change ``get_boundaries_from_samples`` fallback."""
    sample_columns = tuple(table[c].to_numpy(zero_copy_only=False) for c in columns)
    samples_list = list(zip(*sample_columns))

    def is_na(x):
        if x is None:
            return True
        x = np.asarray(x)
        return bool(np.issubdtype(x.dtype, np.number) and np.isnan(x))

    for i, desc in list(enumerate(descending))[::-1]:
        samples_list.sort(key=lambda s: None if is_na(s[i]) else s[i], reverse=desc)
    return [samples_list[i] for i in _boundary_indices(len(samples_list), num_reducers)]


def _arrow_boundaries(table, columns, descending, num_reducers):
    """Replicates the post-change Arrow fast path."""
    sample_columns = tuple(table[c].to_numpy(zero_copy_only=False) for c in columns)
    order = pc.sort_indices(
        table,
        sort_keys=[
            (c, "descending" if d else "ascending") for c, d in zip(columns, descending)
        ],
    ).to_numpy()
    return [
        tuple(col[i] for col in sample_columns)
        for i in order[_boundary_indices(len(order), num_reducers)]
    ]


def bench_sort_boundary_sampling():
    print("== sort boundary sampling (string keys) ==")
    for n in (10_000, 100_000, 500_000):
        table = pa.table({"k": [f"key_{i % 10_000:05d}" for i in range(n)]})
        legacy = _timeit(
            lambda: _legacy_boundaries(table, ["k"], [False], num_reducers=100)
        )
        arrow = _timeit(
            lambda: _arrow_boundaries(table, ["k"], [False], num_reducers=100)
        )
        print(
            f"  n={n:>7}  list.sort={legacy * 1e3:8.2f}ms  "
            f"arrow={arrow * 1e3:8.2f}ms  speedup={legacy / arrow:5.1f}x"
        )


if __name__ == "__main__":
    bench_sort_boundary_sampling()
