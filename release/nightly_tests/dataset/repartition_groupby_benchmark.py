"""Benchmarks ``repartition(keys=...)`` followed by a group-by on SHUFFLE_V2."""

import argparse
import json
import statistics
import time
from typing import Dict, List

import numpy as np

import ray
from ray.data._internal.logical.optimizers import get_execution_plan
from ray.data.context import DataContext, ShuffleStrategy
from ray.data.expressions import col

KEY_MODULUS = 1_000_003
# Values map to DataContext.use_disk_based_hash_shuffle.
BACKENDS = {"disk": True, "object-store": False}


def _build(rows: int, blocks: int, partitions: int, seed: int):
    def add_key(batch: Dict[str, np.ndarray]) -> Dict[str, np.ndarray]:
        return {"k": (batch["id"] + seed) % KEY_MODULUS}

    # Materialized so the timed region covers only the shuffles.
    source = (
        ray.data.range(rows, override_num_blocks=blocks)
        .map_batches(add_key, batch_format="numpy")
        .materialize()
    )

    def chain():
        return (
            source.repartition(partitions, keys=["k"])
            .with_column("v", col("k") + 1)
            .groupby("k", num_partitions=partitions)
            .sum("v")
        )

    return chain


def _num_reducers(ds) -> int:
    physical_plan, _ = get_execution_plan(ds._logical_plan)
    return sum("Reduce(" in op.name for op in physical_plan.dag.post_order_iter())


def _verify(ds, rows: int, seed: int) -> None:
    keys = (np.arange(rows) + seed) % KEY_MODULUS
    counts = np.bincount(keys, minlength=KEY_MODULUS)
    present = np.flatnonzero(counts)
    expected = (present + 1) * counts[present]
    table = ds.to_pandas().sort_values("k")
    assert table["k"].to_numpy().tolist() == present.tolist()
    assert table["sum(v)"].to_numpy().tolist() == expected.tolist()


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--scratch-dir", required=True)
    parser.add_argument("--rows", type=int, default=12_000_000)
    parser.add_argument("--blocks", type=int, default=64)
    parser.add_argument("--partitions", type=int, default=64)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--warmups", type=int, default=2)
    parser.add_argument("--repeats", type=int, default=5)
    parser.add_argument("--backends", default=",".join(BACKENDS))
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    backends: List[str] = args.backends.split(",")
    unknown = set(backends) - set(BACKENDS)
    if unknown:
        raise ValueError(f"Unknown backends {sorted(unknown)}; use {list(BACKENDS)}")

    ray.init(
        object_store_memory=2 * 1024**3,
        include_dashboard=False,
        _temp_dir=args.scratch_dir,
    )
    ctx = DataContext.get_current()
    ctx.shuffle_strategy = ShuffleStrategy.SHUFFLE_V2
    # Keep progress-bar output out of the benchmark runs.
    ctx.enable_progress_bars = False

    medians: Dict[str, float] = {}
    for backend in backends:
        ctx.use_disk_based_hash_shuffle = BACKENDS[backend]

        chain = _build(args.rows, args.blocks, args.partitions, args.seed)
        for _ in range(args.warmups):
            chain().materialize()
        reducers = _num_reducers(chain())
        timings = []

        for _ in range(args.repeats):
            ds = chain()
            start = time.perf_counter()
            ds = ds.materialize()
            timings.append(time.perf_counter() - start)

        _verify(ds, args.rows, args.seed)
        medians[backend] = statistics.median(timings)
        print(
            f"{backend}: median={medians[backend]:.3f}s "
            f"timings={[round(t, 3) for t in timings]} reducers={reducers}"
        )

    if "disk" in medians:
        print(
            json.dumps(
                {
                    "metric": "disk_median_materialize_seconds",
                    "value": medians["disk"],
                }
            )
        )


if __name__ == "__main__":
    main()
