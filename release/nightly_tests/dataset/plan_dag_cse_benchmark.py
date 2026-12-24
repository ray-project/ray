"""Compare cloned plans, explicit materialization, and shared subplans.

The driver holds neither inputs nor results, so the row count is bounded by the
cluster and not by the driver's memory: each input block goes to the object
store as it's generated, and each result batch is reduced to a checksum and
dropped.
"""

import argparse
import datetime
import gc
import hashlib
import importlib.metadata
import json
import platform
import statistics
import subprocess
import tempfile
import time
import zlib
from collections import defaultdict
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable, ClassVar, Dict, Iterable, Iterator, List

import numpy as np
import pyarrow as pa
from benchmark import ObjectStoreMemorySampler

import ray
from ray._private.internal_api import get_memory_info_reply, get_state_from_address
from ray.data._internal.execution.execution_callback import ExecutionCallback
from ray.data._internal.execution.streaming_executor import StreamingExecutor
from ray.data._internal.logical.operators import Join
from ray.data.aggregate import Min
from ray.data.context import DataContext, ShuffleStrategy
from ray.data.expressions import col

import psutil

VARIANTS = ("before", "manual", "after")
Q2_COLUMNS = [
    "s_acctbal",
    "s_name",
    "n_name",
    "p_partkey",
    "p_mfgr",
    "s_address",
    "s_phone",
    "s_comment",
]
Q2_SORT = ["s_acctbal", "n_name", "s_name", "p_partkey"]
# The row count of the blocks that a join workload's oracle is computed from.
ORACLE_BLOCK_ROWS = 1_000_000
# The offset basis and prime of 64-bit FNV-1a, which hashes a row's values.
FNV_OFFSET_BASIS = np.uint64(0xCBF29CE484222325)
FNV_PRIME = np.uint64(0x100000001B3)


@dataclass
class ResultDigest:
    """A result's row count and a checksum of its rows that ignores their order."""

    rows: int = 0
    # The sum of the rows' hashes, modulo 2**64.
    checksum: int = 0

    def add(self, table: pa.Table) -> None:
        hashes = np.full(table.num_rows, FNV_OFFSET_BASIS, dtype=np.uint64)
        for name in sorted(table.column_names):
            column = table.column(name)
            if pa.types.is_floating(column.type):
                values = column.to_numpy().astype(np.float64).view(np.uint64)
            elif pa.types.is_integer(column.type) or pa.types.is_boolean(column.type):
                values = column.to_numpy().astype(np.uint64)
            else:
                # Strings, which only the small Q2 result has. Polars emits
                # large_string where the oracle has string, so hash the values.
                values = np.fromiter(
                    (zlib.crc32(value.encode()) for value in column.to_pylist()),
                    dtype=np.uint64,
                    count=len(column),
                )
            hashes = (hashes ^ values) * FNV_PRIME
        self.rows += table.num_rows
        self.checksum = (self.checksum + int(hashes.sum(dtype=np.uint64))) % 2**64


@dataclass
class Workload:
    name: str
    readers: int
    # Returns each input's blocks of the given row count.
    make_blocks: Callable[[int], Dict[str, Iterable[pa.Table]]]
    # Builds the query from the inputs and the number of join partitions. It
    # passes the dataset that several consumers read through the given function,
    # which materializes it in the "manual" variant.
    build_query: Callable[
        [
            Dict[str, ray.data.Dataset],
            Callable[[ray.data.Dataset], ray.data.Dataset],
            int,
        ],
        ray.data.Dataset,
    ]
    input_rows: Dict[str, int]
    input_bytes: int
    expected: ResultDigest


class ExecutionMetrics(ExecutionCallback):
    records: ClassVar[List[Dict[str, Any]]] = []

    def __init__(self) -> None:
        self._process = psutil.Process()
        self._peak_driver_rss = 0

    def on_execution_step(self, executor: StreamingExecutor) -> None:
        self._peak_driver_rss = max(
            self._peak_driver_rss, self._process.memory_info().rss
        )

    def after_execution_succeeds(self, executor: StreamingExecutor) -> None:
        operators = []
        for op in executor._topology:
            operators.append(
                {
                    "name": op.name,
                    "join_stage": any(
                        type(logical) is Join for logical in op._logical_operators
                    ),
                    "tasks_submitted": op.metrics.num_tasks_submitted,
                    "tasks_finished": op.metrics.num_tasks_finished,
                    "tasks_failed": op.metrics.num_tasks_failed,
                    "rows_generated": op.metrics.rows_task_outputs_generated,
                }
            )
        self.records.append(
            {
                "operators": operators,
                # The number of consumers of each operator that has several.
                "shared_operator_consumers": [
                    len(op.output_dependencies)
                    for op in executor._topology
                    if len(op.output_dependencies) > 1
                ],
                "peak_driver_rss_bytes": max(
                    self._peak_driver_rss, self._process.memory_info().rss
                ),
            }
        )


def joined_block(ids: np.ndarray) -> pa.Table:
    """The rows that the join workloads' shared join yields for ``ids``."""
    return pa.table(
        {
            "id": ids,
            "left_value": ids * 3 + 1,
            "right_value": ids * 5 + 2,
            "dimension_value": ids * 7 + 3,
        }
    )


def make_join_workload(
    name: str,
    rows: int,
    readers: int,
    consume: Callable[[ray.data.Dataset], ray.data.Dataset],
    expected_blocks: Callable[[np.ndarray], List[pa.Table]],
) -> Workload:
    """Make a workload whose consumers read a join of three ``rows``-row inputs.

    Args:
        name: The workload's name.
        rows: The number of rows in each input, and in the join.
        readers: The number of consumers that read the join.
        consume: Builds the consumers on the joined dataset.
        expected_blocks: Returns the rows that the consumers yield for the
            joined rows with the given IDs.
    """

    def id_blocks(rows_per_block: int) -> Iterator[np.ndarray]:
        for start in range(0, rows, rows_per_block):
            yield np.arange(start, min(start + rows_per_block, rows), dtype=np.int64)

    # Generators, so that the driver never holds a whole input.
    def make_blocks(rows_per_block: int) -> Dict[str, Iterable[pa.Table]]:
        return {
            "left": (
                pa.table({"id": ids, "left_value": ids * 3 + 1})
                for ids in id_blocks(rows_per_block)
            ),
            "right": (
                pa.table({"id": ids, "right_value": ids * 5 + 2})
                for ids in id_blocks(rows_per_block)
            ),
            "dimension": (
                pa.table({"id": ids, "dimension_value": ids * 7 + 3})
                for ids in id_blocks(rows_per_block)
            ),
        }

    def build_query(
        inputs: Dict[str, ray.data.Dataset],
        reuse: Callable[[ray.data.Dataset], ray.data.Dataset],
        partitions: int,
    ) -> ray.data.Dataset:
        shared = inputs["left"].join(inputs["right"], "inner", partitions, on=("id",))
        shared = shared.join(inputs["dimension"], "inner", partitions, on=("id",))
        return consume(reuse(shared))

    expected = ResultDigest()
    for ids in id_blocks(ORACLE_BLOCK_ROWS):
        for block in expected_blocks(ids):
            expected.add(block)
    return Workload(
        name=name,
        readers=readers,
        make_blocks=make_blocks,
        build_query=build_query,
        input_rows={name: rows for name in ("left", "right", "dimension")},
        # Two int64 columns in each of the three inputs.
        input_bytes=3 * 2 * 8 * rows,
        expected=expected,
    )


def make_workloads(rows: int, suppliers: int, partitions: int) -> List[Workload]:
    # The number of rows that each filter of the filter workloads keeps.
    kept = rows // 10

    def union(readers: int) -> Callable[[ray.data.Dataset], ray.data.Dataset]:
        return lambda shared: shared.union(*[shared] * (readers - 1))

    def filtered_blocks(ids: np.ndarray) -> List[pa.Table]:
        return [joined_block(ids[(ids < kept) | (ids >= rows - kept)])]

    lowest = col("left_value") < 3 * kept + 1
    return [
        make_join_workload(
            "shared_join_2", rows, 2, union(2), lambda ids: [joined_block(ids)] * 2
        ),
        make_join_workload(
            "shared_join_4", rows, 4, union(4), lambda ids: [joined_block(ids)] * 4
        ),
        # Each consumer selects its own columns of the join.
        make_join_workload(
            "projections",
            rows,
            2,
            lambda shared: shared.select_columns(["id", "left_value"]).join(
                shared.select_columns(["id", "right_value"]),
                "inner",
                partitions,
                on=("id",),
            ),
            lambda ids: [joined_block(ids).select(["id", "left_value", "right_value"])],
        ),
        # Each consumer keeps its own tenth of the join. Both filters are on a
        # column of the same input, so either one can run before the join.
        make_join_workload(
            "filters_same_input",
            rows,
            2,
            lambda shared: shared.filter(expr=lowest).union(
                shared.filter(expr=col("left_value") >= 3 * (rows - kept) + 1)
            ),
            filtered_blocks,
        ),
        # The same rows, but the filters are on columns of different inputs, so
        # a shared join can run neither of them before it joins.
        make_join_workload(
            "filters_different_inputs",
            rows,
            2,
            lambda shared: shared.filter(expr=lowest).union(
                shared.filter(expr=col("right_value") >= 5 * (rows - kept) + 2)
            ),
            filtered_blocks,
        ),
        make_q2_workload(suppliers),
        make_join_workload(
            "tree", rows, 1, lambda shared: shared, lambda ids: [joined_block(ids)]
        ),
    ]


def make_q2_workload(suppliers: int) -> Workload:
    supplier_ids = np.arange(suppliers, dtype=np.int64)
    part_ids = np.arange(2 * suppliers, dtype=np.int64)
    ps_parts = np.repeat(part_ids, 4)
    slots = np.tile(np.arange(4, dtype=np.int64), len(part_ids))
    tables = {
        "region": pa.table(
            {
                "r_regionkey": np.arange(5, dtype=np.int64),
                "r_name": ["AFRICA", "AMERICA", "EUROPE", "ASIA", "MIDDLE EAST"],
            }
        ),
        "nation": pa.table(
            {
                "n_nationkey": np.arange(25, dtype=np.int64),
                "n_regionkey": np.arange(25, dtype=np.int64) % 5,
                "n_name": [f"nation-{i:02}" for i in range(25)],
            }
        ),
        "supplier": pa.table(
            {
                "s_suppkey": supplier_ids,
                "s_nationkey": supplier_ids % 25,
                "s_acctbal": (supplier_ids % 101).astype(np.float64) + 0.5,
                "s_name": [f"supplier-{i:08}" for i in supplier_ids],
                "s_address": [f"address-{i:08}" for i in supplier_ids],
                "s_phone": [f"phone-{i:08}" for i in supplier_ids],
                "s_comment": [f"comment-{i:08}" for i in supplier_ids],
            }
        ),
        "part": pa.table(
            {
                "p_partkey": part_ids,
                "p_size": part_ids % 50 + 1,
                "p_is_brass": part_ids % 3 == 2,
                "p_mfgr": [f"manufacturer-{i % 5}" for i in part_ids],
            }
        ),
        "partsupp": pa.table(
            {
                "ps_partkey": ps_parts,
                "ps_suppkey": (ps_parts * 7 + slots * 13) % suppliers,
                "ps_supplycost": ((ps_parts * 17 + slots * 11) % 1000).astype(
                    np.float64
                )
                + 0.25,
            }
        ),
    }
    frames = {name: table.to_pandas() for name, table in tables.items()}
    regional = (
        frames["region"]
        .query("r_name == 'EUROPE'")
        .merge(frames["nation"], left_on="r_regionkey", right_on="n_regionkey")
        .merge(frames["supplier"], left_on="n_nationkey", right_on="s_nationkey")
    )
    regional_partsupp = frames["partsupp"].merge(
        regional, left_on="ps_suppkey", right_on="s_suppkey"
    )
    minima = (
        regional_partsupp.groupby("ps_partkey", as_index=False)["ps_supplycost"]
        .min()
        .rename(
            columns={
                "ps_partkey": "p_partkey",
                "ps_supplycost": "min_supplycost",
            }
        )
    )
    reference = (
        frames["part"]
        .query("p_size == 15 and p_is_brass")
        .merge(regional_partsupp, left_on="p_partkey", right_on="ps_partkey")
        .merge(minima, on="p_partkey")
        .query("ps_supplycost == min_supplycost")
        .sort_values(Q2_SORT, ascending=[False, True, True, True])
        .head(100)
    )
    fields = {field.name: field for table in tables.values() for field in table.schema}
    expected = ResultDigest()
    expected.add(
        pa.Table.from_pandas(
            reference[Q2_COLUMNS],
            schema=pa.schema([fields[name] for name in Q2_COLUMNS]),
            preserve_index=False,
        )
    )

    def make_blocks(rows_per_block: int) -> Dict[str, Iterable[pa.Table]]:
        return {
            name: [
                table.slice(start, rows_per_block)
                for start in range(0, table.num_rows, rows_per_block)
            ]
            for name, table in tables.items()
        }

    return Workload(
        name="q2_shaped",
        readers=2,
        make_blocks=make_blocks,
        build_query=build_q2_query,
        input_rows={name: table.num_rows for name, table in tables.items()},
        input_bytes=sum(table.nbytes for table in tables.values()),
        expected=expected,
    )


def build_q2_query(
    inputs: Dict[str, ray.data.Dataset],
    reuse: Callable[[ray.data.Dataset], ray.data.Dataset],
    partitions: int,
) -> ray.data.Dataset:
    nation_region = (
        inputs["region"]
        .filter(expr=col("r_name") == "EUROPE")
        .join(
            inputs["nation"],
            "inner",
            partitions,
            on=("r_regionkey",),
            right_on=("n_regionkey",),
        )
        .select_columns(["n_nationkey", "n_name"])
    )
    regional = nation_region.join(
        inputs["supplier"],
        "inner",
        partitions,
        on=("n_nationkey",),
        right_on=("s_nationkey",),
    )
    regional = reuse(regional)
    min_cost = (
        inputs["partsupp"]
        .join(
            regional.select_columns(["s_suppkey"]),
            "inner",
            partitions,
            on=("ps_suppkey",),
            right_on=("s_suppkey",),
        )
        .groupby("ps_partkey")
        .aggregate(Min("ps_supplycost", alias_name="min_supplycost"))
    )
    result = (
        inputs["part"]
        .filter(expr=(col("p_size") == 15) & col("p_is_brass"))
        .join(
            inputs["partsupp"],
            "inner",
            partitions,
            on=("p_partkey",),
            right_on=("ps_partkey",),
        )
        .join(
            regional.select_columns(
                [
                    "s_suppkey",
                    "n_name",
                    "s_acctbal",
                    "s_name",
                    "s_address",
                    "s_phone",
                    "s_comment",
                ]
            ),
            "inner",
            partitions,
            on=("ps_suppkey",),
            right_on=("s_suppkey",),
        )
        .join(
            min_cost,
            "inner",
            partitions,
            on=("p_partkey",),
            right_on=("ps_partkey",),
            condition=col("ps_supplycost") == col("min_supplycost"),
        )
    )
    return (
        result.select_columns(Q2_COLUMNS)
        .sort(Q2_SORT, descending=[True, False, False, False])
        .limit(100)
    )


def run_case(
    workload: Workload, variant: str, args: argparse.Namespace
) -> Dict[str, Any]:
    context = DataContext.get_current().copy()
    context._enable_plan_dag_cse = variant == "after"
    context._enable_ray_data_reconstruction = False
    context.enable_progress_bars = False
    context.print_on_execution_start = False
    context.enable_auto_log_stats = False
    context.enable_stats_summary_collection = False
    context.shuffle_strategy = ShuffleStrategy.SHUFFLE_V2
    context.use_disk_based_hash_shuffle = False
    context.default_hash_shuffle_parallelism = args.partitions
    context.execution_no_progress_timeout_s = 60
    context.custom_execution_callback_classes = [ExecutionMetrics]
    DataContext._set_current(context)
    inputs = {
        name: ray.data.from_arrow_refs([ray.put(block) for block in blocks])
        for name, blocks in workload.make_blocks(args.rows_per_block).items()
    }
    ExecutionMetrics.records = []
    gc.collect()
    state = get_state_from_address(ray.get_runtime_context().gcs_address)
    initial_store = get_memory_info_reply(state).store_stats
    with ObjectStoreMemorySampler(state, interval_s=0.1) as sampler:
        start = time.perf_counter()
        query = workload.build_query(
            inputs,
            ray.data.Dataset.materialize if variant == "manual" else lambda ds: ds,
            args.partitions,
        )
        built = time.perf_counter()
        actual = ResultDigest()
        digest_s = 0.0
        first_batch_s = None
        for batch in query.iter_batches(batch_format="pyarrow", batch_size=None):
            if first_batch_s is None:
                first_batch_s = time.perf_counter() - start
            digest_start = time.perf_counter()
            actual.add(batch)
            digest_s += time.perf_counter() - digest_start
        duration = time.perf_counter() - start
    final_store = get_memory_info_reply(state).store_stats
    if actual != workload.expected:
        raise AssertionError(
            f"{workload.name}/{variant}: output {actual} differs from the oracle "
            f"{workload.expected}"
        )
    stages = ExecutionMetrics.records
    shared_operator_consumers = [
        count for stage in stages for count in stage["shared_operator_consumers"]
    ]
    should_share = variant == "after" and workload.readers > 1
    if bool(shared_operator_consumers) != should_share:
        raise AssertionError(f"{workload.name}/{variant}: unexpected sharing")
    operators = [op for stage in stages for op in stage["operators"]]
    if any(op["tasks_failed"] for op in operators):
        raise AssertionError("Benchmark run had failed tasks; do not compare timings")
    record = {
        "workload": workload.name,
        "variant": variant,
        "duration_s": duration,
        "build_and_manual_materialize_s": built - start,
        "first_batch_s": first_batch_s,
        "digest_s": digest_s,
        "rows": actual.rows,
        "correct": True,
        "shared": bool(shared_operator_consumers),
        "tasks_finished": sum(op["tasks_finished"] for op in operators),
        "join_tasks_finished": sum(
            op["tasks_finished"] for op in operators if op["join_stage"]
        ),
        "join_rows_generated": sum(
            op["rows_generated"] for op in operators if op["join_stage"]
        ),
        "peak_object_store_bytes": sampler.peak_used_bytes,
        "peak_driver_rss_bytes": max(
            stage["peak_driver_rss_bytes"] for stage in stages
        ),
        "spilled_bytes": final_store.spilled_bytes_total
        - initial_store.spilled_bytes_total,
        "restored_bytes": final_store.restored_bytes_total
        - initial_store.restored_bytes_total,
        "shared_operator_consumers": shared_operator_consumers,
        "stages": stages,
    }
    print(
        f"{workload.name}/{variant}: {duration:.3f}s, "
        f"join_tasks={record['join_tasks_finished']}, rows={actual.rows}",
        flush=True,
    )
    return record


def summarize(records: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    groups = defaultdict(list)
    for record in records:
        if not record["warmup"]:
            groups[(record["workload"], record["variant"])].append(record)
    summaries = []
    for (workload, variant), runs in groups.items():
        durations = [run["duration_s"] for run in runs]
        first_batches = [
            run["first_batch_s"] for run in runs if run["first_batch_s"] is not None
        ]
        summaries.append(
            {
                "workload": workload,
                "variant": variant,
                "runs": len(runs),
                "median_s": statistics.median(durations),
                "min_s": min(durations),
                "max_s": max(durations),
                "median_first_batch_s": (
                    statistics.median(first_batches) if first_batches else None
                ),
                "median_digest_s": statistics.median(run["digest_s"] for run in runs),
                "median_join_tasks": statistics.median(
                    run["join_tasks_finished"] for run in runs
                ),
                "median_join_rows": statistics.median(
                    run["join_rows_generated"] for run in runs
                ),
                "max_object_store_bytes": max(
                    run["peak_object_store_bytes"] for run in runs
                ),
                "max_driver_rss_bytes": max(
                    run["peak_driver_rss_bytes"] for run in runs
                ),
                "spilled_bytes": sum(run["spilled_bytes"] for run in runs),
                "restored_bytes": sum(run["restored_bytes"] for run in runs),
            }
        )
    return summaries


def source_metadata() -> Dict[str, Any]:
    root = Path(__file__).resolve().parents[3]
    paths = subprocess.check_output(
        [
            "git",
            "ls-files",
            "--modified",
            "--others",
            "--exclude-standard",
            "python/ray/data",
        ],
        cwd=root,
        text=True,
    ).splitlines()
    digest = hashlib.sha256()
    for name in sorted(set(paths)):
        # ``--modified`` also lists files deleted from the working tree.
        if name.endswith(".py") and "/tests/" not in name and (root / name).exists():
            digest.update(name.encode())
            digest.update((root / name).read_bytes())
    return {
        "ray_commit": ray.__commit__,
        "checkout_commit": subprocess.check_output(
            ["git", "rev-parse", "HEAD"], cwd=root, text=True
        ).strip(),
        "benchmark_sha256": hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
        "started_at_utc": datetime.datetime.now(datetime.timezone.utc).isoformat(),
        "data_module": str(Path(ray.data.__file__).resolve()),
        "modified_data_source_sha256": digest.hexdigest(),
        "python": platform.python_version(),
        "packages": {
            name: importlib.metadata.version(name)
            for name in ("ray", "numpy", "pandas", "pyarrow", "polars")
        },
    }


def main(args: argparse.Namespace) -> None:
    workloads = make_workloads(args.rows, args.suppliers, args.partitions)
    records = []
    original_context = DataContext.get_current()
    with tempfile.TemporaryDirectory(prefix="ray-cse-") as temp_dir:
        ray.init(
            address="local",
            num_cpus=args.cpus,
            num_gpus=0,
            object_store_memory=args.object_store_mib * 1024**2,
            include_dashboard=False,
            log_to_driver=False,
            _temp_dir=temp_dir,
        )
        try:
            metadata = source_metadata()
            metadata["cluster_resources"] = ray.cluster_resources()
            metadata["args"] = vars(args).copy()
            metadata["args"]["output"] = str(args.output)
            metadata["data_context"] = {
                "shuffle_strategy": ShuffleStrategy.SHUFFLE_V2.value,
                "use_disk_based_hash_shuffle": False,
                "default_hash_shuffle_parallelism": args.partitions,
                "enable_ray_data_reconstruction": False,
                "override_object_store_memory_limit_fraction": (
                    original_context.override_object_store_memory_limit_fraction
                ),
            }
            metadata["timing_scope"] = (
                "Query construction, manual materialization if any, and the final "
                "batch drain, which checksums each batch (digest_s); excludes "
                "input generation/put."
            )
            metadata["inputs"] = {
                workload.name: {
                    "table_rows": workload.input_rows,
                    "table_bytes": workload.input_bytes,
                    "expected_rows": workload.expected.rows,
                    "expected_checksum": workload.expected.checksum,
                }
                for workload in workloads
            }
            for round_index in range(args.warmups + args.runs):
                for workload in workloads:
                    variants = VARIANTS if workload.readers > 1 else ("before", "after")
                    offset = round_index % len(variants)
                    for variant in variants[offset:] + variants[:offset]:
                        record = run_case(workload, variant, args)
                        record["warmup"] = round_index < args.warmups
                        record["round"] = round_index
                        records.append(record)
                        args.output.parent.mkdir(parents=True, exist_ok=True)
                        temporary_output = args.output.with_suffix(".json.tmp")
                        temporary_output.write_text(
                            json.dumps(
                                {
                                    "metadata": metadata,
                                    "records": records,
                                    "summary": summarize(records),
                                },
                                indent=2,
                            )
                            + "\n"
                        )
                        temporary_output.replace(args.output)
            print(json.dumps(summarize(records), indent=2))
        finally:
            DataContext._set_current(original_context)
            ray.shutdown()


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rows", type=int, default=500_000)
    parser.add_argument("--suppliers", type=int, default=10_000)
    parser.add_argument("--rows-per-block", type=int, default=125_000)
    parser.add_argument("--partitions", type=int, default=4)
    parser.add_argument("--cpus", type=int, default=2)
    parser.add_argument("--object-store-mib", type=int, default=512)
    parser.add_argument("--warmups", type=int, default=1)
    parser.add_argument("--runs", type=int, default=5)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    if (
        min(
            args.rows,
            args.suppliers,
            args.rows_per_block,
            args.partitions,
            args.cpus,
            args.runs,
        )
        <= 0
        or args.warmups < 0
        or args.object_store_mib < 128
    ):
        parser.error(
            "Sizes/counts must be positive, warmups >= 0, object store >= 128 MiB"
        )
    return args


if __name__ == "__main__":
    main(parse_args())
