"""Validate DBGEN SF1 Q2, small limits, and actual retained-block spill/replay."""

import argparse
import gc
import hashlib
import json
import statistics
import tempfile
import time
from collections import defaultdict
from dataclasses import dataclass
from pathlib import Path
from typing import Any, ClassVar, Dict, List, Optional

import duckdb
import numpy as np
import pyarrow as pa
from benchmark import ObjectStoreMemorySampler
from plan_dag_cse_benchmark import (
    Q2_COLUMNS,
    Q2_SORT,
    ExecutionMetrics,
    Workload,
    build_query,
    canonicalize,
    make_join_workload,
    source_metadata,
    table_digest,
)

import ray
from ray._private.internal_api import get_memory_info_reply, get_state_from_address
from ray.data._internal.execution.operators.input_data_buffer import InputDataBuffer
from ray.data._internal.execution.streaming_executor import StreamingExecutor
from ray.data.aggregate import Min
from ray.data.context import DataContext, ShuffleStrategy
from ray.data.datatype import DataType
from ray.data.expressions import col, lit

Q2_INPUT_COLUMNS = {
    "region": ["r_regionkey", "r_name"],
    "nation": ["n_nationkey", "n_name", "n_regionkey"],
    "supplier": [
        "s_suppkey",
        "s_name",
        "s_address",
        "s_nationkey",
        "s_phone",
        "s_acctbal",
        "s_comment",
    ],
    "part": ["p_partkey", "p_mfgr", "p_type", "p_size"],
    "partsupp": ["ps_partkey", "ps_suppkey", "ps_supplycost"],
}
SF1_ROWS = {
    "region": 5,
    "nation": 25,
    "supplier": 10_000,
    "part": 200_000,
    "partsupp": 800_000,
}
Q2_SQL = """
SELECT CAST(s_acctbal AS DOUBLE) AS s_acctbal, s_name, n_name,
       p_partkey, p_mfgr, s_address, s_phone, s_comment
FROM part, supplier, partsupp, nation, region
WHERE p_partkey = ps_partkey
  AND s_suppkey = ps_suppkey
  AND p_size = 15
  AND p_type LIKE '%BRASS'
  AND s_nationkey = n_nationkey
  AND n_regionkey = r_regionkey
  AND r_name = 'EUROPE'
  AND ps_supplycost = (
      SELECT MIN(ps_supplycost)
      FROM partsupp, supplier, nation, region
      WHERE p_partkey = ps_partkey
        AND s_suppkey = ps_suppkey
        AND s_nationkey = n_nationkey
        AND n_regionkey = r_regionkey
        AND r_name = 'EUROPE'
  )
ORDER BY s_acctbal DESC, n_name, s_name, p_partkey
LIMIT 100
"""


@dataclass(frozen=True)
class Case:
    name: str
    kind: str
    limit: int = 1
    share: bool = False


def load_reference(data_dir: Path) -> pa.Table:
    manifest = json.loads((data_dir / "manifest.json").read_text())
    if manifest["row_counts"] != SF1_ROWS:
        raise ValueError("Expected complete DBGEN SF1 Q2 inputs")
    for name, information in manifest["files"].items():
        path = data_dir / name
        if hashlib.sha256(path.read_bytes()).hexdigest() != information["sha256"]:
            raise ValueError(f"Immutable benchmark input changed: {name}")
    with pa.memory_map(str(data_dir / "q2-reference.arrow"), "r") as source:
        reference = pa.ipc.open_file(source).read_all()
    if reference.num_rows != 100:
        raise ValueError("Expected the complete ordered Q2 top-100 reference")
    return reference


def prepare_sf1(data_dir: Path) -> None:
    if data_dir.exists():
        load_reference(data_dir)
        print(f"Reusing verified SF1 inputs: {data_dir}", flush=True)
        return
    data_dir.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(
        prefix="tpch-sf1-build-", dir=data_dir.parent
    ) as temporary:
        staging = Path(temporary)
        database = staging / "dbgen.duckdb"
        connection = duckdb.connect(str(database))
        try:
            connection.execute("SET threads=2")
            connection.execute("SET memory_limit='2GB'")
            connection.execute("INSTALL tpch")
            connection.execute("LOAD tpch")
            connection.execute("CALL dbgen(sf=1)")
            row_counts = {
                name: connection.execute(f"SELECT count(*) FROM {name}").fetchone()[0]
                for name in SF1_ROWS
            }
            if row_counts != SF1_ROWS:
                raise AssertionError(f"Unexpected DBGEN SF1 sizes: {row_counts}")
            reference = connection.execute(Q2_SQL).to_arrow_table()
            for name in SF1_ROWS:
                connection.execute(
                    f"COPY {name} TO ? "
                    "(FORMAT PARQUET, COMPRESSION ZSTD, ROW_GROUP_SIZE 125000)",
                    [str(staging / f"{name}.parquet")],
                )
        finally:
            connection.close()
        database.unlink()
        with pa.OSFile(str(staging / "q2-reference.arrow"), "wb") as sink:
            with pa.ipc.new_file(sink, reference.schema) as writer:
                writer.write_table(reference)
        files = {}
        for path in sorted(staging.glob("*.parquet")):
            files[path.name] = {
                "bytes": path.stat().st_size,
                "sha256": hashlib.sha256(path.read_bytes()).hexdigest(),
            }
            path.chmod(0o444)
        manifest = {
            "generator": "DuckDB tpch extension: CALL dbgen(sf=1)",
            "duckdb_version": duckdb.__version__,
            "scale_factor": 1,
            "row_counts": row_counts,
            "files": files,
            "reference_rows": reference.num_rows,
            "reference_sha256": table_digest(reference),
            "reference_sql": Q2_SQL,
        }
        (staging / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
        staging.rename(data_dir)
    load_reference(data_dir)
    print(f"Prepared complete DBGEN SF1 Q2 inputs: {data_dir}", flush=True)


@ray.remote(num_cpus=1)
def allocate_pressure(blocks: int, block_bytes: int) -> List[ray.ObjectRef]:
    return [
        ray.put(np.full(block_bytes, index % 251, dtype=np.uint8))
        for index in range(blocks)
    ]


class Observer(ExecutionMetrics):
    events: ClassVar[List[Dict[str, Any]]] = []
    executors: ClassVar[List[StreamingExecutor]] = []
    spill_enabled: ClassVar[bool] = False
    pressure_bytes: ClassVar[int] = 0
    spill_evidence: ClassVar[Optional[Dict[str, Any]]] = None

    def before_execution_starts(self, executor: StreamingExecutor) -> None:
        self._started = time.perf_counter()
        phase = executor.stats_context.phase or "ordinary"
        self.events.append({"event": "start", "phase": phase})
        self.executors.append(executor)
        if self.spill_enabled and phase == "consumer":
            self._spill_retained_blocks(executor)

    def _spill_retained_blocks(self, executor: StreamingExecutor) -> None:
        retained = list(
            dict.fromkeys(
                ref
                for op in executor._topology
                if isinstance(op, InputDataBuffer) and op.name.startswith("SharedInput")
                for bundle in op._input_data
                for ref in bundle.block_refs
            )
        )
        charged_before = executor._resource_manager._retained_input_bytes
        state = get_state_from_address(ray.get_runtime_context().gcs_address)
        initial = get_memory_info_reply(state).store_stats
        block_bytes = 8 * 1024**2
        pressure = allocate_pressure.remote(
            self.pressure_bytes // block_bytes, block_bytes
        )
        pressure_refs = []
        pressure_finished = False
        try:
            pressure_refs = ray.get(pressure, timeout=60)
            pressure_finished = True
            deadline = time.monotonic() + 20
            while True:
                locations = ray.experimental.get_object_locations(
                    retained, timeout_ms=5000
                )
                if all(
                    ref in locations and locations[ref]["did_spill"] for ref in retained
                ):
                    break
                if time.monotonic() >= deadline:
                    raise AssertionError("Retained blocks did not actually spill")
                time.sleep(0.05)
            after = get_memory_info_reply(state).store_stats
            charged_after = executor._resource_manager._retained_input_bytes
            if not retained or charged_after != charged_before:
                raise AssertionError("Spill must not remove the retained budget charge")
            Observer.spill_evidence = {
                "pressure_bytes": self.pressure_bytes,
                "retained_objects": len(retained),
                "retained_objects_did_spill": len(locations),
                "retained_bytes_before": charged_before,
                "retained_bytes_after": charged_after,
                "serialized_retained_bytes": sum(
                    information["object_size"] for information in locations.values()
                ),
                "pressure_spilled_bytes": after.spilled_bytes_total
                - initial.spilled_bytes_total,
                "restored_bytes_before_replay": after.restored_bytes_total,
            }
        finally:
            pressure_refs.clear()
            if not pressure_finished:
                ray.cancel(pressure, force=True)

    def after_execution_succeeds(self, executor: StreamingExecutor) -> None:
        super().after_execution_succeeds(executor)
        self.records[-1]["observed_stage_duration_s"] = (
            time.perf_counter() - self._started
        )

    def after_execution_fails(
        self, executor: StreamingExecutor, error: Exception
    ) -> None:
        self.events.append(
            {
                "event": "failure",
                "phase": executor.stats_context.phase or "ordinary",
                "exception_type": type(error).__name__,
            }
        )


def build_q2(
    inputs: Dict[str, ray.data.Dataset], variant: str, partitions: int
) -> ray.data.Dataset:
    regional = (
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
        .join(
            inputs["supplier"],
            "inner",
            partitions,
            on=("n_nationkey",),
            right_on=("s_nationkey",),
        )
    )
    if variant == "manual":
        regional = regional.materialize()
    regional_partsupp = (
        inputs["partsupp"]
        .join(
            regional.select_columns(["s_suppkey"]),
            "inner",
            partitions,
            on=("ps_suppkey",),
            right_on=("s_suppkey",),
        )
        .with_column("ps_supplycost_f", col("ps_supplycost").cast(DataType.float64()))
        .select_columns(["ps_partkey", "ps_supplycost_f"])
    )
    minima = regional_partsupp.groupby("ps_partkey").aggregate(
        Min("ps_supplycost_f", alias_name="min_supplycost")
    )
    part = (
        inputs["part"]
        .filter(expr=col("p_size") == 15)
        .filter(expr=col("p_type").str.ends_with("BRASS"))
    )
    main = (
        part.join(
            inputs["partsupp"],
            "inner",
            partitions,
            on=("p_partkey",),
            right_on=("ps_partkey",),
        )
        .with_column("ps_supplycost_f", col("ps_supplycost").cast(DataType.float64()))
        .select_columns(["p_partkey", "p_mfgr", "ps_suppkey", "ps_supplycost_f"])
        .join(
            regional.select_columns(
                [
                    "s_suppkey",
                    "s_name",
                    "s_address",
                    "s_phone",
                    "s_acctbal",
                    "s_comment",
                    "n_name",
                ]
            ),
            "inner",
            partitions,
            on=("ps_suppkey",),
            right_on=("s_suppkey",),
        )
        .select_columns(
            [
                "p_partkey",
                "p_mfgr",
                "ps_supplycost_f",
                "s_acctbal",
                "s_name",
                "s_address",
                "s_phone",
                "s_comment",
                "n_name",
            ]
        )
        .join(
            minima,
            "inner",
            partitions,
            on=("p_partkey",),
            right_on=("ps_partkey",),
            condition=col("ps_supplycost_f") == col("min_supplycost"),
        )
        .with_column("s_acctbal", col("s_acctbal").cast(DataType.float64()))
    )
    return (
        main.select_columns(Q2_COLUMNS)
        .sort(Q2_SORT, descending=[True, False, False, False])
        .limit(100)
    )


def build_limited_query(
    case: Case, inputs: Dict[str, ray.data.Dataset], partitions: int
) -> ray.data.Dataset:
    placeholder = Workload("tree", 1, {}, pa.table({}))
    shared = build_query(placeholder, inputs, "before", partitions)
    if case.kind in ("spill", "overflow"):
        return shared.union(shared)
    branches = []
    for reader in range(2):
        branch = shared
        if case.kind == "sorted":
            branch = branch.sort("id").limit(case.limit)
        elif case.kind == "branches" or (case.kind == "mixed" and reader == 0):
            branch = branch.limit(case.limit)
        branches.append(branch.with_column("reader", lit(reader)))
    query = branches[0].union(branches[1])
    return query.limit(case.limit) if case.kind == "outer" else query


def check_limit_result(case: Case, table: pa.Table, rows: int) -> None:
    if case.kind == "outer":
        if table.num_rows != case.limit:
            raise AssertionError("Outer limit returned the wrong number of rows")
        if case.limit == 0:
            return
    else:
        counts = [
            int((table["reader"].to_numpy() == reader).sum()) for reader in range(2)
        ]
        expected = (
            [case.limit, rows] if case.kind == "mixed" else [case.limit, case.limit]
        )
        if counts != expected:
            raise AssertionError(f"Incorrect per-reader multiplicity: {counts}")
    ids = table["id"].to_numpy()
    if (
        np.any(ids < 0)
        or np.any(ids >= rows)
        or not np.array_equal(table["left_value"].to_numpy(), ids * 3 + 1)
        or not np.array_equal(table["right_value"].to_numpy(), ids * 5 + 2)
        or not np.array_equal(table["dimension_value"].to_numpy(), ids * 7 + 3)
    ):
        raise AssertionError("Limited output contains incorrect values")
    if case.kind == "mixed":
        full_ids = ids[table["reader"].to_numpy() == 1]
        if not np.array_equal(np.sort(full_ids), np.arange(rows)):
            raise AssertionError("Early close discarded or duplicated sibling rows")
    if case.kind == "sorted":
        for reader in range(2):
            selected = ids[table["reader"].to_numpy() == reader]
            if not np.array_equal(np.sort(selected), np.arange(case.limit)):
                raise AssertionError("Sorted limit returned incorrect IDs")


def normalize_q2_currency(table: pa.Table) -> pa.Table:
    balances = table["s_acctbal"].to_numpy()
    cents = pa.array(np.rint(balances * 100).astype(np.int64))
    return table.set_column(
        table.schema.get_field_index("s_acctbal"), "s_acctbal", cents
    )


def regional_supplier_count(data_dir: Path) -> int:
    with duckdb.connect(config={"threads": 2}) as connection:
        return connection.execute(
            """
            SELECT count(*)
            FROM read_parquet(?) AS supplier
            JOIN read_parquet(?) AS nation ON s_nationkey = n_nationkey
            JOIN read_parquet(?) AS region ON n_regionkey = r_regionkey
            WHERE r_name = 'EUROPE'
            """,
            [
                str(data_dir / "supplier.parquet"),
                str(data_dir / "nation.parquet"),
                str(data_dir / "region.parquet"),
            ],
        ).fetchone()[0]


def run_case(
    case: Case,
    variant: str,
    args: argparse.Namespace,
    fixture: Workload,
    reference: Optional[pa.Table],
    expected_regional_rows: Optional[int],
    context_template: DataContext,
) -> Dict[str, Any]:
    context = context_template.copy()
    context._enable_plan_dag_cse = variant == "after"
    context._enable_ray_data_reconstruction = False
    context._plan_dag_cse_assume_immutable_inputs = case.kind == "tpch"
    context.enable_progress_bars = False
    context.print_on_execution_start = False
    context.enable_auto_log_stats = False
    context.enable_stats_summary_collection = False
    context.shuffle_strategy = ShuffleStrategy.SHUFFLE_V2
    context.use_disk_based_hash_shuffle = False
    context.default_hash_shuffle_parallelism = args.partitions
    context.execution_no_progress_timeout_s = 60
    context.custom_execution_callback_classes = [Observer]
    if case.kind == "overflow":
        context._plan_dag_cse_max_retained_bytes = 1024**2
    DataContext._set_current(context)
    Observer.records = []
    Observer.events = []
    Observer.executors = []
    Observer.spill_evidence = None
    Observer.spill_enabled = case.kind == "spill"
    Observer.pressure_bytes = args.object_store_mib * 3 * 1024**2
    inputs = {}
    if case.kind != "tpch":
        inputs = {
            name: ray.data.from_arrow(
                [
                    table.slice(start, min(args.rows_per_block, table.num_rows - start))
                    for start in range(0, table.num_rows, args.rows_per_block)
                ]
            )
            for name, table in fixture.tables.items()
        }
    gc.collect()
    state = get_state_from_address(ray.get_runtime_context().gcs_address)
    initial_store = get_memory_info_reply(state).store_stats
    with ObjectStoreMemorySampler(state, interval_s=0.1) as sampler:
        started = time.perf_counter()
        if case.kind == "tpch":
            inputs = {
                name: ray.data.read_parquet(
                    str(args.data_dir / f"{name}.parquet"),
                    columns=columns,
                    override_num_blocks=args.input_blocks,
                )
                for name, columns in Q2_INPUT_COLUMNS.items()
            }
            query = build_q2(inputs, variant, args.partitions)
        else:
            query = build_limited_query(case, inputs, args.partitions)
        batches = []
        first_batch_s = None
        expected_failure = None
        try:
            for batch in query.iter_batches(batch_format="pyarrow", batch_size=None):
                if first_batch_s is None:
                    first_batch_s = time.perf_counter() - started
                batches.append(batch)
        except RuntimeError as error:
            if case.kind != "overflow" or "retained byte limit exceeded" not in str(
                error
            ):
                raise
            expected_failure = str(error)
        elapsed = time.perf_counter() - started
    final_store = get_memory_info_reply(state).store_stats
    currency_cast_max_abs_error = None
    boundary = [
        stage["boundary"] for stage in Observer.records if stage["boundary"] is not None
    ]
    expected_share = variant == "after" and case.share
    if case.kind == "overflow":
        if not expected_failure or batches:
            raise AssertionError("Overflow did not fail before consumer delivery")
        if any(
            event["event"] == "start" and event["phase"] == "consumer"
            for event in Observer.events
        ):
            raise AssertionError("Consumer started after retention overflow")
        actual = pa.table({})
    else:
        if bool(boundary) != expected_share or len(boundary) > 1:
            raise AssertionError(f"{case.name}: unexpected sharing or clone fallback")
        if boundary and boundary[0]["reader_edges"] != 2:
            raise AssertionError("Expected two independent consumer edges")
        actual = pa.concat_tables(batches) if batches else pa.table({})
        if case.kind == "tpch":
            if boundary and boundary[0]["materialized_rows"] != expected_regional_rows:
                raise AssertionError("CSE selected an unexpected producer result")
            np.testing.assert_array_max_ulp(
                actual["s_acctbal"].to_numpy(),
                reference["s_acctbal"].to_numpy(),
                maxulp=2,
            )
            currency_cast_max_abs_error = float(
                np.max(
                    np.abs(
                        actual["s_acctbal"].to_numpy()
                        - reference["s_acctbal"].to_numpy()
                    ),
                    initial=0,
                )
            )
            observed = canonicalize(normalize_q2_currency(actual))
            expected = canonicalize(normalize_q2_currency(reference))
            if not observed.equals(expected):
                differences = [
                    name
                    for name in expected.column_names
                    if name not in observed.column_names
                    or not observed[name].equals(expected[name])
                ]
                raise AssertionError(
                    "Full SF1 Q2 output differs from independent SQL: "
                    f"rows={observed.num_rows}/{expected.num_rows}, "
                    f"columns={differences}, "
                    f"schemas_equal={observed.schema.equals(expected.schema)}"
                )
            if (
                normalize_q2_currency(actual).select(Q2_COLUMNS).to_pylist()
                != normalize_q2_currency(reference).to_pylist()
            ):
                raise AssertionError("Q2 ordering or tied top-100 selection changed")
        elif case.kind == "spill":
            expected = canonicalize(
                pa.concat_tables([fixture.expected, fixture.expected])
            )
            if not canonicalize(actual).equals(expected):
                raise AssertionError("Spilled replay lost or duplicated rows")
            evidence = Observer.spill_evidence
            if not evidence:
                raise AssertionError("No retained-block spill evidence")
            replay_restore = (
                final_store.restored_bytes_total
                - evidence["restored_bytes_before_replay"]
            )
            if replay_restore <= 0:
                raise AssertionError("Replay did not actually restore spilled data")
            evidence["replay_restored_bytes"] = replay_restore
            if boundary[0]["retained_bytes"] != evidence["retained_bytes_after"]:
                raise AssertionError("Logical retention changed because of spill")
        else:
            check_limit_result(case, actual, args.rows)
    for executor in Observer.executors:
        if any(
            op._input_data
            for op in executor._topology
            if isinstance(op, InputDataBuffer) and op.name.startswith("SharedInput")
        ):
            raise AssertionError("Action-owned retention survived teardown")
    operators = [op for stage in Observer.records for op in stage["operators"]]
    stages = Observer.records
    if args.suite == "limits":
        stages = [
            {
                "phase": stage["phase"],
                "boundary": stage["boundary"],
                "observed_stage_duration_s": stage["observed_stage_duration_s"],
                "operator_count": len(stage["operators"]),
                "join_tasks_finished": sum(
                    op["tasks_finished"]
                    for op in stage["operators"]
                    if op["join_stage"]
                ),
                "join_rows_generated": sum(
                    op["rows_generated"]
                    for op in stage["operators"]
                    if op["join_stage"]
                ),
            }
            for stage in stages
        ]
    result = {
        "case": case.name,
        "variant": variant,
        "duration_s": elapsed,
        "first_batch_s": first_batch_s,
        "rows": actual.num_rows,
        "correct": True,
        "currency_cast_max_abs_error": currency_cast_max_abs_error,
        "shared": bool(boundary),
        "join_tasks_finished": sum(
            op["tasks_finished"] for op in operators if op["join_stage"]
        ),
        "join_rows_generated": sum(
            op["rows_generated"] for op in operators if op["join_stage"]
        ),
        "tasks_finished": sum(op["tasks_finished"] for op in operators),
        "tasks_failed": sum(op["tasks_failed"] for op in operators),
        "peak_object_store_bytes": sampler.peak_used_bytes,
        "spilled_bytes": final_store.spilled_bytes_total
        - initial_store.spilled_bytes_total,
        "restored_bytes": final_store.restored_bytes_total
        - initial_store.restored_bytes_total,
        "expected_failure": expected_failure,
        "boundary": boundary[0] if boundary else None,
        "spill_evidence": Observer.spill_evidence,
        "events": Observer.events,
        "stages": stages,
    }
    Observer.executors = []
    print(
        f"{case.name}/{variant}: {elapsed:.3f}s, "
        f"rows={actual.num_rows}, shared={bool(boundary)}, "
        f"join_tasks={result['join_tasks_finished']}",
        flush=True,
    )
    return result


def summarize(records: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    grouped = defaultdict(list)
    for record in records:
        if not record["warmup"]:
            grouped[(record["case"], record["variant"])].append(record)
    summaries = []
    for (case, variant), runs in grouped.items():
        durations = [run["duration_s"] for run in runs]
        first = [
            run["first_batch_s"] for run in runs if run["first_batch_s"] is not None
        ]
        summaries.append(
            {
                "case": case,
                "variant": variant,
                "runs": len(runs),
                "median_s": statistics.median(durations),
                "min_s": min(durations),
                "max_s": max(durations),
                "median_first_batch_s": statistics.median(first) if first else None,
                "median_join_tasks": statistics.median(
                    run["join_tasks_finished"] for run in runs
                ),
                "median_join_rows": statistics.median(
                    run["join_rows_generated"] for run in runs
                ),
                "shared": all(run["shared"] for run in runs),
                "spilled_bytes": sum(run["spilled_bytes"] for run in runs),
                "restored_bytes": sum(run["restored_bytes"] for run in runs),
            }
        )
    return summaries


def cases_for_suite(suite: str) -> List[Case]:
    if suite == "tpch":
        return [Case("tpch_q2_sf1", "tpch", share=True)]
    if suite == "limits":
        return [
            Case("outer_limit_0", "outer", limit=0),
            Case("outer_limit_1", "outer"),
            Case("outer_limit_10", "outer", limit=10),
            Case("both_branches_limit_1", "branches"),
            Case("mixed_limit_1_and_full", "mixed", share=True),
            Case("both_sorted_limit_1", "sorted", share=True),
        ]
    return [
        Case("retained_spill_replay", "spill", share=True),
        Case("runtime_retention_overflow", "overflow"),
    ]


def main(args: argparse.Namespace) -> None:
    if args.suite == "prepare":
        prepare_sf1(args.data_dir)
        return
    reference = load_reference(args.data_dir) if args.suite == "tpch" else None
    expected_regional_rows = (
        regional_supplier_count(args.data_dir) if reference is not None else None
    )
    rows = args.spill_rows if args.suite == "spill" else args.rows
    fixture = make_join_workload(10 if reference is not None else rows, 1)
    original = DataContext.get_current()
    records = []
    with tempfile.TemporaryDirectory(prefix="ray-cse-extended-") as temporary:
        configuration = {}
        if args.suite == "spill":
            configuration = {
                "object_spilling_config": json.dumps(
                    {
                        "type": "filesystem",
                        "params": {"directory_path": str(Path(temporary) / "spill")},
                    }
                ),
                "object_spilling_threshold": 0.5,
                "max_io_workers": 2,
            }
        ray.init(
            address="local",
            num_cpus=args.cpus,
            num_gpus=0,
            object_store_memory=args.object_store_mib * 1024**2,
            include_dashboard=False,
            log_to_driver=False,
            _temp_dir=temporary,
            _system_config=configuration,
        )
        try:
            metadata = source_metadata()
            metadata["extended_benchmark_sha256"] = hashlib.sha256(
                Path(__file__).read_bytes()
            ).hexdigest()
            metadata["duckdb_version"] = duckdb.__version__
            metadata["args"] = {
                key: str(value) if isinstance(value, Path) else value
                for key, value in vars(args).items()
            }
            metadata["cluster_resources"] = ray.cluster_resources()
            metadata["expected_regional_supplier_rows"] = expected_regional_rows
            metadata["comparison_contract"] = (
                "Q2: exact ordered top-100 values and integer cents; account-balance "
                "SQL/Arrow float casts differ by at most 2 ULP. Unordered limits: "
                "validate all returned values and per-reader counts, not which "
                "otherwise-unordered rows happen to arrive first."
            )
            metadata["timing_scope"] = (
                "Q2 includes Parquet dataset construction/reads, query construction, "
                "manual materialization, and complete ordered result drain. "
                "DBGEN, oracle validation, and in-memory limit input puts are excluded. "
                "Spill durations include forced pressure and are validation, not "
                "comparable performance measurements."
            )
            metadata["input_manifest"] = (
                json.loads((args.data_dir / "manifest.json").read_text())
                if reference is not None
                else None
            )
            rounds = args.runs + args.warmups
            for round_index in range(rounds):
                for case in cases_for_suite(args.suite):
                    variants = (
                        ("before", "manual", "after")
                        if args.suite == "tpch"
                        else ("after",)
                        if args.suite == "spill"
                        else ("before", "after")
                    )
                    offset = round_index % len(variants)
                    for variant in variants[offset:] + variants[:offset]:
                        record = run_case(
                            case,
                            variant,
                            args,
                            fixture,
                            reference,
                            expected_regional_rows,
                            original,
                        )
                        record["round"] = round_index
                        record["warmup"] = round_index < args.warmups
                        records.append(record)
                        args.output.parent.mkdir(parents=True, exist_ok=True)
                        staging = args.output.with_suffix(".json.tmp")
                        staging.write_text(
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
                        staging.replace(args.output)
            current = source_metadata()
            if (
                current["modified_data_source_sha256"]
                != metadata["modified_data_source_sha256"]
                or current["checkout_commit"] != metadata["checkout_commit"]
            ):
                raise AssertionError("Implementation changed during the benchmark")
            if reference is not None:
                load_reference(args.data_dir)
            print(json.dumps(summarize(records), indent=2))
        finally:
            Observer.executors = []
            DataContext._set_current(original)
            ray.shutdown()


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--suite", choices=["prepare", "tpch", "limits", "spill"])
    parser.add_argument("--data-dir", type=Path)
    parser.add_argument("--output", type=Path)
    parser.add_argument("--rows", type=int, default=500_000)
    parser.add_argument("--spill-rows", type=int, default=100_000)
    parser.add_argument("--rows-per-block", type=int, default=125_000)
    parser.add_argument("--input-blocks", type=int, default=4)
    parser.add_argument("--partitions", type=int, default=4)
    parser.add_argument("--cpus", type=int, default=2)
    parser.add_argument("--object-store-mib", type=int)
    parser.add_argument("--warmups", type=int, default=1)
    parser.add_argument("--runs", type=int, default=5)
    args = parser.parse_args()
    if args.suite is None:
        parser.error("--suite is required")
    if args.suite in ("prepare", "tpch") and args.data_dir is None:
        parser.error("--data-dir is required for prepare/tpch")
    if args.suite != "prepare" and args.output is None:
        parser.error("--output is required for measurements")
    if args.object_store_mib is None:
        args.object_store_mib = 128 if args.suite == "spill" else 512
    if (
        min(
            args.rows,
            args.spill_rows,
            args.rows_per_block,
            args.input_blocks,
            args.partitions,
            args.cpus,
            args.runs,
        )
        <= 0
        or args.rows < 10
        or args.warmups < 0
        or args.object_store_mib < 128
    ):
        parser.error("Positive sizes/counts, rows >= 10, store >= 128 MiB are required")
    return args


if __name__ == "__main__":
    # Import callbacks by name instead of serializing driver-only executor state.
    import plan_dag_cse_extended_benchmark as benchmark_module

    benchmark_module.main(benchmark_module.parse_args())
