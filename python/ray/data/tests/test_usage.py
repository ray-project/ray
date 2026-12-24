"""Unit tests for the Ray Data usage-stats collector."""

import json
import sys
from unittest.mock import MagicMock

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import ray
from ray._common.usage import usage_lib
from ray.actor import _ActorClassMethodMetadata
from ray.data._internal.execution.lineage_tracker import LineageTracker
from ray.data._internal.execution.operators.hash_shuffle import (
    HashShufflingOperatorBase,
)
from ray.data._internal.execution.streaming_executor import StreamingExecutor
from ray.data._internal.issue_detection.issue_detector import IssueType
from ray.data._internal.usage import collector, poller, util
from ray.data._internal.usage.actor import (
    _UsageCollectionActor,
    get_or_create_usage_collection_actor,
)
from ray.data._internal.usage.execution_callback import UsageCallback
from ray.data.checkpoint import CheckpointConfig


@pytest.fixture
def mock_record(monkeypatch):
    """Run the usage actor's logic on a local instance instead of the
    cluster-wide actor, capturing the payload it would flush to GCS."""
    recorded = []
    monkeypatch.setattr(
        collector, "_send_to_usage_actor", _UsageCollectionActor().record
    )
    monkeypatch.setattr(
        usage_lib,
        "record_extra_usage_tag",
        lambda key, value: recorded.append((key, value)),
    )
    return recorded


@pytest.fixture
def executor():
    # A fake executor with no issue detection registered, standing in for the
    # StreamingExecutor the callback receives at runtime.
    executor = MagicMock()
    executor.issue_detector_manager = None
    executor.ray_data_reconstruction_enabled = False
    return executor


@pytest.fixture
def reset_collector(monkeypatch):
    monkeypatch.delenv("RAY_DATA_USAGE_DISABLED", raising=False)
    # ``ray.init()`` force-sets RAY_USAGE_STATS_ENABLED=0 whenever it starts a
    # local cluster, and ``ray.data.range`` auto-starts one mid-test. Connect
    # first so the documented opt-in below isn't clobbered.
    ray.init(ignore_reinit_error=True)
    monkeypatch.setenv("RAY_USAGE_STATS_ENABLED", "1")
    # Prometheus isn't running in tests, so stub the counter query fn;
    # the readers degrade to None without any network I/O.
    monkeypatch.setattr(
        collector, "query_prometheus_counters", lambda queries: dict.fromkeys(queries)
    )


def test_round_trip_payload_shape(reset_collector, mock_record, executor):
    """End-to-end: a full callback lifecycle yields a valid payload with
    anonymized plan tree, plan_str, env, and performance filled in."""
    ds = ray.data.range(1).map_batches(lambda b: b)
    callback = UsageCallback(ds._logical_plan)
    callback.before_execution_starts(executor)
    callback.after_execution_succeeds(executor)

    _, payload_json = mock_record[-1]
    payload = json.loads(payload_json)
    entry = payload["executions"][0]
    assert entry["id"] == callback._execution_id
    read_usage_id = collector.make_usage_op_id(0, "ReadRange")
    map_batches_usage_id = collector.make_usage_op_id(1, "MapBatches")
    assert entry["workload"]["plan"] == {
        "usage_id": map_batches_usage_id,
        "op": "MapBatches",
        "inputs": [{"usage_id": read_usage_id, "op": "ReadRange", "inputs": []}],
    }
    assert [(op["usage_id"], op["name"]) for op in entry["workload"]["ops"]] == [
        (read_usage_id, "ReadRange"),
        (map_batches_usage_id, "MapBatches"),
    ]
    assert entry["workload"]["plan_str"] == "MapBatches\n+- ReadRange\n"
    assert "pyarrow" in entry["env"]
    # Everything else is None in this hermetic run (no cluster / Prometheus /
    # scheduling steps) and None fields are omitted from the payload. The delta
    # math is covered by test_compute_delta, the query path by the
    # query_prometheus_counters tests, and the memory / object-lost fields by
    # test_memory_and_object_lost_stats_in_payload.
    assert entry["performance"] == {
        "lineage_reconstruction": {"num_object_lost_task_failures": 0}
    }
    # No issues detected in this run; the key is present and empty.
    assert entry["detected_issues"] == []


def test_memory_and_object_lost_stats_in_payload(reset_collector, mock_record):
    """Object store usage is sampled per scheduling step, and task USS and
    object-lost failures are aggregated across operators at execution end."""
    from ray.data._internal.execution.interfaces import ExecutionResources
    from ray.data._internal.execution.interfaces.distribution_tracker import (
        DistributionTracker,
    )

    def make_metrics(uss_samples, num_object_lost):
        metrics = MagicMock()
        tracker = DistributionTracker()
        for sample in uss_samples:
            tracker.add_sample(sample)
        metrics.max_uss_bytes = tracker
        metrics.num_tasks_failed_object_lost = num_object_lost
        return metrics

    map_op = MagicMock()
    map_op.metrics = make_metrics([100, 300], 1)
    # Hash shuffle finalize tasks are recorded apart from ``op.metrics``.
    shuffle_op = MagicMock(spec=HashShufflingOperatorBase)
    shuffle_op.metrics = make_metrics([], 0)
    shuffle_op._reduce_metrics = make_metrics([200], 2)

    executor = MagicMock()
    executor.issue_detector_manager = None
    executor.ray_data_reconstruction_enabled = False
    executor._topology = {map_op: None, shuffle_op: None}

    ds = ray.data.range(1).map_batches(lambda b: b)
    callback = UsageCallback(ds._logical_plan)
    callback.before_execution_starts(executor)
    for used in (10, 30, 20):
        executor._resource_manager.get_global_usage.return_value = ExecutionResources(
            object_store_memory=used
        )
        callback.on_execution_step(executor)
    callback.after_execution_fails(executor, RuntimeError("boom"))

    perf = json.loads(mock_record[-1][1])["executions"][0]["performance"]
    assert perf["object_store_memory_bytes"] == {
        "num_samples": 3,
        "min": 10,
        "max": 30,
        "mean": 20,
        "sum": 60,
        "variance": 100,
    }
    assert perf["task_max_uss_bytes"] == {
        "num_samples": 3,
        "min": 100,
        "max": 300,
        "mean": 200,
        "sum": 600,
        "variance": 10000,
    }
    assert perf["lineage_reconstruction"]["num_object_lost_task_failures"] == 3


@pytest.mark.parametrize("ray_data_reconstruction,expected", [(True, 3), (False, 5)])
def test_object_reconstruction_attempts_follow_reconstruction_flag(
    reset_collector,
    mock_record,
    executor,
    monkeypatch,
    ray_data_reconstruction,
    expected,
):
    """With Ray Data reconstruction, attempts are counted by the executor's
    lineage tracker (3); otherwise they come from Ray Core's counter in
    Prometheus (5)."""
    executor.ray_data_reconstruction_enabled = ray_data_reconstruction
    executor._lineage_tracker.num_object_reconstruction_attempts = 3
    monkeypatch.setattr(
        UsageCallback,
        "_compute_cluster_deltas",
        lambda self: {collector.METRIC_OBJECT_RECONSTRUCTION_ATTEMPTS: 5},
    )

    callback = UsageCallback(ray.data.range(1)._logical_plan)
    callback.before_execution_starts(executor)
    callback.after_execution_succeeds(executor)

    entry = json.loads(mock_record[-1][1])["executions"][0]
    assert entry["env"]["context"]["enable_ray_data_reconstruction"] is (
        ray_data_reconstruction
    )
    lineage = entry["performance"]["lineage_reconstruction"]
    assert lineage["object_reconstruction_attempts"] == expected


def test_execution_step_no_op_when_disabled(
    reset_collector, mock_record, executor, monkeypatch
):
    """No samples are taken when usage collection is disabled."""
    monkeypatch.setenv("RAY_DATA_USAGE_DISABLED", "1")
    ds = ray.data.range(1).map_batches(lambda b: b)
    callback = UsageCallback(ds._logical_plan)
    callback.before_execution_starts(executor)
    callback.on_execution_step(executor)
    assert callback._object_store_memory.num_samples == 0


@pytest.mark.parametrize("enabled", [True, False])
def test_context_records_ray_data_reconstruction(
    reset_collector, mock_record, executor, enabled
):
    """Reconstruction is recorded as what the executor ran with, which is off
    when the DAG doesn't support it even if the context requested it."""
    executor.ray_data_reconstruction_enabled = enabled
    ds = ray.data.range(1)
    UsageCallback(ds._logical_plan).before_execution_starts(executor)

    _, payload_json = mock_record[-1]
    context = json.loads(payload_json)["executions"][0]["env"]["context"]
    assert context["enable_ray_data_reconstruction"] is enabled


def test_executor_reconstruction_enabled_follows_lineage_tracker():
    ctx = ray.data.DataContext.get_current()
    assert StreamingExecutor(ctx).ray_data_reconstruction_enabled is False
    tracked = StreamingExecutor(ctx)
    tracked._lineage_tracker = LineageTracker()
    assert tracked.ray_data_reconstruction_enabled is True


def test_execution_setting_missing_on_executor_recorded_as_none():
    def missing(executor):
        raise AttributeError("missing")

    def fail(executor):
        raise RuntimeError("boom")

    assert collector.collect_context(MagicMock(), {"field": missing}) == {"field": None}
    with pytest.raises(RuntimeError):
        collector.collect_context(MagicMock(), {"field": fail})


def _checkpointed_write(tmp_path, monkeypatch):
    monkeypatch.setattr(
        ray.data.DataContext.get_current(),
        "checkpoint_config",
        CheckpointConfig("id", str(tmp_path / "ckpt")),
    )
    ray.data.range(10).write_parquet(str(tmp_path / "out"))


def _recorded_contexts(mock_record):
    _, payload_json = mock_record[-1]
    return [e["env"]["context"] for e in json.loads(payload_json)["executions"]]


def _recorded_start_contexts(mock_record):
    contexts = []
    for _, payload_json in mock_record:
        if not isinstance(payload_json, str) or not payload_json.startswith("{"):
            continue
        contexts.extend(
            e["env"]["context"]
            for e in json.loads(payload_json)["executions"]
            if "performance" not in e
        )
    return contexts


def test_execution_settings_read_real_executor(
    reset_collector, mock_record, tmp_path, monkeypatch
):
    """Every execution setting reader works against a real ``StreamingExecutor``."""
    _checkpointed_write(tmp_path, monkeypatch)

    (context,) = _recorded_contexts(mock_record)
    expected_keys = set(collector._EXECUTION_SETTINGS) | set(
        collector.collect_checkpoint_settings(None)
    )
    assert context.keys() == expected_keys
    assert None not in context.values()


def test_checkpoint_settings_recorded(
    reset_collector, mock_record, tmp_path, monkeypatch
):
    _checkpointed_write(tmp_path, monkeypatch)

    (context,) = _recorded_contexts(mock_record)
    assert context["checkpoint_enabled"] is True
    assert context["checkpoint_storage_backend"] == "FILE_STORAGE"
    assert context["checkpoint_write_num_threads"] == 3


def test_checkpoint_settings_recorded_in_start_record(
    reset_collector, mock_record, tmp_path, monkeypatch
):
    """The start record reports checkpointing, so a run whose driver is killed
    before finishing still shows checkpointing was on."""
    _checkpointed_write(tmp_path, monkeypatch)

    (start_context,) = _recorded_start_contexts(mock_record)
    assert start_context["checkpoint_enabled"] is True
    assert start_context["checkpoint_storage_backend"] == "FILE_STORAGE"
    assert start_context["checkpoint_write_num_threads"] == 3


def test_checkpoint_start_record_written_before_generated_load_fails(
    reset_collector, mock_record, tmp_path, monkeypatch
):
    """A resume whose generated-ID checkpoint load fails still records the
    attempted execution's start, with checkpointing enabled."""
    from ray.data.checkpoint.checkpoint_filter import GeneratedIdColumnCheckpointManager

    def fail_load(self, *args, **kwargs):
        raise RuntimeError("broken checkpoint")

    monkeypatch.setattr(
        GeneratedIdColumnCheckpointManager, "load_generated_id_checkpoint", fail_load
    )
    src = tmp_path / "src"
    src.mkdir()
    pq.write_table(pa.table({"x": range(10)}), src / "data.parquet")
    monkeypatch.setattr(
        ray.data.DataContext.get_current(),
        "checkpoint_config",
        CheckpointConfig(
            generated_id_column="generated_id",
            checkpoint_path=str(tmp_path / "ckpt"),
            delete_checkpoint_on_success=False,
        ),
    )

    with pytest.raises(RuntimeError, match="broken checkpoint"):
        ray.data.read_parquet(str(src)).write_parquet(str(tmp_path / "out"))

    payloads = [
        json.loads(payload)
        for _, payload in mock_record
        if isinstance(payload, str) and payload.startswith("{")
    ]
    (entry,) = [e for payload in payloads for e in payload["executions"]]
    assert entry["env"]["context"]["checkpoint_enabled"] is True


def test_checkpoint_write_num_threads_records_only_ints():
    config = MagicMock()
    config.write_num_threads = "s3://bucket/x"
    assert collector._checkpoint_write_num_threads(config) is None


@pytest.mark.parametrize("configured", [True, False])
def test_checkpoint_settings_off_without_checkpointed_write(
    reset_collector, mock_record, tmp_path, monkeypatch, configured
):
    """Checkpointing is recorded as off when it isn't configured, and when it's
    configured but the plan doesn't support it (the planner disables it)."""
    if configured:
        monkeypatch.setattr(
            ray.data.DataContext.get_current(),
            "checkpoint_config",
            CheckpointConfig("id", str(tmp_path / "ckpt")),
        )
    ray.data.range(1).materialize()

    context = _recorded_contexts(mock_record)[-1]
    assert context["checkpoint_enabled"] is False
    assert context["checkpoint_storage_backend"] is None
    assert context["checkpoint_write_num_threads"] is None


def _resume_twice(monkeypatch, mock_record, write, checkpoint_path, **config_kwargs):
    """Run ``write`` twice, the second time resuming from the first run's
    checkpoint. Returns the checkpoint info each run recorded and the size of
    the checkpoint files left by the first run for the second to load."""
    size_bytes = 0
    for run in range(2):
        # A fresh config per run, like a resumed job: a successful run turns
        # off restoring on the config it ran with.
        monkeypatch.setattr(
            ray.data.DataContext.get_current(),
            "checkpoint_config",
            CheckpointConfig(
                delete_checkpoint_on_success=False,
                checkpoint_path=str(checkpoint_path),
                **config_kwargs,
            ),
        )
        write()
        if run == 0:
            size_bytes = _checkpoint_committed_size_bytes(checkpoint_path)
    _, payload_json = mock_record[-1]
    infos = [
        e["performance"]["checkpoint"]
        for e in json.loads(payload_json)["executions"]
        if "checkpoint" in e.get("performance", {})
    ]
    return infos, size_bytes


def _checkpoint_committed_size_bytes(path):
    return sum(
        f.stat().st_size
        for f in path.rglob("*.parquet")
        if not f.name.endswith(".pending.parquet")
    )


def test_checkpoint_restore_recorded_for_id_column(
    reset_collector, mock_record, tmp_path, monkeypatch
):
    """The resumed run loads the 10 IDs the first run committed."""
    infos, size_bytes = _resume_twice(
        monkeypatch,
        mock_record,
        lambda: ray.data.range(10).write_parquet(str(tmp_path / "out")),
        tmp_path / "ckpt",
        id_column="id",
    )
    assert infos[0] == {
        "checkpoint_restored": False,
        "checkpoint_num_committed_ids": 0,
        "checkpoint_committed_size_bytes": 0,
        "checkpoint_load_duration_s": 0.0,
    }
    restored = infos[1]
    duration_s = restored.pop("checkpoint_load_duration_s")
    assert duration_s > 0
    assert restored == {
        "checkpoint_restored": True,
        "checkpoint_num_committed_ids": 10,
        "checkpoint_committed_size_bytes": size_bytes,
    }


def test_checkpoint_restore_recorded_for_generated_id_column(
    reset_collector, mock_record, tmp_path, monkeypatch
):
    """The resumed run finds the one source file fully done."""
    src = tmp_path / "src"
    src.mkdir()
    pq.write_table(pa.table({"x": range(10)}), src / "data.parquet")
    infos, size_bytes = _resume_twice(
        monkeypatch,
        mock_record,
        lambda: ray.data.read_parquet(str(src)).write_parquet(str(tmp_path / "out")),
        tmp_path / "ckpt",
        generated_id_column="generated_id",
    )
    assert infos[0] == {
        "checkpoint_restored": False,
        "checkpoint_num_committed_ids": 0,
        "checkpoint_committed_size_bytes": 0,
        "checkpoint_load_duration_s": 0.0,
        "checkpoint_num_done_read_units": 0,
        "checkpoint_num_partial_row_groups": 0,
    }
    restored = infos[1]
    duration_s = restored.pop("checkpoint_load_duration_s")
    assert duration_s > 0
    assert restored == {
        "checkpoint_restored": True,
        "checkpoint_num_committed_ids": 10,
        "checkpoint_committed_size_bytes": size_bytes,
        "checkpoint_num_done_read_units": 1,
        "checkpoint_num_partial_row_groups": 0,
    }


def test_detected_issues_in_payload(reset_collector, mock_record, monkeypatch):
    """Detected issues are recorded as (issue_type, operator) pairs, serialized
    as a list of ``{"issue_type", "operator"}`` objects in the payload."""
    monkeypatch.setattr(
        collector,
        "physical_op_name_with_id",
        lambda operator, usage_id_map=None, op_name_fn=None: operator,
    )
    executor = MagicMock()
    executor.issue_detector_manager.get_detected_issues.return_value = [
        (IssueType.HANGING, "MapBatches"),
        (IssueType.HIGH_MEMORY, "ReadRange"),
    ]
    ds = ray.data.range(1).map_batches(lambda b: b)
    callback = UsageCallback(ds._logical_plan)
    callback.before_execution_starts(executor)
    callback.after_execution_succeeds(executor)

    _, payload_json = mock_record[-1]
    entry = json.loads(payload_json)["executions"][0]
    assert entry["detected_issues"] == [
        {"issue_type": "hanging", "operator": "MapBatches"},
        {"issue_type": "high memory", "operator": "ReadRange"},
    ]


def test_build_usage_id_map(reset_collector, mock_record):
    ds = ray.data.range(1).map_batches(lambda b: b)
    usage_id_map = collector.build_usage_id_map(ds._logical_plan)

    map_batches_op = ds._logical_plan.dag
    read_op = map_batches_op.input_dependencies[0]
    assert usage_id_map[id(read_op)] == collector.make_usage_op_id(0, "ReadRange")
    assert usage_id_map[id(map_batches_op)] == collector.make_usage_op_id(
        1, "MapBatches"
    )


def test_self_zip_one_usage_id_per_operator(reset_collector, mock_record, executor):
    """``ds.zip(ds)`` reuses the same logical operator instances across both zip
    branches (a shared-node DAG). Each discrete operator must be assigned
    exactly one usage_id."""
    ds = ray.data.range(1).map_batches(lambda b: b)
    zipped = ds.zip(ds)

    callback = UsageCallback(zipped._logical_plan)
    callback.before_execution_starts(executor)
    usage_id_map = collector.build_usage_id_map(zipped._logical_plan)

    _, payload_json = mock_record[-1]
    entry = json.loads(payload_json)["executions"][0]

    recorded_ids = [op["usage_id"] for op in entry["workload"]["ops"]]
    # build_usage_id_map is keyed by operator id, so its length is the number
    # of discrete operators. Each should map to exactly one recorded ID.
    num_discrete_ops = len(usage_id_map)
    assert len(recorded_ids) == len(set(recorded_ids)) == num_discrete_ops


def test_detected_issues_absent_defaults_empty(reset_collector, mock_record, executor):
    """A run with no detected issues leaves detected_issues empty."""
    ds = ray.data.range(1)
    callback = UsageCallback(ds._logical_plan)
    callback.before_execution_starts(executor)
    callback.after_execution_succeeds(executor)

    _, payload_json = mock_record[-1]
    entry = json.loads(payload_json)["executions"][0]
    assert entry["detected_issues"] == []


def test_unknown_operators_anonymized(reset_collector):
    """Custom, user-defined operators / datasources / datasinks defined outside
    ``ray.data.*`` must collapse to sentinel names (``Unknown`` /
    ``ReadCustom`` / ``WriteCustom``) so user-defined class names never
    leak into the payload."""
    from ray.data._internal.logical.operators import Read, Write
    from ray.data.datasource.datasink import Datasink
    from ray.data.datasource.datasource import Datasource

    # Arbitrary LogicalOperator subclass defined in user code.
    class FakeOp:
        name = "FakeOp"
        input_dependencies = []

    assert (
        collector.anonymize_op_name(FakeOp())  # pyrefly: ignore[bad-argument-type]
        == "Unknown"
    )

    # User-defined Datasource: real class living outside ray.data.* should
    # appear as "ReadCustom", not "FakeDatasource".
    class FakeDatasource(Datasource):
        pass

    read_op = Read.__new__(Read)
    object.__setattr__(read_op, "datasource", FakeDatasource())
    assert collector.anonymize_op_name(read_op) == "ReadCustom"

    # User-defined Datasink: same guarantee on the write side.
    class FakeDatasink(Datasink):
        def write(self, blocks, ctx):
            pass

    write_op = Write.__new__(Write)
    object.__setattr__(write_op, "datasink_or_legacy_datasource", FakeDatasink())
    assert collector.anonymize_op_name(write_op) == "WriteCustom"


def test_limit_anonymized_to_class_name(reset_collector, mock_record, executor):
    """Limit's runtime name embeds the row count (e.g. ``limit=10``); telemetry
    must collapse it back to ``Limit`` so the value isn't recorded."""
    ds = ray.data.range(100).limit(10)
    callback = UsageCallback(ds._logical_plan)
    callback.before_execution_starts(executor)
    _, payload_json = mock_record[-1]
    entry = json.loads(payload_json)["executions"][0]
    plan_ops = [op["name"] for op in entry["workload"]["ops"]]
    assert "Limit" in plan_ops
    assert not any(op.startswith("limit=") for op in plan_ops)


def test_does_not_record_when_disabled_via_env_var(
    reset_collector, mock_record, monkeypatch, executor
):
    """Privacy gate: RAY_DATA_USAGE_DISABLED=1 must produce zero side effects."""
    monkeypatch.setenv("RAY_DATA_USAGE_DISABLED", "1")
    ds = ray.data.range(10)
    callback = UsageCallback(ds._logical_plan)
    callback.before_execution_starts(executor)
    callback.after_execution_succeeds(executor)

    assert mock_record == []


def test_does_not_record_when_usage_stats_opted_out(
    reset_collector, mock_record, monkeypatch, executor
):
    """Privacy gate: opting out of Ray usage stats (RAY_USAGE_STATS_ENABLED=0,
    ``ray disable-usage-stats``, etc.) must also disable Ray Data collection."""
    monkeypatch.setenv("RAY_USAGE_STATS_ENABLED", "0")
    ds = ray.data.range(10)
    callback = UsageCallback(ds._logical_plan)
    callback.before_execution_starts(executor)
    callback.after_execution_succeeds(executor)

    assert mock_record == []


def test_does_not_raise_on_internal_errors(
    reset_collector, mock_record, monkeypatch, executor
):
    """Safety: a bug in collection must never break user execution."""
    monkeypatch.setattr(
        collector,
        "collect_workload",
        lambda *_: (_ for _ in ()).throw(RuntimeError("boom")),
    )
    ds = ray.data.range(10)
    callback = UsageCallback(ds._logical_plan)
    callback.before_execution_starts(executor)  # must not raise
    assert mock_record == []


def test_physical_op_name_joins_fused_logical_ops(monkeypatch):
    """A fused physical op maps to multiple logical ops; their anonymized names
    are joined with "->", matching operator fusion's naming."""
    monkeypatch.setattr(collector, "anonymize_op_name", lambda op: op)
    operator = MagicMock()
    operator._logical_operators = ["ReadParquet", "MapBatches", "Filter"]
    assert (
        collector.physical_op_name_with_id(operator)
        == "ReadParquet->MapBatches->Filter"
    )


def test_physical_op_name_includes_usage_ids(monkeypatch):
    monkeypatch.setattr(collector, "anonymize_op_name", lambda op: op)
    operator = MagicMock()
    operator._logical_operators = ["ReadParquet", "MapBatches", "Filter"]
    usage_id_map = {
        id(operator._logical_operators[0]): "aaaaaaaa",
        id(operator._logical_operators[1]): "bbbbbbbb",
        id(operator._logical_operators[2]): "cccccccc",
    }
    assert (
        collector.physical_op_name_with_id(operator, usage_id_map)
        == "ReadParquet-aaaaaaaa->MapBatches-bbbbbbbb->Filter-cccccccc"
    )


def test_physical_op_name_without_logical_ops():
    """An operator with no logical source collapses to "Unknown"."""
    operator = MagicMock()
    operator._logical_operators = []
    assert collector.physical_op_name_with_id(operator) == "Unknown"


def test_compute_delta():
    """Cluster metric deltas (bytes_spilled, node_deaths) are the non-negative
    increase between start and end samples, or None if either sample is missing."""
    assert util.compute_delta(100, 250) == 150
    # Cumulative counters shouldn't go backwards, but clamp to 0 if they do.
    assert util.compute_delta(250, 100) == 0
    assert util.compute_delta(None, 100) is None
    assert util.compute_delta(100, None) is None
    assert util.compute_delta(None, None) is None


def _counter_result(key, value):
    """One series of a ``query_prometheus_counters`` response, tagged with its key."""
    return {"metric": {util._METRIC_KEY_LABEL: key}, "value": [0, value]}


def test_query_prometheus_counters_one_request(monkeypatch):
    """All queries go out unchanged in a single request, and each result is
    matched back to its key."""
    requests_sent = []

    def fake_get(*args, params, **kwargs):
        requests_sent.append(params["query"])
        return MagicMock(
            status_code=200,
            json=lambda: {
                "data": {
                    "result": [
                        _counter_result("a", "3"),
                        _counter_result("b", "4"),
                    ]
                }
            },
        )

    monkeypatch.setattr(util.requests, "get", fake_get)
    assert util.query_prometheus_counters({"a": "sum(x)", "b": "sum(y{L='v'})"}) == {
        "a": 3,
        "b": 4,
    }
    assert requests_sent == [
        'label_replace(sum(x), "ray_data_usage_metric", "a", "", "")'
        ' or label_replace(sum(y{L=\'v\'}), "ray_data_usage_metric", "b", "", "")'
    ]


def test_query_prometheus_counters_no_series_is_zero(monkeypatch):
    """A counter's series only exists after its first event, so a counter with
    no matching series in a successful query counts as zero events, letting a
    counter that first appears mid-execution still produce a delta."""
    resp = MagicMock(
        status_code=200,
        json=lambda: {"data": {"result": [_counter_result("a", "5")]}},
    )
    monkeypatch.setattr(util.requests, "get", lambda *a, **k: resp)
    values = util.query_prometheus_counters({"a": "sum(x)", "b": "sum(y)"})
    assert values == {"a": 5, "b": 0}
    assert util.compute_delta(values["b"], 1) == 1


@pytest.mark.parametrize(
    "get_fn",
    [
        # Non-200 response.
        lambda *a, **k: MagicMock(status_code=500),
        # Prometheus unreachable
        MagicMock(side_effect=util.requests.ConnectionError("no prometheus")),
        # 200 but malformed response body
        lambda *a, **k: MagicMock(status_code=200, json=lambda: {"unexpected": 1}),
    ],
)
def test_query_prometheus_counters_returns_none_on_failure(monkeypatch, get_fn):
    """Each realistic query failure yields None for every counter so usage
    collection never breaks."""
    monkeypatch.setattr(util.requests, "get", get_fn)
    assert util.query_prometheus_counters({"a": "sum(x)", "b": "sum(y)"}) == {
        "a": None,
        "b": None,
    }


def test_session_scoped_metric_query():
    """The query sums the metric, scoped by SessionName plus any extra labels."""
    assert (
        collector._session_scoped_metric_query("m", "sess")
        == "sum(m{SessionName='sess'})"
    )
    assert (
        collector._session_scoped_metric_query("m", "sess", {"State": "Spilled"})
        == "sum(m{State='Spilled',SessionName='sess'})"
    )
    # No session -> unscoped, but extra labels still apply.
    assert collector._session_scoped_metric_query("m", None) == "sum(m)"
    assert (
        collector._session_scoped_metric_query("m", None, {"State": "Spilled"})
        == "sum(m{State='Spilled'})"
    )


def test_cluster_metric_queries(monkeypatch):
    """Each cluster metric is read with its own session-scoped query, using the
    label filters used by the Ray dashboard."""
    queries = []

    def fake_query(qs):
        queries.append(qs)
        return dict.fromkeys(qs, 7)

    monkeypatch.setattr(collector, "_session_name", lambda: "s1")
    monkeypatch.setattr(collector, "query_prometheus_counters", fake_query)
    assert collector.collect_cluster_metrics() == {
        collector.METRIC_BYTES_SPILLED: 7,
        collector.METRIC_NODE_DEATHS: 7,
        collector.METRIC_OOM_KILLS: 7,
        collector.METRIC_UNEXPECTED_WORKER_KILLS: 7,
        collector.METRIC_OBJECT_RECONSTRUCTION_ATTEMPTS: 7,
        collector.METRIC_TASK_RETRIES: 7,
    }
    assert queries == [
        {
            collector.METRIC_BYTES_SPILLED: (
                "sum(ray_spill_manager_objects_bytes"
                "{State='Spilled',SessionName='s1'})"
            ),
            collector.METRIC_NODE_DEATHS: (
                "sum(ray_node_failure_total{SessionName='s1'})"
            ),
            collector.METRIC_OOM_KILLS: (
                "sum(ray_memory_manager_worker_eviction_total{SessionName='s1'})"
            ),
            collector.METRIC_UNEXPECTED_WORKER_KILLS: (
                "sum(ray_node_manager_unexpected_worker_failure_total"
                "{SessionName='s1'})"
            ),
            collector.METRIC_OBJECT_RECONSTRUCTION_ATTEMPTS: (
                "sum(ray_object_recovery_attempts_total"
                "{Type='Reconstruct',SessionName='s1'})"
            ),
            collector.METRIC_TASK_RETRIES: (
                "sum(ray_task_retry_submissions_total{SessionName='s1'})"
            ),
        }
    ]


def test_poller_snapshots():
    """The poller publishes the latest snapshot every poll and pins the first."""
    counter = {"v": 100}
    p = poller.ClusterMetricsPoller(lambda: {"m": counter["v"]})
    assert p.latest_snapshot() is None and p.first_snapshot() is None
    p.poll_once()  # first = latest = 100
    counter["v"] = 500
    p.poll_once()  # latest = 500, first pinned at 100
    assert p.first_snapshot() == {"m": 100}
    assert p.latest_snapshot() == {"m": 500}


def test_callback_deltas_from_captured_baseline(monkeypatch):
    """The callback measures its delta from the baseline it captured at start
    (latest snapshot minus that baseline)."""
    counter = {"v": 100}
    p = poller.ClusterMetricsPoller(lambda: {"m": counter["v"]})
    monkeypatch.setattr(poller, "_poller", p)
    p.poll_once()  # latest = 100
    cb = UsageCallback(MagicMock())
    cb._baseline_snapshot = p.latest_snapshot()  # baseline = 100
    counter["v"] = 500
    p.poll_once()  # latest = 500
    assert cb._compute_cluster_deltas() == {"m": 400}


def test_callback_none_baseline_falls_back_to_first_snapshot(monkeypatch):
    """A callback whose execution started before any poll completed (None
    baseline) measures its delta from the poller's first snapshot."""
    counter = {"v": 100}
    p = poller.ClusterMetricsPoller(lambda: {"m": counter["v"]})
    monkeypatch.setattr(poller, "_poller", p)
    cb = UsageCallback(MagicMock())
    cb._baseline_snapshot = p.latest_snapshot()  # None: no poll completed yet
    assert cb._baseline_snapshot is None
    p.poll_once()  # first = latest = 100
    counter["v"] = 400
    p.poll_once()  # latest = 400
    assert cb._compute_cluster_deltas() == {"m": 300}


def test_poller_polls_immediately_then_sleeps_with_jitter(monkeypatch):
    """The poll loop polls before its first sleep, waits a random fraction of
    the interval once, then sleeps the interval within the jitter bounds."""

    class _StopLoop(Exception):
        pass

    # "poll" or "sleep", in call order.
    events = []
    sleeps = []

    def fake_sleep(s):
        events.append("sleep")
        sleeps.append(s)
        if len(sleeps) >= 3:
            raise _StopLoop

    monkeypatch.setattr(poller.time, "sleep", fake_sleep)
    p = poller.ClusterMetricsPoller(lambda: {"m": 1}, interval_s=60)
    monkeypatch.setattr(p, "poll_once", lambda: events.append("poll"))
    with pytest.raises(_StopLoop):
        p._run()

    assert events == ["poll", "sleep"] * 3
    assert 0 <= sleeps[0] <= 60
    for s in sleeps[1:]:
        assert 60 * (1 - poller._POLL_JITTER) <= s <= 60 * (1 + poller._POLL_JITTER)


def test_cluster_metrics_disabled_skips_poller(
    reset_collector, mock_record, monkeypatch, executor
):
    """RAY_DATA_USAGE_CLUSTER_METRICS_DISABLED=1 never starts the poller and
    records the cluster metric fields as None, while the rest of the payload is
    still recorded."""
    monkeypatch.setenv("RAY_DATA_USAGE_CLUSTER_METRICS_DISABLED", "1")

    def fail_get_poller():
        raise AssertionError("poller must not be used")

    monkeypatch.setattr(
        "ray.data._internal.usage.execution_callback.get_poller", fail_get_poller
    )
    ds = ray.data.range(1).map_batches(lambda b: b)
    callback = UsageCallback(ds._logical_plan)
    callback.before_execution_starts(executor)
    callback.after_execution_succeeds(executor)

    _, payload_json = mock_record[-1]
    entry = json.loads(payload_json)["executions"][0]
    assert entry["workload"]["plan_str"] == "MapBatches\n+- ReadRange\n"
    # None fields are omitted from the payload, so no cluster metrics appear.
    assert entry["performance"] == {
        "lineage_reconstruction": {"num_object_lost_task_failures": 0}
    }


def test_get_or_create_reuses_the_actor_class():
    """Repeated calls must not add entries to Ray's actor method metadata cache."""
    ray.init(ignore_reinit_error=True)
    actor = get_or_create_usage_collection_actor()
    # If the actor was created before the cache was last reset, getting it adds
    # one entry for the handle's methods. Measure after that.
    get_or_create_usage_collection_actor()
    cache_size = len(_ActorClassMethodMetadata._cache)
    for _ in range(3):
        assert get_or_create_usage_collection_actor()._actor_id == actor._actor_id
    assert len(_ActorClassMethodMetadata._cache) == cache_size


if __name__ == "__main__":
    sys.exit(pytest.main(["-v", "-s", __file__]))
