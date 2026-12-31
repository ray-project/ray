"""Tests of the NCCL hang detector's evaluators and RAS reports, in ``ray.train.health.nccl_ras``."""

import json
import logging
import re
import sys
from typing import Dict, List, Optional, Tuple, Union
from unittest.mock import MagicMock

import pytest
from google.protobuf.json_format import MessageToDict

from ray.core.generated.events_health_event_pb2 import (
    HealthCheckerStopped,
    HealthFinding,
)
from ray.train.health import (
    Diagnose,
    HealthState,
    Noop,
    PeriodicHealthCheck,
    ProbeResult,
    Reattempt,
)
from ray.train.health.nccl_ras import evaluators as nccl_ras, utils
from ray.train.health.nccl_ras.check import nccl_hang_check
from ray.train.health.nccl_ras.constants import (
    GRAFANA_STALL_DURATION_S,
    GRAFANA_STATE,
    GRAFANA_STATE_TAG_KEY,
    RAS_HISTORY_MARGIN_POLLS,
    NCCLHangDetectorState,
)
from ray.train.health.nccl_ras.evaluators import ConfirmedHangEvaluator, _to_uri
from ray.train.health.nccl_ras.probe_utils import RASQueryError
from ray.train.health.nccl_ras.utils import RASReport, parse_ras_schema
from ray.train.v2._internal.constants import (
    HANG_DETECTOR_DIRNAME,
    NCCL_RAS_ACTION_ENV_VAR,
    NCCL_RAS_ACTION_FAIL,
    NCCL_RAS_ACTION_OBSERVE,
    NCCL_RAS_CONFIRM_DURATION_S_ENV_VAR,
    NCCL_RAS_MIN_POLL_INTERVAL_S_ENV_VAR,
    TORCH_FR_BUFFER_SIZE_ENV_VAR,
)
from ray.train.v2._internal.health import event_exporter
from ray.train.v2._internal.health.event_exporter import HealthEventExporter
from ray.train.v2._internal.metrics import base as metrics_base

HEALTHY_RAS_JSON = """{
  "nccl_version": "2.28.9",
  "cuda_runtime_version": 12090,
  "cuda_driver_version": 13000,
  "timestamp": "2026-06-19 06:51:56",
  "communicators_count": 1,
  "communicators": [
    {
      "hash": "0x514e98cf4e44862b",
      "secondary_hash": "0x2cd6d618b4a75a5a:0xe6854f9ece96c663",
      "size": 2,
      "ranks_count": 2,
      "missing_ranks_count": 0,
      "ranks": [
        {
          "rank": 0,
          "host": "10.0.77.184",
          "pid": 8813,
          "cuda_dev": 0,
          "nvml_dev": 0,
          "status": {
            "init_state": 0,
            "async_error": 0,
            "finalize_called": false,
            "destroy_flag": false,
            "abort_flag": false
          },
          "collective_counts": {
            "Broadcast": 0,
            "Reduce": 0,
            "AllGather": 0,
            "ReduceScatter": 0,
            "AllReduce": 2
          }
        },
        {
          "rank": 1,
          "host": "10.0.77.184",
          "pid": 8814,
          "cuda_dev": 1,
          "nvml_dev": 1,
          "status": {
            "init_state": 0,
            "async_error": 0,
            "finalize_called": false,
            "destroy_flag": false,
            "abort_flag": false
          },
          "collective_counts": {
            "Broadcast": 0,
            "Reduce": 0,
            "AllGather": 0,
            "ReduceScatter": 0,
            "AllReduce": 2
          }
        }
      ],
      "missing_ranks": [

      ]
    }
  ],
  "ras": {
    "collection_time_sec": 0.000,
    "timeouts_count": 0
  }
}
"""

DEAD_RANK_RAS_JSON = """{
  "nccl_version": "2.28.9",
  "cuda_runtime_version": 12090,
  "cuda_driver_version": 13000,
  "timestamp": "2026-06-19 06:55:57",
  "communicators_count": 1,
  "communicators": [
    {
      "hash": "0xa1349768e9517ed7",
      "secondary_hash": "0x7cbcd4b24fb45306:0x83984de1c6807cf8",
      "size": 2,
      "ranks_count": 1,
      "missing_ranks_count": 1,
      "ranks": [
        {
          "rank": 0,
          "host": "10.0.77.184",
          "pid": 10018,
          "cuda_dev": 0,
          "nvml_dev": 0,
          "status": {
            "init_state": 0,
            "async_error": 0,
            "finalize_called": false,
            "destroy_flag": false,
            "abort_flag": false
          },
          "collective_counts": {
            "Broadcast": 0,
            "Reduce": 0,
            "AllGather": 0,
            "ReduceScatter": 0,
            "AllReduce": 4
          }
        }
      ],
      "missing_ranks": [
        {
          "rank": 1,
          "host": "10.0.77.184",
          "pid": 10017,
          "cuda_dev": 1,
          "nvml_dev": 1
          "status": {
            "unresponsive": true,
            "considered_dead": false
          }
        }
      ]
    }
  ],
  "ras": {
    "collection_time_sec": 0.000,
    "timeouts_count": 0
  }
}
"""

MULTI_COMM_RAS_JSON = """{
  "nccl_version": "2.28.9",
  "cuda_runtime_version": 12090,
  "cuda_driver_version": 13000,
  "timestamp": "2026-06-19 06:56:24",
  "communicators_count": 3,
  "communicators": [
    {
      "hash": "0x4e0104c2022fa2f9",
      "secondary_hash": "0x2989420b68927728:0xa3489b479e521019",
      "size": 2,
      "ranks_count": 2,
      "missing_ranks_count": 0,
      "ranks": [
        {
          "rank": 0,
          "host": "10.0.77.184",
          "pid": 10205,
          "cuda_dev": 2,
          "nvml_dev": 2,
          "status": {
            "init_state": 0,
            "async_error": 0,
            "finalize_called": false,
            "destroy_flag": false,
            "abort_flag": false
          },
          "collective_counts": {
            "Broadcast": 0,
            "Reduce": 0,
            "AllGather": 0,
            "ReduceScatter": 0,
            "AllReduce": 10
          }
        },
        {
          "rank": 1,
          "host": "10.0.77.184",
          "pid": 10207,
          "cuda_dev": 3,
          "nvml_dev": 3,
          "status": {
            "init_state": 0,
            "async_error": 0,
            "finalize_called": false,
            "destroy_flag": false,
            "abort_flag": false
          },
          "collective_counts": {
            "Broadcast": 0,
            "Reduce": 0,
            "AllGather": 0,
            "ReduceScatter": 0,
            "AllReduce": 3
          }
        }
      ],
      "missing_ranks": [

      ]
    },
    {
      "hash": "0xbeebea5449e0a7e7",
      "secondary_hash": "0x9a74279db0437c16:0x9619aa8eb56f866b",
      "size": 2,
      "ranks_count": 2,
      "missing_ranks_count": 0,
      "ranks": [
        {
          "rank": 0,
          "host": "10.0.77.184",
          "pid": 10206,
          "cuda_dev": 0,
          "nvml_dev": 0,
          "status": {
            "init_state": 0,
            "async_error": 0,
            "finalize_called": false,
            "destroy_flag": false,
            "abort_flag": false
          },
          "collective_counts": {
            "Broadcast": 0,
            "Reduce": 0,
            "AllGather": 0,
            "ReduceScatter": 0,
            "AllReduce": 10
          }
        },
        {
          "rank": 1,
          "host": "10.0.77.184",
          "pid": 10204,
          "cuda_dev": 1,
          "nvml_dev": 1,
          "status": {
            "init_state": 0,
            "async_error": 0,
            "finalize_called": false,
            "destroy_flag": false,
            "abort_flag": false
          },
          "collective_counts": {
            "Broadcast": 0,
            "Reduce": 0,
            "AllGather": 0,
            "ReduceScatter": 0,
            "AllReduce": 10
          }
        }
      ],
      "missing_ranks": [

      ]
    },
    {
      "hash": "0xd0d47b5885b3b54b",
      "secondary_hash": "0xac5cb8a1ec16897a:0xa8023b92f14293cf",
      "size": 4,
      "ranks_count": 4,
      "missing_ranks_count": 0,
      "ranks": [
        {
          "rank": 0,
          "host": "10.0.77.184",
          "pid": 10206,
          "cuda_dev": 0,
          "nvml_dev": 0,
          "status": {
            "init_state": 0,
            "async_error": 0,
            "finalize_called": false,
            "destroy_flag": false,
            "abort_flag": false
          },
          "collective_counts": {
            "Broadcast": 0,
            "Reduce": 0,
            "AllGather": 0,
            "ReduceScatter": 0,
            "AllReduce": 1
          }
        },
        {
          "rank": 1,
          "host": "10.0.77.184",
          "pid": 10204,
          "cuda_dev": 1,
          "nvml_dev": 1,
          "status": {
            "init_state": 0,
            "async_error": 0,
            "finalize_called": false,
            "destroy_flag": false,
            "abort_flag": false
          },
          "collective_counts": {
            "Broadcast": 0,
            "Reduce": 0,
            "AllGather": 0,
            "ReduceScatter": 0,
            "AllReduce": 1
          }
        },
        {
          "rank": 2,
          "host": "10.0.77.184",
          "pid": 10205,
          "cuda_dev": 2,
          "nvml_dev": 2,
          "status": {
            "init_state": 0,
            "async_error": 0,
            "finalize_called": false,
            "destroy_flag": false,
            "abort_flag": false
          },
          "collective_counts": {
            "Broadcast": 0,
            "Reduce": 0,
            "AllGather": 0,
            "ReduceScatter": 0,
            "AllReduce": 1
          }
        },
        {
          "rank": 3,
          "host": "10.0.77.184",
          "pid": 10207,
          "cuda_dev": 3,
          "nvml_dev": 3,
          "status": {
            "init_state": 0,
            "async_error": 0,
            "finalize_called": false,
            "destroy_flag": false,
            "abort_flag": false
          },
          "collective_counts": {
            "Broadcast": 0,
            "Reduce": 0,
            "AllGather": 0,
            "ReduceScatter": 0,
            "AllReduce": 1
          }
        }
      ],
      "missing_ranks": [

      ]
    }
  ],
  "ras": {
    "collection_time_sec": 0.000,
    "timeouts_count": 0
  }
}
"""


def test_parse_healthy_ras_example():
    # Every rank at the same op-count -> healthy, no mismatched comms.
    report = parse_ras_schema(HEALTHY_RAS_JSON)
    assert report.mismatched_comms == set()
    assert report.raw_json == HEALTHY_RAS_JSON
    # The host and pid of every rank are what joins a RAS rank to its Ray
    # Train worker, so the parser has to keep them.
    assert report.comm_rank_processes["0x514e98cf4e44862b"] == {
        0: ("10.0.77.184", 8813),
        1: ("10.0.77.184", 8814),
    }


def test_parse_ras_missing_comma():
    # NCCL 2.28.9 emits missing_ranks[] with no comma before the nested "status",
    # which is invalid JSON until parse_ras_schema repairs it.
    with pytest.raises(json.JSONDecodeError):
        json.loads(DEAD_RANK_RAS_JSON)

    report = parse_ras_schema(DEAD_RANK_RAS_JSON)
    assert report.raw_json == DEAD_RANK_RAS_JSON
    assert report.comm_op_counts["0xa1349768e9517ed7"] == {
        0: {
            "Broadcast": 0,
            "Reduce": 0,
            "AllGather": 0,
            "ReduceScatter": 0,
            "AllReduce": 4,
        }
    }
    assert report.mismatched_comms == set()


def test_parse_multicomm_ras_example():
    # Three communicators, but only 0x4e01... diverges
    report = parse_ras_schema(MULTI_COMM_RAS_JSON)
    assert report.mismatched_comms == {"0x4e0104c2022fa2f9"}
    counts = report.comm_op_counts["0x4e0104c2022fa2f9"]
    assert counts[1]["AllReduce"] < counts[0]["AllReduce"]


@pytest.mark.parametrize(
    "ras_json", ["not json", "{}", '{"communicators": [{"hash": "0x1"}]}']
)
def test_parse_unexpected_output_is_none(ras_json):
    assert parse_ras_schema(ras_json) is None


# ---------------------------------------------------------------------------
# Detection: the check driven like the HealthManager drives it
# ---------------------------------------------------------------------------

TEXT_REPORT = "NCCL RAS text report"
_NODE = "node-a"


def make_train_worker(
    world_rank: int, node_ip: str, pid: int, node_id: str = _NODE
) -> MagicMock:
    worker = MagicMock()
    worker.distributed_context.world_rank = world_rank
    worker.metadata.node_id = node_id
    worker.metadata.node_ip = node_ip
    worker.metadata.pid = pid
    return worker


_DEFAULT_WORKERS = [
    make_train_worker(0, "10.0.0.1", 100),
    make_train_worker(1, "10.0.0.1", 101),
]

# The diagnostics a confirmed hang captures, in the order they are uploaded.
_ALL_DIAGNOSTICS = [
    nccl_ras.FLIGHT_RECORDER_TOOL,
    nccl_ras.NVIDIA_SMI_TOOL,
    nccl_ras.NCCL_RAS_TOOL,
    nccl_ras.STACK_TRACES_TOOL,
]
_PROBE_OF_TOOL = {
    nccl_ras.FLIGHT_RECORDER_TOOL: "FlightRecorderProbe",
    nccl_ras.NVIDIA_SMI_TOOL: "NvidiaSmiProbe",
    nccl_ras.NCCL_RAS_TOOL: "NCCLRASTextProbe",
    nccl_ras.STACK_TRACES_TOOL: "StackTraceProbe",
}


def to_ras_json(report: RASReport) -> str:
    """Write a report as ``ncclras -f json`` would, with every rank RUNNING."""
    running = {
        "init_state": 0,
        "async_error": 0,
        "finalize_called": False,
        "destroy_flag": False,
        "abort_flag": False,
    }
    communicators = []
    for comm_id, ranks in report.comm_op_counts.items():
        processes = report.comm_rank_processes.get(comm_id, {})
        communicators.append(
            {
                "hash": comm_id,
                "ranks": [
                    {
                        "rank": rank,
                        "host": processes.get(rank, ("10.255.255.255", 0))[0],
                        "pid": processes.get(rank, ("10.255.255.255", 0))[1],
                        "status": running,
                        "collective_counts": counts,
                    }
                    for rank, counts in ranks.items()
                ],
            }
        )
    return json.dumps({"timestamp": report.timestamp, "communicators": communicators})


class Detector:
    """The NCCL hang check, driven like the ``HealthManager`` drives it: each
    tick gives the evaluator one new ``NCCLRASProbe`` report, and a
    ``Diagnose`` it returns is run at once.

    Args:
        check: The check to drive.
        worker_group: The attempt's worker group.

    Attributes:
        worker_group: The attempt's worker group.
        evaluator: The check's ``NCCLHangEvaluator``.
        diagnoses: The probe names of each ``Diagnose`` that ran.
        text_results: The ``NCCLRASTextProbe`` results the ``Diagnose``\\ s get,
            in turn. Each gets ``TEXT_REPORT`` once these run out.
        results: Results that replace the default ones, by probe name.
    """

    def __init__(self, check: PeriodicHealthCheck, worker_group: MagicMock):
        self.worker_group = worker_group
        (self.evaluator,) = check.evaluator_creator()
        self.diagnoses: List[List[str]] = []
        self.text_results: List[ProbeResult] = []
        self.results: Dict[str, Dict] = {}
        self._time_s = 0.0
        self._state: Optional[HealthState] = None

    def tick(self, poll: Union[RASReport, Exception]):
        """One poll that ``NCCLRASProbe`` answered with ``poll``.

        Args:
            poll: The report, or the query's error.

        Returns:
            The decision, after running a ``Diagnose``.
        """
        self._time_s += 1
        if isinstance(poll, Exception):
            result = ProbeResult(error=poll, timestamp_s=self._time_s)
        else:
            result = ProbeResult(detail=to_ras_json(poll), timestamp_s=self._time_s)
        self._state = HealthState(probe_results={"NCCLRASProbe": {_NODE: result}})
        return self.run(self.evaluator.evaluate(self._state))

    def tick_without_a_new_report(self):
        """A controller tick between two polls: the same report again."""
        return self.run(self.evaluator.evaluate(self._state))

    def run(self, decision):
        if not isinstance(decision, Diagnose):
            return decision
        (check,) = decision.checks
        probes = check.probe_creator()
        self.diagnoses.append([probe.probe_name() for probe in probes])
        state = HealthState(
            probe_results={
                probe.probe_name(): self.result_of(probe.probe_name())
                for probe in probes
            }
        )
        (evaluator,) = check.evaluator_creator()
        return evaluator.evaluate(state)

    def result_of(self, probe_name: str) -> Dict:
        if probe_name in self.results:
            return self.results[probe_name]
        workers = self.worker_group.get_workers()
        if probe_name == "NCCLRASTextProbe":
            result = (
                self.text_results.pop(0)
                if self.text_results
                else ProbeResult(detail=TEXT_REPORT)
            )
            return {_NODE: result}
        if probe_name == "NvidiaSmiProbe":
            return {
                node_id: ProbeResult(detail=f"GPUs of {node_id}")
                for node_id in sorted({w.metadata.node_id for w in workers})
            }
        ranks = [w.distributed_context.world_rank for w in workers]
        return {
            rank: ProbeResult(detail=f"{probe_name} of rank {rank}") for rank in ranks
        }


def make_run_context() -> MagicMock:
    """A run named ``test`` that stores its diagnostics under ``/exp``."""
    run_context = MagicMock()
    run_context.get_run_config.return_value.name = "test"
    run_context.run_id = "test-run-id"
    run_context.run_config.storage_context.experiment_fs_path = "/exp"
    return run_context


def make_detector(
    monkeypatch: pytest.MonkeyPatch,
    action: str,
    confirm_count: int,
    first_suspicion_polls: int = 1,
    periodic_warn_every_polls: int = 2,
    workers: Optional[List[MagicMock]] = None,
    event_exporter: Optional[HealthEventExporter] = None,
) -> Detector:
    """Build the check, configured by its env vars.

    The detector confirms hangs on consecutive frozen polls but is configured in
    seconds, so a 1s poll interval makes every "seconds" knob equal a poll count.

    Args:
        monkeypatch: Sets the env vars and escalation milestones.
        action: ``fail`` or ``observe``.
        confirm_count: Consecutive frozen polls that confirm a hang.
        first_suspicion_polls: Frozen polls before the first warning (60s in
            production, shrunk so the small ``confirm_count``\\ s here reach it).
        periodic_warn_every_polls: Frozen polls between reminders (120s in
            production).
        workers: The worker group's workers.
        event_exporter: Exports the detector's HealthEvents.

    Returns:
        The detector.
    """
    monkeypatch.setenv(NCCL_RAS_ACTION_ENV_VAR, action)
    monkeypatch.setenv(NCCL_RAS_CONFIRM_DURATION_S_ENV_VAR, str(confirm_count))
    monkeypatch.setenv(NCCL_RAS_MIN_POLL_INTERVAL_S_ENV_VAR, "1")
    monkeypatch.setenv(TORCH_FR_BUFFER_SIZE_ENV_VAR, "2000")
    monkeypatch.setattr(
        nccl_ras, "FIRST_SUSPICION_AFTER_S", float(first_suspicion_polls)
    )
    monkeypatch.setattr(
        nccl_ras, "PERIODIC_WARN_EVERY_S", float(periodic_warn_every_polls)
    )

    worker_group = MagicMock()
    worker_group.get_workers.return_value = (
        _DEFAULT_WORKERS if workers is None else workers
    )
    check = nccl_hang_check(make_run_context(), lambda: worker_group, event_exporter)
    detector = Detector(check, worker_group)
    assert detector.evaluator._confirm_poll_counts == confirm_count
    return detector


@pytest.fixture(autouse=True)
def uploads(monkeypatch):
    """Capture each upload as ``(fs_path, {filename: contents})``."""
    calls = []

    def fake_upload(local_dir, filesystem, fs_path):
        from pathlib import Path

        calls.append(
            (fs_path, {p.name: p.read_text() for p in Path(local_dir).iterdir()})
        )

    monkeypatch.setattr(nccl_ras, "_upload_to_fs_path", fake_upload)
    return calls


def uploaded_tools(uploads):
    return [fs_path.rsplit("/", 1)[1] for fs_path, _ in uploads]


class MockGauge:
    """Stand-in for ``ray.util.metrics.Gauge`` that keeps the values set."""

    def __init__(self, name: str, description: str, tag_keys: tuple = ()):
        self.name = name
        self.values: Dict[frozenset, float] = {}

    def set(self, value: float, tags: Dict[str, str]):
        self.values[frozenset(tags.items())] = value


@pytest.fixture(autouse=True)
def mock_gauge(monkeypatch):
    monkeypatch.setattr(metrics_base, "Gauge", MockGauge)


def recorded_detector_metrics(evaluator):
    """The detector's ``(state, stall duration)`` metrics as last recorded."""
    state_metric = evaluator._metrics[GRAFANA_STATE]
    (state,) = [s for s in NCCLHangDetectorState if state_metric.get_value(s)]
    return state, evaluator._metrics[GRAFANA_STALL_DURATION_S].get_value()


_COMM_A = "0x2b9ffd12ea17b069"
_COMM_B = "0xced5b798f46495a3"

# A rank's spec is either an AllReduce count (int) or an explicit op->count map.
_RankCounts = Dict[int, Union[int, Dict[str, int]]]


def create_report(
    comms: Optional[Dict[str, _RankCounts]] = None,
    processes: Optional[Dict[str, Dict[int, Tuple[str, int]]]] = None,
):
    """Build a RASReport from ``{comm_id: {global_rank: counts}}`` specs.

    A rank's ``counts`` is either an ``AllReduce`` count (int) or an explicit
    ``{op_name: count}`` mapping. Every rank is reported as RUNNING.
    ``processes`` is the ``{comm_id: {rank: (host, pid)}}`` RAS reports.
    """
    comms = comms or {}
    comm_op_counts = {
        comm_id: {
            rank: ({"AllReduce": c} if isinstance(c, int) else dict(c))
            for rank, c in ranks.items()
        }
        for comm_id, ranks in comms.items()
    }
    comm_rank_status = {
        comm_id: {rank: "RUNNING" for rank in ranks} for comm_id, ranks in comms.items()
    }
    return RASReport(
        timestamp="2026-06-19 00:00:00",
        comm_op_counts=comm_op_counts,
        comm_rank_status=comm_rank_status,
        comm_rank_processes=processes or {},
        raw_json="",
    )


def create_single_comm_report(counts, comm_id=_COMM_A):
    """One communicator with ``{global_rank: AllReduce count}``."""
    return create_report(comms={comm_id: counts})


def create_healthy_report():
    """A report with no communicators, so nothing is ever mismatched."""
    return create_report()


def create_two_op_report(allgather):
    """Comm A with a skewed AllReduce and an AllGather at ``allgather`` on both ranks."""
    return create_report(
        comms={
            _COMM_A: {
                0: {"AllReduce": 5, "AllGather": allgather},
                1: {"AllReduce": 4, "AllGather": allgather},
            }
        }
    )


# A frozen, mismatched communicator: confirmed after the baseline + 2 polls.
_FROZEN = create_single_comm_report({1: 5, 2: 4})
# The same communicator after both ranks launched one more AllReduce.
_RESUMED = create_single_comm_report({1: 6, 2: 5})

# Each case is the expected number of confirm counts and simulated NCCL RAS polls.
# The first poll of every case is a baseline: there is nothing to diff it against.
_STREAK_CASES = [
    pytest.param(
        3,
        [
            (_FROZEN, {}),
            (_FROZEN, {_COMM_A: 1}),
            (create_healthy_report(), {}),
        ],
        id="healthy_poll_resets_streak",
    ),
    pytest.param(
        2,
        [
            (create_single_comm_report({1: 5, 2: 3}), {}),
            (create_single_comm_report({1: 9, 2: 5}), {}),
            (create_single_comm_report({1: 15, 2: 8}), {}),
            (create_single_comm_report({1: 20, 2: 14}), {}),
        ],
        id="skewed_but_advancing_never_deadlocks",
    ),
    pytest.param(
        2,
        [
            (create_single_comm_report({2: 5, 3: 3}), {}),
            (create_single_comm_report({2: 8, 3: 6}), {}),
            # Rank 3 froze but rank 2 still moved, so the comm isn't frozen.
            (create_single_comm_report({2: 10, 3: 6}), {}),
            (create_single_comm_report({2: 10, 3: 6}), {_COMM_A: 1}),
            (create_single_comm_report({2: 10, 3: 6}), "1 communicator(s)"),
        ],
        id="advancing_then_freezing_deadlocks",
    ),
    pytest.param(
        2,
        [
            (create_two_op_report(2), {}),
            (create_two_op_report(2), {_COMM_A: 1}),
            (create_two_op_report(2), "1 communicator(s)"),
        ],
        id="every_op_frozen_deadlocks",
    ),
    pytest.param(
        2,
        # AllGather keeps advancing, so the ranks are alive and the stale
        # AllReduce skew must not be treated as a hang.
        [
            (create_two_op_report(2), {}),
            (create_two_op_report(3), {}),
            (create_two_op_report(4), {}),
        ],
        id="another_op_advancing_is_not_a_hang",
    ),
    pytest.param(
        2,
        # A deadlocks while B stays skewed but advancing: only A is confirmed.
        [
            (create_report({_COMM_A: {2: 5, 3: 6}, _COMM_B: {0: 5, 1: 4}}), {}),
            (
                create_report({_COMM_A: {2: 5, 3: 6}, _COMM_B: {0: 7, 1: 6}}),
                {_COMM_A: 1},
            ),
            (
                create_report({_COMM_A: {2: 5, 3: 6}, _COMM_B: {0: 9, 1: 8}}),
                "1 communicator(s)",
            ),
        ],
        id="communicators_streak_independently",
    ),
    pytest.param(
        2,
        # B appears already skewed; it cannot be flagged on the poll it first
        # appears in (no baseline to diff against).
        [
            (create_report({_COMM_A: {0: 2, 1: 2}}), {}),
            (create_report({_COMM_A: {0: 3, 1: 3}}), {}),
            (create_report({_COMM_A: {0: 4, 1: 4}, _COMM_B: {0: 7, 1: 5}}), {}),
            (
                create_report({_COMM_A: {0: 5, 1: 5}, _COMM_B: {0: 7, 1: 5}}),
                {_COMM_B: 1},
            ),
            (
                create_report({_COMM_A: {0: 6, 1: 6}, _COMM_B: {0: 7, 1: 5}}),
                "1 communicator(s)",
            ),
        ],
        id="added_communicator_needs_a_baseline",
    ),
    pytest.param(
        2,
        # A's process group is destroyed mid-streak: its streak is dropped and
        # B keeps being evaluated on its own.
        [
            (create_report({_COMM_A: {2: 5, 3: 4}, _COMM_B: {0: 2, 1: 2}}), {}),
            (
                create_report({_COMM_A: {2: 5, 3: 4}, _COMM_B: {0: 3, 1: 3}}),
                {_COMM_A: 1},
            ),
            (create_report({_COMM_B: {0: 6, 1: 4}}), {}),
            (create_report({_COMM_B: {0: 9, 1: 6}}), {}),
        ],
        id="removed_communicator_drops_its_streak",
    ),
]


@pytest.mark.parametrize("confirm_count,polls", _STREAK_CASES)
def test_frozen_streaks(monkeypatch, confirm_count, polls):
    # A communicator is deadlocked only once it is mismatched and *no* rank
    # advanced *any* op for `confirm_count` consecutive polls.
    detector = make_detector(
        monkeypatch, NCCL_RAS_ACTION_FAIL, confirm_count=confirm_count
    )

    for i, (report, expected) in enumerate(polls):
        decision = detector.tick(report)
        if isinstance(expected, str):
            assert isinstance(decision, Reattempt), f"after poll {i}"
            assert re.search(re.escape(expected), decision.reason)
        else:
            assert not isinstance(decision, Reattempt), f"after poll {i}"
            assert detector.evaluator.comm_deadlock_count == expected, f"after poll {i}"


def test_no_new_report_is_noop(monkeypatch):
    # The controller evaluates (~2s) far more often than NCCLRASProbe is polled
    # (15s). An evaluation with no new report must leave detection state, and
    # the RAS history, untouched.
    detector = make_detector(monkeypatch, NCCL_RAS_ACTION_OBSERVE, confirm_count=1)

    detector.tick(create_single_comm_report({2: 5, 3: 3}))
    first_report = detector.evaluator.prev_report
    assert first_report is not None
    assert isinstance(detector.tick_without_a_new_report(), Noop)
    assert detector.evaluator.prev_report is first_report
    assert list(detector.evaluator.ras_history) == [first_report]


# ---------------------------------------------------------------------------
# Confirmed hang: which diagnostics are captured and what the decision says
# ---------------------------------------------------------------------------


def confirm_hang(detector) -> Union[Reattempt, Noop]:
    """Drive a detector with confirm_count=2 to its hang."""
    detector.tick(_FROZEN)  # baseline
    detector.tick(_FROZEN)  # frozen -> 1/2
    return detector.tick(_FROZEN)  # frozen -> 2/2


def test_flight_recorder_needs_its_buffer(monkeypatch, uploads):
    # The ring buffer has to be armed, so an unarmed one dumps nothing.
    detector = make_detector(monkeypatch, NCCL_RAS_ACTION_FAIL, confirm_count=2)
    monkeypatch.delenv(TORCH_FR_BUFFER_SIZE_ENV_VAR)

    decision = confirm_hang(detector)

    assert "FlightRecorderProbe" not in detector.diagnoses[-1]
    assert uploaded_tools(uploads) == _ALL_DIAGNOSTICS[1:]
    assert "flight_recorder" not in decision.reason


_MESSAGE_CASES = [
    pytest.param({}, id="all_produced"),
    pytest.param({tool: "raises" for tool in _ALL_DIAGNOSTICS}, id="all_raise"),
] + [
    pytest.param({tool: outcome}, id=f"{tool}_{outcome}")
    for tool in _ALL_DIAGNOSTICS
    for outcome in ("raises", "absent")
    # The RAS history always has the report that confirmed the hang.
    if (tool, outcome) != (nccl_ras.NCCL_RAS_TOOL, "absent")
]


@pytest.mark.parametrize("diagnostics", _MESSAGE_CASES)
def test_confirmed_hang_message(monkeypatch, uploads, diagnostics):
    # The decision points the user at exactly the diagnostics that were
    # uploaded. One with nothing to record leaves no empty folder behind.
    detector = make_detector(monkeypatch, NCCL_RAS_ACTION_FAIL, confirm_count=2)
    record_upload = nccl_ras._upload_to_fs_path

    def flaky_upload(local_dir, filesystem, fs_path):
        if diagnostics.get(fs_path.rsplit("/", 1)[1]) == "raises":
            raise RuntimeError("upload failed")
        record_upload(local_dir, filesystem, fs_path)

    monkeypatch.setattr(nccl_ras, "_upload_to_fs_path", flaky_upload)
    for tool, outcome in diagnostics.items():
        if outcome == "absent":
            detector.results[_PROBE_OF_TOOL[tool]] = {}

    decision = confirm_hang(detector)

    assert isinstance(decision, Reattempt)
    produced = [tool for tool in _ALL_DIAGNOSTICS if tool not in diagnostics]
    assert uploaded_tools(uploads) == produced
    for tool in _ALL_DIAGNOSTICS:
        in_message = f"/exp/{HANG_DETECTOR_DIRNAME}/{tool}" in decision.reason
        assert in_message is (tool in produced)
    assert detector.evaluator._is_ras_degraded is False


@pytest.mark.parametrize("action", [NCCL_RAS_ACTION_FAIL, NCCL_RAS_ACTION_OBSERVE])
def test_confirmed_hang_action(monkeypatch, caplog, propagate_logs, uploads, action):
    # Fail mode reattempts; observe mode logs the same message and keeps
    # training. Both capture every diagnostic: observing is worthless without
    # them.
    detector = make_detector(monkeypatch, action, confirm_count=2)

    with caplog.at_level(logging.WARNING, logger=nccl_ras.logger.name):
        decision = confirm_hang(detector)

    if action == NCCL_RAS_ACTION_FAIL:
        # The controller raises it as a HealthCheckError.
        assert isinstance(decision, Reattempt)
        message = decision.reason
    else:
        assert isinstance(decision, Noop)
        message = caplog.text
    assert "NCCL hang detected by the Ray Train NCCL hang detector!" in message
    assert "1 communicator(s)" in message
    # NCCL's text report is fetched when the hang is first suspected, then
    # again with the other diagnostics.
    assert detector.diagnoses == [
        ["NCCLRASTextProbe"],
        [
            "FlightRecorderProbe",
            "NvidiaSmiProbe",
            "NCCLRASTextProbe",
            "StackTraceProbe",
        ],
    ]
    assert uploaded_tools(uploads) == _ALL_DIAGNOSTICS
    (ras_files,) = [files for path, files in uploads if path.endswith("/nccl_ras")]
    assert ras_files["ncclras_report.txt"] == TEXT_REPORT


def test_confirmed_hang_is_diagnosed_once(monkeypatch, uploads):
    # Observe mode keeps training after the diagnosis, and the communicator
    # stays frozen: its hang is not diagnosed again.
    detector = make_detector(monkeypatch, NCCL_RAS_ACTION_OBSERVE, confirm_count=2)

    confirm_hang(detector)
    for _ in range(3):
        assert not isinstance(detector.tick(_FROZEN), Reattempt)

    assert uploaded_tools(uploads) == _ALL_DIAGNOSTICS


def test_a_dropped_diagnosis_is_returned_again(monkeypatch, uploads):
    # The HealthManager drops a Diagnose returned while other on-demand checks
    # run, so the evaluator returns it on every evaluation until it runs, and
    # not only on the ones with a new report.
    detector = make_detector(monkeypatch, NCCL_RAS_ACTION_FAIL, confirm_count=2)
    detector.tick(_FROZEN)
    detector.tick(_FROZEN)

    detector.run = lambda decision: decision  # the manager drops the Diagnose
    assert isinstance(detector.tick(_FROZEN), Diagnose)
    assert isinstance(detector.tick_without_a_new_report(), Diagnose)
    assert isinstance(detector.tick(_FROZEN), Diagnose)
    del detector.run

    assert isinstance(detector.tick_without_a_new_report(), Reattempt)
    assert isinstance(detector.tick_without_a_new_report(), Noop)
    assert uploaded_tools(uploads) == _ALL_DIAGNOSTICS


def test_a_dropped_diagnosis_is_not_returned_once_the_hang_resumes(monkeypatch):
    detector = make_detector(monkeypatch, NCCL_RAS_ACTION_FAIL, confirm_count=2)
    detector.tick(_FROZEN)
    detector.tick(_FROZEN)

    detector.run = lambda decision: decision  # the manager drops the Diagnose
    assert isinstance(detector.tick(_FROZEN), Diagnose)
    assert isinstance(detector.tick(_RESUMED), Noop)
    assert isinstance(detector.tick_without_a_new_report(), Noop)


@pytest.mark.parametrize("action", [NCCL_RAS_ACTION_FAIL, NCCL_RAS_ACTION_OBSERVE])
def test_a_hang_that_resumes_while_diagnosed_can_be_confirmed_again(
    monkeypatch, caplog, propagate_logs, uploads, action
):
    # Training goes on while the diagnostics are captured. A communicator that
    # resumed meanwhile doesn't reattempt the run, and its next hang is
    # confirmed again.
    detector = make_detector(monkeypatch, action, confirm_count=2)
    detector.tick(_FROZEN)
    detector.tick(_FROZEN)
    detector.run = lambda decision: decision  # the diagnostics are still running
    diagnose = detector.tick(_FROZEN)
    assert isinstance(diagnose, Diagnose)
    detector.tick(_RESUMED)
    del detector.run

    with caplog.at_level(logging.WARNING, logger=nccl_ras.logger.name):
        assert isinstance(detector.run(diagnose), Noop)
    assert "resumed making progress while these diagnostics" in caplog.text
    assert uploaded_tools(uploads) == _ALL_DIAGNOSTICS

    detector.tick(_RESUMED)  # frozen -> 1/2
    decision = detector.tick(_RESUMED)  # frozen -> 2/2
    expected = Reattempt if action == NCCL_RAS_ACTION_FAIL else Noop
    assert isinstance(decision, expected)
    assert uploaded_tools(uploads) == _ALL_DIAGNOSTICS * 2


def test_a_failed_upload_is_logged(monkeypatch, caplog, propagate_logs):
    # A failed upload must never take the run's hang handling with it.
    def boom(*_args):
        raise RuntimeError("upload failed")

    diagnostics = make_diagnostics(monkeypatch)
    monkeypatch.setattr(nccl_ras, "_upload_to_fs_path", boom)

    with caplog.at_level(logging.ERROR, logger=nccl_ras.logger.name):
        assert diagnostics.upload("stack_traces", {"rank_0.log": "stacks"}) is None
    assert "Uploading the stack_traces diagnostics failed" in caplog.text


# ---------------------------------------------------------------------------
# Which report is evaluated
# ---------------------------------------------------------------------------


def _state(**results):
    return HealthState(probe_results={"NCCLRASProbe": results})


def test_each_report_is_evaluated_once(monkeypatch):
    # Every node sees the whole RAS mesh: the detector reads the first node
    # that answered, and keeps reading it while it answers.
    detector = make_detector(monkeypatch, NCCL_RAS_ACTION_OBSERVE, confirm_count=5)
    evaluator = detector.evaluator
    a1 = ProbeResult(detail=to_ras_json(_FROZEN), timestamp_s=1)
    b1 = ProbeResult(detail=to_ras_json(_FROZEN), timestamp_s=1.5)

    evaluator.evaluate(_state(**{"node-a": a1, "node-b": b1}))
    assert len(evaluator.ras_history) == 1
    # node-b has a newer report, but node-a has none: nothing new.
    b2 = ProbeResult(detail=to_ras_json(_FROZEN), timestamp_s=2.5)
    evaluator.evaluate(_state(**{"node-a": a1, "node-b": b2}))
    assert len(evaluator.ras_history) == 1
    # node-a fails, so node-b takes over.
    failed = ProbeResult(error=RASQueryError("exit_1"), timestamp_s=2)
    evaluator.evaluate(_state(**{"node-a": failed, "node-b": b2}))
    assert len(evaluator.ras_history) == 2
    assert evaluator.comm_deadlock_count == {_COMM_A: 1}


def test_a_report_that_does_not_parse_is_skipped(monkeypatch):
    # The next node's report is evaluated, and that node is kept.
    # A report that doesn't parse is parsed once.
    detector = make_detector(monkeypatch, NCCL_RAS_ACTION_OBSERVE, confirm_count=5)
    evaluator = detector.evaluator
    parsed = []
    monkeypatch.setattr(
        nccl_ras,
        "parse_ras_schema",
        lambda detail: parsed.append(detail) or parse_ras_schema(detail),
    )
    garbage = ProbeResult(detail="not a report", timestamp_s=1)

    for _ in range(2):
        evaluator.evaluate(_state(**{"node-a": garbage}))
    assert parsed == ["not a report"]
    assert evaluator.prev_report is None

    b1 = ProbeResult(detail=to_ras_json(_FROZEN), timestamp_s=1.5)
    evaluator.evaluate(_state(**{"node-a": garbage, "node-b": b1}))
    assert len(evaluator.ras_history) == 1
    # node-a parses again, but node-b is kept: nothing new.
    a2 = ProbeResult(detail=to_ras_json(_FROZEN), timestamp_s=2)
    evaluator.evaluate(_state(**{"node-a": a2, "node-b": b1}))
    assert len(evaluator.ras_history) == 1
    b2 = ProbeResult(detail=to_ras_json(_FROZEN), timestamp_s=2.5)
    evaluator.evaluate(_state(**{"node-a": a2, "node-b": b2}))
    assert len(evaluator.ras_history) == 2
    assert evaluator.comm_deadlock_count == {_COMM_A: 1}


def test_no_result_before_the_first_poll(monkeypatch):
    # The NodeMonitors haven't sampled yet when the controller first evaluates.
    detector = make_detector(monkeypatch, NCCL_RAS_ACTION_FAIL, confirm_count=1)

    assert isinstance(detector.evaluator.evaluate(_state()), Noop)
    assert detector.evaluator._is_ras_degraded is False


def test_no_report_before_nccl_starts(monkeypatch):
    # Until NCCL creates its first communicator there is no RAS service, so
    # the queries fail without disabling detection.
    detector = make_detector(monkeypatch, NCCL_RAS_ACTION_FAIL, confirm_count=1)
    refused = ProbeResult(error=RASQueryError("exit_1"), timestamp_s=1)

    assert isinstance(detector.evaluator.evaluate(_state(**{_NODE: refused})), Noop)
    assert detector.evaluator._is_ras_degraded is False
    assert detector.evaluator.prev_report is None


def test_a_failed_poll_is_logged_once(monkeypatch, caplog, propagate_logs):
    # The controller evaluates the same failed poll on every tick, but it's
    # logged once, and at INFO once a report came in.
    detector = make_detector(monkeypatch, NCCL_RAS_ACTION_FAIL, confirm_count=5)
    detector.tick(_FROZEN)
    timed_out = RASQueryError("timed out (8.0)")

    with caplog.at_level(logging.INFO, logger=nccl_ras.logger.name):
        detector.tick(timed_out)
        detector.tick_without_a_new_report()

    assert caplog.text.count("poll produced no report (timed out (8.0))") == 1
    assert detector.evaluator.comm_deadlock_count == {}


def test_a_fatal_error_on_one_node_does_not_disable_detection(monkeypatch):
    detector = make_detector(monkeypatch, NCCL_RAS_ACTION_FAIL, confirm_count=5)
    fatal = RASQueryError("binary_not_found", fatal=True)

    detector.evaluator.evaluate(
        _state(
            **{
                "node-a": ProbeResult(error=fatal, timestamp_s=1),
                "node-b": ProbeResult(detail=to_ras_json(_FROZEN), timestamp_s=1),
            }
        )
    )
    assert detector.evaluator._is_ras_degraded is False
    assert len(detector.evaluator.ras_history) == 1


def test_a_fatal_error_disables_detection_once_every_worker_node_has_it(
    monkeypatch, caplog, propagate_logs
):
    # A node that reports a fatal error first, before the others report,
    # doesn't disable detection. A node whose NodeMonitor failed never
    # reports, so the error is logged once meanwhile.
    workers = [
        make_train_worker(0, "10.0.0.1", 100, node_id="node-a"),
        make_train_worker(1, "10.0.0.2", 100, node_id="node-b"),
    ]
    detector = make_detector(
        monkeypatch, NCCL_RAS_ACTION_FAIL, confirm_count=5, workers=workers
    )
    fatal = ProbeResult(error=RASQueryError("binary_not_found", fatal=True))

    with caplog.at_level(logging.WARNING, logger=nccl_ras.logger.name):
        for _ in range(2):
            detector.evaluator.evaluate(_state(**{"node-a": fatal}))
    assert detector.evaluator._is_ras_degraded is False
    assert caplog.text.count("can't detect hangs while `ncclras` fails") == 1

    detector.evaluator.evaluate(_state(**{"node-a": fatal, "node-b": fatal}))
    assert detector.evaluator._is_ras_degraded is True


# ---------------------------------------------------------------------------
# Degrading, and the config
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("cause", ["fatal_poll_result", "unexpected_error"])
def test_detector_degrades(monkeypatch, uploads, cause):
    # A fatal `ncclras` error, or a bug in the detector, disables detection for
    # the rest of the run, without failing it. The panel shows DEGRADED rather
    # than a stale state, including in a later attempt.
    detector = make_detector(monkeypatch, NCCL_RAS_ACTION_FAIL, confirm_count=3)
    evaluator = detector.evaluator
    detector.tick(_FROZEN)
    detector.tick(_FROZEN)
    assert recorded_detector_metrics(evaluator) == (
        NCCLHangDetectorState.SUSPECTED,
        1.0,
    )

    if cause == "unexpected_error":

        def boom(*_args, **_kwargs):
            raise RuntimeError("detector bug")

        evaluator.next_result = boom
        assert isinstance(detector.tick(_FROZEN), Noop)
        del evaluator.next_result
    else:
        fatal = RASQueryError(
            "unsupported_f_option", "binary rejected `-f`", fatal=True
        )
        assert isinstance(detector.tick(fatal), Noop)
    assert recorded_detector_metrics(evaluator) == (NCCLHangDetectorState.DEGRADED, 0)

    evaluator.on_reset()
    assert recorded_detector_metrics(evaluator) == (NCCLHangDetectorState.DEGRADED, 0)
    for _ in range(3):  # enough to confirm the hang
        assert isinstance(detector.tick(_FROZEN), Noop)
    assert evaluator.prev_report is None
    assert not uploads


@pytest.mark.parametrize(
    "env",
    [
        {NCCL_RAS_ACTION_ENV_VAR: "not-a-mode"},
        {NCCL_RAS_CONFIRM_DURATION_S_ENV_VAR: "0"},
        {NCCL_RAS_CONFIRM_DURATION_S_ENV_VAR: "-1"},
        {NCCL_RAS_MIN_POLL_INTERVAL_S_ENV_VAR: "0"},
        {NCCL_RAS_MIN_POLL_INTERVAL_S_ENV_VAR: "-15"},
    ],
)
def test_invalid_config_fails_fast(monkeypatch, env):
    # Misconfigured env vars fail fast at construction with a clear ValueError.
    monkeypatch.setenv(NCCL_RAS_ACTION_ENV_VAR, NCCL_RAS_ACTION_FAIL)
    for key, value in env.items():
        monkeypatch.setenv(key, value)
    with pytest.raises(ValueError, match=next(iter(env))):
        nccl_hang_check(make_run_context(), lambda: None)


@pytest.mark.parametrize(
    "duration_s,interval_s,expected_polls",
    [
        # Defaults: 10 minutes at a 15s poll interval.
        (None, None, 40),
        # A shorter window is confirmed from proportionally fewer samples
        ("60", "15", 4),
        ("100", "15", 7),
    ],
)
def test_config_from_env_vars(monkeypatch, duration_s, interval_s, expected_polls):
    # The public knob is a duration; the detector confirms on consecutive frozen
    # polls, so the duration is converted once at construction.
    for env_var in (
        NCCL_RAS_ACTION_ENV_VAR,
        NCCL_RAS_CONFIRM_DURATION_S_ENV_VAR,
        NCCL_RAS_MIN_POLL_INTERVAL_S_ENV_VAR,
    ):
        monkeypatch.delenv(env_var, raising=False)
    if duration_s is not None:
        monkeypatch.setenv(NCCL_RAS_CONFIRM_DURATION_S_ENV_VAR, duration_s)
    if interval_s is not None:
        monkeypatch.setenv(NCCL_RAS_MIN_POLL_INTERVAL_S_ENV_VAR, interval_s)

    check = nccl_hang_check(make_run_context(), lambda: None)
    (evaluator,) = check.evaluator_creator()
    assert evaluator._confirm_poll_counts == expected_polls
    assert check.poll_interval_s == float(interval_s or 15)
    # Escalation milestones stay below the confirmation streak so a short window
    # still warns before it fails.
    assert 1 <= evaluator._suspicion_polls <= max(1, expected_polls - 1)
    assert evaluator._periodic_warn_polls >= 1
    assert evaluator._action == NCCL_RAS_ACTION_OBSERVE


# ---------------------------------------------------------------------------
# Suspected hangs: the warnings, and NCCL's text report
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("action", [NCCL_RAS_ACTION_FAIL, NCCL_RAS_ACTION_OBSERVE])
def test_suspicion_warnings(monkeypatch, caplog, propagate_logs, action):
    # A frozen communicator builds a streak. confirm_count is high enough that no
    # hang is confirmed, so we can observe the escalating warnings on the way up.
    # First-suspicion fires at 1 poll, periodic reminder every 2 (helper defaults).
    detector = make_detector(monkeypatch, action, confirm_count=100)

    with caplog.at_level(logging.INFO, logger=nccl_ras.logger.name):
        for _ in range(4):
            detector.tick(_FROZEN)

    text = caplog.text
    # New-suspicion announcement describes the stalled communicator.
    assert "Possible NCCL hang detected by the Ray Train NCCL hang detector!" in text
    assert f"Communicator {_COMM_A} over" in text
    # Periodic reminder uses the "still suspected" wording.
    assert "NCCL hang still suspected by the Ray Train NCCL hang detector!" in text
    # Only fail mode says the run will be reattempted.
    assert ("The run will be reattempted in" in text) is (
        action == NCCL_RAS_ACTION_FAIL
    )
    # The RAS report is introduced so users know where it comes from, and is
    # logged only once for the whole suspected hang.
    assert text.count(TEXT_REPORT) == 1
    assert "NCCL's own `ncclras` report of the suspected hang" in text


def test_periodic_warning_never_precedes_the_first_suspicion(
    monkeypatch, caplog, propagate_logs
):
    # A periodic interval shorter than the first-suspicion threshold must not
    # say "still suspected" before anything was suspected, nor both at once.
    detector = make_detector(
        monkeypatch,
        NCCL_RAS_ACTION_FAIL,
        confirm_count=100,
        first_suspicion_polls=4,
        periodic_warn_every_polls=2,
    )

    warnings = []
    with caplog.at_level(logging.WARNING, logger=nccl_ras.logger.name):
        for _ in range(8):
            caplog.clear()
            detector.tick(create_single_comm_report({1: 5, 2: 4}))
            warnings.append([r.getMessage().split("!")[0] for r in caplog.records])

    # Frozen streaks 1..7 follow the baseline poll.
    assert warnings == [
        [],
        [],
        [],
        [],
        ["Possible NCCL hang detected by the Ray Train NCCL hang detector"],
        [],
        ["NCCL hang still suspected by the Ray Train NCCL hang detector"],
        [],
    ]


# Per-poll states for the text report scenarios below: A and B are mismatched
# and frozen at fixed counts; "A moved" is A mismatched but progressing.
_A_STUCK = {_COMM_A: {1: 5, 2: 4}}
_A_MOVED = {_COMM_A: {1: 6, 2: 5}}
_B_IDLE = {_COMM_B: {1: 3, 2: 3}}
_B_STUCK = {_COMM_B: {1: 4, 2: 3}}


@pytest.mark.parametrize(
    "polls,text_polls",
    [
        # A is suspected at poll 1 and B, a second communicator, at poll 3
        # while A is still stalled: B's suspicion gets its own report.
        (
            [
                {**_A_STUCK, **_B_IDLE},
                {**_A_STUCK, **_B_IDLE},
                {**_A_STUCK, **_B_STUCK},
                {**_A_STUCK, **_B_STUCK},
                {**_A_STUCK, **_B_STUCK},
            ],
            [1, 3],
        ),
        # A and B stall on the same poll: one report covers both.
        ([{**_A_STUCK, **_B_STUCK}] * 4, [1]),
        # A recovers with no fully healthy poll in between (it is still
        # mismatched, just progressing), then stalls again: a new suspicion.
        ([_A_STUCK, _A_STUCK, _A_MOVED, _A_MOVED, _A_MOVED], [1, 3]),
        # A recovers through a healthy poll, then B stalls.
        ([_A_STUCK, _A_STUCK, {}, _B_STUCK, _B_STUCK], [1, 4]),
    ],
    ids=[
        "second_comm_later",
        "two_comms_same_poll",
        "recover_mismatched",
        "recover_healthy",
    ],
)
def test_ras_text_report_is_logged_once_per_suspicion(
    monkeypatch, caplog, propagate_logs, polls, text_polls
):
    detector = make_detector(
        monkeypatch,
        NCCL_RAS_ACTION_OBSERVE,
        confirm_count=100,
        periodic_warn_every_polls=1,
    )

    logged_at = []
    with caplog.at_level(logging.INFO, logger=nccl_ras.logger.name):
        for poll, comms in enumerate(polls):
            caplog.clear()
            detector.tick(create_report(comms))
            if TEXT_REPORT in caplog.text:
                logged_at.append(poll)

    assert logged_at == text_polls


def test_ras_text_report_fetch_is_retried_while_suspected(
    monkeypatch, caplog, propagate_logs
):
    # A failed fetch at the first suspicion is retried on the next warning
    # rather than lost until the hang is confirmed.
    detector = make_detector(
        monkeypatch,
        NCCL_RAS_ACTION_OBSERVE,
        confirm_count=100,
        periodic_warn_every_polls=1,
    )
    detector.text_results = [ProbeResult(error=RASQueryError("exit_1"))]

    with caplog.at_level(logging.INFO, logger=nccl_ras.logger.name):
        for _ in range(4):
            detector.tick(create_single_comm_report({1: 5, 2: 4}))

    assert caplog.text.count(TEXT_REPORT) == 1
    assert "Could not fetch the `ncclras` text report (exit_1)" in caplog.text
    assert detector.diagnoses == [["NCCLRASTextProbe"], ["NCCLRASTextProbe"]]


# ---------------------------------------------------------------------------
# Diagnostics: the uploaded files
# ---------------------------------------------------------------------------


def make_diagnostics(monkeypatch, workers=None, ras_history=()):
    detector = make_detector(
        monkeypatch, NCCL_RAS_ACTION_FAIL, confirm_count=2, workers=workers
    )
    workers = detector.worker_group.get_workers()
    return ConfirmedHangEvaluator(
        make_run_context().run_config.storage_context,
        {w.metadata.node_id: w.metadata.node_ip for w in workers},
        "hang",
        list(ras_history),
        NCCL_RAS_ACTION_FAIL,
        lambda: True,
    )


_PER_RANK_DIAGNOSTICS = [
    pytest.param(
        "upload_stack_traces",
        nccl_ras.STACK_TRACES_TOOL,
        lambda rank: f"rank_{rank}.log",
        lambda reason: reason,
        id="stack_traces",
    ),
    pytest.param(
        "upload_flight_recorder",
        nccl_ras.FLIGHT_RECORDER_TOOL,
        lambda rank: f"rank_{rank}.json",
        # Still valid JSON, so every file in the directory parses.
        lambda reason: json.dumps({"dump_error": reason}),
        id="flight_recorder",
    ),
]


@pytest.mark.parametrize("method,tool,filename,placeholder", _PER_RANK_DIAGNOSTICS)
def test_diagnostic_uploads_one_file_per_rank(
    monkeypatch, uploads, method, tool, filename, placeholder
):
    # Every rank gets its own file, named so it can be matched to the RAS
    # report, holding exactly what the probe returned, or why there is none.
    diagnostics = make_diagnostics(monkeypatch)
    reason = "it went wrong"
    results = {
        0: ProbeResult(error=RuntimeError(reason)),
        1: ProbeResult(detail="dump 1"),
    }

    fs_path = getattr(diagnostics, method)(results)

    assert fs_path == f"/exp/{HANG_DETECTOR_DIRNAME}/{tool}"
    assert uploads == [
        (fs_path, {filename(0): placeholder(reason), filename(1): "dump 1"})
    ]


def test_nvidia_smi_uploads_one_file_per_node(monkeypatch, uploads):
    # Each node's file is named by its IP, which RAS reports the ranks by.
    workers = [
        make_train_worker(0, "10.0.0.1", 100, node_id="node-a"),
        make_train_worker(1, "10.0.0.1", 101, node_id="node-a"),
        make_train_worker(2, "10.0.0.2", 100, node_id="node-b"),
    ]
    diagnostics = make_diagnostics(monkeypatch, workers=workers)

    diagnostics.upload_nvidia_smi(
        {
            "node-a": ProbeResult(detail="node 1 GPUs"),
            "node-b": ProbeResult(error=RuntimeError("timed out")),
            # A node with no worker left is named by its ID.
            "node-c": ProbeResult(detail="node 3 GPUs"),
        }
    )

    ((_, files),) = uploads
    assert files == {
        "node_10.0.0.1.log": "node 1 GPUs",
        "node_10.0.0.2.log": "no `nvidia-smi` snapshot: timed out",
        "node_node-c.log": "node 3 GPUs",
    }


def test_ras_history_buffer(monkeypatch):
    # Every report is recorded, healthy or not, evicting the oldest beyond.
    confirm_count = 3
    maxlen = confirm_count + RAS_HISTORY_MARGIN_POLLS
    reports = [create_single_comm_report({1: count}) for count in range(maxlen + 5)]
    detector = make_detector(
        monkeypatch, NCCL_RAS_ACTION_FAIL, confirm_count=confirm_count
    )

    for report in reports:
        detector.tick(report)

    history = detector.evaluator.ras_history
    assert history.maxlen == maxlen
    assert [r.comm_op_counts for r in history] == [
        r.comm_op_counts for r in reports[-maxlen:]
    ]


@pytest.mark.parametrize(
    "text_report", ["human readable report", None], ids=["with_text", "without_text"]
)
def test_ras_history_upload(monkeypatch, uploads, text_report):
    # Each retained poll is written verbatim
    diagnostics = make_diagnostics(
        monkeypatch,
        ras_history=[
            parse_ras_schema(ras_json)
            for ras_json in (HEALTHY_RAS_JSON, DEAD_RANK_RAS_JSON, MULTI_COMM_RAS_JSON)
        ],
    )
    text_results = (
        {_NODE: ProbeResult(detail=text_report)}
        if text_report
        else {_NODE: ProbeResult(error=RASQueryError("exit_1"))}
    )

    fs_path = diagnostics.upload_ras_history(text_results)

    assert fs_path == f"/exp/{HANG_DETECTOR_DIRNAME}/nccl_ras"
    expected = {
        "ncclras_2026-06-19-06-51-56.json": HEALTHY_RAS_JSON,
        "ncclras_2026-06-19-06-55-57.json": DEAD_RANK_RAS_JSON,
        "ncclras_2026-06-19-06-56-24.json": MULTI_COMM_RAS_JSON,
    }
    if text_report:
        expected["ncclras_report.txt"] = text_report
    assert uploads == [(fs_path, expected)]


# ---------------------------------------------------------------------------
# Metrics
# ---------------------------------------------------------------------------


def test_detector_metrics_follow_suspicion_confirmation_and_recovery(monkeypatch):
    # A communicator freezes until confirmed (observe mode, so the run goes
    # on), then recovers. The state follows the log thresholds: suspected from
    # the first suspicion warning, confirmed at the confirm duration. The stall
    # duration counts from the first frozen poll.
    frozen = create_single_comm_report({1: 5, 2: 4})
    detector = make_detector(
        monkeypatch,
        NCCL_RAS_ACTION_OBSERVE,
        confirm_count=3,
        first_suspicion_polls=2,
    )

    recorded = []
    for report in [frozen] * 4 + [create_healthy_report()]:
        detector.tick(report)
        recorded.append(recorded_detector_metrics(detector.evaluator))

    assert recorded == [
        (NCCLHangDetectorState.HEALTHY, 0.0),  # baseline, nothing to diff against
        (NCCLHangDetectorState.HEALTHY, 1.0),  # frozen, below first suspicion
        (NCCLHangDetectorState.SUSPECTED, 2.0),
        (NCCLHangDetectorState.CONFIRMED, 3.0),
        (NCCLHangDetectorState.HEALTHY, 0.0),  # recovered
    ]


def test_detector_metrics_record_confirmation_before_acting(monkeypatch):
    # In fail mode the confirmation reattempts the run, so the confirmed state
    # must already be recorded by then or it would never reach Grafana.
    detector = make_detector(monkeypatch, NCCL_RAS_ACTION_FAIL, confirm_count=2)
    recorded = []
    detector.run = lambda decision: (
        recorded.append(recorded_detector_metrics(detector.evaluator)),
        decision,
    )[1]

    assert isinstance(confirm_hang(detector), Diagnose)
    assert recorded[-1] == (NCCLHangDetectorState.CONFIRMED, 2.0)


def test_detector_metrics_tagged_with_the_run(monkeypatch):
    detector = make_detector(monkeypatch, NCCL_RAS_ACTION_OBSERVE, confirm_count=2)
    detector.tick(create_healthy_report())

    base_tags = {"ray_train_run_name": "test", "ray_train_run_id": "test-run-id"}
    stall_metric = detector.evaluator._metrics[GRAFANA_STALL_DURATION_S]
    assert stall_metric._gauge.name == GRAFANA_STALL_DURATION_S
    assert stall_metric._gauge.values == {frozenset(base_tags.items()): 0.0}
    # The state is an enum metric: one series per state, tagged with its name.
    state_tags = {**base_tags, GRAFANA_STATE_TAG_KEY: "HEALTHY"}
    state_metric = detector.evaluator._metrics[GRAFANA_STATE]
    assert state_metric._gauge.name == GRAFANA_STATE
    assert state_metric._gauge.values == {frozenset(state_tags.items()): 1}


def test_detector_metrics_cleared_between_attempts(monkeypatch):
    # The end of an attempt clears the gauges, so a finished run doesn't keep
    # showing its last state, and the next attempt starts HEALTHY.
    detector = make_detector(monkeypatch, NCCL_RAS_ACTION_OBSERVE, confirm_count=2)
    evaluator = detector.evaluator
    confirm_hang(detector)
    assert recorded_detector_metrics(evaluator) == (
        NCCLHangDetectorState.CONFIRMED,
        2.0,
    )

    evaluator.on_shutdown()
    assert set(evaluator._metrics[GRAFANA_STATE]._gauge.values.values()) == {0}
    assert set(evaluator._metrics[GRAFANA_STALL_DURATION_S]._gauge.values.values()) == {
        0.0
    }

    evaluator.on_reset()
    assert recorded_detector_metrics(evaluator) == (NCCLHangDetectorState.HEALTHY, 0.0)


# ---------------------------------------------------------------------------
# Naming the ranks
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "comm_ranks,train_rank_of,expected",
    [
        ([0], {0: 2}, "train rank 2"),
        ([0, 1, 2], {0: 3, 1: 0, 2: 1}, "train ranks 0-1, 3"),
        (range(1000), {r: r for r in range(1000)}, "train ranks 0-999"),
        ([0, 1], {}, "comm ranks 0-1 (no matching train worker)"),
        ([0, 4], {0: 1}, "train rank 1, comm rank 4 (no matching train worker)"),
        # Past _MAX_RANKS_LOGGED runs the rest are counted, not named.
        (
            range(20),
            {r: 2 * r for r in range(20)},
            "train ranks 0, 2, 4, 6, 8, 10, 12, 14, and 12 more",
        ),
    ],
)
def test_format_ranks(comm_ranks, train_rank_of, expected):
    assert utils.format_ranks(comm_ranks, train_rank_of) == expected


def test_match_train_ranks_matches_node_and_pid():
    # Pids repeat across nodes, so the node IP decides which worker it is.
    workers = [
        make_train_worker(0, "10.0.0.1", 100, node_id="node-a"),
        make_train_worker(1, "10.0.0.2", 100, node_id="node-b"),
        make_train_worker(2, "10.0.0.2", 200, node_id="node-b"),
    ]
    processes = {
        0: ("10.0.0.2", 100),
        # RAS on another interface: the pid alone is enough when it is unique...
        1: ("192.168.0.2", 200),
        # ...but not when two nodes have a worker with that pid.
        2: ("192.168.0.2", 100),
        3: ("10.0.0.3", 300),
    }

    assert utils.translate_ras_ranks_to_train(workers, processes) == {0: 1, 1: 2}


def test_workers_come_from_the_worker_group():
    worker = make_train_worker(3, "10.0.0.2", 200, node_id="node-b")
    worker_group = MagicMock()
    worker_group.get_workers.return_value = [worker]
    current = [worker_group]
    check = nccl_hang_check(make_run_context(), lambda: current[0])
    (evaluator,) = check.evaluator_creator()
    assert evaluator._workers() == [worker]

    current[0] = None  # between attempts
    assert evaluator._workers() == []


# Comm ranks 0 and 1 are Ray Train ranks 2 and 3 on two nodes.
_PAIR_PROCESSES = {_COMM_A: {0: ("10.0.0.1", 100), 1: ("10.0.0.2", 200)}}
_PAIR_WORKERS = [
    make_train_worker(2, "10.0.0.1", 100, node_id="node-a"),
    make_train_worker(3, "10.0.0.2", 200, node_id="node-b"),
]


def test_messages_name_the_train_ranks(monkeypatch, caplog, propagate_logs):
    # Comm ranks are translated to train ranks, without blaming either side,
    # in the suspicion warning and in the confirmed hang's message.
    report = create_report({_COMM_A: {0: 5, 1: 4}}, processes=_PAIR_PROCESSES)
    detector = make_detector(
        monkeypatch, NCCL_RAS_ACTION_OBSERVE, confirm_count=2, workers=_PAIR_WORKERS
    )

    with caplog.at_level(logging.WARNING, logger=nccl_ras.logger.name):
        for _ in range(3):
            detector.tick(report)

    suspected, confirmed = [record.getMessage() for record in caplog.records]
    for message, stalled_s in [(suspected, 1), (confirmed, 2)]:
        assert (
            f"Communicator {_COMM_A} over train ranks 2-3, no progress for "
            f"{stalled_s}s. AllReduce launches: 5 by train rank 2; 4 by train rank 3"
        ) in message


def test_only_mismatched_ops_are_described(monkeypatch):
    report = create_single_comm_report(
        {
            0: {"AllGather": 3, "AllReduce": 9, "Broadcast": 1},
            1: {"AllGather": 2, "AllReduce": 9, "Broadcast": 1},
            2: {"AllGather": 3, "AllReduce": 7, "Broadcast": 1},
        }
    )
    detector = make_detector(
        monkeypatch, NCCL_RAS_ACTION_OBSERVE, confirm_count=2, workers=[]
    )

    line = detector.evaluator.describe_stalled_comms(report, [_COMM_A])
    assert "AllGather launches: 3 by comm ranks 0, 2" in line
    assert "AllReduce launches: 9 by comm ranks 0-1" in line
    assert "Broadcast" not in line


def test_describing_ranks_never_raises(monkeypatch):
    # Missing log detail must never disable detection.
    detector = make_detector(monkeypatch, NCCL_RAS_ACTION_OBSERVE, confirm_count=2)
    detector.worker_group.get_workers.side_effect = RuntimeError("boom")
    report = create_single_comm_report({0: 5, 1: 4})

    assert detector.evaluator.describe_stalled_comms(report, [_COMM_A]) == ""


# ---------------------------------------------------------------------------
# HealthEvents
# ---------------------------------------------------------------------------

State = HealthFinding.State

# Comm ranks 1 and 2 run in the processes of train ranks 0 and 1.
_FROZEN_WITH_PROCESSES = create_report(
    comms={_COMM_A: {1: 5, 2: 4}},
    processes={_COMM_A: {1: ("10.0.0.1", 100), 2: ("10.0.0.1", 101)}},
)


@pytest.fixture
def health_events(monkeypatch):
    """A ``HealthEventExporter``, and the HealthEvents it exports with their
    timestamps in seconds."""
    sent = []
    monkeypatch.setattr(event_exporter, "is_python_ray_event_enabled", lambda _: True)
    monkeypatch.setattr(
        HealthEventExporter,
        "_emit_to_recorder",
        lambda self, e, ts: sent.append((e, ts / 1e9)),
    )
    exporter = HealthEventExporter(run_id="test-run-id")
    exporter.start_attempt("attempt-1")
    return exporter, sent


def _bodies(sent):
    return [
        (e.WhichOneof("body"), e.finding.state if e.HasField("finding") else None)
        for e, _ in sent
    ]


def test_hang_finding_lifecycle(monkeypatch, uploads, health_events):
    # One finding follows the hang from its first suspicion, through its
    # confirmation and diagnostics, until the communicator resumes.
    exporter, sent = health_events
    detector = make_detector(
        monkeypatch, NCCL_RAS_ACTION_OBSERVE, confirm_count=3, event_exporter=exporter
    )
    detector.evaluator.on_reset()
    detector.tick(_FROZEN_WITH_PROCESSES)  # t=1, baseline
    detector.tick(_FROZEN_WITH_PROCESSES)  # t=2, suspected
    detector.tick(_FROZEN_WITH_PROCESSES)  # t=3, unchanged: no event
    detector.tick(_FROZEN_WITH_PROCESSES)  # t=4, confirmed, then diagnosed
    detector.tick(_RESUMED)  # t=5, resolved

    assert _bodies(sent) == [
        ("checker_started", None),
        ("finding", State.OPEN),
        ("finding", State.OPEN),
        ("finding", State.OPEN),
        ("finding", State.RESOLVED),
    ]
    started, suspected, confirmed, diagnosed, resolved = (e for e, _ in sent)
    assert started.checker_started.config.schema == "ray.train.nccl_hang_config/v1"
    assert MessageToDict(started.checker_started.config.data) == {
        "poll_interval_s": 1.0,
        "suspect_after_s": 1.0,
        "confirm_duration_s": 3.0,
        "action": NCCL_RAS_ACTION_OBSERVE,
    }
    # Stamped with when each report was taken. The diagnostics event is
    # stamped with when they were uploaded instead.
    assert [ts for _, ts in sent[1:3]] + [sent[4][1]] == [2.0, 4.0, 5.0]
    assert all(e.source.checker_name == "nccl_hang_detector" for e, _ in sent)
    assert len({e.finding.finding_id for e, _ in sent[1:]}) == 1

    finding = suspected.finding
    assert finding.kind == "nccl_hang"
    assert finding.summary == "1 NCCL communicator(s) stalled."
    # The stall began after the last report in which the communicator could
    # still have progressed.
    assert finding.started_at.ToNanoseconds() == 1 * 10**9
    assert [(s.kind, s.id, s.state) for s in finding.subjects] == [
        ("nccl_communicator", _COMM_A, "SUSPECTED")
    ]
    assert finding.subjects[0].since.ToNanoseconds() == 1 * 10**9
    assert finding.details.schema == "ray.train.nccl_hang/v1"
    assert MessageToDict(finding.details.data) == {
        "communicators": [
            {
                "id": _COMM_A,
                "comm_ranks": [1.0, 2.0],
                "train_ranks": [0.0, 1.0],
                "launch_counts": [
                    {
                        "op": "AllReduce",
                        "count": 5.0,
                        "comm_ranks": [1.0],
                        "train_ranks": [0.0],
                    },
                    {
                        "op": "AllReduce",
                        "count": 4.0,
                        "comm_ranks": [2.0],
                        "train_ranks": [1.0],
                    },
                ],
            }
        ]
    }

    assert (
        confirmed.finding.summary == "1 NCCL communicator(s) stalled, 1 confirmed hung."
    )
    assert [s.state for s in confirmed.finding.subjects] == ["CONFIRMED"]
    # The confirmation keeps when the communicator stalled.
    assert confirmed.finding.subjects[0].since.ToNanoseconds() == 1 * 10**9
    assert not confirmed.finding.artifacts
    # The confirmed hang's diagnostics, attached once uploaded.
    assert [(a.name, a.uri, a.content_type) for a in diagnosed.finding.artifacts] == [
        (tool, f"/exp/{HANG_DETECTOR_DIRNAME}/{tool}", "inode/directory")
        for tool in sorted(_ALL_DIAGNOSTICS)
    ]
    assert not resolved.finding.subjects
    assert not resolved.finding.artifacts


def test_hang_finding_follows_each_communicator(monkeypatch, health_events):
    # A second communicator stalling, and the first recovering, update the
    # finding; it resolves once neither is stalled.
    exporter, sent = health_events
    detector = make_detector(
        monkeypatch, NCCL_RAS_ACTION_OBSERVE, confirm_count=5, event_exporter=exporter
    )
    both_frozen = create_report({_COMM_A: {0: 5, 1: 4}, _COMM_B: {0: 7, 1: 6}})
    a_resumed = create_report({_COMM_A: {0: 6, 1: 5}, _COMM_B: {0: 7, 1: 6}})
    detector.tick(create_report({_COMM_A: {0: 5, 1: 4}, _COMM_B: {0: 6, 1: 5}}))
    detector.tick(both_frozen)  # A suspected; B progressed
    detector.tick(both_frozen)  # B suspected too
    detector.tick(a_resumed)  # A resumed
    detector.tick(create_healthy_report())

    subjects = [[(s.id, s.state) for s in e.finding.subjects] for e, _ in sent]
    assert subjects == [
        [(_COMM_A, "SUSPECTED")],
        [(_COMM_A, "SUSPECTED"), (_COMM_B, "SUSPECTED")],
        [(_COMM_B, "SUSPECTED")],
        [],
    ]
    assert [e.finding.state for e, _ in sent] == [State.OPEN] * 3 + [State.RESOLVED]
    # B stalled after the second report.
    assert sent[1][0].finding.subjects[1].since.ToNanoseconds() == 2 * 10**9


def test_a_new_attempt_starts_a_new_finding(monkeypatch, health_events):
    # The HealthManager starts each attempt in the exporter, which STOPs the
    # previous attempt's finding, then resets the evaluator.
    exporter, sent = health_events
    detector = make_detector(
        monkeypatch, NCCL_RAS_ACTION_OBSERVE, confirm_count=5, event_exporter=exporter
    )
    detector.evaluator.on_reset()
    detector.tick(_FROZEN)
    detector.tick(_FROZEN)
    exporter.start_attempt("attempt-2")
    detector.evaluator.on_reset()
    detector.tick(_FROZEN)
    detector.tick(_FROZEN)

    # checker_started is exported once for the run.
    assert _bodies(sent) == [
        ("checker_started", None),
        ("finding", State.OPEN),
        ("finding", State.STOPPED),
        ("finding", State.OPEN),
    ]
    first, stopped, second = (e for e, _ in sent[1:])
    assert first.finding.finding_id == stopped.finding.finding_id
    assert second.finding.finding_id != first.finding.finding_id
    assert second.source.labels["ray.train.attempt_id"] == "attempt-2"


@pytest.mark.parametrize(
    "cause, reason",
    [
        ("fatal_poll_result", HealthCheckerStopped.Reason.DEPENDENCY_UNAVAILABLE),
        ("unexpected_error", HealthCheckerStopped.Reason.INTERNAL_ERROR),
    ],
)
def test_a_degraded_detector_stops_its_checker(
    monkeypatch, health_events, cause, reason
):
    exporter, sent = health_events
    detector = make_detector(
        monkeypatch, NCCL_RAS_ACTION_FAIL, confirm_count=3, event_exporter=exporter
    )
    evaluator = detector.evaluator
    evaluator.on_reset()
    detector.tick(_FROZEN)
    detector.tick(_FROZEN)  # suspected

    if cause == "unexpected_error":

        def boom(*_args, **_kwargs):
            raise RuntimeError("detector bug")

        evaluator.next_result = boom
        detector.tick(_FROZEN)
        del evaluator.next_result
    else:
        detector.tick(RASQueryError("binary_not_found", "no ncclras", fatal=True))
    # A later attempt exports nothing more.
    exporter.start_attempt("attempt-2")
    evaluator.on_reset()
    detector.tick(_FROZEN)

    assert _bodies(sent) == [
        ("checker_started", None),
        ("finding", State.OPEN),
        ("finding", State.STOPPED),
        ("checker_stopped", None),
    ]
    stopped = sent[-1][0].checker_stopped
    assert stopped.reason == reason
    assert stopped.detail in ("detector bug", "no ncclras")


def test_a_failed_export_does_not_affect_detection(monkeypatch, uploads, health_events):
    exporter, _ = health_events

    def boom(*_args, **_kwargs):
        raise RuntimeError("export failed")

    for method in ("emit_new_finding", "emit_updated_finding", "emit_checker_started"):
        monkeypatch.setattr(exporter, method, boom)
    detector = make_detector(
        monkeypatch, NCCL_RAS_ACTION_FAIL, confirm_count=2, event_exporter=exporter
    )
    detector.evaluator.on_reset()

    assert isinstance(confirm_hang(detector), Reattempt)
    assert detector.evaluator._is_ras_degraded is False


def _poll(detector: Detector, report: RASReport):
    """One poll answered with ``report``, without running the ``Diagnose``
    the evaluator returns.

    Args:
        detector: The detector to poll.
        report: The report ``NCCLRASProbe`` answers with.

    Returns:
        The evaluator's decision.
    """
    detector._time_s += 1
    result = ProbeResult(detail=to_ras_json(report), timestamp_s=detector._time_s)
    return detector.evaluator.evaluate(
        HealthState(probe_results={"NCCLRASProbe": {_NODE: result}})
    )


def test_a_hang_that_resumes_while_diagnosed_resolves_with_its_diagnostics(
    monkeypatch, uploads, health_events
):
    # The finding stays open while the confirmed hang's diagnostics run, so
    # they're attached to it, then it resolves with them.
    exporter, sent = health_events
    detector = make_detector(
        monkeypatch, NCCL_RAS_ACTION_OBSERVE, confirm_count=2, event_exporter=exporter
    )
    detector.evaluator.on_reset()
    _poll(detector, _FROZEN)
    _poll(detector, _FROZEN)  # suspected
    diagnose = _poll(detector, _FROZEN)  # confirmed
    (check,) = diagnose.checks
    probes = check.probe_creator()
    (diagnostics,) = check.evaluator_creator()  # the HealthManager starts it
    _poll(detector, _RESUMED)
    diagnostics.evaluate(
        HealthState(
            probe_results={
                probe.probe_name(): detector.result_of(probe.probe_name())
                for probe in probes
            }
        )
    )

    assert _bodies(sent) == [
        ("checker_started", None),
        ("finding", State.OPEN),
        ("finding", State.OPEN),
        ("finding", State.OPEN),
        ("finding", State.RESOLVED),
    ]
    waiting, resolved = sent[3][0].finding, sent[4][0].finding
    assert not waiting.subjects
    assert waiting.summary.endswith("Waiting for the hang's diagnostics.")
    assert not resolved.subjects
    assert [a.name for a in resolved.artifacts] == sorted(_ALL_DIAGNOSTICS)
    assert exporter.open_finding_ids() == []


def test_a_hang_that_resumes_before_its_diagnosis_starts_resolves_at_once(
    monkeypatch, health_events
):
    # A Diagnose the HealthManager dropped never runs, so the finding doesn't
    # wait for it.
    exporter, sent = health_events
    detector = make_detector(
        monkeypatch, NCCL_RAS_ACTION_OBSERVE, confirm_count=2, event_exporter=exporter
    )
    _poll(detector, _FROZEN)
    _poll(detector, _FROZEN)
    _poll(detector, _FROZEN)  # confirmed; its Diagnose is dropped
    _poll(detector, _RESUMED)

    assert _bodies(sent)[-1] == ("finding", State.RESOLVED)
    assert not sent[-1][0].finding.artifacts
    assert exporter.open_finding_ids() == []


def test_a_hang_that_stalls_again_while_diagnosed_stays_open(
    monkeypatch, uploads, health_events
):
    # A communicator that stalls again before the diagnostics are back keeps
    # the same finding open; it then gets the diagnostics without resolving.
    exporter, sent = health_events
    detector = make_detector(
        monkeypatch, NCCL_RAS_ACTION_OBSERVE, confirm_count=2, event_exporter=exporter
    )
    _poll(detector, _FROZEN)
    _poll(detector, _FROZEN)
    diagnose = _poll(detector, _FROZEN)
    (check,) = diagnose.checks
    probes = check.probe_creator()
    (diagnostics,) = check.evaluator_creator()
    _poll(detector, _RESUMED)  # resumed: waits for the diagnostics
    _poll(detector, _RESUMED)  # stalled again: suspected
    _poll(detector, _RESUMED)  # confirmed again
    diagnostics.evaluate(
        HealthState(
            probe_results={
                probe.probe_name(): detector.result_of(probe.probe_name())
                for probe in probes
            }
        )
    )

    assert [e.finding.state for e, _ in sent] == [State.OPEN] * 6
    assert len({e.finding.finding_id for e, _ in sent}) == 1
    assert [[s.state for s in e.finding.subjects] for e, _ in sent] == [
        ["SUSPECTED"],
        ["CONFIRMED"],
        [],
        ["SUSPECTED"],
        ["CONFIRMED"],
        ["CONFIRMED"],
    ]
    assert [a.name for a in sent[-1][0].finding.artifacts] == sorted(_ALL_DIAGNOSTICS)
    assert exporter.open_finding_ids() == [sent[0][0].finding.finding_id]


@pytest.mark.parametrize(
    "type_name, fs_path, uri",
    [
        ("local", "/exp/hang_detector", "file:///exp/hang_detector"),
        ("s3", "bucket/exp/hang_detector", "s3://bucket/exp/hang_detector"),
        ("gcs", "bucket/exp/hang_detector", "gs://bucket/exp/hang_detector"),
        ("py::fsspec+abfs", "c/exp/hang_detector", "c/exp/hang_detector"),
    ],
)
def test_to_uri(type_name, fs_path, uri):
    assert _to_uri(MagicMock(type_name=type_name), fs_path) == uri


if __name__ == "__main__":
    sys.exit(pytest.main(["-v", "-x", __file__]))
