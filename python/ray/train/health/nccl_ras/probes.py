"""Probes of the NCCL hang detector. ``NCCLRASProbe`` polls NCCL RAS and
``TorchNCCLTimeoutProbe`` PyTorch's NCCL watchdog during training, and the
others capture a hang's diagnostics. Each one wraps a helper
in ``probe_utils``, and passes its ``timeout_s`` to the command it runs."""
import os
from typing import Any, Optional

from ray.train.health.nccl_ras.probe_utils import (
    RASQueryError,
    connect_probe_store,
    dump_flight_recorder,
    dump_stack_trace,
    read_torch_nccl_timeout,
    run_ncclras,
    run_nvidia_smi,
)
from ray.train.health.probe import NodeProbe, ProbeResult, WorkerProbe
from ray.train.v2._internal.constants import NCCL_RAS_ADDR_ENV_VAR

# --------------------------
# NodeProbes
# --------------------------


class NCCLRASProbe(NodeProbe):
    """Queries NCCL RAS on its node with ``ncclras -f json``, for the report
    in ``detail``. Every node sees the whole RAS mesh. After a fatal error,
    such as a missing binary, it returns that error without querying again."""

    # TODO: Every worker node runs this query on each poll, and the controller
    # receives every node's report on each tick, but the evaluator uses only
    # one. The callback queried one worker per poll. Let a probe run on a
    # single node, and have NodeMonitor return a result only when it changed.
    # NCCLRASTextProbe has the same cost.
    fmt = "json"
    # Over ncclras's own default -t of 5.
    timeout_s = 8.0

    def __init__(self):
        # Read on the controller, which creates the probe and has the driver's
        # NCCL_RAS_ADDR.
        self._ras_addr = os.environ.get(NCCL_RAS_ADDR_ENV_VAR)
        self._fatal_error: Optional[RASQueryError] = None

    def poll(self) -> ProbeResult:
        if self._fatal_error is not None:
            return ProbeResult(error=self._fatal_error)
        try:
            report = run_ncclras(self.fmt, self.timeout_s, self._ras_addr)
        except RASQueryError as e:
            if e.fatal:
                self._fatal_error = e
            raise
        return ProbeResult(detail=report)


class NCCLRASTextProbe(NCCLRASProbe):
    """Queries NCCL RAS on its node for its human-readable report, with
    ``ncclras -f text``."""

    fmt = "text"


class NvidiaSmiProbe(NodeProbe):
    """Snapshots the node's GPUs with ``nvidia-smi -q``, in ``detail``."""

    timeout_s = 30.0

    def poll(self) -> ProbeResult:
        return run_nvidia_smi(self.timeout_s)


# --------------------------
# WorkerProbes
# --------------------------


class FlightRecorderProbe(WorkerProbe):
    """Dumps the worker's PyTorch Flight Recorder buffer as JSON, in
    ``detail``."""

    # The dump takes no timeout, so this only bounds how long Ray Train waits.
    timeout_s = 30.0

    def poll(self) -> ProbeResult:
        return dump_flight_recorder()


class StackTraceProbe(WorkerProbe):
    """Dumps the worker's native and Python stacks, in ``detail``. If
    ``py-spy`` is denied ptrace, it retries with passwordless ``sudo``, and
    without ``py-spy`` it dumps the Python stacks only."""

    timeout_s = 30.0

    def poll(self) -> ProbeResult:
        # Shared by py-spy, the sudo check and the sudo retry.
        return ProbeResult(detail=dump_stack_trace(self.timeout_s))


class TorchNCCLTimeoutProbe(WorkerProbe):
    """Reads whether PyTorch's NCCL watchdog timed out in the worker, which
    RAS can miss, such as when every rank is stuck in the same collective.

    Its ``metrics`` are ``timed_out`` (1.0 if a process group of this worker
    timed out) and ``dump_signal`` (1.0 if the job's TCPStore holds the key a
    timed out rank writes so that its peers dump their Flight Recorder). Its
    ``detail`` names the process groups that timed out, comma-separated.
    """

    # Only bounds an on-demand poll. Connecting to the store waits at most 2s.
    timeout_s = 5.0

    def __init__(self):
        # The worker's own client of the job's TCPStore, connected on the first
        # poll that needs it.
        self._store: Optional[Any] = None

    def __getstate__(self):
        # The probe is created on the controller and sent to every worker.
        return {**self.__dict__, "_store": None}

    def _get_store(self, dist: Any) -> Any:
        if self._store is None:
            self._store = connect_probe_store(dist)
        return self._store

    def poll(self) -> ProbeResult:
        timed_out_groups, dump_signal = read_torch_nccl_timeout(self._get_store)
        return ProbeResult(
            metrics={
                "timed_out": float(bool(timed_out_groups)),
                "dump_signal": float(dump_signal),
            },
            detail=", ".join(timed_out_groups) or None,
        )
