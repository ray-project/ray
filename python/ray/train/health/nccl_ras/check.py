"""``nccl_hang_checks()``, the in-flight checks that run the NCCL hang detector,
and ``nccl_hang_config()``, which reads its env vars."""
import os
from typing import TYPE_CHECKING, Callable, List, Optional, Tuple

from ray._private.ray_constants import env_float
from ray.train.health.check import PeriodicHealthCheck, ProbeCreator
from ray.train.health.nccl_ras.constants import (
    DEFAULT_TORCH_NCCL_TIMEOUT_POLL_INTERVAL_S,
)
from ray.train.health.nccl_ras.evaluators import (
    NCCLHangEvaluator,
    TorchNCCLTimeoutEvaluator,
    hang_diagnostic_probes,
)
from ray.train.health.nccl_ras.probes import NCCLRASProbe, TorchNCCLTimeoutProbe
from ray.train.v2._internal.constants import (
    DEFAULT_NCCL_RAS_ACTION,
    DEFAULT_NCCL_RAS_CONFIRM_DURATION_S,
    DEFAULT_NCCL_RAS_MIN_POLL_INTERVAL_S,
    NCCL_RAS_ACTION_ENV_VAR,
    NCCL_RAS_ACTION_FAIL,
    NCCL_RAS_ACTION_OBSERVE,
    NCCL_RAS_CONFIRM_DURATION_S_ENV_VAR,
    NCCL_RAS_MIN_POLL_INTERVAL_S_ENV_VAR,
)

if TYPE_CHECKING:
    from ray.train.v2._internal.execution.context import TrainRunContext
    from ray.train.v2._internal.execution.worker_group import WorkerGroup


def nccl_hang_config() -> Tuple[float, float, str]:
    """Read the NCCL hang detector's env vars:
    ``RAY_TRAIN_NCCL_RAS_MIN_POLL_INTERVAL_S``,
    ``RAY_TRAIN_NCCL_RAS_CONFIRM_DURATION_S`` and ``RAY_TRAIN_NCCL_RAS_ACTION``.

    Returns:
        ``(poll_interval_s, confirm_duration_s, action)``.

    Raises:
        ValueError: If one of them is invalid.
    """
    poll_interval_s = env_float(
        NCCL_RAS_MIN_POLL_INTERVAL_S_ENV_VAR, DEFAULT_NCCL_RAS_MIN_POLL_INTERVAL_S
    )
    confirm_duration_s = env_float(
        NCCL_RAS_CONFIRM_DURATION_S_ENV_VAR, DEFAULT_NCCL_RAS_CONFIRM_DURATION_S
    )
    for env_var, value_s in [
        (NCCL_RAS_MIN_POLL_INTERVAL_S_ENV_VAR, poll_interval_s),
        (NCCL_RAS_CONFIRM_DURATION_S_ENV_VAR, confirm_duration_s),
    ]:
        if value_s <= 0:
            raise ValueError(
                f"{env_var} must be a positive number of seconds, got {value_s}."
            )
    action = os.environ.get(NCCL_RAS_ACTION_ENV_VAR, DEFAULT_NCCL_RAS_ACTION).lower()
    if action not in (NCCL_RAS_ACTION_FAIL, NCCL_RAS_ACTION_OBSERVE):
        raise ValueError(
            f"{NCCL_RAS_ACTION_ENV_VAR} must be one of {NCCL_RAS_ACTION_FAIL!r} or "
            f"{NCCL_RAS_ACTION_OBSERVE!r}, got {action!r}."
        )
    return poll_interval_s, confirm_duration_s, action


def nccl_hang_checks(
    train_run_context: "TrainRunContext",
    get_worker_group: Callable[[], Optional["WorkerGroup"]],
    timeout_poll_interval_s: float = DEFAULT_TORCH_NCCL_TIMEOUT_POLL_INTERVAL_S,
    diagnostic_probes: ProbeCreator = hang_diagnostic_probes,
) -> List[PeriodicHealthCheck]:
    """The NCCL hang detector's in-flight checks, configured by
    ``nccl_hang_config()``: the check of NCCL RAS, then the check of
    PyTorch's NCCL watchdog timeout, which diagnoses the hangs RAS misses.

    Both diagnose a hang with ``diagnostic_probes``. The timeout's diagnostics
    include the RAS history, and a hang is diagnosed once even if RAS confirms
    it and the watchdog then times out.

    Args:
        train_run_context: The run, which tags the Grafana metrics and stores
            the diagnostics.
        get_worker_group: Returns the attempt's worker group, whose workers
            name the ranks.
        timeout_poll_interval_s: How often each worker reads whether
            PyTorch's NCCL watchdog timed out. Torch tears the workers down
            about a minute after a timeout, which bounds how late the hang's
            diagnostics can start.
        diagnostic_probes: Returns the probes that capture a hang's
            diagnostics, for both checks.

    Returns:
        The checks, in the order their evaluators must run.

    Raises:
        ValueError: If one of the env vars, or ``timeout_poll_interval_s``,
            is invalid.
    """
    poll_interval_s, confirm_duration_s, action = nccl_hang_config()
    # One instance, which the timeout's evaluator reads.
    ras_evaluator = NCCLHangEvaluator(
        poll_interval_s,
        confirm_duration_s,
        action,
        train_run_context,
        get_worker_group,
        diagnostic_probes=diagnostic_probes,
    )
    timeout_evaluator = TorchNCCLTimeoutEvaluator(
        action,
        train_run_context,
        get_worker_group,
        ras_evaluator,
        diagnostic_probes=diagnostic_probes,
    )
    return [
        PeriodicHealthCheck(
            probe_creator=lambda: [NCCLRASProbe()],
            evaluator_creator=lambda: [ras_evaluator],
            poll_interval_s=poll_interval_s,
        ),
        PeriodicHealthCheck(
            probe_creator=lambda: [TorchNCCLTimeoutProbe()],
            evaluator_creator=lambda: [timeout_evaluator],
            poll_interval_s=timeout_poll_interval_s,
        ),
    ]
