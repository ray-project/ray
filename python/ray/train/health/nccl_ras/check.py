"""``nccl_hang_checks()``, the in-flight checks that run the NCCL hang detector,
and ``nccl_hang_config()`` and ``torch_nccl_timeout_poll_interval_s()``, which
read their env vars."""
import os
from typing import TYPE_CHECKING, Callable, List, Optional, Tuple

from ray._private.ray_constants import env_float
from ray.train.health.check import PeriodicHealthCheck
from ray.train.health.nccl_ras.evaluators import (
    NCCLHangEvaluator,
    TorchNCCLTimeoutEvaluator,
)
from ray.train.health.nccl_ras.probes import NCCLRASProbe, TorchNCCLTimeoutProbe
from ray.train.v2._internal.constants import (
    DEFAULT_NCCL_RAS_ACTION,
    DEFAULT_NCCL_RAS_CONFIRM_DURATION_S,
    DEFAULT_NCCL_RAS_MIN_POLL_INTERVAL_S,
    DEFAULT_NCCL_TIMEOUT_PROBE_INTERVAL_S,
    NCCL_RAS_ACTION_ENV_VAR,
    NCCL_RAS_ACTION_FAIL,
    NCCL_RAS_ACTION_OBSERVE,
    NCCL_RAS_CONFIRM_DURATION_S_ENV_VAR,
    NCCL_RAS_MIN_POLL_INTERVAL_S_ENV_VAR,
    NCCL_TIMEOUT_PROBE_INTERVAL_S_ENV_VAR,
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


def torch_nccl_timeout_poll_interval_s() -> float:
    """Read ``RAY_TRAIN_NCCL_TIMEOUT_PROBE_INTERVAL_S``.

    Returns:
        How often each worker reads whether PyTorch's NCCL watchdog timed out.

    Raises:
        ValueError: If it isn't a positive number of seconds.
    """
    interval_s = env_float(
        NCCL_TIMEOUT_PROBE_INTERVAL_S_ENV_VAR, DEFAULT_NCCL_TIMEOUT_PROBE_INTERVAL_S
    )
    if interval_s <= 0:
        raise ValueError(
            f"{NCCL_TIMEOUT_PROBE_INTERVAL_S_ENV_VAR} must be a positive number of "
            f"seconds, got {interval_s}."
        )
    return interval_s


def nccl_hang_checks(
    train_run_context: "TrainRunContext",
    get_worker_group: Callable[[], Optional["WorkerGroup"]],
) -> List[PeriodicHealthCheck]:
    """The NCCL hang detector's in-flight checks: ``nccl_hang_check()``, then
    the check of PyTorch's NCCL watchdog timeout, which diagnoses the hangs
    RAS misses. The timeout's diagnostics include the RAS history, and a hang
    is diagnosed once even if RAS confirms it and the watchdog then times out.

    Args:
        train_run_context: The run, which tags the Grafana metrics and stores
            the diagnostics.
        get_worker_group: Returns the attempt's worker group, whose workers
            name the ranks.

    Returns:
        The checks, in the order their evaluators must run.

    Raises:
        ValueError: If one of the env vars is invalid.
    """
    _, _, action = nccl_hang_config()
    ras_check = nccl_hang_check(train_run_context, get_worker_group)
    # One instance, shared with the timeout's evaluator.
    (ras_evaluator,) = ras_check.evaluator_creator()
    ras_check.evaluator_creator = lambda: [ras_evaluator]
    timeout_evaluator = TorchNCCLTimeoutEvaluator(
        action, train_run_context, get_worker_group, ras_evaluator
    )
    timeout_check = PeriodicHealthCheck(
        probe_creator=lambda: [TorchNCCLTimeoutProbe()],
        evaluator_creator=lambda: [timeout_evaluator],
        poll_interval_s=torch_nccl_timeout_poll_interval_s(),
    )
    return [ras_check, timeout_check]


def nccl_hang_check(
    train_run_context: "TrainRunContext",
    get_worker_group: Callable[[], Optional["WorkerGroup"]],
) -> PeriodicHealthCheck:
    """The NCCL hang detector's in-flight check, configured by
    ``nccl_hang_config()``.

    Args:
        train_run_context: The run, which tags the Grafana metrics and stores
            the diagnostics.
        get_worker_group: Returns the attempt's worker group, whose workers
            name the ranks.

    Returns:
        The check.

    Raises:
        ValueError: If one of the env vars is invalid.
    """
    poll_interval_s, confirm_duration_s, action = nccl_hang_config()
    return PeriodicHealthCheck(
        probe_creator=lambda: [NCCLRASProbe()],
        evaluator_creator=lambda: [
            NCCLHangEvaluator(
                poll_interval_s,
                confirm_duration_s,
                action,
                train_run_context,
                get_worker_group,
            )
        ],
        poll_interval_s=poll_interval_s,
    )
