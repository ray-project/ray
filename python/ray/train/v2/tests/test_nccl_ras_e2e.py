"""End-to-end tests for the NCCL RAS hang detector on real GPUs.

Each test deliberately induces one class of NCCL desync inside a real
``TorchTrainer`` (``backend="nccl"``, ``use_gpu=True``) with the hang
detector turned on (``RAY_TRAIN_ENABLE_NCCL_HANG_DETECTOR=1``), and asserts
the detector's whole-job behavior: query RAS on each node -> parse -> classify
per communicator -> capture diagnostics (per-rank stack traces and PyTorch
Flight Recorder dumps plus per-node `nvidia-smi` snapshots) -> reattempt the
run, which fails it with a ``HealthCheckError``.

The scenarios run with a shorter process group timeout. A hang RAS can't see,
or one that happens while RAS isn't running, must instead be caught by the
detector's check of PyTorch's NCCL watchdog timeout, which captures the same
diagnostics in the ~60s before torch tears the workers down.
"""
import os
import shutil
from pathlib import Path
from typing import Any, Dict, Iterator

import pytest
import torch
import torch.distributed as dist

import ray
import ray.train
from ray.train import RunConfig, ScalingConfig
from ray.train.torch import TorchConfig, TorchTrainer, get_device
from ray.train.v2.api.exceptions import HealthCheckError, WorkerGroupError

if not torch.cuda.is_available() or torch.cuda.device_count() < 2:
    pytest.skip(
        "NCCL RAS e2e tests require >= 2 visible GPUs.", allow_module_level=True
    )
if shutil.which(os.environ.get("RAY_TRAIN_NCCLRAS_PATH", "ncclras")) is None:
    pytest.skip(
        "`ncclras` client binary not found on PATH (NCCL >= 2.28.7).",
        allow_module_level=True,
    )


# Fast detection so a hang is confirmed in seconds instead of the 10 min default.
# The confirmation window is converted to consecutive polls
# (ceil(4s / 2s) = 2 frozen polls after the first diff), so this confirms in ~6s.
RAS_ENV = {
    "RAY_TRAIN_ENABLE_NCCL_HANG_DETECTOR": "1",
    "RAY_TRAIN_NCCL_RAS_ACTION": "fail",
    "RAY_TRAIN_NCCL_RAS_MIN_POLL_INTERVAL_S": "2",
    "RAY_TRAIN_NCCL_RAS_CONFIRM_DURATION_S": "4",
    "TORCH_FR_BUFFER_SIZE": "2000",
}


# The apt (`libnccl2`) copy of NCCL, which ships the `ncclras` client. Debug
# shim: hardcoded to the x86_64 Debian/Ubuntu location used by the CI GPU image.
# remove when torch 2.11 is merged
SYSTEM_LIBNCCL_PATH = "/usr/lib/x86_64-linux-gnu/libnccl.so.2"


# Step at which each scenario diverges, and a short loop so the non-hanging
# cases finish quickly. The hanging cases block in NCCL well before STEPS.
HANG_STEP = 3
STEPS = 16
STEP_SLEEP_S = 1.0
EXPERIMENT_NAME = "nccl_ras_hang_detector_e2e"

# The scenarios' process group timeout, instead of Ray Train's 30-minute
# default, so a hang RAS can't see fails the run through PyTorch's NCCL
# watchdog. It must leave RAS well ahead of the watchdog on the hangs RAS can
# see: op_count_skew and collective_mismatch only freeze, and so are only
# confirmed, once the loop has launched every collective.
TORCH_TIMEOUT_S = 180
# The pytest timeout of the scenarios: the process group timeout, then the
# diagnostics (up to 35s), the teardown and the run's start-up.
TORCH_TIMEOUT_TEST_TIMEOUT_S = TORCH_TIMEOUT_S + 240

# How each check opens the reason of the HealthCheckError, so a test can tell
# which one caught the hang.
RAS_HANG_MESSAGE = "NCCL hang detected by the Ray Train NCCL hang detector!"
TORCH_TIMEOUT_MESSAGE = "PyTorch's NCCL watchdog timed out a collective"


@pytest.fixture(scope="module", autouse=True)
def nccl_ras_env() -> Iterator[Dict[str, Any]]:
    """Speed up hang detection for this module only, then restore.

    These knobs are read by the controller, which gets them from the driver,
    so they only need to be present in this process.
    Only keys not already set by the caller are added (and only those removed),
    preserving any explicit override.

    We need users to have both nccl 2.28.7 on the GPU process and the pytorch
    pip install. Until torch>=2.11 is installed then we need to force torch to
    use the apt install nccl version. The yielded ``runtime_env`` preloads the
    system NCCL in the workers instead (2.x is ABI-stable, so a newer library
    under an older ``torch`` is fine).

    TODO(torch>=2.11): drop the ``LD_PRELOAD`` handling. ``torch<=2.10`` pins
    ``nvidia-nccl-cu12==2.27.5``; ``torch==2.11.0+cu128`` pins
    ``nvidia-nccl-cu12==2.28.9``, which supports the JSON format natively.

    Yields:
        Dict[str, Any]: The ``runtime_env`` for this module's ``ray.init``
        calls. Empty when the system NCCL is absent, so the wheel's copy is
        used as-is.
    """
    added = {k: v for k, v in RAS_ENV.items() if k not in os.environ}
    os.environ.update(added)

    if not os.path.exists(SYSTEM_LIBNCCL_PATH):
        runtime_env = {}
    else:
        # Preserve any caller-supplied LD_PRELOAD; runtime_env env vars replace
        # rather than extend the worker's environment.
        preload = [
            entry
            for entry in (os.environ.get("LD_PRELOAD"), SYSTEM_LIBNCCL_PATH)
            if entry
        ]
        runtime_env = {"env_vars": {"LD_PRELOAD": " ".join(preload)}}

    try:
        yield runtime_env
    finally:
        for key in added:
            os.environ.pop(key, None)


def straggler_train_fn(config):
    """A rank stops calling collectives but stays alive -> survivors wedge."""
    import time

    rank = ray.train.get_context().get_world_rank()
    device = get_device()
    tensor_shape = config["tensor_shape"]
    for step in range(STEPS):
        if step == HANG_STEP and rank == 1:
            while True:
                time.sleep(30)  # alive but never collectives again
        dist.all_reduce(torch.ones(tensor_shape, device=device))
        ray.train.report({"step": step})
        time.sleep(STEP_SLEEP_S)


def op_count_skew_train_fn(config):
    """Rank 0 issues one EXTRA unmatched all_reduce -> op-count skew."""
    import time

    rank = ray.train.get_context().get_world_rank()
    device = get_device()
    tensor_shape = config["tensor_shape"]
    for step in range(STEPS):
        dist.all_reduce(torch.ones(tensor_shape, device=device))
        ray.train.report({"step": step})
        if step == HANG_STEP and rank == 0:
            # An extra all_reduce
            dist.all_reduce(torch.ones(tensor_shape, device=device))
        time.sleep(STEP_SLEEP_S)


def collective_mismatch_train_fn(config):
    """Ranks call different collectives at the same step -> op-type mismatch."""
    import time

    rank = ray.train.get_context().get_world_rank()
    world_size = ray.train.get_context().get_world_size()
    device = get_device()
    tensor_shape = config["tensor_shape"]
    for step in range(STEPS):
        if step < HANG_STEP or rank == 0:
            dist.all_reduce(torch.ones(tensor_shape, device=device))
        else:
            out = [torch.empty(tensor_shape, device=device) for _ in range(world_size)]
            dist.all_gather(out, torch.ones(tensor_shape, device=device))
        ray.train.report({"step": step})
        time.sleep(STEP_SLEEP_S)


def shape_mismatch_train_fn(config):
    """Same collective, different tensor size per rank -> shape mismatch.

    Mirrors e.g. all-reducing per-rank metrics over uneven data shards, then
    reporting them as a training loop reports its loss. Every rank launches
    the same collectives, so RAS sees matching op counts and can't detect it.
    ``.item()`` blocks rank 0 on its oversized all_reduce, which never
    completes, and ``report``'s cross-rank barrier holds the other rank, so no
    rank launches another collective and only PyTorch's NCCL watchdog can time
    the hang out.
    """
    import time

    rank = ray.train.get_context().get_world_rank()
    device = get_device()
    tensor_shape = config["tensor_shape"]
    for step in range(STEPS):
        size = 2 * tensor_shape if (step >= HANG_STEP and rank == 0) else tensor_shape
        metrics = torch.ones(size, device=device)
        dist.all_reduce(metrics)
        ray.train.report({"step": step, "metric": metrics[0].item()})
        time.sleep(STEP_SLEEP_S)


def healthy_train_fn(config):
    """Negative control: all ranks issue matched collectives and finish cleanly.

    A correct run must complete with no error, proving the detector raises no
    spurious hang (false positive) on a healthy job. Op-counts advance in
    lock-step every step, so no rank ever looks frozen.
    """
    import time

    device = get_device()
    tensor_shape = config["tensor_shape"]
    for step in range(STEPS):
        dist.all_reduce(torch.ones(tensor_shape, device=device))
        ray.train.report({"step": step})
        time.sleep(STEP_SLEEP_S)


def dead_rank_train(config):
    """A rank hard-exits mid-collective -> dead/unresponsive rank."""
    import time

    rank = ray.train.get_context().get_world_rank()
    device = get_device()
    tensor_shape = config["tensor_shape"]
    for step in range(STEPS):
        dist.all_reduce(torch.ones(tensor_shape, device=device))
        ray.train.report({"step": step})
        if step == HANG_STEP and rank == 1:
            os._exit(1)  # die without finalizing NCCL
        time.sleep(STEP_SLEEP_S)


def multicomm_subset_train_fn(config):
    """Freeze one of two disjoint sub-communicators while the other advances.

    A single world-wide collective is issued up front, before the subgroups
    diverge, so every rank shares one communicator and the RAS monitoring
    threads form a single connected mesh. Without it the two disjoint subgroups
    form two *separate* RAS networks: a query on rank 0 only ever sees its own
    (healthy) subgroup and never the frozen one, so the hang goes undetected. The
    world comm is used only once and then sits idle at an equal op-count on every
    rank, so it never itself looks like a mismatch.
    """
    import time

    ctx = ray.train.get_context()
    rank = ctx.get_world_rank()
    world_size = ctx.get_world_size()
    device = get_device()
    tensor_shape = config["tensor_shape"]

    half = world_size // 2
    group_a_ranks = list(range(half))
    group_b_ranks = list(range(half, world_size))
    # new_group is collective over the world: every rank must call it.
    group_a = dist.new_group(group_a_ranks)
    group_b = dist.new_group(group_b_ranks)

    # Warm up the world communicator once so all ranks join one RAS mesh.
    dist.all_reduce(torch.ones(tensor_shape, device=device))

    in_a = rank in group_a_ranks
    my_group = group_a if in_a else group_b
    straggler = group_b_ranks[-1]

    for step in range(STEPS):
        if step == HANG_STEP and rank == straggler:
            while True:
                time.sleep(30)
        dist.all_reduce(torch.ones(tensor_shape, device=device), group=my_group)
        time.sleep(STEP_SLEEP_S)


def run_train_fn(
    train_func,
    num_workers,
    tensor_shape=64 * 1024 * 1024,
    storage_path=None,
    torch_timeout_s=None,
):
    """Run ``train_func`` with the hang detector; return the raised error or None.

    Passing ``storage_path`` pins the run's experiment directory, so a test can
    read the hang diagnostics the detector uploaded under it. ``torch_timeout_s``
    is the process group timeout, Ray Train's default if unset.
    """
    torch_config = (
        TorchConfig(backend="nccl")
        if torch_timeout_s is None
        else TorchConfig(backend="nccl", timeout_s=torch_timeout_s)
    )
    run_config = (
        RunConfig(storage_path=str(storage_path), name=EXPERIMENT_NAME)
        if storage_path is not None
        else None
    )
    trainer = TorchTrainer(
        train_func,
        train_loop_config={"tensor_shape": tensor_shape},
        torch_config=torch_config,
        scaling_config=ScalingConfig(num_workers=num_workers, use_gpu=True),
        run_config=run_config,
    )
    try:
        trainer.fit()
        return None
    except BaseException as e:  # noqa: BLE001 - return whatever fit raised
        return e


@pytest.fixture
def ray_start_4_cpus_2_gpus(nccl_ras_env):
    ray.init(num_cpus=4, num_gpus=2, runtime_env=nccl_ras_env)
    yield
    ray.shutdown()


@pytest.fixture
def ray_start_4_cpus_2_gpus_without_ras(nccl_ras_env):
    """A cluster whose NCCL runs no RAS, as with NCCL < 2.24: ``ncclras``
    can't reach it, so the RAS check never confirms a hang."""
    env_vars = {**nccl_ras_env.get("env_vars", {}), "NCCL_RAS_ENABLE": "0"}
    ray.init(num_cpus=4, num_gpus=2, runtime_env={**nccl_ras_env, "env_vars": env_vars})
    yield
    ray.shutdown()


@pytest.fixture
def ray_start_4_cpus_4_gpus(nccl_ras_env):
    ray.init(num_cpus=4, num_gpus=4, runtime_env=nccl_ras_env)
    yield
    ray.shutdown()


def test_healthy_run_does_not_fail(ray_start_4_cpus_2_gpus, tmp_path):
    err = run_train_fn(healthy_train_fn, num_workers=2, storage_path=tmp_path)
    assert err is None, f"healthy run must not fail, got {err!r}"
    # Nothing was ever suspected, so no diagnostics were captured either.
    assert not (Path(tmp_path) / EXPERIMENT_NAME / "hang_detector").exists()


HANG, TORCH_TIMEOUT, FAIL, MAYBE = "hang", "torch_timeout", "fail", "maybe"
# "hang"          -> a communicator deadlocks with a frozen straggler rank;
#                    RAS must confirm it and fail the run with a
#                    HealthCheckError.
# "torch_timeout" -> a deadlock RAS can't see, as every rank launched the same
#                    collectives; the detector must fail the run with a
#                    HealthCheckError once PyTorch's NCCL watchdog times the
#                    collective out.
# "fail"          -> a dead rank; that Ray's own worker health check fails the
#                    run with a WorkerGroupError. RAS can detect these missing
#                    ranks but we don't act on it quickly enough by default.
# "maybe"         -> size-dependent. On small tensors these often keep
#                    advancing; on large tensors they may truly deadlock and
#                    fail the run with a HealthCheckError.

TWO_WORKER_SCENARIOS = [
    pytest.param(straggler_train_fn, HANG, id="straggler"),
    pytest.param(dead_rank_train, FAIL, id="dead_rank"),
    pytest.param(op_count_skew_train_fn, MAYBE, id="op_count_skew"),
    pytest.param(collective_mismatch_train_fn, MAYBE, id="collective_mismatch"),
    pytest.param(shape_mismatch_train_fn, TORCH_TIMEOUT, id="shape_mismatch"),
]


def _assert_outcome(err, expectation):
    if expectation == HANG:
        assert isinstance(err, HealthCheckError), f"expected a hang, got {err!r}"
        assert RAS_HANG_MESSAGE in str(err), f"expected RAS to catch it, got {err!r}"
    elif expectation == TORCH_TIMEOUT:
        assert isinstance(err, HealthCheckError), f"expected a hang, got {err!r}"
        assert TORCH_TIMEOUT_MESSAGE in str(err), f"expected a timeout, got {err!r}"
    elif expectation == FAIL:
        assert isinstance(err, WorkerGroupError), f"expected a failure, got {err!r}"
    else:  # MAYBE
        assert err is None or isinstance(err, HealthCheckError), f"unexpected: {err!r}"


def diagnostics_dir(storage_path, tool) -> Path:
    """Where the detector uploads one tool's files for a run."""
    return Path(storage_path) / EXPERIMENT_NAME / "hang_detector" / tool


def assert_hang_diagnostics(err, storage_path, num_workers):
    """Every rank has a stack trace and this single-node cluster a GPU snapshot."""
    assert "hang_detector/stack_traces" in str(err)
    assert "hang_detector/nvidia_smi" in str(err)
    assert "hang_detector/flight_recorder" in str(err)

    stack_traces = os.listdir(diagnostics_dir(storage_path, "stack_traces"))
    assert set(stack_traces) == {f"rank_{i}.log" for i in range(num_workers)}

    # One file per node, not per rank, and these workers share a node.
    node_ip = ray.util.get_node_ip_address()
    assert os.listdir(diagnostics_dir(storage_path, "nvidia_smi")) == [
        f"node_{node_ip}.log"
    ]

    flight_recorder_dir = diagnostics_dir(storage_path, "flight_recorder")
    assert set(os.listdir(flight_recorder_dir)) == {
        f"rank_{i}.json" for i in range(num_workers)
    }


def assert_torch_timeout_diagnosed(err, storage_path, train_func, num_workers):
    """The timeout check, not RAS, caught the hang, and captured every rank's
    diagnostics before torch tore the workers down."""
    _assert_outcome(err, TORCH_TIMEOUT)
    assert RAS_HANG_MESSAGE not in str(err)
    assert_hang_diagnostics(err, storage_path, num_workers)

    process_group_nccl = getattr(torch._C._distributed_c10d, "ProcessGroupNCCL", None)
    if hasattr(process_group_nccl, "get_error"):  # torch >= 2.7
        # A rank's own watchdog reported the timeout, not only the store key.
        assert "in process group(s)" in str(err)
    # A rank torch already tore down would hold the dump's error instead.
    for rank in range(num_workers):
        stack_trace = diagnostics_dir(storage_path, "stack_traces") / f"rank_{rank}.log"
        assert train_func.__name__ in stack_trace.read_text()


@pytest.mark.timeout(TORCH_TIMEOUT_TEST_TIMEOUT_S)
@pytest.mark.parametrize("train_func, expectation", TWO_WORKER_SCENARIOS)
def test_hang_scenarios(train_func, expectation, ray_start_4_cpus_2_gpus, tmp_path):
    err = run_train_fn(
        train_func,
        num_workers=2,
        storage_path=tmp_path,
        torch_timeout_s=TORCH_TIMEOUT_S,
    )
    if expectation == TORCH_TIMEOUT:
        assert_torch_timeout_diagnosed(err, tmp_path, train_func, num_workers=2)
        return
    _assert_outcome(err, expectation)

    if isinstance(err, HealthCheckError):
        assert_hang_diagnostics(err, tmp_path, num_workers=2)


@pytest.mark.timeout(TORCH_TIMEOUT_TEST_TIMEOUT_S)
def test_torch_timeout_without_ras(ray_start_4_cpus_2_gpus_without_ras, tmp_path):
    # The straggler scenario, which RAS would confirm, but RAS isn't running.
    # Rank 0 times out in the all_reduce; rank 1 never enters it, so it only
    # sees the store key.
    err = run_train_fn(
        straggler_train_fn,
        num_workers=2,
        storage_path=tmp_path,
        torch_timeout_s=TORCH_TIMEOUT_S,
    )
    assert_torch_timeout_diagnosed(err, tmp_path, straggler_train_fn, num_workers=2)


@pytest.mark.skipif(
    torch.cuda.device_count() < 4, reason="multi-communicator case needs >= 4 GPUs"
)
def test_multicomm_subset_detected(ray_start_4_cpus_4_gpus, tmp_path):
    # Two communicators, in which only one hangs
    err = run_train_fn(multicomm_subset_train_fn, num_workers=4, storage_path=tmp_path)
    _assert_outcome(err, HANG)

    if isinstance(err, HealthCheckError):
        assert_hang_diagnostics(err, tmp_path, num_workers=4)


if __name__ == "__main__":
    import sys

    sys.exit(pytest.main(["-v", "-x", __file__]))
