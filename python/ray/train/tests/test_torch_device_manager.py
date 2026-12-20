import os
import sys
from unittest.mock import MagicMock, patch

# Disable torch backend autoload to prevent torch_tpu from crashing the process
# on import due to ABI mismatches when running on a CPU-only head/worker node.
os.environ["TORCH_DEVICE_BACKEND_AUTOLOAD"] = "0"

import pytest
import torch
import torch.distributed as dist

import ray
from ray.air._internal.device_manager import (
    CUDATorchDeviceManager,
    NPUTorchDeviceManager,
    TPUTorchDeviceManager,
    get_torch_device_manager_by_context,
)
from ray.air._internal.device_manager.npu import NPU_TORCH_PACKAGE_AVAILABLE
from ray.cluster_utils import Cluster
from ray.train import ScalingConfig, TrainingFailedError
from ray.train._internal.worker_group import WorkerGroup
from ray.train.torch import TorchTrainer
from ray.train.torch.config import (
    TorchConfig,
    _set_torch_distributed_env_vars,
    _set_tpu_multislice_env_vars,
    _setup_torch_process_group,
    _TorchBackend,
    _validate_tpu_resources,
)
from ray.train.v2._internal.constants import is_v2_enabled

if NPU_TORCH_PACKAGE_AVAILABLE:
    import torch_npu  # noqa: F401


@pytest.fixture
def ray_2_node_2_npus():
    cluster = Cluster()
    for _ in range(2):
        cluster.add_node(num_cpus=4, resources={"NPU": 2})

    ray.init(address=cluster.address)

    yield

    ray.shutdown()
    cluster.shutdown()


@pytest.fixture
def ray_tpu_cluster():
    cluster = Cluster()

    # 1. Two single-host TPU nodes (v6e-8 / 2x4 topology)
    for i in range(2):
        cluster.add_node(
            num_cpus=16,
            resources={
                "TPU": 8,
                "accelerator_type:TPU-V6E": 1,
                "TPU-v6e-8-head": 1,
            },
            env_vars={
                "TPU_NAME": f"slice-single-{i}",
                "TPU_WORKER_ID": "0",
                "TPU_ACCELERATOR_TYPE": "v6e-8",
                "TPU_TOPOLOGY": "2x4",
            },
            labels={
                "ray.io/tpu-slice-name": f"slice-single-{i}",
                "ray.io/tpu-worker-id": "0",
                "ray.io/tpu-pod-type": "v6e-8",
            },
        )

    # 2. Multi-host TPU slice (v6e-16 / 4x4 topology / 4 nodes / 4 chips each)
    pod_type = "v6e-16"
    topology = "4x4"
    for i in range(4):
        slice_env = {
            "TPU_NAME": "slice-A",
            "TPU_WORKER_ID": str(i),
            "TPU_ACCELERATOR_TYPE": pod_type,
            "TPU_TOPOLOGY": topology,
        }
        slice_labels = {
            "ray.io/tpu-slice-name": "slice-A",
            "ray.io/tpu-worker-id": str(i),
            "ray.io/tpu-pod-type": pod_type,
        }
        resources = {
            "TPU": 4,
            "accelerator_type:TPU-V6E": 1,
        }
        if i == 0:
            resources[f"TPU-{pod_type}-head"] = 1

        cluster.add_node(
            num_cpus=4,
            resources=resources,
            env_vars=slice_env,
            labels=slice_labels,
        )

    ray.init(address=cluster.address)
    yield
    ray.shutdown()
    cluster.shutdown()


@pytest.fixture
def ray_1_node_1_gpu_1_npu():
    cluster = Cluster()
    cluster.add_node(num_cpus=4, num_gpus=1, resources={"NPU": 1})
    ray.init(address=cluster.address)

    yield

    ray.shutdown()
    cluster.shutdown()


@pytest.mark.skipif(
    not hasattr(dist, "is_nccl_available") or not dist.is_nccl_available(),
    reason="NCCL is not available in this PyTorch installation.",
)
def test_cuda_device_manager(ray_2_node_2_gpu):
    def train_fn():
        assert isinstance(get_torch_device_manager_by_context(), CUDATorchDeviceManager)

    trainer = TorchTrainer(
        train_loop_per_worker=train_fn,
        scaling_config=ScalingConfig(
            num_workers=1, use_gpu=True, resources_per_worker={"GPU": 1}
        ),
    )

    if torch.cuda.is_available():
        trainer.fit()
    else:
        with pytest.raises(TrainingFailedError):
            trainer.fit()


def test_npu_device_manager(ray_2_node_2_npus):
    def train_fn():
        assert isinstance(get_torch_device_manager_by_context(), NPUTorchDeviceManager)

    trainer = TorchTrainer(
        train_loop_per_worker=train_fn,
        scaling_config=ScalingConfig(num_workers=1, resources_per_worker={"NPU": 1}),
    )

    if NPU_TORCH_PACKAGE_AVAILABLE and torch.npu.is_available():
        # Except test run successfully when torch npu is available.
        trainer.fit()
    else:
        # A RuntimeError will be triggered when NPU resources are declared
        # but the torch npu is actually not available
        with pytest.raises(TrainingFailedError):
            trainer.fit()


def test_torch_backend_with_v1_worker_group():
    worker_group = MagicMock(spec=WorkerGroup)
    worker_group.get_resources_per_worker.return_value = {}
    worker_group.execute_single.return_value = ("127.0.0.1", 1234)
    worker_group.__len__.return_value = 1

    backend = _TorchBackend()
    config = TorchConfig()
    with (
        patch.object(dist, "is_available", return_value=True),
        patch.object(ray, "get"),
    ):
        backend.on_start(worker_group, config)

    executed_functions = [call.args[0] for call in worker_group.execute.call_args_list]
    assert _set_torch_distributed_env_vars not in executed_functions

    worker_group.execute.reset_mock()
    backend.on_training_start(worker_group, config)
    worker_group.execute.assert_called_once_with(_set_torch_distributed_env_vars)


@pytest.mark.skipif(
    not is_v2_enabled(),
    reason="TPU device manager and backend are V2-only features.",
)
@pytest.mark.parametrize(
    "num_workers,topology,accelerator_type",
    [
        (8, "2x4", "v6e"),
        (16, "4x4", "v6e"),
    ],
)
def test_tpu_device_manager(ray_tpu_cluster, num_workers, topology, accelerator_type):
    def train_fn():
        assert isinstance(get_torch_device_manager_by_context(), TPUTorchDeviceManager)

        # Verify distributed environment variables injected correctly by TorchTrainer.
        assert "TPU_VISIBLE_CHIPS" in os.environ
        assert "RANK" in os.environ
        assert "WORLD_SIZE" in os.environ
        assert "MASTER_ADDR" in os.environ
        assert "MASTER_PORT" in os.environ

        assert dist.is_initialized()
        assert dist.get_backend() == "tpu_dist"

        # Verify distributed setup works by running a basic collective
        world_size = dist.get_world_size()
        tensor = torch.ones(1, device="tpu")
        dist.all_reduce(tensor)
        assert tensor.item() == world_size

    trainer = TorchTrainer(
        train_loop_per_worker=train_fn,
        scaling_config=ScalingConfig(
            num_workers=num_workers,
            use_tpu=True,
            topology=topology,
            accelerator_type=accelerator_type,
            resources_per_worker={"TPU": 1},
        ),
    )

    try:
        import torch_tpu._loader  # noqa: F401
    except ImportError:
        pytest.skip(
            "torch_tpu is not installed. Skipping this test because we cannot "
            "run PyTorch TPU distributed collectives without the real PJRT runtime."
        )

    trainer.fit()


def test_device_manager_conflict(ray_1_node_1_gpu_1_npu):
    trainer = TorchTrainer(
        train_loop_per_worker=lambda: None,
        scaling_config=ScalingConfig(
            num_workers=1, use_gpu=True, resources_per_worker={"GPU": 1, "NPU": 1}
        ),
    )
    # TODO: Do validation at the `ScalingConfig.__post_init__` level instead.
    with pytest.raises(TrainingFailedError):
        trainer.fit()


@pytest.mark.skipif(
    not is_v2_enabled(),
    reason="TPU device manager and backend are V2-only features.",
)
def test_tpu_torch_multi_tpu_warning():
    mock_worker_group = MagicMock()
    mock_worker_group.get_resources_per_worker.return_value = {"TPU": 2}
    mock_worker_group.get_worker_group_context.return_value.num_slices = 1

    with patch("ray.train.torch.config.logger.warning") as mock_warning:
        _validate_tpu_resources(mock_worker_group)

    mock_warning.assert_called_once()
    assert (
        "it is recommended that each worker has exactly 1 TPU device"
        in mock_warning.call_args[0][0]
    )


@pytest.mark.skipif(
    not is_v2_enabled(),
    reason="TPU device manager and backend are V2-only features.",
)
def test_tpu_torch_multislice(ray_tpu_cluster):
    def train_fn():
        assert isinstance(get_torch_device_manager_by_context(), TPUTorchDeviceManager)

        # Verify distributed environment variables injected correctly by TorchTrainer.
        assert "TPU_VISIBLE_CHIPS" in os.environ
        world_size = int(os.environ["WORLD_SIZE"])
        assert world_size == 16
        rank = int(os.environ["RANK"])
        assert 0 <= rank < world_size
        local_rank = int(os.environ.get("LOCAL_RANK", "0"))
        assert 0 <= local_rank < int(os.environ.get("LOCAL_WORLD_SIZE", "16"))
        master_addr = os.environ["MASTER_ADDR"]
        assert master_addr

        # Verify multi-slice coordination variables injected correctly.
        assert os.environ.get("MEGASCALE_NUM_SLICES") == "2"
        assert os.environ.get("MEGASCALE_COORDINATOR_ADDRESS") == f"{master_addr}:8081"
        assert os.environ.get("MEGASCALE_PORT") == str(8081 + local_rank)
        # 16 workers with 2x4 topology implies 2 slices with 8 workers each.
        assert int(os.environ.get("MEGASCALE_SLICE_ID")) == rank // 8

        assert dist.is_initialized()
        assert dist.get_backend() == "tpu_dist"

        # Verify distributed setup works by running a basic collective
        tensor = torch.ones(1, device="tpu")
        dist.all_reduce(tensor)
        assert tensor.item() == world_size

    # Multi-slice TPU training: 16 workers with 2x4 topology implies 2 slices of 8 workers.
    trainer = TorchTrainer(
        train_loop_per_worker=train_fn,
        scaling_config=ScalingConfig(
            num_workers=16,
            use_tpu=True,
            topology="2x4",
            accelerator_type="TPU-V6E",
            resources_per_worker={"TPU": 1},
        ),
    )

    if TPUTorchDeviceManager().is_available():
        trainer.fit()
    else:
        # A RuntimeError is triggered during process group initialization when
        # torch_tpu is not available in the environment.
        with pytest.raises(TrainingFailedError) as exc_info:
            trainer.fit()

        assert (
            "PyTorch TPU training across multiple slices (num_slices > 1) is not currently supported"
            not in str(exc_info.value)
        )


def test_setup_tpu_multislice():
    worker_group = MagicMock(spec=WorkerGroup)
    num_workers = 16
    num_slices = 2
    worker_group.__len__.return_value = num_workers

    backend = _TorchBackend()
    with patch.object(ray, "get"):
        backend._setup_tpu_multislice(
            worker_group=worker_group,
            master_addr="10.0.0.1",
            num_slices=num_slices,
        )

    assert worker_group.execute_single_async.call_count == num_workers
    for rank, call_args in enumerate(worker_group.execute_single_async.call_args_list):
        worker_idx, func = call_args.args[0], call_args.args[1]
        tpu_env_vars = call_args.kwargs["tpu_env_vars"]
        assert worker_idx == rank
        assert func == _set_tpu_multislice_env_vars
        expected_slice_id = str(rank // (num_workers // num_slices))
        assert tpu_env_vars["MEGASCALE_COORDINATOR_ADDRESS"] == "10.0.0.1:8081"
        assert tpu_env_vars["MEGASCALE_PORT"] == "8081"
        assert tpu_env_vars["MEGASCALE_NUM_SLICES"] == "2"
        assert tpu_env_vars["MEGASCALE_SLICE_ID"] == expected_slice_id

    # Verify topology-capacity resolution when num_workers (12) does not fill
    # every reserved slice (2 slices of 2x4 TPU-V6E = 8 workers per slice).
    worker_group.reset_mock()
    worker_group.__len__.return_value = 12
    worker_group._train_run_context = MagicMock(
        scaling_config=MagicMock(
            topology="2x4",
            accelerator_type="TPU-V6E",
            resources_per_worker={"TPU": 1},
            chips_per_vm=None,
        )
    )
    with patch.object(ray, "get"):
        backend._setup_tpu_multislice(
            worker_group=worker_group,
            master_addr="10.0.0.1",
            num_slices=2,
        )

    assert worker_group.execute_single_async.call_count == 12
    for rank, call_args in enumerate(worker_group.execute_single_async.call_args_list):
        tpu_env_vars = call_args.kwargs["tpu_env_vars"]
        assert tpu_env_vars["MEGASCALE_SLICE_ID"] == ("0" if rank < 8 else "1")


def test_setup_tpu_multislice_respects_chips_per_vm():
    """Verify _TorchBackend._setup_tpu_multislice forwards chips_per_vm."""
    # Real ScalingConfig: 4 workers across 2 two-VM v6e 2x4 slices -> [0, 0, 1, 1].
    scaling_config = ScalingConfig(
        num_workers=4,
        use_tpu=True,
        accelerator_type="TPU-V6E",
        topology="2x4",
        chips_per_vm=4,
    )
    worker_group = MagicMock(spec=WorkerGroup)
    worker_group.__len__.return_value = 4
    worker_group._train_run_context = MagicMock(scaling_config=scaling_config)

    with patch.object(ray, "get"):
        _TorchBackend()._setup_tpu_multislice(
            worker_group=worker_group,
            master_addr="10.0.0.1",
            num_slices=2,
        )

    slice_ids = [
        (call.args[0], call.kwargs["tpu_env_vars"]["MEGASCALE_SLICE_ID"])
        for call in worker_group.execute_single_async.call_args_list
    ]
    assert slice_ids == [(0, "0"), (1, "0"), (2, "1"), (3, "1")]

    # Even when resources_per_worker omits TPU, chips_per_vm=4 resolves 2 workers/slice
    # instead of falling back to single-host 8 chips/VM (1 worker/slice).
    worker_group.reset_mock()
    worker_group._train_run_context = MagicMock(
        scaling_config=MagicMock(
            topology="2x4",
            accelerator_type="TPU-V6E",
            resources_per_worker=None,
            chips_per_vm=4,
        )
    )
    with patch.object(ray, "get"):
        _TorchBackend()._setup_tpu_multislice(
            worker_group=worker_group,
            master_addr="10.0.0.1",
            num_slices=2,
        )

    slice_ids_unset_tpu = [
        (call.args[0], call.kwargs["tpu_env_vars"]["MEGASCALE_SLICE_ID"])
        for call in worker_group.execute_single_async.call_args_list
    ]
    assert slice_ids_unset_tpu == [(0, "0"), (1, "0"), (2, "1"), (3, "1")]


def test_set_tpu_multislice_env_vars():
    with patch.dict(os.environ, {"LOCAL_RANK": "2"}, clear=True):
        _set_tpu_multislice_env_vars(
            {
                "MEGASCALE_COORDINATOR_ADDRESS": "10.0.0.1:8081",
                "MEGASCALE_PORT": "8081",
                "MEGASCALE_NUM_SLICES": "2",
                "MEGASCALE_SLICE_ID": "1",
            }
        )
        assert os.environ["MEGASCALE_COORDINATOR_ADDRESS"] == "10.0.0.1:8081"
        assert os.environ["MEGASCALE_PORT"] == "8083"
        assert os.environ["MEGASCALE_NUM_SLICES"] == "2"
        assert os.environ["MEGASCALE_SLICE_ID"] == "1"

    # When _setup_tpu_multislice runs before _set_torch_distributed_env_vars,
    # LOCAL_RANK is not yet in os.environ; verify fallback to TrainContext.get_local_rank().
    mock_context = MagicMock()
    mock_context.get_local_rank.return_value = 3
    with patch.dict(os.environ, {}, clear=True), patch(
        "ray.train.get_context", return_value=mock_context
    ):
        _set_tpu_multislice_env_vars(
            {
                "MEGASCALE_COORDINATOR_ADDRESS": "10.0.0.1:8081",
                "MEGASCALE_PORT": "8081",
                "MEGASCALE_NUM_SLICES": "2",
                "MEGASCALE_SLICE_ID": "0",
            }
        )
        assert os.environ["MEGASCALE_PORT"] == "8084"


def test_tpu_torch_import_error():
    with patch.dict(sys.modules, {"torch_tpu._loader": None}):
        with pytest.raises(ImportError) as exc_info:
            TPUTorchDeviceManager.register_custom_torch_dist_backend()

    assert "The `torch_tpu` module is required" in str(exc_info.value)


@pytest.mark.parametrize(
    "backend, tpu_visible_devices, local_rank, expected_events",
    [
        pytest.param(
            "tpu_dist",
            "5",
            "3",
            [("wait_vfio", "5"), ("register", "tpu_dist"), ("init_pg", "tpu_dist")],
            id="single_device_env_precedence",
        ),
        pytest.param(
            "tpu_dist",
            None,
            "3",
            [("wait_vfio", "3"), ("register", "tpu_dist"), ("init_pg", "tpu_dist")],
            id="local_rank_fallback_when_unset",
        ),
        pytest.param(
            "tpu_dist",
            "0,1",
            "3",
            [("wait_vfio", "3"), ("register", "tpu_dist"), ("init_pg", "tpu_dist")],
            id="local_rank_fallback_when_multi_device",
        ),
        pytest.param(
            "tpu_dist",
            None,
            None,
            [("wait_vfio", ""), ("register", "tpu_dist"), ("init_pg", "tpu_dist")],
            id="empty_fallback_when_local_rank_unset",
        ),
        pytest.param(
            "hccl",
            "5",
            "3",
            [("register", "hccl"), ("init_pg", "hccl")],
            id="hccl_skips_vfio_wait",
        ),
        pytest.param(
            "gloo",
            "5",
            "3",
            [("init_pg", "gloo")],
            id="non_tpu_skips_vfio_wait",
        ),
    ],
)
def test_setup_torch_process_group_waits_for_tpu_vfio_ready(
    monkeypatch, backend, tpu_visible_devices, local_rank, expected_events
):
    """Verifies tpu_dist waits on the worker's target VFIO device before backend/PG init."""
    if local_rank is None:
        monkeypatch.delenv("LOCAL_RANK", raising=False)
    else:
        monkeypatch.setenv("LOCAL_RANK", local_rank)
    if tpu_visible_devices is None:
        monkeypatch.delenv("TPU_VISIBLE_DEVICES", raising=False)
    else:
        monkeypatch.setenv("TPU_VISIBLE_DEVICES", tpu_visible_devices)

    events = []
    with (
        patch(
            "ray.train.torch.config.wait_for_tpu_vfio_ready",
            side_effect=lambda visible_devices=None: events.append(
                ("wait_vfio", visible_devices)
            ),
        ),
        patch(
            "ray.train.torch.config.register_custom_torch_dist_backend",
            side_effect=lambda b: events.append(("register", b)),
        ),
        patch.object(
            dist,
            "init_process_group",
            side_effect=lambda **kw: events.append(("init_pg", kw["backend"])),
        ),
    ):
        _setup_torch_process_group(
            backend=backend,
            world_rank=3,
            world_size=8,
            init_method="env://",
        )
    assert events == expected_events


if __name__ == "__main__":
    sys.exit(pytest.main(["-v", "-x", __file__]))
