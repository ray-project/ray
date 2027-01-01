import dataclasses
import os
import pickle
from unittest.mock import MagicMock

import pyarrow.fs
import pytest

from ray._common.utils import RESOURCE_CONSTRAINT_PREFIX
from ray._private.accelerators.tpu import RAY_TPU_RESOURCE_PER_CHIP_ENV_VAR
from ray.train import RunConfig, ScalingConfig
from ray.train.v2._internal.constants import get_env_vars_to_propagate
from ray.train.v2._internal.execution.controller.controller import TrainController
from ray.train.v2._internal.execution.controller.state import (
    ErroredState,
    InitializingState,
)
from ray.train.v2._internal.execution.worker_group import WorkerGroupContext
from ray.train.v2.api.exceptions import ControllerError
from ray.util.tpu import SlicePlacementGroup, get_tpu_version_from_type


@pytest.fixture(autouse=True)
def _clear_tpu_resource_per_chip(monkeypatch):
    monkeypatch.delenv(RAY_TPU_RESOURCE_PER_CHIP_ENV_VAR, raising=False)


def test_scaling_config_validation():
    assert ScalingConfig(
        num_workers=2, use_gpu=True, resources_per_worker={"CPU": 1}
    ).total_resources == {"CPU": 2, "GPU": 2}

    with pytest.raises(ValueError, match="`use_gpu` is False but `GPU` was found in"):
        ScalingConfig(num_workers=2, use_gpu=False, resources_per_worker={"GPU": 1})

    with pytest.raises(ValueError, match="Cannot specify both"):
        ScalingConfig(num_workers=2, use_gpu=True, use_tpu=True)

    with pytest.raises(
        ValueError,
        match=(
            "If `label_selector` is a list, it must be the same length as "
            "`max_workers`"
        ),
    ):
        ScalingConfig(num_workers=2, label_selector=[{"subcluster": "my_subcluster"}])
    with pytest.raises(
        ValueError,
        match=(
            "If `label_selector` is a list, it must be the same length as "
            "`max_workers`"
        ),
    ):
        ScalingConfig(
            num_workers=(2, 3),
            label_selector=[{"subcluster": "a"}, {"subcluster": "b"}],
        )


def test_scaling_config_zero_workers_raises():
    with pytest.raises(ValueError, match="Local Mode was removed in Ray 2.61"):
        ScalingConfig(num_workers=0)


def test_scaling_config_elastic_max_workers_zero():
    with pytest.raises(ValueError, match="max_workers must be at least 1"):
        ScalingConfig(num_workers=(0, 0))

    assert ScalingConfig(num_workers=(0, 1)).max_workers == 1
    assert ScalingConfig(num_workers=(0, 4)).max_workers == 4
    assert ScalingConfig(num_workers=(1, 1)).max_workers == 1


def test_label_selector_per_worker():
    # None -> None (no constraint; downstream consumers handle this directly).
    assert ScalingConfig(num_workers=3)._label_selector_per_worker(3) is None

    # Dict -> replicated per worker, decoupled from the original.
    cfg = ScalingConfig(num_workers=2, label_selector={"zone": "a"})
    result = cfg._label_selector_per_worker(2)
    assert result == [{"zone": "a"}, {"zone": "a"}]
    result[0]["zone"] = "b"
    assert cfg.label_selector == {"zone": "a"}

    # List -> sliced to num_workers, decoupled from the original.
    cfg = ScalingConfig(
        num_workers=(1, 3),
        label_selector=[{"a": "1"}, {"a": "2"}, {"a": "3"}],
    )
    assert cfg._label_selector_per_worker(2) == [{"a": "1"}, {"a": "2"}]


def test_scaling_config_accelerator_type():
    scaling_config = ScalingConfig(num_workers=2, use_gpu=True, accelerator_type="A100")
    assert scaling_config.accelerator_type == "A100"
    assert scaling_config._resources_per_worker_not_none == {
        "GPU": 1,
        "accelerator_type:A100": 0.001,
    }
    assert scaling_config.total_resources == {
        "GPU": 2,
        "accelerator_type:A100": 0.002,
    }
    assert scaling_config.additional_resources_per_worker == {
        "accelerator_type:A100": 0.001
    }


def test_scaling_config_tpu_min_workers_multiple():
    with pytest.raises(ValueError, match="min_workers"):
        ScalingConfig(
            num_workers=(1, 2),
            use_tpu=True,
            topology="2x2x2",
            accelerator_type="TPU-V4",
            resources_per_worker={"TPU": 4},
        )


def test_scaling_config_tpu_chips_per_vm_v6e_2x4():
    """v6e 2x4 supports both 2-VM (chips_per_vm=4) and 1-VM (chips_per_vm=8)."""
    # Multi-host v6e 2x4 (2 VMs x 4 chips/VM): 1 slice = 2 workers.
    multi_host_1_slice = ScalingConfig(
        num_workers=2,
        use_tpu=True,
        accelerator_type="TPU-V6E",
        topology="2x4",
        chips_per_vm=4,
    )
    assert multi_host_1_slice.chips_per_vm == 4
    assert multi_host_1_slice.resources_per_worker == {"CPU": 1, "TPU": 4}

    # Multi-host v6e 2x4 across 2 slices (N >= 2): 4 workers total.
    multi_host_2_slices = ScalingConfig(
        num_workers=4,
        use_tpu=True,
        accelerator_type="TPU-V6E",
        topology="2x4",
        chips_per_vm=4,
    )
    assert multi_host_2_slices.chips_per_vm == 4
    assert multi_host_2_slices.resources_per_worker == {"CPU": 1, "TPU": 4}

    # Explicit non-TPU resources_per_worker still populates TPU from chips_per_vm.
    custom_cpu = ScalingConfig(
        num_workers=2,
        use_tpu=True,
        accelerator_type="TPU-V6E",
        topology="2x4",
        chips_per_vm=4,
        resources_per_worker={"CPU": 2},
    )
    assert custom_cpu.resources_per_worker == {"CPU": 2, "TPU": 4}

    # Single-host v6e 2x4 (1 VM x 8 chips/VM): explicit chips_per_vm=8 and default None.
    for chips_per_vm in (8, None):
        single_host = ScalingConfig(
            num_workers=1,
            use_tpu=True,
            accelerator_type="TPU-V6E",
            topology="2x4",
            chips_per_vm=chips_per_vm,
        )
        assert single_host.resources_per_worker == {"CPU": 1, "TPU": 8}

        two_single_host_slices = ScalingConfig(
            num_workers=2,
            use_tpu=True,
            accelerator_type="TPU-V6E",
            topology="2x4",
            chips_per_vm=chips_per_vm,
        )
        assert two_single_host_slices.resources_per_worker == {"CPU": 1, "TPU": 8}

    # Negative counter-cases: odd worker counts invalid for 2-worker multi-host slice.
    with pytest.raises(ValueError, match="multiple of 2"):
        ScalingConfig(
            num_workers=1,
            use_tpu=True,
            accelerator_type="TPU-V6E",
            topology="2x4",
            chips_per_vm=4,
        )
    with pytest.raises(ValueError, match="min_workers"):
        ScalingConfig(
            num_workers=(1, 4),
            use_tpu=True,
            accelerator_type="TPU-V6E",
            topology="2x4",
            chips_per_vm=4,
        )


@pytest.mark.parametrize("invalid_chips", [0, -4, True, False, 4.0, "4"])
def test_scaling_config_tpu_chips_per_vm_validation(invalid_chips):
    with pytest.raises(ValueError, match="`chips_per_vm` must be a positive integer"):
        ScalingConfig(
            num_workers=2,
            use_tpu=True,
            accelerator_type="TPU-V6E",
            topology="2x4",
            chips_per_vm=invalid_chips,
        )


def test_scaling_config_chips_per_vm_prerequisites():
    with pytest.raises(
        ValueError, match="`chips_per_vm` can only be specified when `use_tpu=True`"
    ):
        ScalingConfig(num_workers=1, use_tpu=False, chips_per_vm=4)

    with pytest.raises(
        ValueError,
        match="`topology` and `accelerator_type` must be specified when `chips_per_vm`",
    ):
        ScalingConfig(num_workers=1, use_tpu=True, chips_per_vm=4)

    with pytest.raises(
        ValueError,
        match="`topology` and `accelerator_type` must be specified when `chips_per_vm`",
    ):
        ScalingConfig(
            num_workers=1,
            use_tpu=True,
            accelerator_type="TPU-V6E",
            chips_per_vm=4,
        )


@pytest.mark.parametrize(
    "topology, accelerator_type, chips_per_vm, num_workers, match",
    [
        # 16 chips/VM is not in TPU_VALID_CHIP_OPTIONS even on 16-chip v6e 4x4.
        (
            "4x4",
            "TPU-V6E",
            16,
            1,
            r"not supported for accelerator version 'v6e'.*\(1, 2, 4, 8\)",
        ),
        # 3 and 12 are not in TPU_VALID_CHIP_OPTIONS (3 divides 192-chip v4 4x4x12).
        (
            "4x4x12",
            "TPU-V4",
            3,
            64,
            r"not supported for accelerator version 'v4'.*\(1, 2, 4\)",
        ),
        (
            "2x4",
            "TPU-V6E",
            3,
            4,
            r"not supported for accelerator version 'v6e'.*\(1, 2, 4, 8\)",
        ),
        (
            "2x4",
            "TPU-V6E",
            12,
            1,
            r"not supported for accelerator version 'v6e'.*\(1, 2, 4, 8\)",
        ),
        # 8 chips/VM is only supported for v5litepod and v6e, not v4, v5p, or v7x.
        (
            "2x2x2",
            "tpu7x",
            8,
            1,
            r"not supported for accelerator version 'v7x'.*\(1, 2, 4\)",
        ),
        (
            "2x2x2",
            "TPU-V7X",
            8,
            1,
            r"not supported for accelerator version 'v7x'.*\(1, 2, 4\)",
        ),
        (
            "2x2x2",
            "TPU-V4",
            8,
            1,
            r"not supported for accelerator version 'v4'.*\(1, 2, 4\)",
        ),
        (
            "2x2x1",
            "TPU-V4",
            8,
            1,
            r"not supported for accelerator version 'v4'.*\(1, 2, 4\)",
        ),
        (
            "2x2x2",
            "TPU-V5P",
            8,
            1,
            r"not supported for accelerator version 'v5p'.*\(1, 2, 4\)",
        ),
    ],
)
def test_scaling_config_tpu_chips_per_vm_unsupported_options(
    topology, accelerator_type, chips_per_vm, num_workers, match
):
    with pytest.raises(ValueError, match=match):
        ScalingConfig(
            num_workers=num_workers,
            use_tpu=True,
            accelerator_type=accelerator_type,
            topology=topology,
            chips_per_vm=chips_per_vm,
        )


@pytest.mark.parametrize(
    "topology, accelerator_type, chips_per_vm, num_workers, expected_tpu",
    [
        ("1x1", "TPU-V6E", 1, 1, 1),
        ("2x2", "TPU-V6E", 2, 2, 2),
        ("2x4", "TPU-V6E", 4, 2, 4),
        ("2x4", "TPU-V6E", 8, 1, 8),
        ("2x4", "TPU-V5LITEPOD", 4, 2, 4),
        ("2x4", "TPU-V5LITEPOD", 8, 1, 8),
        ("2x2x2", "TPU-V7X", 4, 2, 4),
        ("2x2x2", "TPU-V4", 4, 2, 4),
        ("2x2x2", "TPU-V5P", 4, 2, 4),
    ],
)
def test_scaling_config_tpu_chips_per_vm_supported_options(
    topology, accelerator_type, chips_per_vm, num_workers, expected_tpu
):
    cfg = ScalingConfig(
        num_workers=num_workers,
        use_tpu=True,
        accelerator_type=accelerator_type,
        topology=topology,
        chips_per_vm=chips_per_vm,
    )
    assert cfg.resources_per_worker == {"CPU": 1, "TPU": expected_tpu}
    canonical_type = f"TPU-{get_tpu_version_from_type(accelerator_type).upper()}"
    assert accelerator_type == canonical_type
    assert cfg._resources_per_worker_not_none == {
        "CPU": 1,
        "TPU": expected_tpu,
        f"{RESOURCE_CONSTRAINT_PREFIX}{canonical_type}": 0.001,
    }


@pytest.mark.parametrize(
    "topology, accelerator_type, chips_per_vm, resources_per_worker, num_workers, match",
    [
        # Valid chips_per_vm that does not divide total physical chips (4 % 8 != 0).
        ("2x2", "TPU-V6E", 8, {"TPU": 4}, 1, "must evenly divide the total physical"),
        # Valid chips_per_vm that does not divide total physical chips (1 % 4 != 0).
        ("1x1", "TPU-V6E", 4, {"TPU": 1}, 1, "must evenly divide the total physical"),
        # Per-worker TPU exceeds logical devices per host (4 % 8 != 0).
        (
            "2x4",
            "TPU-V6E",
            4,
            {"TPU": 8},
            1,
            "must evenly divide the logical TPU devices per host",
        ),
        # Multi-host default (4 chips/VM) with 8 TPUs per worker (4 % 8 != 0).
        (
            "4x4",
            "TPU-V6E",
            None,
            {"TPU": 8},
            2,
            "must evenly divide the logical TPU devices per host",
        ),
        # 3 TPUs divide 192-chip slice evenly but not a 4-chip host (4 % 3 != 0).
        (
            "4x4x12",
            "TPU-V4",
            None,
            {"TPU": 3},
            64,
            "must evenly divide the logical TPU devices per host",
        ),
    ],
)
def test_scaling_config_tpu_host_and_slice_divisibility(
    topology, accelerator_type, chips_per_vm, resources_per_worker, num_workers, match
):
    with pytest.raises(ValueError, match=match):
        ScalingConfig(
            num_workers=num_workers,
            use_tpu=True,
            accelerator_type=accelerator_type,
            topology=topology,
            chips_per_vm=chips_per_vm,
            resources_per_worker=resources_per_worker,
        )


def test_scaling_config_positional_args_backwards_compatible():
    """Appending chips_per_vm preserves positional binding of prior fields."""
    field_names = [f.name for f in dataclasses.fields(ScalingConfig)]
    assert field_names[-1] == "chips_per_vm"
    assert field_names[-2] == "elastic_resize_monitor_interval_s"

    defaults = ScalingConfig()
    positional_args = [getattr(defaults, name) for name in field_names[:-1]]
    positional_args[-1] = 30.0
    constructed = ScalingConfig(*positional_args)
    assert constructed.elastic_resize_monitor_interval_s == 30.0
    assert constructed.chips_per_vm is None


def test_scaling_config_custom_single_worker_tpu_accelerator_type():
    """Custom provider TPU accelerator markers stay accepted when topology is omitted."""
    cfg = ScalingConfig(
        num_workers=1,
        use_tpu=True,
        accelerator_type="provider-tpu",
        resources_per_worker={"TPU": 1},
    )
    assert cfg._resources_per_worker_not_none["TPU"] == 1
    assert cfg._resources_per_worker_not_none["accelerator_type:provider-tpu"] > 0


@pytest.mark.parametrize(
    "invalid_tpu", [0, -1, 1.5, True, False, float("nan"), float("inf")]
)
def test_scaling_config_tpu_resources_per_worker_validation(invalid_tpu):
    with pytest.raises(
        ValueError, match="`TPU` in `resources_per_worker` must be a positive integer"
    ):
        ScalingConfig(
            num_workers=1,
            use_tpu=True,
            resources_per_worker={"TPU": invalid_tpu},
        )


def test_scaling_config_tpu_invalid_topology_and_default_tpu():
    with pytest.raises(ValueError, match="Invalid accelerator topology"):
        ScalingConfig(
            num_workers=1,
            use_tpu=True,
            accelerator_type="TPU-V6E",
            topology="99x99",
        )

    cfg = ScalingConfig(
        num_workers=1,
        use_tpu=True,
        resources_per_worker={"CPU": 2},
    )
    assert cfg._resources_per_worker_not_none["TPU"] == 1
    assert cfg._resources_per_worker_not_none["CPU"] == 2


def _plan_worker_group(
    scaling_config: ScalingConfig, num_workers: int
) -> WorkerGroupContext:
    controller = object.__new__(TrainController)
    controller._scaling_policy = MagicMock(scaling_config=scaling_config)
    controller._train_run_context = MagicMock(scaling_config=scaling_config)
    controller._controller_callbacks = []
    controller._train_fn_ref = MagicMock()
    controller._worker_group_callbacks_to_propagate = []
    controller._get_run_attempt_id = MagicMock(return_value="attempt-0")
    controller.worker_group_cls = MagicMock()

    controller._start_worker_group(
        num_workers=num_workers,
        resources_per_worker=scaling_config._resources_per_worker_not_none,
    )
    return controller.worker_group_cls.create.call_args.kwargs["worker_group_context"]


@pytest.mark.parametrize(
    "num_workers, chips_per_vm, expected_num_slices",
    [
        (2, 4, 1),
        (4, 4, 2),
        (1, 8, 1),
        (2, 8, 2),
    ],
)
def test_controller_num_slices_respects_chips_per_vm(
    num_workers, chips_per_vm, expected_num_slices
):
    """TrainController._start_worker_group plans slices using the TPU count resolved from chips_per_vm."""
    scaling_config = ScalingConfig(
        num_workers=num_workers,
        use_tpu=True,
        accelerator_type="TPU-V6E",
        topology="2x4",
        chips_per_vm=chips_per_vm,
    )
    context = _plan_worker_group(scaling_config, num_workers)
    assert context.num_slices == expected_num_slices


def test_controller_tpu_resource_per_chip_two_way_propagation(monkeypatch):
    """Verify both driver-unset/controller=2 and driver=2/controller-unset directions."""

    def _make_tpu7x_config() -> ScalingConfig:
        return ScalingConfig(
            num_workers=16,
            use_tpu=True,
            accelerator_type="TPU-V7X",
            topology="2x2x2",
            resources_per_worker={"TPU": 1},
        )

    # Direction A: driver leaves RAY_TPU_RESOURCE_PER_CHIP unset (default 1),
    # while cluster head/controller sets it to 2. Driver must not propagate a
    # default "1" or cache driver-side workers_per_slice, so controller plans 1 slice.
    monkeypatch.delenv(RAY_TPU_RESOURCE_PER_CHIP_ENV_VAR, raising=False)
    assert RAY_TPU_RESOURCE_PER_CHIP_ENV_VAR not in get_env_vars_to_propagate()
    driver_unset_cfg = _make_tpu7x_config()

    monkeypatch.setenv(RAY_TPU_RESOURCE_PER_CHIP_ENV_VAR, "2")
    assert _plan_worker_group(driver_unset_cfg, 16).num_slices == 1

    # Direction B: driver explicitly sets RAY_TPU_RESOURCE_PER_CHIP=2 while the
    # cluster head/controller has it unset. Propagation forwards "2" so the
    # controller also plans 1 slice.
    monkeypatch.setenv(RAY_TPU_RESOURCE_PER_CHIP_ENV_VAR, "2")
    propagated = get_env_vars_to_propagate()
    assert propagated[RAY_TPU_RESOURCE_PER_CHIP_ENV_VAR] == "2"
    driver_set_cfg = _make_tpu7x_config()

    monkeypatch.delenv(RAY_TPU_RESOURCE_PER_CHIP_ENV_VAR, raising=False)
    assert RAY_TPU_RESOURCE_PER_CHIP_ENV_VAR not in os.environ
    for k, v in propagated.items():
        monkeypatch.setenv(k, v)
    assert _plan_worker_group(driver_set_cfg, 16).num_slices == 1


def _tpu7x_full_host_config() -> ScalingConfig:
    return ScalingConfig(
        num_workers=2,
        use_tpu=True,
        accelerator_type="TPU-V7X",
        topology="2x2x2",
        resources_per_worker={"TPU": 8},
    )


def test_tpu7x_full_host_uses_controller_resource_per_chip(monkeypatch):
    monkeypatch.delenv(RAY_TPU_RESOURCE_PER_CHIP_ENV_VAR, raising=False)
    config = _tpu7x_full_host_config()

    monkeypatch.setenv(RAY_TPU_RESOURCE_PER_CHIP_ENV_VAR, "2")
    context = _plan_worker_group(config, 2)
    assert context.num_slices == 1
    assert context.resources_per_worker["TPU"] == 8


def test_tpu7x_full_host_rejected_at_placement_with_one_resource_per_chip(monkeypatch):
    monkeypatch.delenv(RAY_TPU_RESOURCE_PER_CHIP_ENV_VAR, raising=False)
    config = _tpu7x_full_host_config()

    monkeypatch.setenv(RAY_TPU_RESOURCE_PER_CHIP_ENV_VAR, "1")
    context = _plan_worker_group(config, 2)
    with pytest.raises(ValueError, match=r"logical TPU devices per host \(4\)"):
        SlicePlacementGroup(
            topology="2x2x2",
            accelerator_version="v7x",
            resources_per_bundle=context.resources_per_worker,
            num_slices=context.num_slices,
        )


def test_tpu7x_driver_distinguishes_explicit_one_from_unset(monkeypatch):
    monkeypatch.setenv(RAY_TPU_RESOURCE_PER_CHIP_ENV_VAR, "1")
    with pytest.raises(ValueError, match=r"logical TPU devices per host \(4\)"):
        _tpu7x_full_host_config()

    monkeypatch.delenv(RAY_TPU_RESOURCE_PER_CHIP_ENV_VAR)
    assert _tpu7x_full_host_config().num_tpus_per_worker == 8


def test_tpu7x_single_host_reports_host_divisibility_error(monkeypatch):
    monkeypatch.setenv(RAY_TPU_RESOURCE_PER_CHIP_ENV_VAR, "1")
    with pytest.raises(
        ValueError, match=r"must evenly divide the logical TPU devices per host \(4\)"
    ):
        ScalingConfig(
            num_workers=1,
            use_tpu=True,
            accelerator_type="TPU-V7X",
            topology="2x2x1",
            resources_per_worker={"TPU": 8},
        )


def test_tpu_request_cannot_exceed_generation_capacity(monkeypatch):
    monkeypatch.setenv(RAY_TPU_RESOURCE_PER_CHIP_ENV_VAR, "2")
    with pytest.raises(ValueError, match="logical TPU devices per host"):
        ScalingConfig(
            num_workers=2,
            use_tpu=True,
            accelerator_type="TPU-V6E",
            topology="2x4",
            chips_per_vm=4,
            resources_per_worker={"TPU": 8},
        )


@pytest.mark.parametrize(
    "accelerator_type,topology,chips_per_vm,rpc,tpus_per_worker,num_workers",
    [
        ("TPU-V6E", "2x4", 4, "2", 4, 4),
        ("TPU-V6E", "2x4", 4, "2", 1, 16),
        ("TPU-V6E", "2x4", 8, "2", 8, 2),
        ("TPU-V6E", "2x4", 8, "2", 4, 4),
        ("TPU-V5LITEPOD", "2x4", 4, "2", 4, 4),
        ("TPU-V2", "4x4", 4, "3", 4, 12),
        ("TPU-V3", "2x2", 4, "3", 4, 3),
        ("TPU-V4", "2x2x2", 4, "3", 4, 6),
        ("TPU-V5P", "2x2x2", 4, "3", 4, 6),
        ("TPU-V7X", "2x2x2", 4, "3", 4, 6),
        ("TPU-V7X", "2x2x2", 4, "4", 4, 8),
        ("TPU-V7X", "2x2x2", 4, "4", 8, 4),
    ],
)
def test_tpu_resource_per_chip_exceeding_generation_rejected(
    monkeypatch,
    accelerator_type,
    topology,
    chips_per_vm,
    rpc,
    tpus_per_worker,
    num_workers,
):
    """RAY_TPU_RESOURCE_PER_CHIP above cores_per_chip is rejected even when
    an explicit per-worker TPU count stays at or below physical host capacity."""
    monkeypatch.setenv(RAY_TPU_RESOURCE_PER_CHIP_ENV_VAR, rpc)
    with pytest.raises(ValueError, match="logical TPU devices per host"):
        ScalingConfig(
            num_workers=num_workers,
            use_tpu=True,
            accelerator_type=accelerator_type,
            topology=topology,
            chips_per_vm=chips_per_vm,
            resources_per_worker={"TPU": tpus_per_worker},
        )


def test_tpu_resource_per_chip_exceeding_generation_rejected_without_explicit_tpu(
    monkeypatch,
):
    """RAY_TPU_RESOURCE_PER_CHIP above cores_per_chip is also rejected when
    resources_per_worker omits TPU."""
    monkeypatch.setenv(RAY_TPU_RESOURCE_PER_CHIP_ENV_VAR, "2")
    with pytest.raises(ValueError, match="logical TPU devices per host"):
        ScalingConfig(
            num_workers=4,
            use_tpu=True,
            accelerator_type="TPU-V6E",
            topology="2x4",
            chips_per_vm=4,
        )


@pytest.mark.parametrize(
    "accelerator_type,topology,chips_per_vm,rpc,num_workers",
    [
        ("TPU-V2", "4x4", 4, "1", 4),
        ("TPU-V2", "4x4", 4, "2", 4),
        ("TPU-V3", "2x2", 4, "1", 1),
        ("TPU-V3", "2x2", 4, "2", 1),
        ("TPU-V4", "2x2x1", 4, "1", 1),
        ("TPU-V4", "2x2x1", 4, "2", 1),
        ("TPU-V5LITEPOD", "2x4", 4, "1", 2),
        ("TPU-V5P", "2x2x1", 4, "1", 1),
        ("TPU-V5P", "2x2x1", 4, "2", 1),
        ("TPU-V6E", "2x4", 4, "1", 2),
        ("TPU-V6E", "2x4", 8, "1", 1),
        ("TPU-V7X", "2x2x1", 4, "1", 1),
        ("TPU-V7X", "2x2x1", 4, "2", 1),
    ],
)
def test_tpu_resource_per_chip_within_generation_accepted(
    monkeypatch, accelerator_type, topology, chips_per_vm, rpc, num_workers
):
    """All supported TPU generations accept multipliers up to cores_per_chip."""
    monkeypatch.setenv(RAY_TPU_RESOURCE_PER_CHIP_ENV_VAR, rpc)
    cfg = ScalingConfig(
        num_workers=num_workers,
        use_tpu=True,
        accelerator_type=accelerator_type,
        topology=topology,
        chips_per_vm=chips_per_vm,
    )
    assert cfg.num_tpus_per_worker == chips_per_vm * int(rpc)


def _run_controller_start_offline(scaling_config: ScalingConfig):
    controller = object.__new__(TrainController)
    controller._train_run_context = MagicMock(scaling_config=scaling_config)
    controller._state = InitializingState()
    mock_hook = MagicMock(return_value=None)
    controller._run_controller_hook = mock_hook
    controller._start()
    return controller.get_state(), mock_hook


@pytest.mark.parametrize("bad_value", ["0", "", "-1", "1.5", "abc"])
def test_single_tpu_worker_rejects_malformed_resource_per_chip(monkeypatch, bad_value):
    """Malformed RAY_TPU_RESOURCE_PER_CHIP fails fast even without a TPU topology."""
    layouts = [
        (1, None, None),
        (1, "2x2x1", None),
        (1, None, "TPU-V7X"),
        ((0, 1), None, None),
    ]
    for num_workers, topology, accelerator_type in layouts:
        monkeypatch.setenv(RAY_TPU_RESOURCE_PER_CHIP_ENV_VAR, bad_value)
        with pytest.raises(
            ValueError,
            match=f"{RAY_TPU_RESOURCE_PER_CHIP_ENV_VAR} must be a positive integer",
        ):
            ScalingConfig(
                num_workers=num_workers,
                use_tpu=True,
                topology=topology,
                accelerator_type=accelerator_type,
            )

        # Unset driver succeeds, then controller with malformed env fails before hooks.
        monkeypatch.delenv(RAY_TPU_RESOURCE_PER_CHIP_ENV_VAR, raising=False)
        driver_cfg = ScalingConfig(
            num_workers=num_workers,
            use_tpu=True,
            topology=topology,
            accelerator_type=accelerator_type,
        )
        controller_cfg = pickle.loads(pickle.dumps(driver_cfg))
        monkeypatch.setenv(RAY_TPU_RESOURCE_PER_CHIP_ENV_VAR, bad_value)
        state, mock_hook = _run_controller_start_offline(controller_cfg)
        assert isinstance(state, ErroredState), (
            bad_value,
            num_workers,
            topology,
            state,
        )
        assert isinstance(state.training_failed_error, ControllerError)
        assert isinstance(state.training_failed_error.controller_failure, ValueError)
        assert f"{RAY_TPU_RESOURCE_PER_CHIP_ENV_VAR} must be a positive integer" in str(
            state.training_failed_error.controller_failure
        )
        mock_hook.assert_not_called()


def test_single_tpu_worker_and_non_tpu_resource_per_chip_boundaries(monkeypatch):
    """Valid single-worker TPU values, non-TPU configs, and TPU=0 keep prior behavior."""
    for bad_value in ("0", "", "-1", "1.5", "abc"):
        monkeypatch.setenv(RAY_TPU_RESOURCE_PER_CHIP_ENV_VAR, bad_value)
        non_tpu_cfg = ScalingConfig(num_workers=1, use_tpu=False)
        state, mock_hook = _run_controller_start_offline(non_tpu_cfg)
        assert isinstance(state, InitializingState)
        mock_hook.assert_called_once()

    for valid_value in (None, "1", "2"):
        if valid_value is None:
            monkeypatch.delenv(RAY_TPU_RESOURCE_PER_CHIP_ENV_VAR, raising=False)
        else:
            monkeypatch.setenv(RAY_TPU_RESOURCE_PER_CHIP_ENV_VAR, valid_value)
        tpu_cfg = ScalingConfig(num_workers=1, use_tpu=True)
        state, mock_hook = _run_controller_start_offline(tpu_cfg)
        assert isinstance(state, InitializingState)
        mock_hook.assert_called_once()

    monkeypatch.setenv(RAY_TPU_RESOURCE_PER_CHIP_ENV_VAR, "0")
    with pytest.raises(
        ValueError, match="`TPU` in `resources_per_worker` must be a positive integer"
    ):
        ScalingConfig(num_workers=1, use_tpu=True, resources_per_worker={"TPU": 0})


def test_storage_filesystem_repr():
    """Test for https://github.com/ray-project/ray/pull/40851"""
    config = RunConfig(storage_filesystem=pyarrow.fs.S3FileSystem())
    repr(config)


def test_scaling_config_default_workers():
    """Test that num_workers defaults to 1 for non-TPU workloads."""
    config = ScalingConfig()
    assert config.num_workers == 1
    assert config.total_resources == {"CPU": 1}

    config_gpu = ScalingConfig(use_gpu=True)
    assert config_gpu.num_workers == 1
    assert config_gpu.total_resources == {"GPU": 1}


if __name__ == "__main__":
    import sys

    sys.exit(pytest.main(["-v", "-x", __file__]))
