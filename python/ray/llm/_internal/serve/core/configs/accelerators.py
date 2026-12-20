import math
from abc import ABC, abstractmethod
from enum import Enum
from typing import Any, Dict, List, Literal, Optional, Sequence, Union

from pydantic import BaseModel, Field, model_validator
from typing_extensions import Annotated

import ray.util.accelerators.accelerators as accelerators
from ray._private.accelerators.tpu import (
    TPUAcceleratorManager,
    get_chips_per_host,
    get_num_chips_from_topology,
    get_tpu_cores_per_chip,
    get_tpu_resource_per_chip,
)
from ray.llm._internal.serve.observability.logging import get_logger
from ray.util.placement_group import PlacementGroup, placement_group
from ray.util.tpu import (
    get_tpu_version_from_type,
    get_tpu_worker_resources,
    slice_placement_group,
)

logger = get_logger(__name__)

AcceleratorType = Enum("AcceleratorType", vars(accelerators))

# Set of TPU string values from Ray's known accelerators.
TPU_ACCELERATOR_VALUES = {
    member.value
    for name, member in AcceleratorType.__members__.items()
    if name.startswith("GOOGLE_TPU")
}


def format_ray_accelerator_resource(accelerator_type_str: str) -> str:
    """Formats the accelerator type into a Ray custom resource string."""
    return f"accelerator_type:{accelerator_type_str}"


def _normalize_bundle_label_selector(
    bundle_label_selector: Optional[Sequence[Dict[str, str]]],
    num_bundles: int,
) -> Optional[List[Dict[str, str]]]:
    """Normalize and broadcast a single-element bundle label selector to num_bundles."""
    if not bundle_label_selector:
        return None
    if len(bundle_label_selector) == 1 and num_bundles > 1:
        single_selector = bundle_label_selector[0]
        return [dict(single_selector) for _ in range(num_bundles)]
    return [dict(selector) for selector in bundle_label_selector]


def infer_hardware_kind_from_bundles(
    placement_group_config: Optional[Dict[str, Any]]
) -> Optional[str]:
    """Inspects placement group bundles and returns the inferred hardware kind."""
    if not placement_group_config:
        return None

    bundle_per_worker = placement_group_config.get("bundle_per_worker") or {}
    bundles = placement_group_config.get("bundles") or []
    all_bundles = [bundle_per_worker] + bundles

    if any(b.get("TPU", 0) > 0 for b in all_bundles):
        return "tpu"
    if any(b.get("GPU", 0) > 0 for b in all_bundles):
        return "gpu"

    # If a config was provided but lacks GPUs or TPUs, it is a CPU deployment
    return "cpu"


class AcceleratorConfig(BaseModel):
    kind: str


class CPUConfig(AcceleratorConfig):
    kind: Literal["cpu"] = "cpu"


class GPUConfig(AcceleratorConfig):
    kind: Literal["gpu"] = "gpu"


class TPUConfig(AcceleratorConfig):
    kind: Literal["tpu"] = "tpu"
    topology: Optional[str] = None
    chips_per_vm: Optional[int] = Field(
        default=None,
        gt=0,
        description=(
            "Optional override for the number of physical TPU chips per VM. "
            "Useful for topologies that can be provisioned with different host "
            "shapes (for example, v6e 2x4 as 1 VM of 8 chips or 2 VMs of 4 chips)."
        ),
    )
    tpu_resource_per_chip: Optional[int] = Field(
        default=None,
        gt=0,
        description=(
            "Optional override for the number of logical Ray TPU resources per "
            "physical chip (for example, 2 on dual-chiplet TPU7x). Defaults to "
            "RAY_TPU_RESOURCE_PER_CHIP (1 when unset). Set this explicitly on "
            "TPUConfig for remote deploys, data-parallel deployments, or "
            "heterogeneous clusters."
        ),
    )

    @model_validator(mode="after")
    def _validate_topology_dependent_fields(self) -> "TPUConfig":
        if not self.topology:
            if self.chips_per_vm is not None:
                raise ValueError(
                    "`chips_per_vm` requires `topology` to be specified on TPUConfig."
                )
            if self.tpu_resource_per_chip is not None:
                raise ValueError(
                    "`tpu_resource_per_chip` requires `topology` to be specified on "
                    "TPUConfig."
                )
        return self


AnyAcceleratorConfig = Annotated[
    Union[CPUConfig, GPUConfig, TPUConfig],
    Field(discriminator="kind"),
]


class AcceleratorBackend(ABC):
    @abstractmethod
    def default_bundles(
        self,
        *,
        num_devices: int,
        accelerator_type_str: Optional[str] = None,
    ) -> List[Dict[str, float]]:
        pass

    def create_placement_group(
        self,
        *,
        bundles: List[Dict[str, float]],
        strategy: str,
        name: str,
        accelerator_type_str: Optional[str] = None,
        bundle_label_selector: Optional[Sequence[Dict[str, str]]] = None,
    ) -> PlacementGroup:
        """Create a placement group for this accelerator backend.

        Args:
            bundles: Resource bundles to request.
            strategy: Placement group strategy (for example, ``"PACK"``).
            name: Placement group name.
            accelerator_type_str: Optional accelerator type identifier.
            bundle_label_selector: Optional per-bundle label selectors. A
                single-element sequence is broadcast across all bundles.

        Returns:
            The created placement group.
        """
        resolved_selector = _normalize_bundle_label_selector(
            bundle_label_selector, len(bundles)
        )
        return placement_group(
            bundles=bundles,
            strategy=strategy,
            name=name,
            bundle_label_selector=resolved_selector,
        )

    @property
    def requires_deferred_placement_group(self) -> bool:
        """If True, Ray Serve will not provision a placement group for the deployment.
        Instead, creation is deferred to the replica at runtime.
        Defaults to False.
        """
        return False

    @property
    @abstractmethod
    def requires_remote_initialization(self) -> bool:
        """Boolean indicating whether this backend needs a remote Ray task to query hardware during init."""
        pass

    @abstractmethod
    def get_remote_options(self, accelerator_type_str: str = None) -> Dict[str, Any]:
        """Returns the hardware-specific kwargs for ray.remote().options()."""
        pass

    def shutdown(self) -> None:
        """Release any resources owned by this backend. Idempotent."""
        return


class CPUAccelerator(AcceleratorBackend):
    # stateless — no __init__
    def default_bundles(
        self, *, num_devices: int, accelerator_type_str: Optional[str] = None
    ):
        return [{"CPU": 1} for _ in range(num_devices)]

    @property
    def requires_remote_initialization(self) -> bool:
        return False

    def get_remote_options(self, accelerator_type_str: str = None):
        return {}


class GPUAccelerator(AcceleratorBackend):
    # stateless — no __init__
    def default_bundles(
        self, *, num_devices: int, accelerator_type_str: Optional[str] = None
    ):
        bundle = {"GPU": 1}
        if accelerator_type_str:
            bundle[format_ray_accelerator_resource(accelerator_type_str)] = 0.001
        return [bundle.copy() for _ in range(num_devices)]

    @property
    def requires_remote_initialization(self) -> bool:
        return True

    def get_remote_options(self, accelerator_type_str: str = None):
        options = {"num_gpus": 0.001}
        if accelerator_type_str:
            options["accelerator_type"] = accelerator_type_str
        return options


class TPUAccelerator(AcceleratorBackend):
    def __init__(self, config: TPUConfig):
        self._config = config
        self._slice_pg_wrapper = None

    def _resolve_tpu_resources_per_host(self, version: str) -> int:
        assert self._config.topology is not None
        total_chips = get_num_chips_from_topology(self._config.topology)
        if self._config.chips_per_vm is not None:
            chips_per_host = self._config.chips_per_vm
            if total_chips % chips_per_host != 0:
                raise ValueError(
                    f"chips_per_vm ({chips_per_host}) must evenly divide total "
                    f"chips ({total_chips}) for topology '{self._config.topology}'."
                )
        else:
            chips_per_host = get_chips_per_host(self._config.topology, version)

        tpu_resource_per_chip = (
            self._config.tpu_resource_per_chip
            if self._config.tpu_resource_per_chip is not None
            else get_tpu_resource_per_chip()
        )
        max_cores_per_chip = get_tpu_cores_per_chip(version)
        if tpu_resource_per_chip > max_cores_per_chip:
            raise ValueError(
                f"tpu_resource_per_chip ({tpu_resource_per_chip}) exceeds the "
                f"{max_cores_per_chip} core(s) per chip for TPU version '{version}'."
            )

        tpu_resources_per_host = chips_per_host * tpu_resource_per_chip
        (
            valid_host_qty,
            host_err,
        ) = TPUAcceleratorManager.validate_resource_request_quantity(
            tpu_resources_per_host
        )
        if not valid_host_qty:
            raise ValueError(
                f"Resolved tpu_resources_per_host ({tpu_resources_per_host}) is "
                f"invalid for topology '{self._config.topology}' on '{version}': "
                f"{host_err}"
            )
        return tpu_resources_per_host

    def default_bundles(
        self, *, num_devices: int, accelerator_type_str: Optional[str] = None
    ):
        if not self._config.topology:
            # Fallback to per-chip bundles if no topology is specified
            bundle = {"TPU": 1}
            if accelerator_type_str:
                bundle[format_ray_accelerator_resource(accelerator_type_str)] = 0.001
            return [bundle.copy() for _ in range(num_devices)]

        # Topology is specified, compute per-host bundles
        if not accelerator_type_str:
            raise ValueError(
                "`accelerator_type` must be specified when `topology` is present "
                "in order to compute TPU resource requirements."
            )
        version = get_tpu_version_from_type(accelerator_type_str)
        tpu_resources_per_host = self._resolve_tpu_resources_per_host(version)

        if (
            num_devices > tpu_resources_per_host
            and num_devices % tpu_resources_per_host != 0
        ):
            raise ValueError(
                f"num_devices ({num_devices}) must be a multiple of "
                f"tpu_resources_per_host ({tpu_resources_per_host}) for TPU topologies."
            )

        num_hosts = max(1, num_devices // tpu_resources_per_host)

        tpu_resources = min(num_devices, tpu_resources_per_host)
        valid_qty, qty_err = TPUAcceleratorManager.validate_resource_request_quantity(
            tpu_resources
        )
        if not valid_qty:
            raise ValueError(qty_err)
        bundle = {"TPU": tpu_resources}
        bundle[format_ray_accelerator_resource(accelerator_type_str)] = 0.001

        return [bundle.copy() for _ in range(num_hosts)]

    def create_placement_group(
        self,
        *,
        bundles: List[Dict[str, float]],
        strategy: str,
        name: str,
        accelerator_type_str: Optional[str] = None,
        bundle_label_selector: Optional[Sequence[Dict[str, str]]] = None,
    ) -> PlacementGroup:

        if not self._config.topology:
            return super().create_placement_group(
                bundles=bundles,
                strategy=strategy,
                name=name,
                accelerator_type_str=accelerator_type_str,
                bundle_label_selector=bundle_label_selector,
            )

        if not accelerator_type_str:
            raise ValueError(
                "accelerator_type must be provided for TPU slice provisioning."
            )

        version = get_tpu_version_from_type(accelerator_type_str)
        self._resolve_tpu_resources_per_host(version)

        worker_bundle: Dict[str, float]
        if bundles:
            for b in bundles:
                if "TPU" in b:
                    tpu_val = b["TPU"]
                    # BundleConfig.validate_extra_resources already rejects
                    # non-numeric and negative values, but still permits bool
                    # (int subclass) and non-finite floats (NaN/Inf).
                    if isinstance(tpu_val, bool) or not math.isfinite(tpu_val):
                        raise ValueError(
                            "TPU resource count must be a finite numeric value "
                            f"(not bool), got {tpu_val!r}."
                        )

            # Filter for bundles that actually specify TPU resources
            tpu_bundles = [b for b in bundles if b.get("TPU", 0) > 0]

            if not tpu_bundles:
                worker_bundle = {"TPU": 1}
            else:
                worker_bundle = tpu_bundles[0]

                # Ensure all TPU bundles are homogeneous
                if any(b != worker_bundle for b in tpu_bundles):
                    raise ValueError(
                        "Heterogeneous TPU bundles are not supported when `topology` is set. "
                        "A multi-host TPU slice requires homogeneous resource bundles across all workers. "
                        "Please use `bundle_per_worker` in `placement_group_config` to define uniform worker resources."
                    )
        else:
            # Default to 1 TPU per bundle.
            worker_bundle = {"TPU": 1}

        if self._slice_pg_wrapper is not None:
            logger.debug(
                "Existing TPU slice PG found. Shutting it down before creating a new one."
            )
            self.shutdown()

        resolved_selector: Optional[List[Dict[str, str]]] = None
        if bundle_label_selector:
            num_slice_bundles, _ = get_tpu_worker_resources(
                topology=self._config.topology,
                accelerator_type=version,
                resources_per_worker=worker_bundle,
                chips_per_vm=self._config.chips_per_vm,
                tpu_resource_per_chip=self._config.tpu_resource_per_chip,
            )
            resolved_selector = _normalize_bundle_label_selector(
                bundle_label_selector, num_slice_bundles
            )

        self._slice_pg_wrapper = slice_placement_group(
            topology=self._config.topology,
            accelerator_version=version,
            resources_per_bundle=worker_bundle,
            strategy=strategy,
            name=name,
            chips_per_vm=self._config.chips_per_vm,
            tpu_resource_per_chip=self._config.tpu_resource_per_chip,
            bundle_label_selector=resolved_selector,
        )
        return self._slice_pg_wrapper.placement_group

    @property
    def requires_deferred_placement_group(self) -> bool:
        """If a TPU topology is specified, non-DP deployments defer PG creation so
        the replica can provision a `SlicePlacementGroup` at runtime, scheduling
        multi-host TPU slices atomically according to their physical topology.
        Gang-scheduled DP deployments (`DPServer` with `data_parallel_size > 1`)
        override deferral to use Serve's gang placement group for single-host
        per-rank TPU topologies.
        """
        return bool(self._config.topology)

    @property
    def requires_remote_initialization(self) -> bool:
        return True

    def get_remote_options(self, accelerator_type_str: str = None):
        # The PlacementGroupSchedulingStrategy natively handles routing the task to
        # the correct hardware. We omit TPU resource requests to avoid consuming
        # chips that the model engine workers must use.
        options: Dict[str, Any] = {"resources": {}}
        if accelerator_type_str:
            # Pin the task to the TPU accelerator to avoid scheduling on a CPU bundle.
            options["label_selector"] = {
                "ray.io/accelerator-type": accelerator_type_str
            }
        return options

    def shutdown(self):
        if self._slice_pg_wrapper is not None:
            try:
                logger.info("Shutting down TPU slice PG for server replica.")
                self._slice_pg_wrapper.shutdown()
            except Exception as e:
                logger.warning(f"Failed to shut down TPU slice PG: {e}")
            finally:
                self._slice_pg_wrapper = None
