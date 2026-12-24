import math
from abc import ABC, abstractmethod
from enum import Enum
from typing import Any, Dict, List, Literal, Mapping, Optional, Sequence, Union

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
from ray._private.label_utils import validate_label_value
from ray.llm._internal.serve.observability.logging import get_logger
from ray.util.placement_group import PlacementGroup, placement_group
from ray.util.tpu import (
    get_tpu_version_from_type,
    get_tpu_worker_resources,
    slice_placement_group,
)

logger = get_logger(__name__)

AcceleratorType = Enum("AcceleratorType", vars(accelerators))

# Matches RAY_NODE_TPU_SLICE_NAME_KEY (kLabelKeyTpuSliceName in constants.h).
_TPU_SLICE_NAME_LABEL_KEY = "ray.io/tpu-slice-name"
_UNSET: Any = object()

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


def _validate_positive_int(name: str, value: Any) -> int:
    """Reject bool, non-integer, and non-positive parallelism degrees."""
    if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
        raise ValueError(
            f"{name} must be a positive integer for TPU data-parallel serving, "
            f"got {value!r}."
        )
    return value


def _validate_finite_tpu_value(tpu_val: Any) -> None:
    """Reject non-numeric, bool, and non-finite TPU resource quantities."""
    # BundleConfig.validate_extra_resources already rejects non-numeric and
    # negative values, but still permits bool (int subclass) and non-finite
    # floats (NaN/Inf).
    if (
        isinstance(tpu_val, bool)
        or not isinstance(tpu_val, (int, float))
        or not math.isfinite(tpu_val)
    ):
        raise ValueError(
            "TPU resource count must be a finite numeric value "
            f"(not bool), got {tpu_val!r}."
        )


def _validate_slice_bundle_label_selector(
    bundle_label_selector: Sequence[Dict[str, str]],
) -> None:
    """Require any ``ray.io/tpu-slice-name`` selector to pin one literal slice."""
    slice_key = _TPU_SLICE_NAME_LABEL_KEY
    pinned_indices = {
        idx
        for idx, selector in enumerate(bundle_label_selector)
        if slice_key in selector
    }
    if not pinned_indices:
        return

    slice_names = set()
    for idx in sorted(pinned_indices):
        value = bundle_label_selector[idx][slice_key]
        if not isinstance(value, str) or not value:
            raise ValueError(
                f"`{slice_key}` must be a non-empty literal slice name "
                f"(bundle selector index {idx}), got {value!r}."
            )
        # Validate against Kubernetes/Ray literal label syntax (alphanumerics,
        # '-', '_', '.', max 63 chars), which rejects all selector operators
        # accepted by LabelSelector::ParseLabelSelectorValue ('!' prefix and
        # 'in(...)' / '!in(...)') as well as malformed predicates.
        try:
            validate_label_value(value)
        except ValueError as exc:
            raise ValueError(
                f"`{slice_key}` must be a single literal slice name without "
                "selector operators such as '!', 'in(...)', or '!in(...)' "
                f"(bundle selector index {idx}), got {value!r}."
            ) from exc
        slice_names.add(value)

    if len(pinned_indices) != len(bundle_label_selector):
        missing = [
            idx
            for idx in range(len(bundle_label_selector))
            if idx not in pinned_indices
        ]
        raise ValueError(
            f"When `{slice_key}` is set in `bundle_label_selector`, every "
            "bundle selector must specify the same literal slice name; "
            f"missing at index/indices {missing}."
        )

    if len(slice_names) > 1:
        raise ValueError(
            f"Conflicting `{slice_key}` values across bundle selectors: "
            f"{sorted(slice_names)}. Every bundle in a TPU slice must target "
            "the same literal slice name."
        )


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

    def validate_dp_rank_placement(
        self,
        *,
        tensor_parallel_size: Any,
        pipeline_parallel_size: Any,
        bundles: Any = _UNSET,
        accelerator_type_str: Optional[str] = None,
        ray_actor_options: Any = None,
    ) -> None:
        """Validate one data-parallel rank's demand and bundles for gang scheduling.

        Args:
            tensor_parallel_size: Tensor parallel degree for one DP rank.
            pipeline_parallel_size: Pipeline parallel degree for one DP rank.
            bundles: Per-rank placement group bundles to validate. When omitted,
                only validates parallelism degrees before bundle generation.
            accelerator_type_str: Optional accelerator type identifier.
            ray_actor_options: Optional effective actor options whose accelerator
                resources are reserved from bundle 0.
        """
        return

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
                    _validate_finite_tpu_value(b["TPU"])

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
            if resolved_selector:
                _validate_slice_bundle_label_selector(resolved_selector)

        if self._slice_pg_wrapper is not None:
            logger.debug(
                "Existing TPU slice PG found. Shutting it down before creating a new one."
            )
            self.shutdown()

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

    def validate_dp_rank_placement(
        self,
        *,
        tensor_parallel_size: Any,
        pipeline_parallel_size: Any,
        bundles: Any = _UNSET,
        accelerator_type_str: Optional[str] = None,
        ray_actor_options: Any = None,
    ) -> None:
        if not self._config.topology:
            return
        tp = _validate_positive_int("tensor_parallel_size", tensor_parallel_size)
        pp = _validate_positive_int("pipeline_parallel_size", pipeline_parallel_size)
        if bundles is _UNSET:
            return

        if not accelerator_type_str:
            raise ValueError(
                "`accelerator_type` must be specified when `topology` is present "
                "in order to compute TPU resource requirements."
            )
        version = get_tpu_version_from_type(accelerator_type_str)
        tpu_resources_per_host = self._resolve_tpu_resources_per_host(version)

        if not isinstance(bundles, Sequence) or isinstance(bundles, (str, bytes)):
            raise ValueError(
                "Data parallel serving (data_parallel_size > 1) with a TPU "
                "topology requires placement_group_bundles to be a sequence of "
                f"1 bundle per rank, got {bundles!r}."
            )

        num_devices = tp * pp
        if num_devices > tpu_resources_per_host:
            bundle_word = "bundle" if len(bundles) == 1 else "bundles"
            raise ValueError(
                "Data parallel serving (data_parallel_size > 1) with a TPU "
                "topology supports only single-host per-rank configurations "
                f"(1 bundle per rank, at most {tpu_resources_per_host} TPU "
                f"resources per host), got {len(bundles)} {bundle_word} per rank "
                "for tensor_parallel_size * pipeline_parallel_size = "
                f"{num_devices}. Reduce tensor_parallel_size * "
                "pipeline_parallel_size to fit on one host, or omit data "
                "parallelism and deploy with build_llm_deployment or "
                "build_openai_app for multi-host topology-aware replicas."
            )

        if len(bundles) != 1:
            raise ValueError(
                "Data parallel serving (data_parallel_size > 1) with a TPU "
                "topology supports only single-host per-rank configurations "
                f"(1 bundle per rank), got {len(bundles)} bundles per rank."
            )

        rank_bundle = bundles[0]
        if not isinstance(rank_bundle, Mapping):
            raise ValueError(
                "Data parallel serving (data_parallel_size > 1) with a TPU "
                "topology requires each rank bundle to be a resource mapping, "
                f"got {rank_bundle!r}."
            )

        actor_tpu: Union[int, float] = 0
        if ray_actor_options is not None:
            if not isinstance(ray_actor_options, Mapping):
                raise ValueError(
                    "ray_actor_options must be a mapping for TPU data-parallel "
                    f"serving, got {type(ray_actor_options).__name__}."
                )
            actor_resources = ray_actor_options.get("resources")
            if actor_resources is not None:
                if not isinstance(actor_resources, Mapping):
                    raise ValueError(
                        "ray_actor_options['resources'] must be a mapping for "
                        "TPU data-parallel serving, got "
                        f"{type(actor_resources).__name__}."
                    )
                actor_tpu = actor_resources.get("TPU", 0)
                _validate_finite_tpu_value(actor_tpu)
                if actor_tpu < 0:
                    raise ValueError(
                        "Replica actor 'TPU' resource request must be "
                        f"non-negative, got {actor_tpu!r}."
                    )

        tpu_val = rank_bundle.get("TPU")
        if tpu_val is None:
            raise ValueError(
                "Data parallel serving (data_parallel_size > 1) with a TPU "
                "topology requires the single rank bundle to request 'TPU' "
                f"resources, got {rank_bundle}."
            )
        _validate_finite_tpu_value(tpu_val)
        valid_qty, qty_err = TPUAcceleratorManager.validate_resource_request_quantity(
            tpu_val
        )
        if not valid_qty:
            raise ValueError(
                f"Invalid 'TPU' resource request in data-parallel rank bundle: {qty_err}"
            )
        if tpu_val > tpu_resources_per_host:
            actor_detail = (
                f" (including {actor_tpu} for the replica actor)"
                if actor_tpu > 0
                else ""
            )
            raise ValueError(
                f"Data parallel rank bundle requests {tpu_val} TPU "
                f"resources{actor_detail}, exceeding resolved host capacity of "
                f"{tpu_resources_per_host} TPU resources for topology "
                f"'{self._config.topology}'."
            )
        remaining_tpu = tpu_val - actor_tpu
        if remaining_tpu < num_devices:
            if actor_tpu > 0:
                raise ValueError(
                    f"Data parallel rank bundle leaves {remaining_tpu} TPU "
                    f"resources for workers after reserving {actor_tpu} for the "
                    f"replica actor, which is fewer than the {num_devices} TPU "
                    "resources required by tensor_parallel_size * "
                    "pipeline_parallel_size."
                )
            raise ValueError(
                f"Data parallel rank bundle requests {tpu_val} TPU resources, "
                f"which is fewer than the {num_devices} TPU resources required by "
                "tensor_parallel_size * pipeline_parallel_size."
            )

    def shutdown(self):
        if self._slice_pg_wrapper is not None:
            try:
                logger.info("Shutting down TPU slice PG for server replica.")
                self._slice_pg_wrapper.shutdown()
            except Exception as e:
                logger.warning(f"Failed to shut down TPU slice PG: {e}")
            finally:
                self._slice_pg_wrapper = None
