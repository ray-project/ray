from abc import ABC, abstractmethod
from enum import Enum
from typing import Any, Dict, List, Literal, Optional, Sequence, Tuple, Union

from pydantic import BaseModel, Field
from typing_extensions import Annotated

import ray
import ray.util.accelerators.accelerators as accelerators
from ray._common.utils import RESOURCE_CONSTRAINT_PREFIX
from ray._private.accelerators.tpu import (
    _is_positive_finite_number,
    get_chips_per_host,
    get_tpu_resource_per_chip,
)
from ray.llm._internal.serve.observability.logging import get_logger
from ray.util.placement_group import PlacementGroup, placement_group
from ray.util.tpu import (
    get_tpu_version_from_type,
    normalize_bundle_label_selector,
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


def prepare_tpu_bundles_and_label_selector(
    bundles: List[Dict[str, float]],
    accelerator_type_str: Optional[str] = None,
) -> Tuple[List[Dict[str, float]], Optional[List[Dict[str, str]]]]:
    """Strip accelerator_type:* resource constraints from bundles and build a
    matching per-bundle ray.io/accelerator-type label selector for TPU bundles.

    Note: ``TPUAccelerator.default_bundles`` retains ``accelerator_type:*``
    in the raw bundle list for callers that inspect ``placement_bundles``, while
    placement group creation routes TPU hardware selection through node labels
    (since KubeRay autoscaler node types derive ``ray.io/accelerator-type``
    labels rather than ``accelerator_type:*`` custom resources).
    """
    top_level_accel = accelerator_type_str or None
    clean_bundles: List[Dict[str, float]] = []
    bundle_accels: List[Optional[str]] = []
    for b in bundles:
        clean_b: Dict[str, float] = {}
        bundle_accel = (
            top_level_accel if _is_positive_finite_number(b.get("TPU", 0)) else None
        )
        for k, v in b.items():
            if k.startswith(RESOURCE_CONSTRAINT_PREFIX):
                if _is_positive_finite_number(v) and bundle_accel is None:
                    suffix = k[len(RESOURCE_CONSTRAINT_PREFIX) :].strip()
                    if suffix:
                        bundle_accel = suffix
            else:
                clean_b[k] = v
        clean_bundles.append(clean_b)
        bundle_accels.append(bundle_accel)

    label_selector = (
        [
            {ray._raylet.RAY_NODE_ACCELERATOR_TYPE_KEY: accel} if accel else {}
            for accel in bundle_accels
        ]
        if any(bundle_accels)
        else None
    )
    return clean_bundles, label_selector


def _resolve_bundle_label_selector(
    num_bundles: int,
    user_selectors: Optional[Sequence[Dict[str, str]]] = None,
    base_selectors: Optional[List[Dict[str, str]]] = None,
    *,
    selector_name: str = "bundle_label_selector",
) -> Optional[List[Dict[str, str]]]:
    """Normalize, broadcast, and merge user bundle_label_selector with base selectors.

    Returns None when neither base_selectors nor user_selectors are present.
    A single-element user selector broadcasts to all num_bundles. User keys take
    precedence over base_selectors keys on conflict.
    """
    expanded_user = normalize_bundle_label_selector(
        user_selectors, num_bundles=num_bundles, selector_name=selector_name
    )
    if expanded_user is None:
        return base_selectors
    if base_selectors is None:
        return expanded_user
    return [
        {**base_sel, **user_sel}
        for base_sel, user_sel in zip(base_selectors, expanded_user)
    ]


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
    chips_per_vm: Optional[int] = Field(default=None, gt=0)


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
        resolved_selector = _resolve_bundle_label_selector(
            len(bundles), bundle_label_selector
        )
        return placement_group(
            bundles=bundles,
            strategy=strategy,
            name=name,
            bundle_label_selector=resolved_selector,
        )

    def prepare_deployment_placement_group(
        self,
        bundles: List[Dict[str, float]],
        *,
        accelerator_type_str: Optional[str] = None,
        user_label_selector: Optional[Sequence[Dict[str, str]]] = None,
    ) -> Tuple[List[Dict[str, float]], Optional[List[Dict[str, str]]]]:
        """Normalize bundles and optional label selectors for Serve deployment options."""
        return bundles, None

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
        chips_per_host = (
            self._config.chips_per_vm
            if self._config.chips_per_vm is not None
            else get_chips_per_host(self._config.topology, version)
        )
        tpu_resources_per_host = chips_per_host * get_tpu_resource_per_chip()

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
        bundle = {"TPU": tpu_resources}
        bundle[format_ray_accelerator_resource(accelerator_type_str)] = 0.001

        return [bundle.copy() for _ in range(num_hosts)]

    def prepare_deployment_placement_group(
        self,
        bundles: List[Dict[str, float]],
        *,
        accelerator_type_str: Optional[str] = None,
        user_label_selector: Optional[Sequence[Dict[str, str]]] = None,
    ) -> Tuple[List[Dict[str, float]], Optional[List[Dict[str, str]]]]:
        if not any(b.get("TPU", 0) > 0 for b in bundles):
            return bundles, None
        clean_bundles, label_selector = prepare_tpu_bundles_and_label_selector(
            bundles, accelerator_type_str
        )
        if label_selector is None:
            return clean_bundles, None
        resolved_selector = _resolve_bundle_label_selector(
            num_bundles=len(label_selector),
            user_selectors=user_label_selector,
            base_selectors=label_selector,
            selector_name="placement_group_bundle_label_selector",
        )
        return clean_bundles, resolved_selector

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
            clean_bundles, label_selector = prepare_tpu_bundles_and_label_selector(
                bundles, accelerator_type_str
            )
            resolved_selector = _resolve_bundle_label_selector(
                len(clean_bundles),
                bundle_label_selector,
                base_selectors=label_selector,
            )
            return placement_group(
                bundles=clean_bundles,
                strategy=strategy,
                name=name,
                bundle_label_selector=resolved_selector,
            )

        if not accelerator_type_str:
            raise ValueError(
                "accelerator_type must be provided for TPU slice provisioning."
            )

        version = get_tpu_version_from_type(accelerator_type_str)

        if bundles:
            # Filter for bundles that actually specify TPU resources
            clean_bundles, _ = prepare_tpu_bundles_and_label_selector(bundles)
            for b in clean_bundles:
                if "TPU" in b:
                    tpu_val = b["TPU"]
                    if isinstance(tpu_val, bool) or (
                        tpu_val != 0 and not _is_positive_finite_number(tpu_val)
                    ):
                        raise ValueError(
                            f"TPU resource count must be a non-negative finite number, got {tpu_val!r}."
                        )
            tpu_bundles = [
                b for b in clean_bundles if _is_positive_finite_number(b.get("TPU", 0))
            ]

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

        if strategy != "PACK":
            logger.warning(
                f"Ignoring placement group strategy {strategy!r} for TPU topology "
                f"{self._config.topology!r}; SlicePlacementGroup manages per-slice placement."
            )

        self._slice_pg_wrapper = slice_placement_group(
            topology=self._config.topology,
            accelerator_version=version,
            resources_per_bundle=worker_bundle,
            name=name,
            chips_per_vm=self._config.chips_per_vm,
            bundle_label_selector=bundle_label_selector,
        )
        return self._slice_pg_wrapper.placement_group

    @property
    def requires_deferred_placement_group(self) -> bool:
        """If a TPU topology is specified, we defer PG creation so the replica can
        provision a `SlicePlacementGroup` at runtime. This ensures multi-host
        TPU slices are gang-scheduled atomically according to their physical
        topology rather than fragmented across the cluster.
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
