import atexit
import json
import logging
import math
import os
import threading
import time
from dataclasses import dataclass
from typing import Any, Callable, Dict, List, Optional, Sequence, Set, Tuple, Union

import ray
from ray._common.network_utils import build_address, parse_address
from ray._common.utils import env_float
from ray._private.accelerators import TPUAcceleratorManager
from ray._private.accelerators.tpu import (
    DEFAULT_MEGASCALE_PORT,
    DEFAULT_TORCH_TPU_SLICEBUILDER_PORT,
    DEFAULT_TPU_HEAD_RESERVATION_TIMEOUT_S,
    DEFAULT_TPU_PROCESS_PORT,
    DEFAULT_TPU_VFIO_READY_TIMEOUT_S,
    GKE_TPU_TOPOLOGY_ENV_VAR,
    TORCH_TPU_SLICEBUILDER_ADDRESSES_ENV_VAR,
    TORCH_TPU_TOPOLOGY_ENV_VAR,
    TPU_CHIPS_PER_HOST_BOUNDS_MAP,
    TPU_CHIPS_PER_PROCESS_BOUNDS_ENV_VAR,
    TPU_PROCESS_ADDRESSES_ENV_VAR,
    TPU_PROCESS_BOUNDS_ENV_VAR,
    TPU_PROCESS_PORT_ENV_VAR,
    TPU_SKIP_MDS_QUERY_ENV_VAR,
    TPU_WORKER_HOSTNAMES_ENV_VAR,
    TPU_WORKER_ID_ENV_VAR,
    VALID_TPU_TYPES,
    _get_default_chips_per_vm,
    _get_physical_worker_id_from_coords,
    _get_subslice_index,
    _get_worker_dims_for_topology,
    _parse_topology_dims,
    _query_local_tpu_chip_coordinates,
    get_chips_per_host,
    get_num_chips_from_topology,
    get_tpu_resource_per_chip,
    infer_tpu_pod_type_from_topology,
    normalize_torchtpu_topology,
    normalize_tpu_accelerator_type,
    reserve_tpu_slice,
    wait_for_tpu_vfio_ready,
)
from ray._private.client_mode_hook import client_mode_wrap
from ray.util.annotations import Deprecated, DeveloperAPI, PublicAPI
from ray.util.placement_group import (
    PlacementGroup,
    placement_group,
    placement_group_table,
    remove_placement_group,
)
from ray.util.scheduling_strategies import PlacementGroupSchedulingStrategy

logger = logging.getLogger(__name__)

DEFAULT_TPU_SLICE_DISCOVERY_TIMEOUT_S: float = env_float(
    "RAY_TPU_SLICE_DISCOVERY_TIMEOUT_S", 180.0
)


@PublicAPI(stability="alpha")
def get_tpu_version_from_type(accelerator_type: str) -> str:
    """Extracts the version from the accelerator type.

    Args:
        accelerator_type: The full accelerator type string (e.g. "TPU-V6E").

    Returns:
        The version string (e.g. "v6e").

    Raises:
        ValueError: If the accelerator type is invalid.
    """
    version = normalize_tpu_accelerator_type(accelerator_type)

    if version not in VALID_TPU_TYPES:
        raise ValueError(
            f"Invalid accelerator_type: {accelerator_type}. "
            f"Must be one of {list(VALID_TPU_TYPES)} or start with 'TPU-' followed by a valid type."
        )

    return version


@PublicAPI(stability="alpha")
def get_current_pod_name() -> Optional[str]:
    """Return the name of the TPU pod that the worker is a part of.

    Returns:
        The name of the TPU pod. Returns None if not part of a TPU pod.
    """
    tpu_name = TPUAcceleratorManager.get_current_node_tpu_name()
    if tpu_name == "":
        tpu_name = None
    return tpu_name


@PublicAPI(stability="alpha")
def get_current_pod_worker_count() -> Optional[int]:
    """Count the number of workers associated with the TPU pod that the worker belongs to.

    Returns:
        The total number of workers in the TPU pod. Returns None if the worker is not
        part of a TPU pod.
    """
    return TPUAcceleratorManager.get_num_workers_in_current_tpu_pod()


@PublicAPI(stability="alpha")
def get_num_tpu_chips_on_node() -> int:
    """Return the number of TPU chips on the node.
    Returns:
        The total number of chips on the TPU node. Returns 0 if none are found.
    """
    num_accelerators = TPUAcceleratorManager.get_current_node_num_accelerators()
    if num_accelerators <= 0:
        return 0
    return num_accelerators // get_tpu_resource_per_chip()


@PublicAPI(stability="alpha")
def get_tpu_num_slices_for_workers(
    topology: str,
    accelerator_type: str,
    num_workers: int,
    resources_per_worker: Optional[Dict[str, float]] = None,
    tpu_resource_per_chip: Optional[int] = None,
    chips_per_vm: Optional[int] = None,
) -> int:
    """Calculates the number of slices needed to accommodate the specified number of workers.

    Args:
        topology: The TPU topology string.
        accelerator_type: The accelerator type string.
        num_workers: The desired number of workers.
        resources_per_worker: Optional dict of resources per worker.
        tpu_resource_per_chip: The number of logical TPU resources per physical chip.
        chips_per_vm: An optional override for the number of physical TPU chips
            per VM. If unspecified, this is inferred from the topology and
            accelerator type.

    Returns:
        The number of slices required. Returns 1 if inputs are invalid or incomplete.
    """
    if not topology or not accelerator_type:
        return 1

    try:
        # Calculate how many workers fit in a single slice (num_slices=1)
        # given the topology and resources per worker.
        workers_per_slice, _ = get_tpu_worker_resources(
            topology=topology,
            accelerator_type=accelerator_type,
            resources_per_worker=resources_per_worker,
            num_slices=1,
            chips_per_vm=chips_per_vm,
            tpu_resource_per_chip=tpu_resource_per_chip,
        )

        if workers_per_slice == 0:
            return 1

        return max(1, math.ceil(num_workers / workers_per_slice))
    except Exception:
        # Fallback to 1 if calculation fails.
        return 1


def _validate_positive_chips_per_vm(chips_per_vm: Optional[int]) -> None:
    if chips_per_vm is not None and (
        isinstance(chips_per_vm, bool)
        or not isinstance(chips_per_vm, int)
        or chips_per_vm <= 0
    ):
        raise ValueError("`chips_per_vm` must be a positive integer.")


@PublicAPI(stability="alpha")
def get_tpu_worker_resources(
    topology: str,
    accelerator_type: str,
    resources_per_worker: Optional[Dict[str, float]] = None,
    num_slices: int = 1,
    chips_per_vm: Optional[int] = None,
    tpu_resource_per_chip: Optional[int] = None,
) -> Tuple[int, Dict[str, float]]:
    """Calculates the number of workers and the resources required for each worker
    to run based on a TPU topology.

    Args:
        topology: The TPU topology string.
        accelerator_type: The accelerator string.
        resources_per_worker: Optional manual override for resources per worker. If
            unspecified, the number of TPU chips in a host is assumed.
        num_slices: The number of TPU slices.
        chips_per_vm: An optional override for the number of chips per VM.
            If unspecified, this is inferred automatically from the topology
            and accelerator type. When specified, it must be a positive integer
            and evenly divide the total physical chips in ``topology``.
        tpu_resource_per_chip: The number of logical TPU resources per physical chip.
            This value scales the total number of logical TPU resources reserved by the
            slice.

    Returns:
        A tuple containing:
        - num_workers: Total workers required.
        - worker_resources: The resource dictionary for a single worker.

    Raises:
        ValueError: If ``tpu_resource_per_chip`` or resolved ``chips_per_vm`` is
            not positive, if an explicit ``chips_per_vm`` is not a positive
            integer or does not evenly divide the total physical chips in
            ``topology``, or if ``TPU`` resources per worker are invalid or do
            not evenly divide the slice.
    """
    if tpu_resource_per_chip is None:
        tpu_resource_per_chip = get_tpu_resource_per_chip()

    if tpu_resource_per_chip <= 0:
        raise ValueError("`tpu_resource_per_chip` must be a positive integer.")

    accelerator_version = get_tpu_version_from_type(accelerator_type)

    _validate_positive_chips_per_vm(chips_per_vm)

    # Determine the physical number of chips expected per VM (host).
    resolved_chips_per_vm = (
        chips_per_vm
        if chips_per_vm is not None
        else get_chips_per_host(topology, accelerator_version)
    )
    if resolved_chips_per_vm <= 0:
        raise ValueError("chips_per_vm must be positive.")

    total_physical_chips = get_num_chips_from_topology(topology)
    if chips_per_vm is not None and total_physical_chips % resolved_chips_per_vm != 0:
        raise ValueError(
            f"chips_per_vm ({resolved_chips_per_vm}) must evenly divide "
            f"the total physical chips ({total_physical_chips}) in "
            f"topology '{topology}'."
        )

    # Scale physical chips to logical TPU resources per VM.
    resolved_chips_per_vm *= tpu_resource_per_chip

    # Calculate the total logical TPU resources in a single slice based on
    # topology and the resources per chip multiplier.
    total_tpus_per_slice = total_physical_chips * tpu_resource_per_chip

    # Total available logical TPU resources across all requested slices.
    total_tpus_available = total_tpus_per_slice * num_slices

    # Calculate the per-worker resources based on the TPU topology.
    final_resources = resources_per_worker.copy() if resources_per_worker else {}

    if "CPU" not in final_resources:
        final_resources["CPU"] = 1

    # If user didn't specify TPU, default to # of chips on 1 host.
    if "TPU" not in final_resources:
        final_resources["TPU"] = resolved_chips_per_vm

    tpus_per_worker = final_resources["TPU"]

    # Validate TPU resource values.
    if tpus_per_worker <= 0:
        raise ValueError("TPU resources must be positive.")

    if total_tpus_available % tpus_per_worker != 0:
        raise ValueError(
            f"Total TPU resources ({total_tpus_available}) not divisible by "
            f"TPUs requested per worker ({tpus_per_worker})."
        )

    if total_tpus_per_slice % tpus_per_worker != 0:
        raise ValueError(
            f"The requested resources per worker ({tpus_per_worker} TPU devices) do not "
            f"divide evenly into the TPU devices available per slice ({total_tpus_per_slice}). "
            "This configuration results in an uneven distribution of workers across slices, "
            "which is not supported."
        )

    num_workers = int(total_tpus_available // tpus_per_worker)

    return num_workers, final_resources


@PublicAPI(stability="alpha")
def get_tpu_coordinator_env_vars(
    coordinator_address: str,
    num_slices: int,
    slice_id: int,
    coordinator_port: str = DEFAULT_MEGASCALE_PORT,
) -> Dict[str, str]:
    """Returns the environment variables required for TPU multi-slice coordination.

    Args:
        coordinator_address: The IP address or hostname of the coordinator.
        num_slices: The total number of slices in the cluster.
        slice_id: The index of the current slice.
        coordinator_port: The port the coordinator is listening on.

    Returns:
        A dictionary mapping environment variable names to their values.
    """
    return {
        "MEGASCALE_COORDINATOR_ADDRESS": coordinator_address,
        "MEGASCALE_PORT": coordinator_port,
        "MEGASCALE_NUM_SLICES": str(num_slices),
        "MEGASCALE_SLICE_ID": str(slice_id),
    }


def _validate_worker_id(
    worker_id: Optional[int],
    num_hosts: int,
) -> Optional[int]:
    """Returns worker_id, defaulting to 0 on a single host, validated against num_hosts."""
    if worker_id is None:
        return 0 if num_hosts == 1 else None
    if type(worker_id) is not int:
        raise TypeError(f"worker_id must be an integer, got {type(worker_id)}.")
    if num_hosts == 0:
        if worker_id < 0:
            raise ValueError(f"worker_id {worker_id} must be >= 0.")
        return worker_id
    if not (0 <= worker_id < num_hosts):
        raise ValueError(
            f"worker_id {worker_id} is out of bounds for {num_hosts} host(s). "
            f"Must be in range [0, {num_hosts - 1}]."
        )
    return worker_id


def _strip_endpoint_port(endpoint: str) -> str:
    """Strip the port from a network endpoint (e.g. '10.0.0.1:8471' or '[::1]:8471')."""
    s = endpoint.strip()
    parsed = parse_address(s)
    return parsed[0] if parsed is not None else s.strip("[]")


def _get_pg_bundle_node_ips(
    pg: PlacementGroup,
    bundle_indices: Sequence[int],
) -> List[Optional[str]]:
    """Returns the node IP of each bundle, or None for bundles not yet placed."""
    bundles_to_node_id = placement_group_table(pg).get("bundles_to_node_id", {})
    node_id_to_ip = {
        node["NodeID"]: node.get("NodeManagerAddress")
        for node in ray.nodes()
        if node.get("Alive", False)
    }
    return [node_id_to_ip.get(bundles_to_node_id.get(idx)) for idx in bundle_indices]


@PublicAPI(stability="alpha")
@dataclass(frozen=True)
class TPUHostInfo:
    """Metadata for a single host in a TPU slice or subslice placement group.

    Hosts returned by :meth:`SlicePlacementGroup.get_hosts` and
    :meth:`SubslicePlacementGroup.get_hosts` preserve the exact bundle host
    order of :meth:`SlicePlacementGroup.get_worker_addrs` and
    :meth:`SubslicePlacementGroup.get_worker_addrs`:

    - Across multiple slices, hosts are ordered slice-major
      (``slice_index``, then ``rank`` in ``0..hosts_per_slice - 1``).
    - Within each slice or subslice, hosts preserve placement-group bundle host
      order (``SubslicePlacementGroup`` bundles are constructed in ascending
      physical worker order; ``SlicePlacementGroup`` bundles follow
      ``ray.io/tpu-worker-id`` host slots).

    Args:
        rank: 0-based host rank within its slice or subslice, matching the
            ``worker_id`` argument to ``get_jax_env_vars`` and
            ``get_torchtpu_env_vars`` and the index order of
            ``get_worker_addrs``.
        node_id: Ray NodeID where this host's bundle is placed, or None if
            unplaced or the node is not alive.
        ip: IP address (``NodeManagerAddress``) of the Ray node, or None if
            unplaced or the node is not alive.
        tpu_worker_id: Integer value of the node's ``ray.io/tpu-worker-id``
            label within the physical parent slice, or None if unavailable.
            For subslices this can differ from ``rank``; pass ``rank`` (not
            ``tpu_worker_id``) as ``worker_id``.
        slice_name: Value of the node's ``ray.io/tpu-slice-name`` label
            (falling back to the subslice's slice name), or None.
        bundle_index: First placement group bundle index for this host within
            its placement group.
        slice_index: 0-based TPU slice index within a ``SlicePlacementGroup``
            (always 0 for ``SubslicePlacementGroup``).
    """

    rank: int
    node_id: Optional[str]
    ip: Optional[str]
    tpu_worker_id: Optional[int]
    slice_name: Optional[str]
    bundle_index: int
    slice_index: int = 0


def _resolve_hosts_from_pg(
    pg: PlacementGroup,
    bundle_indices: Sequence[int],
    slice_index: int = 0,
    fallback_slice_name: Optional[str] = None,
    nodes_by_id: Optional[Dict[str, Dict[str, Any]]] = None,
    bundles_to_node_id: Optional[Dict[int, str]] = None,
) -> List[TPUHostInfo]:
    """Build TPUHostInfo entries in bundle host order matching get_worker_addrs()."""
    if bundles_to_node_id is None:
        bundles_to_node_id = placement_group_table(pg).get("bundles_to_node_id", {})
    if nodes_by_id is None:
        nodes_by_id = {
            node["NodeID"]: node for node in ray.nodes() if node.get("Alive", False)
        }

    hosts: List[TPUHostInfo] = []
    for local_idx, bundle_idx in enumerate(bundle_indices):
        raw_node_id = bundles_to_node_id.get(bundle_idx) or None
        node = nodes_by_id.get(raw_node_id) if raw_node_id is not None else None
        node_id = raw_node_id if node is not None else None
        labels = (node.get("Labels") or {}) if node is not None else {}
        ip = node.get("NodeManagerAddress") if node is not None else None
        slice_name = (
            labels.get(ray._raylet.RAY_NODE_TPU_SLICE_NAME_KEY) or fallback_slice_name
        )
        wid_raw = labels.get(ray._raylet.RAY_NODE_TPU_WORKER_ID_KEY)
        tpu_worker_id: Optional[int] = None
        if wid_raw is not None:
            try:
                tpu_worker_id = int(wid_raw)
            except (TypeError, ValueError):
                tpu_worker_id = None

        hosts.append(
            TPUHostInfo(
                rank=local_idx,
                node_id=node_id,
                ip=ip,
                tpu_worker_id=tpu_worker_id,
                slice_name=slice_name,
                bundle_index=bundle_idx,
                slice_index=slice_index,
            )
        )

    return hosts


@PublicAPI(stability="alpha")
def get_tpu_slice_name_from_node(node: Dict[str, Any]) -> Optional[str]:
    """Returns the TPU slice name for a given Ray node dictionary.

    Args:
        node: A dictionary representing a Ray node (returned by ray.nodes()).

    Returns:
        The TPU slice name if the node belongs to a multi-host slice, otherwise None.
    """
    return node.get("Labels", {}).get(ray._raylet.RAY_NODE_TPU_SLICE_NAME_KEY)


@PublicAPI(stability="alpha")
def get_jax_env_vars(
    worker_hostnames: Union[str, List[str]],
    worker_id: Optional[int] = None,
    process_bounds: Optional[str] = None,
    chips_per_process_bounds: Optional[str] = None,
) -> Dict[str, str]:
    """Returns the JAX / libtpu environment variables for one host of a TPU slice.

    Works for full slices and subslices, and assumes one JAX process per TPU
    host (``worker_id`` in ``0..num_hosts - 1``). ``TPU_PROCESS_PORT`` is taken
    from the calling process's environment, falling back to ``8471``.

    Args:
        worker_hostnames: Comma-separated string or list of host IP addresses or
            DNS hostnames. Ports (e.g. "10.0.0.1:8471") are stripped, since
            libtpu expects bare hostnames.
        worker_id: Optional integer ID of the worker host (0-indexed). Defaults to 0
            for a single host; when omitted on multiple hosts, ``TPU_WORKER_ID`` is
            not set (valid for full slices whose hosts already have matching
            ``TPU_WORKER_ID`` in their environment).
        process_bounds: Optional process bounds string (e.g. "1,2,1") for subslice execution.
        chips_per_process_bounds: Optional chips per process bounds string (e.g. "2,2,1").

    Returns:
        A dictionary mapping JAX / libtpu environment variables to their values.

    Raises:
        ValueError: If no hosts are provided or if worker_id is out of bounds.
    """
    if isinstance(worker_hostnames, str):
        worker_hostnames = worker_hostnames.split(",")
    hosts = [host for item in worker_hostnames if (host := _strip_endpoint_port(item))]
    if not hosts:
        raise ValueError("worker_hostnames must contain at least one host.")
    worker_id = _validate_worker_id(worker_id, len(hosts))

    port = os.environ.get(TPU_PROCESS_PORT_ENV_VAR) or DEFAULT_TPU_PROCESS_PORT
    env_vars = {
        TPU_WORKER_HOSTNAMES_ENV_VAR: ",".join(hosts),
        TPU_PROCESS_ADDRESSES_ENV_VAR: ",".join(build_address(h, port) for h in hosts),
        # Export the same port used in TPU_PROCESS_ADDRESSES so every host
        # binds the port its peers dial.
        TPU_PROCESS_PORT_ENV_VAR: port,
    }
    if worker_id is not None:
        env_vars[TPU_WORKER_ID_ENV_VAR] = str(worker_id)
    if process_bounds is not None:
        env_vars[TPU_PROCESS_BOUNDS_ENV_VAR] = process_bounds
    if chips_per_process_bounds is not None:
        env_vars[TPU_CHIPS_PER_PROCESS_BOUNDS_ENV_VAR] = chips_per_process_bounds

    return env_vars


@PublicAPI(stability="alpha")
def get_tpu_nodes_for_slice(
    slice_name: str, nodes: Optional[List[Dict[str, Any]]] = None
) -> List[Dict[str, Any]]:
    """Returns all alive Ray nodes belonging to the specified TPU slice.

    Args:
        slice_name: The TPU slice name to filter by.
        nodes: Optional list of Ray node dictionaries. If not provided,
            it will be fetched via `ray.nodes()` from GCS.

    Returns:
        A list of node dictionaries that are alive and belong to the specified TPU slice.
    """
    if nodes is None:
        if not ray.is_initialized():
            return []
        nodes = ray.nodes()

    return [
        node
        for node in nodes
        if node.get("Alive") and get_tpu_slice_name_from_node(node) == slice_name
    ]


@PublicAPI(stability="alpha")
def get_torchtpu_env_vars(
    topology: str,
    worker_hostnames: Optional[Union[str, List[str]]] = None,
    worker_id: Optional[int] = None,
    slicebuilder_addresses: Optional[Union[str, List[str]]] = None,
    slicebuilder_port: int = DEFAULT_TORCH_TPU_SLICEBUILDER_PORT,
    master_addr: Optional[str] = None,
    tpu_resource_per_chip: int = 1,
    accelerator_type: Optional[str] = None,
    local_rank: Optional[int] = None,
    master_port: Optional[int] = None,
    skip_mds_query: bool = False,
    slice_index: int = 0,
    num_slices: int = 1,
) -> Dict[str, str]:
    """Returns environment variables required for PyTorch/TPU (torch_tpu) execution.

    Derived ``TORCH_TPU_SLICEBUILDER_ADDRESSES`` entries are ordered host-major
    across ``worker_hostnames`` with ``devices_per_host`` sequential ports per
    host starting at ``slicebuilder_port`` (``torch_tpu`` indexes
    ``addresses[RANK % len(addresses)]``). When ``local_rank``, ``master_port``,
    or ``skip_mds_query`` are provided, the corresponding per-process variables
    (``RANK``, ``LOCAL_RANK``, ``WORLD_SIZE``, ``MASTER_PORT``,
    ``TPU_SKIP_MDS_QUERY``) are included as well; when omitted, those variables
    are left to the caller or launcher (such as ``torchrun``). Multi-slice
    workloads pair this with :func:`get_tpu_coordinator_env_vars`.

    Args:
        topology: The target TPU topology string (e.g. "4x4", "2x4", or "4,4,1").
        worker_hostnames: Optional comma-separated string or list of host IP addresses
            or DNS hostnames. When both ``worker_hostnames`` and
            ``slicebuilder_addresses`` are omitted, only ``TORCH_TPU_TOPOLOGY``
            (plus any explicitly requested port/MDS options) is returned for
            pairing with ambient container environment variables; computing rank
            variables via ``local_rank`` requires ``worker_hostnames`` or
            ``slicebuilder_addresses``.
        worker_id: Optional integer ID of the worker host (0-indexed, for passing
            to ``torchrun``-style launchers as ``--node_rank`` / ``NODE_RANK``).
            Defaults to 0 for a single host; when omitted on multiple hosts,
            ``TPU_WORKER_ID`` is not set.
        slicebuilder_addresses: Optional comma-separated string or list of address:port
            strings. If omitted, derived from ``worker_hostnames`` and
            ``slicebuilder_port``.
        slicebuilder_port: Base port number for slicebuilder addresses (defaults to 8471).
        master_addr: Optional IP address or hostname of the rank-0 master node. If omitted,
            defaults to the first worker hostname.
        tpu_resource_per_chip: Logical TPU resources per physical chip (defaults to 1).
        accelerator_type: Optional TPU accelerator version or type (e.g. "v6e", "v7x").
        local_rank: Optional 0-indexed device rank on the local host. When set,
            requires ``worker_hostnames`` or ``slicebuilder_addresses`` (with one
            slicebuilder address per TPU device in the slice), ``master_port``,
            and ``master_addr`` when ``slice_index > 0``; populates
            ``LOCAL_RANK``, ``RANK``, and ``WORLD_SIZE``.
        master_port: Optional TCP port for ``MASTER_PORT`` (1..65535).
        skip_mds_query: If True, sets ``TPU_SKIP_MDS_QUERY="1"`` (useful for
            soft-slice and explicit-topology TorchTPU runs).
        slice_index: 0-based slice index used when computing global ``RANK``
            across multiple slices (defaults to 0).
        num_slices: Total number of slices used when computing ``WORLD_SIZE``
            (defaults to 1).

    Returns:
        A dictionary mapping PyTorch/TPU environment variables to their values.

    Raises:
        TypeError: If ``worker_id``, ``slicebuilder_port``,
            ``tpu_resource_per_chip``, ``local_rank``, ``master_port``,
            ``slice_index``, or ``num_slices`` is not an integer, or if
            ``skip_mds_query`` is not a bool.
        ValueError: If ``topology``, ``worker_hostnames``, ``slicebuilder_addresses``,
            ``slicebuilder_port``, ``master_addr``, ``worker_id``,
            ``tpu_resource_per_chip``, ``local_rank``, ``master_port``,
            ``slice_index``, or ``num_slices`` is invalid.
    """
    if type(slicebuilder_port) is not int:
        raise TypeError(
            f"slicebuilder_port must be an integer, got {type(slicebuilder_port)}."
        )
    if not (1 <= slicebuilder_port <= 65535):
        raise ValueError(
            f"slicebuilder_port must be in [1, 65535], got {slicebuilder_port}."
        )
    if master_port is not None:
        if type(master_port) is not int:
            raise TypeError(f"master_port must be an integer, got {type(master_port)}.")
        if not (1 <= master_port <= 65535):
            raise ValueError(f"master_port must be in [1, 65535], got {master_port}.")
    if type(num_slices) is not int:
        raise TypeError(f"num_slices must be an integer, got {type(num_slices)}.")
    if num_slices < 1:
        raise ValueError(f"num_slices must be >= 1, got {num_slices}.")
    if type(slice_index) is not int:
        raise TypeError(f"slice_index must be an integer, got {type(slice_index)}.")
    if not (0 <= slice_index < num_slices):
        raise ValueError(
            f"slice_index {slice_index} is out of range for {num_slices} slice(s)."
        )
    if local_rank is not None and type(local_rank) is not int:
        raise TypeError(f"local_rank must be an integer, got {type(local_rank)}.")

    env_vars: Dict[str, str] = {
        TORCH_TPU_TOPOLOGY_ENV_VAR: normalize_torchtpu_topology(
            topology,
            tpu_resource_per_chip=tpu_resource_per_chip,
            accelerator_type=accelerator_type,
        )
    }
    if master_addr is not None:
        clean_master = _strip_endpoint_port(master_addr)
        if not clean_master:
            raise ValueError(f"Invalid master_addr: {master_addr!r}.")
        env_vars["MASTER_ADDR"] = clean_master
    if master_port is not None:
        env_vars["MASTER_PORT"] = str(master_port)
    if not isinstance(skip_mds_query, bool):
        raise TypeError(f"skip_mds_query must be a bool, got {type(skip_mds_query)}.")
    if skip_mds_query:
        env_vars[TPU_SKIP_MDS_QUERY_ENV_VAR] = "1"

    if slicebuilder_addresses is not None:
        if isinstance(slicebuilder_addresses, str):
            slicebuilder_addresses = slicebuilder_addresses.split(",")
        norm_sb_list = []
        unique_hosts = {}
        for a in slicebuilder_addresses:
            if a_str := a.strip():
                parsed = parse_address(a_str)
                if (
                    not parsed
                    or not parsed[0]
                    or not parsed[1].isdecimal()
                    or not (1 <= int(parsed[1]) <= 65535)
                ):
                    raise ValueError(
                        f"Invalid slicebuilder address {a!r}; expected 'host:port' "
                        "with port in [1, 65535]."
                    )
                norm_sb_list.append(build_address(parsed[0], int(parsed[1])))
                unique_hosts[parsed[0]] = None
        if not norm_sb_list:
            raise ValueError(
                "slicebuilder_addresses must contain at least one address."
            )
        env_vars[TORCH_TPU_SLICEBUILDER_ADDRESSES_ENV_VAR] = ",".join(norm_sb_list)
        if worker_hostnames is None:
            worker_hostnames = list(unique_hosts)

    total_devices_per_slice = math.prod(
        int(d) for d in env_vars[TORCH_TPU_TOPOLOGY_ENV_VAR].split(",")
    )
    clean_hosts: List[str] = []
    if worker_hostnames is not None:
        if isinstance(worker_hostnames, str):
            worker_hostnames = worker_hostnames.split(",")
        for item in worker_hostnames:
            if item_str := item.strip():
                host = _strip_endpoint_port(item_str)
                if not host:
                    raise ValueError(f"Invalid host in worker_hostnames: {item!r}.")
                clean_hosts.append(host)
        if not clean_hosts:
            raise ValueError("worker_hostnames must contain at least one host.")
        env_vars[TPU_WORKER_HOSTNAMES_ENV_VAR] = ",".join(clean_hosts)
        if TORCH_TPU_SLICEBUILDER_ADDRESSES_ENV_VAR not in env_vars:
            if total_devices_per_slice % len(clean_hosts) != 0:
                raise ValueError(
                    f"Total TPU devices ({total_devices_per_slice}) for topology "
                    f"'{topology}' must be divisible by the number of hosts "
                    f"({len(clean_hosts)})."
                )
            devices_per_host = total_devices_per_slice // len(clean_hosts)
            if slicebuilder_port + devices_per_host - 1 > 65535:
                raise ValueError(
                    f"slicebuilder_port {slicebuilder_port} with {devices_per_host} "
                    "ports per host exceeds the maximum TCP port 65535."
                )
            env_vars[TORCH_TPU_SLICEBUILDER_ADDRESSES_ENV_VAR] = ",".join(
                build_address(h, slicebuilder_port + i)
                for h in clean_hosts
                for i in range(devices_per_host)
            )
        env_vars.setdefault("MASTER_ADDR", clean_hosts[0])

    worker_id = _validate_worker_id(worker_id, len(clean_hosts))
    if worker_id is not None:
        env_vars[TPU_WORKER_ID_ENV_VAR] = str(worker_id)

    if local_rank is not None:
        if not clean_hosts:
            raise ValueError(
                "worker_hostnames or slicebuilder_addresses is required when "
                "local_rank is specified."
            )
        if total_devices_per_slice % len(clean_hosts) != 0:
            raise ValueError(
                f"Total TPU devices ({total_devices_per_slice}) for topology "
                f"'{topology}' must be divisible by the number of hosts "
                f"({len(clean_hosts)})."
            )
        devices_per_host = total_devices_per_slice // len(clean_hosts)
        if not (0 <= local_rank < devices_per_host):
            raise ValueError(
                f"local_rank {local_rank} is out of bounds for {devices_per_host} "
                f"device(s) per host. Must be in range [0, {devices_per_host - 1}]."
            )
        if worker_id is None:
            raise ValueError(
                "worker_id is required when local_rank is specified on a "
                f"multi-host slice ({len(clean_hosts)} hosts)."
            )
        if master_port is None:
            raise ValueError("master_port is required when local_rank is specified.")
        if slice_index > 0 and master_addr is None:
            raise ValueError(
                "master_addr is required when local_rank is specified with "
                "slice_index > 0."
            )
        sb_addrs = env_vars[TORCH_TPU_SLICEBUILDER_ADDRESSES_ENV_VAR].split(",")
        if len(sb_addrs) != total_devices_per_slice:
            raise ValueError(
                f"{TORCH_TPU_SLICEBUILDER_ADDRESSES_ENV_VAR} must contain "
                f"{total_devices_per_slice} addresses (one per TPU device), "
                f"got {len(sb_addrs)}."
            )
        world_size = total_devices_per_slice * num_slices
        rank = (
            slice_index * total_devices_per_slice
            + worker_id * devices_per_host
            + local_rank
        )
        env_vars["LOCAL_RANK"] = str(local_rank)
        env_vars["RANK"] = str(rank)
        env_vars["WORLD_SIZE"] = str(world_size)

    return env_vars


def _get_intact_tpu_slices(
    topology: str,
    accelerator_type: str,
    tpu_resource_per_chip: int = 1,
    chips_per_vm: Optional[int] = None,
) -> Dict[str, List[Dict[str, Any]]]:
    """Returns a mapping of slice names to lists of node dictionaries for all
    TPU slices of the specified topology that are physically intact (alive,
    matching total chip count, and having a head worker).
    """
    _validate_positive_chips_per_vm(chips_per_vm)

    if not ray.is_initialized():
        return {}

    try:
        pod_type = infer_tpu_pod_type_from_topology(topology, accelerator_type)
        if not pod_type:
            return {}

        total_physical_chips = get_num_chips_from_topology(topology)

        # Scale physical chips by the resource per chip multiplier to
        # represent logically expected TPU resources on generations like tpu7x with 2
        # "chiplets" per chip that can run as discrete PJRT devices.
        total_chips_expected = total_physical_chips * tpu_resource_per_chip

        if total_chips_expected <= 0:
            return {}
    except Exception as e:
        logger.warning(f"Failed to parse TPU topology for integrity check: {e}")
        return {}

    expected_tpus_per_node: Optional[int] = None
    if chips_per_vm is not None:
        if total_physical_chips % chips_per_vm != 0:
            return {}
        expected_tpus_per_node = chips_per_vm * tpu_resource_per_chip

    slice_to_nodes = {}
    for node in ray.nodes():
        if node.get("Alive"):
            labels = node.get("Labels") or {}
            if labels.get(ray._raylet.RAY_NODE_TPU_POD_TYPE_KEY) == pod_type:
                is_single_host = total_chips_expected <= (
                    node.get("Resources") or {}
                ).get("TPU", 0)
                if is_single_host:
                    # Single-host TPUs run on a single Ray node.
                    slice_name = node.get("NodeID")
                else:
                    slice_name = get_tpu_slice_name_from_node(node)

                if slice_name:
                    slice_to_nodes.setdefault(slice_name, []).append(node)

    intact_slices = {}
    for slice_name, nodes in slice_to_nodes.items():
        slice_tpu_chips = sum(
            (node.get("Resources") or {}).get("TPU", 0) for node in nodes
        )

        # Validate the slice has all its physical chips.
        if slice_tpu_chips != total_chips_expected:
            continue

        # With slice_tpu_chips == total_chips_expected > 0, matching
        # expected_tpus_per_node on every node implies the expected host count.
        if expected_tpus_per_node is not None and any(
            (n.get("Resources") or {}).get("TPU", 0) != expected_tpus_per_node
            for n in nodes
        ):
            continue

        # TPU slices must have a head worker (rank 0).
        # Single-host TPUs are inherently their own head.
        has_head = any(
            (n.get("Labels") or {}).get(ray._raylet.RAY_NODE_TPU_WORKER_ID_KEY) == "0"
            for n in nodes
        )
        if not has_head and len(nodes) == 1:
            has_head = True

        if not has_head:
            continue

        intact_slices[slice_name] = nodes

    return intact_slices


@PublicAPI(stability="alpha")
def get_num_ready_tpu_slices(
    topology: str,
    accelerator_type: str,
    tpu_resource_per_chip: Optional[int] = None,
    chips_per_vm: Optional[int] = None,
) -> int:
    """Checks the cluster state to determine how many full TPU slices of the
    specified topology are currently intact and available.

    Args:
        topology: The TPU topology string (e.g. "2x4").
        accelerator_type: The accelerator type string (e.g. "TPU-V6E").
        tpu_resource_per_chip: The number of logical TPU resources per physical chip.
            This scales the total logical resources expected per slice.
        chips_per_vm: An optional override for the number of physical TPU chips
            per VM. When specified, only slices matching both the implied host
            count and per-host TPU resource count are counted.

    Returns:
        The integer count of fully ready and available TPU slices.
    """
    if tpu_resource_per_chip is None:
        tpu_resource_per_chip = get_tpu_resource_per_chip()
    intact_slices = _get_intact_tpu_slices(
        topology,
        accelerator_type,
        tpu_resource_per_chip,
        chips_per_vm=chips_per_vm,
    )
    if not intact_slices:
        return 0

    # Fetch live resource usage via the State API to ensure slices are idle.
    from ray._private.state import available_resources_per_node

    node_avail_resources = available_resources_per_node()

    ready_and_available_slices = 0
    for slice_name, nodes in intact_slices.items():
        # Validate all nodes in this slice are completely idle to avoid
        # scheduling on multi-tenant slices currently in use.
        slice_is_idle = True
        for n in nodes:
            node_id = n.get("NodeID")
            total_tpus = n.get("Resources", {}).get("TPU", 0)
            # Ray's sparse resource map omits "TPU" when none are available. A
            # node missing from the map has not reported yet, so treat it as idle.
            avail_tpus = (
                node_avail_resources[node_id].get("TPU", 0)
                if node_id in node_avail_resources
                else total_tpus
            )

            # If available TPUs < total TPUs on this specific node, it is in use
            if avail_tpus < total_tpus:
                slice_is_idle = False
                break

        if slice_is_idle:
            ready_and_available_slices += 1

    return ready_and_available_slices


@DeveloperAPI
def get_num_tpu_slices(
    topology: str,
    accelerator_type: str,
    tpu_resource_per_chip: Optional[int] = None,
    chips_per_vm: Optional[int] = None,
) -> int:
    """Checks the cluster state to determine how many full TPU slices of the
    specified topology are physically intact (all hosts alive with the
    expected chip count).

    Unlike :func:`get_num_ready_tpu_slices`, this does NOT check whether the
    slices are idle. A slice is counted as long as every host in it is alive
    and the total chip count matches the topology.

    Args:
        topology: The TPU topology string (e.g. "2x4").
        accelerator_type: The accelerator type string (e.g. "TPU-V6E").
        tpu_resource_per_chip: The number of logical TPU resources per physical chip.
            This scales the total logical resources reserved by each slice.
        chips_per_vm: An optional override for the number of physical TPU chips
            per VM. When specified, only slices matching both the implied host
            count and per-host TPU resource count are counted.

    Returns:
        The integer count of physically intact TPU slices.
    """
    if tpu_resource_per_chip is None:
        tpu_resource_per_chip = get_tpu_resource_per_chip()
    return len(
        _get_intact_tpu_slices(
            topology,
            accelerator_type,
            tpu_resource_per_chip,
            chips_per_vm=chips_per_vm,
        )
    )


@PublicAPI(stability="alpha")
class SlicePlacementGroup:
    """A handle to a placement group reservation for a TPU slice.

    The following definitions are added for clarity:

    - Accelerator type: A string describing the accelerator type and version (e.g. TPU-V2, TPU-V6E).
    - Accelerator version: The accelerator generation only (e.g. v6e, v5p, v5litepod).
    - Pod type: The TPU accelerator version and the number of chips in a topology. (e.g. v6e-128, v5p-8).
    - Accelerator topology: The physical topology representing the structure (e.g. 2x2x2, 16x16).

    Args:
        topology: The TPU topology string (e.g. "2x2x2").
        accelerator_version: The TPU accelerator generation (e.g. "v6e", "v5p", "v4").
        resources_per_bundle: Optionally specify the resources to include in every worker bundle.
            If omitted, "CPU" defaults to 1 and "TPU" defaults to <devices_per_host>.
            For multiple actors per bundle, set "CPU" to at least the sum of the actors'
            CPUs in the bundle, use {"TPU": 1} for one actor per bundle, or set
            num_cpus=0 on the actors.
            The TPU count per bundle must evenly divide the TPU devices on one host.
        strategy: PlacementGroup parameter. The strategy to create the placement group. Currently default to "SPREAD"

            - "PACK": Packs Bundles into as few nodes as possible.
            - "SPREAD": Places Bundles across distinct nodes as even as possible.
            - "STRICT_PACK": Packs Bundles into one node. The group is
              not allowed to span multiple nodes.
            - "STRICT_SPREAD": Packs Bundles across distinct nodes.

        name: PlacementGroup parameter. The name of the placement group.
        lifetime: PlacementGroup parameter. Either `None`, which defaults to the placement group
            will fate share with its creator and will be deleted once its
            creator is dead, or "detached", which means the placement group
            will live as a global object independent of the creator.
        num_slices: Number of TPU slices in the SlicePlacementGroup. Defaults to 1 when unspecified.
        chips_per_vm: An optional override for the number of chips per VM. Useful for resolving
            ambiguous topologies (e.g. v6e 2x4) where the slice could physically consist of
            a single 8-chip VM or two 4-chip VMs. When specified, it must be a positive integer
            and evenly divide the total physical chips in ``topology``.
        head_reservation_timeout_s: The maximum time in seconds to wait for each
            TPU head placement group to become ready. Defaults to
            ``DEFAULT_TPU_HEAD_RESERVATION_TIMEOUT_S``. Pass ``None`` to wait
            indefinitely.
        bundle_label_selector: Optional list of label selectors to apply per bundle. These label
            selectors are applied in addition to dynamic TPU slice name labels, which take precedence.
        pg_per_slice: If False, creates 1 placement group for all slices.
            If True, creates `num_slices` placement groups, 1 per slice.
        tpu_resource_per_chip: The number of logical TPU resources per physical chip. Defaults to 1.
            This scales the total logical resources reserved by each slice.

    Raises:
        ValueError: If the topology, accelerator version, resource counts, or
            ``chips_per_vm`` override are invalid (including when an explicit
            ``chips_per_vm`` does not evenly divide the total physical chips in
            ``topology`` or when bundles cannot be distributed evenly across
            hosts).

    Examples:
        >>> import ray  # doctest: +SKIP_EXAMPLE
        >>> from ray.util.scheduling_strategies import PlacementGroupSchedulingStrategy
        >>> from ray.util.tpu import SlicePlacementGroup
        >>> slice_handle = SlicePlacementGroup(topology="4x4", accelerator_version="v6e")
        >>> slice_pg = slice_handle.slice_placement_group
        >>> ray.get(slice_pg.ready(), timeout=10)
        >>> @ray.remote(num_cpus=0, resources={'TPU': 4})
        ... def spmd_task(world, rank):
        ...     print(f"Current TPU is rank {rank} of {world}")
        >>> tasks = [
        ...     spmd_task.options(
        ...         scheduling_strategy=PlacementGroupSchedulingStrategy(
        ...             placement_group=slice_pg,
        ...             placement_group_bundle_index=i,
        ...         )
        ...     ).remote(world=4, rank=i)
        ...     for i in range(slice_handle.num_hosts)
        ... ]
    """

    def __init__(
        self,
        topology: str,
        accelerator_version: str,
        resources_per_bundle: Optional[Dict[str, float]] = None,
        # below are args related to PG
        strategy: str = "SPREAD",
        name: str = "",
        lifetime: Optional[str] = None,
        # default
        num_slices: int = 1,
        chips_per_vm: Optional[int] = None,
        head_reservation_timeout_s: Optional[float] = (
            DEFAULT_TPU_HEAD_RESERVATION_TIMEOUT_S
        ),
        bundle_label_selector: Optional[List[Dict[str, str]]] = None,
        pg_per_slice: bool = False,
        tpu_resource_per_chip: Optional[int] = None,
    ):
        self._head_pgs: List[PlacementGroup] = []
        self._bundle_label_selector: List[Dict[str, str]] = []
        self._managed_pgs: List[PlacementGroup] = []
        self._pg_per_slice = pg_per_slice
        self._user_bundle_label_selector = bundle_label_selector or []

        self._topology = topology.strip().lower()
        self._accelerator_version = get_tpu_version_from_type(
            accelerator_version.strip()
        )
        self._resources_per_bundle = resources_per_bundle or {}
        self._num_slices = num_slices
        self._head_reservation_timeout_s = head_reservation_timeout_s
        if tpu_resource_per_chip is None:
            tpu_resource_per_chip = get_tpu_resource_per_chip()
        self._tpu_resource_per_chip = tpu_resource_per_chip

        # Calculate number of bundles and bundle resources for specified TPU topology.
        self._num_bundles, self._bundle_resources = get_tpu_worker_resources(
            topology=self._topology,
            accelerator_type=self._accelerator_version,
            resources_per_worker=resources_per_bundle,
            num_slices=self._num_slices,
            chips_per_vm=chips_per_vm,
            tpu_resource_per_chip=self._tpu_resource_per_chip,
        )

        if chips_per_vm is not None and chips_per_vm <= 0:
            raise ValueError("chips_per_vm must be positive.")

        self._chips_per_host = (
            chips_per_vm
            if chips_per_vm is not None
            else get_chips_per_host(self._topology, self._accelerator_version)
        )
        if self._chips_per_host <= 0:
            raise ValueError(
                f"Resolved chips per host must be positive, got {self._chips_per_host}"
            )

        # Within Ray, a "host" corresponds to a user-visible compute VM.
        # This may differ from the physical hardware host definitions in GCP/GKE docs.
        total_chips = get_num_chips_from_topology(self._topology)

        self._logical_devices_per_host = (
            self._chips_per_host * self._tpu_resource_per_chip
        )
        total_chips *= self._tpu_resource_per_chip

        hosts_per_slice = max(1, total_chips // self._logical_devices_per_host)
        self._num_hosts = hosts_per_slice * self._num_slices

        self._validate_tpu_config()

        # Reserve a TPU slice of the provided accelerator version and topology.
        pgs = self._reserve_slice(
            strategy,
            name,
            lifetime,
        )
        if self._pg_per_slice:
            self._managed_pgs = pgs
        else:
            self._managed_pgs = [pgs]

    def _validate_tpu_config(self):
        # Should validate topology and generation values and return a
        # ValueError if invalid.
        if not TPUAcceleratorManager.is_valid_tpu_accelerator_topology(
            tpu_accelerator_version=self.accelerator_version,
            tpu_topology=self._topology,
        ):
            raise ValueError(
                f"Invalid accelerator topology: '{self._topology}' for "
                f"accelerator version: '{self.accelerator_version}'"
            )
        # Explicit chips_per_vm divisibility is enforced by
        # get_tpu_worker_resources in __init__; default shapes for every entry
        # in VALID_TPU_TOPOLOGY divide total physical chips evenly.

    def _reserve_slice(
        self,
        strategy: str = "SPREAD",
        name: str = "",
        lifetime: Optional[str] = None,
    ) -> Union[PlacementGroup, List[PlacementGroup]]:
        """Performs the two-step scheduling to reserve a TPU slice."""
        if (
            self._user_bundle_label_selector
            and len(self._user_bundle_label_selector) != self._num_bundles
        ):
            raise ValueError(
                f"bundle_label_selector length ({len(self._user_bundle_label_selector)}) must "
                f"match the number of bundles ({self._num_bundles})."
            )

        self._bundle_label_selector = []
        all_bundles = []
        bundles_per_slice = self.bundles_per_slice
        # Every host must hold the same number of bundles. Otherwise the bundles
        # cannot fit on the slice's hosts and the placement group stays pending.
        if bundles_per_slice % self.hosts_per_slice != 0:
            raise ValueError(
                f"TPU resources per bundle ({self._bundle_resources['TPU']}) must "
                "evenly divide the logical TPU devices per host "
                f"({self._logical_devices_per_host}): {bundles_per_slice} bundles "
                f"cannot be spread evenly across {self.hosts_per_slice} hosts."
            )
        bundles_per_host = bundles_per_slice // self.hosts_per_slice

        total_chips = get_num_chips_from_topology(self._topology)
        is_single_host = total_chips <= self._chips_per_host

        try:
            accelerator_type = "TPU-" + self.accelerator_version.upper()

            for slice_idx in range(self.num_slices):
                tpu_slice_name_label = {}

                if not is_single_host:
                    # Reserve a multi-host TPU slice by gang-scheduling using the unique `ray.io/tpu-slice-name`.
                    # Check if user explicitly requested a slice name for this slice
                    user_slice_name = None
                    for bundle_idx in range(bundles_per_slice):
                        global_bundle_idx = slice_idx * bundles_per_slice + bundle_idx
                        user_labels = (
                            self._user_bundle_label_selector[global_bundle_idx]
                            if global_bundle_idx < len(self._user_bundle_label_selector)
                            else {}
                        ) or {}
                        if ray._raylet.RAY_NODE_TPU_SLICE_NAME_KEY in user_labels:
                            user_slice_name = user_labels[
                                ray._raylet.RAY_NODE_TPU_SLICE_NAME_KEY
                            ]
                            break

                    if user_slice_name:
                        tpu_slice_name_label = {
                            ray._raylet.RAY_NODE_TPU_SLICE_NAME_KEY: user_slice_name
                        }
                    else:
                        reservation = reserve_tpu_slice(
                            self._topology,
                            accelerator_type,
                            timeout_s=self._head_reservation_timeout_s,
                        )
                        if not reservation:
                            raise RuntimeError(
                                f"Failed to reserve TPU slice. Requested {self.num_slices} "
                                f"slice(s) of topology '{self._topology}' with accelerator type "
                                f"'{accelerator_type}'. Ensure that sufficient TPU resources are "
                                "available in the cluster."
                            )

                        # Store the head placement group for clean-up when un-reserving the slice.
                        slice_name, head_pg = reservation
                        self._head_pgs.append(head_pg)

                        tpu_slice_name_label = {
                            ray._raylet.RAY_NODE_TPU_SLICE_NAME_KEY: slice_name
                        }

                slice_bundle_label_selector = []
                for bundle_idx in range(bundles_per_slice):
                    global_bundle_idx = slice_idx * bundles_per_slice + bundle_idx

                    user_labels = (
                        self._user_bundle_label_selector[global_bundle_idx]
                        if global_bundle_idx < len(self._user_bundle_label_selector)
                        else {}
                    )
                    # TPU slice name label takes precedence; user labels fill in the rest.
                    merged_labels = {**user_labels, **tpu_slice_name_label}
                    if not is_single_host:
                        # Pin each host's bundles to the node whose tpu-worker-id
                        # label equals the host rank, so bundle order matches the
                        # TPU_WORKER_ID that libtpu reads on each host.
                        merged_labels.setdefault(
                            ray._raylet.RAY_NODE_TPU_WORKER_ID_KEY,
                            str(bundle_idx // bundles_per_host),
                        )
                    self._bundle_label_selector.append(merged_labels)
                    slice_bundle_label_selector.append(merged_labels)

                slice_bundles = [
                    self._bundle_resources.copy() for _ in range(bundles_per_slice)
                ]
                all_bundles += slice_bundles

                if self._pg_per_slice:
                    pg_name = f"{name}_slice_{slice_idx}" if name else ""
                    pg = placement_group(
                        bundles=slice_bundles,
                        strategy=strategy,
                        name=pg_name,
                        lifetime=lifetime,
                        bundle_label_selector=slice_bundle_label_selector,
                    )
                    self._managed_pgs.append(pg)

            if not self._pg_per_slice:
                pg = placement_group(
                    bundles=all_bundles,
                    strategy=strategy,
                    name=name,
                    lifetime=lifetime,
                    bundle_label_selector=self._bundle_label_selector,
                )
                self._managed_pgs.append(pg)
                return pg
            else:
                return self._managed_pgs
        except Exception:
            self.shutdown()
            raise

    @property
    def tpu_resource_per_chip(self) -> int:
        """The logical resource scaling factor per physical TPU chip."""
        return self._tpu_resource_per_chip

    @property
    def slice_placement_group(self) -> Optional[PlacementGroup]:
        """The underlying PlacementGroup object.

        Raises:
            ValueError: If pg_per_slice=True was used.
        """
        if self._pg_per_slice:
            raise ValueError("pg_per_slice=True, use `slice_placement_groups` instead.")
        return self._managed_pgs[0] if self._managed_pgs else None

    @property
    def placement_group(self) -> Optional[PlacementGroup]:
        """Alias for slice_placement_group."""
        return self.slice_placement_group

    @property
    def slice_placement_groups(self) -> List[PlacementGroup]:
        """The list of underlying PlacementGroup objects (one per TPU slice).

        Raises:
            ValueError: If pg_per_slice=False was used.
        """
        if not self._pg_per_slice:
            raise ValueError("pg_per_slice=False, use `slice_placement_group` instead.")
        return self._managed_pgs

    @property
    def hosts_per_slice(self) -> int:
        """The number of hosts in each TPU slice."""
        return self.num_hosts // self.num_slices

    @property
    def bundles_per_slice(self) -> int:
        """The number of bundles in each TPU slice."""
        return self.num_bundles // self.num_slices

    def get_worker_addrs(self, slice_index: int = 0) -> List[Optional[str]]:
        """Returns the IP addresses of all worker hosts in a given slice.

        Args:
            slice_index: The 0-based index of the TPU slice.

        Returns:
            A list of IP address strings (or None for unscheduled bundles)
            ordered by host rank (0 to hosts_per_slice - 1).

        Raises:
            ValueError: If slice_index is out of range.
            RuntimeError: If this SlicePlacementGroup has been shut down.
        """
        if not (0 <= slice_index < self.num_slices):
            raise ValueError(
                f"slice_index {slice_index} is out of range for {self.num_slices} slice(s)."
            )

        if not self._managed_pgs:
            raise RuntimeError("This SlicePlacementGroup has been shut down.")
        if self._pg_per_slice:
            pg, start = self._managed_pgs[slice_index], 0
        else:
            pg, start = self._managed_pgs[0], slice_index * self.bundles_per_slice
        # _reserve_slice validates that bundles divide evenly across hosts.
        bundles_per_host = self.bundles_per_slice // self.hosts_per_slice
        return _get_pg_bundle_node_ips(
            pg,
            [start + h * bundles_per_host for h in range(self.hosts_per_slice)],
        )

    def get_hosts(self, slice_index: Optional[int] = None) -> List[TPUHostInfo]:
        """Returns host metadata in slice-major bundle host order.

        Within each slice, hosts are ordered by bundle host slot matching
        :meth:`get_worker_addrs`, with ``rank`` in ``0..hosts_per_slice - 1``
        and ``slice_index`` identifying the slice.

        Args:
            slice_index: Optional 0-based TPU slice index. When omitted
                (``None``), returns hosts across all slices in slice-major
                order.

        Returns:
            A list of :class:`TPUHostInfo` entries.

        Raises:
            TypeError: If ``slice_index`` is not an integer or None.
            ValueError: If ``slice_index`` is out of range.
            RuntimeError: If this SlicePlacementGroup has been shut down.
        """
        if slice_index is not None:
            if isinstance(slice_index, bool) or not isinstance(slice_index, int):
                raise TypeError(
                    f"slice_index must be an int, got {type(slice_index).__name__}."
                )
            if not (0 <= slice_index < self.num_slices):
                raise ValueError(
                    f"slice_index {slice_index} is out of range for "
                    f"{self.num_slices} slice(s)."
                )
        if not self._managed_pgs:
            raise RuntimeError("This SlicePlacementGroup has been shut down.")
        slice_indices = (
            [slice_index] if slice_index is not None else list(range(self.num_slices))
        )
        nodes_by_id = {
            node["NodeID"]: node for node in ray.nodes() if node.get("Alive", False)
        }
        # Multiple managed PGs iff pg_per_slice=True with num_slices > 1;
        # for a single slice both layouts share _managed_pgs[0] at offset 0.
        pg_per_slice = len(self._managed_pgs) > 1
        shared_bundles_to_node_id = (
            None
            if pg_per_slice
            else placement_group_table(self._managed_pgs[0]).get(
                "bundles_to_node_id", {}
            )
        )
        bundles_per_host = self.bundles_per_slice // self.hosts_per_slice
        all_hosts: List[TPUHostInfo] = []
        for s_idx in slice_indices:
            if pg_per_slice:
                pg, start = self._managed_pgs[s_idx], 0
            else:
                pg, start = self._managed_pgs[0], s_idx * self.bundles_per_slice
            all_hosts.extend(
                _resolve_hosts_from_pg(
                    pg=pg,
                    bundle_indices=[
                        start + h * bundles_per_host
                        for h in range(self.hosts_per_slice)
                    ],
                    slice_index=s_idx,
                    nodes_by_id=nodes_by_id,
                    bundles_to_node_id=shared_bundles_to_node_id,
                )
            )
        return all_hosts

    def _resolve_placed_worker_addrs(self, slice_index: int) -> List[str]:
        """Returns get_worker_addrs(slice_index), raising if any bundle is unplaced."""
        worker_addrs = self.get_worker_addrs(slice_index)
        if None in worker_addrs:
            raise RuntimeError(
                f"Could not resolve {TPU_WORKER_HOSTNAMES_ENV_VAR} for slice "
                f"{slice_index} because its placement group bundles are not yet "
                "placed. Wait for the placement group to be ready, or pass "
                "`worker_hostnames` explicitly."
            )
        return worker_addrs

    @property
    def chips_per_host(self) -> int:
        """The number of physical chips per host for this TPU slice.

        This returns the physical chip count. If you need the logical resource
        amount to request from Ray (which scales with `tpu_resource_per_chip`),
        use `devices_per_host` instead.
        """
        return self._chips_per_host

    @property
    def devices_per_host(self) -> int:
        """The number of logical TPU devices per host for this TPU slice.

        This value is scaled by `tpu_resource_per_chip`. When scheduling a Ray
        Task or Actor that needs to consume an entire TPU host, you should
        request this value for the "TPU" resource requirement.
        """
        return self._logical_devices_per_host

    def get_jax_env_vars(
        self,
        worker_id: Optional[int] = None,
        slice_index: int = 0,
        worker_hostnames: Optional[Union[str, List[str]]] = None,
    ) -> Dict[str, str]:
        """Returns the JAX TPU environment variables for this slice.

        Args:
            worker_id: Optional integer ID of the worker within the slice
                (0-indexed), between 0 and hosts_per_slice - 1. Defaults to 0
                on a single-host slice; when omitted on a multi-host slice,
                ``TPU_WORKER_ID`` is not set.
            slice_index: The 0-based index of the TPU slice.
            worker_hostnames: If omitted, resolved from the placement group
                bundles in this slice.

        Returns:
            A dictionary mapping JAX TPU environment variables to their values.

        Raises:
            ValueError: If slice_index is out of range or if worker_id is out
                of bounds.
            RuntimeError: If worker hostnames cannot be resolved.
        """
        if not (0 <= slice_index < self.num_slices):
            raise ValueError(
                f"slice_index {slice_index} is out of range for {self.num_slices} slice(s)."
            )

        if worker_hostnames is None:
            worker_hostnames = self._resolve_placed_worker_addrs(slice_index)

        return get_jax_env_vars(worker_hostnames=worker_hostnames, worker_id=worker_id)

    def get_torchtpu_env_vars(
        self,
        worker_id: Optional[int] = None,
        slice_index: int = 0,
        worker_hostnames: Optional[Union[str, List[str]]] = None,
        slicebuilder_addresses: Optional[Union[str, List[str]]] = None,
        slicebuilder_port: int = DEFAULT_TORCH_TPU_SLICEBUILDER_PORT,
        master_addr: Optional[str] = None,
        local_rank: Optional[int] = None,
        master_port: Optional[int] = None,
        skip_mds_query: bool = False,
    ) -> Dict[str, str]:
        """Returns the PyTorch/TPU (torch_tpu) environment variables for this slice.

        See :func:`get_torchtpu_env_vars` for details on address ordering and
        optional per-rank ``torch.distributed`` variables.

        Args:
            worker_id: Optional integer ID of the worker within the slice
                (0-indexed), between 0 and hosts_per_slice - 1. Defaults to 0 on
                a single-host slice; when omitted on a multi-host slice,
                ``TPU_WORKER_ID`` is not set.
            slice_index: The 0-based index of the TPU slice.
            worker_hostnames: Optional comma-separated string or list of host IP
                addresses or DNS hostnames. If omitted, resolved from placement
                group bundles in this slice.
            slicebuilder_addresses: Optional explicit comma-separated string or list
                of address:port strings for this slice.
            slicebuilder_port: Base port number for slicebuilder addresses (defaults to 8471).
            master_addr: Optional IP address or hostname of the rank-0 master node.
                If omitted, slice 0 uses its first worker hostname and other slices
                resolve the placed IP of slice 0's host 0. When ``local_rank`` is
                omitted, callers running independent single-slice worlds can pass
                ``spg.get_worker_addrs(slice_index)[0]`` once that slice is ready;
                when ``local_rank`` is set, global rank and world size span all
                slices in the group, so use separate placement groups or
                :func:`get_torchtpu_env_vars` for independent single-slice worlds.
            local_rank: Optional 0-indexed device rank on the local host. When set,
                requires ``master_port`` and populates ``LOCAL_RANK``, ``RANK``,
                and ``WORLD_SIZE`` across ``num_slices``.
            master_port: Optional TCP port for ``MASTER_PORT``.
            skip_mds_query: If True, sets ``TPU_SKIP_MDS_QUERY="1"``.

        Returns:
            A dictionary mapping PyTorch/TPU environment variables to their values.

        Raises:
            TypeError: If worker_id, slice_index, slicebuilder_port,
                local_rank, or master_port is not an integer, or if
                skip_mds_query is not a bool.
            ValueError: If slice_index, worker_id, local_rank, or any address
                or port argument is invalid.
            RuntimeError: If worker hostnames or slice 0's master address cannot
                be resolved.
        """
        if type(slice_index) is not int:
            raise TypeError(f"slice_index must be an integer, got {type(slice_index)}.")
        if not (0 <= slice_index < self.num_slices):
            raise ValueError(
                f"slice_index {slice_index} is out of range for {self.num_slices} slice(s)."
            )

        if worker_hostnames is None and slicebuilder_addresses is None:
            worker_hostnames = self._resolve_placed_worker_addrs(slice_index)

        if master_addr is None and slice_index > 0:
            master_addr = self.get_worker_addrs(0)[0]
            if master_addr is None:
                raise RuntimeError(
                    "Could not resolve MASTER_ADDR from slice 0 because its "
                    "placement group bundles are not yet placed. Wait for "
                    "slice 0 to be ready, or pass `master_addr` explicitly."
                )

        return get_torchtpu_env_vars(
            topology=self._topology,
            worker_hostnames=worker_hostnames,
            worker_id=worker_id,
            slicebuilder_addresses=slicebuilder_addresses,
            slicebuilder_port=slicebuilder_port,
            master_addr=master_addr,
            tpu_resource_per_chip=self._tpu_resource_per_chip,
            accelerator_type=self._accelerator_version,
            local_rank=local_rank,
            master_port=master_port,
            skip_mds_query=skip_mds_query,
            slice_index=slice_index,
            num_slices=self.num_slices,
        )

    @property
    def num_hosts(self) -> int:
        """The total number of hosts in the SlicePlacementGroup."""
        return self._num_hosts

    @property
    def num_bundles(self) -> int:
        """The total number of bundles in the SlicePlacementGroup."""
        return self._num_bundles

    @property
    def topology(self) -> str:
        """The physical topology of the TPU slice."""
        return self._topology

    @property
    def accelerator_version(self) -> str:
        """The TPU accelerator type of the slice."""
        return self._accelerator_version

    @property
    def num_slices(self) -> int:
        """The number of TPU slices this SlicePlacementGroup spans."""
        return self._num_slices

    @property
    def head_placement_groups(self) -> List[PlacementGroup]:
        """The internal head PGs used to reserve the slices."""
        return [pg for pg in self._head_pgs if pg is not None]

    @property
    def bundle_label_selector(self) -> List[Dict[str, str]]:
        """The bundle label selector list for the worker PG."""
        return self._bundle_label_selector

    @property
    def bundle_resources(self) -> Dict[str, float]:
        """The resources that are assigned to each bundle."""
        return self._bundle_resources

    @DeveloperAPI(stability="alpha")
    def release_head_pgs(self, slice_index: Optional[int] = None) -> None:
        """Remove all internal head placement groups or a specific slice's head placement group.

        The head PGs exist only to atomically claim a TPU slice's label during
        the race window between slice selection and worker-PG construction.
        Once the worker PG's bundles are scheduled, the worker PG holds the TPU
        resources on every host in the slice and the head PGs are redundant.

        Callers should invoke this idempotent call after `self.slice_placement_group.ready()`
        resolves successfully (or `self.slice_placement_groups[slice_index].ready()`
        when `pg_per_slice=True`).

        Args:
            slice_index: The index of the slice whose head PG should be released. If None,
                all head PGs are released. If `pg_per_slice=True` and slices may become
                ready independently, it is recommended to release them by index as they
                become ready.
        """
        if slice_index is not None:
            if slice_index < 0 or slice_index >= len(self._head_pgs):
                raise ValueError(f"Invalid slice_index: {slice_index}.")
            head_pg = self._head_pgs[slice_index]
            if head_pg is not None:
                try:
                    remove_placement_group(head_pg)
                except Exception:
                    logger.exception(
                        "Failed to remove TPU head placement group %s; the "
                        "slice reservation marker may leak until the creator "
                        "process exits.",
                        getattr(head_pg, "id", head_pg),
                    )
                self._head_pgs[slice_index] = None
            return

        for idx, head_pg in enumerate(self._head_pgs):
            if head_pg is not None:
                try:
                    remove_placement_group(head_pg)
                except Exception:
                    logger.exception(
                        "Failed to remove TPU head placement group %s; the "
                        "slice reservation marker may leak until the creator "
                        "process exits.",
                        getattr(head_pg, "id", head_pg),
                    )
                self._head_pgs[idx] = None

    def _bundle_targets(
        self, slice_index: Optional[int] = None
    ) -> List[Tuple[PlacementGroup, int, float]]:
        """Return ``(PlacementGroup, bundle_index, tpu_resources)`` for each bundle."""
        if slice_index is not None and not (0 <= slice_index < self.num_slices):
            raise ValueError(
                f"slice_index {slice_index} is out of range for "
                f"{self.num_slices} slice(s)."
            )
        pgs = (
            self.slice_placement_groups
            if self._pg_per_slice
            else [self.slice_placement_group]
        )
        if not pgs or any(pg is None for pg in pgs):
            raise RuntimeError("Underlying SlicePlacementGroup has been shut down.")
        slice_indices = (
            [slice_index] if slice_index is not None else range(self.num_slices)
        )
        targets: List[Tuple[PlacementGroup, int, float]] = []
        for s in slice_indices:
            pg = pgs[s] if self._pg_per_slice else pgs[0]
            base = 0 if self._pg_per_slice else s * self.bundles_per_slice
            specs = pg.bundle_specs
            for offset in range(self.bundles_per_slice):
                idx = base + offset
                tpu_qty = float(specs[idx].get("TPU", 0)) if idx < len(specs) else 0.0
                targets.append((pg, idx, tpu_qty))
        return targets

    def wait_for_vfio_ready(
        self,
        timeout_s: float = DEFAULT_TPU_VFIO_READY_TIMEOUT_S,
        slice_index: Optional[int] = None,
    ) -> None:
        """Wait for TPU VFIO device release on every bundle in the slice(s).

        Schedules a lightweight task into each placement group bundle requesting
        the bundle's ``TPU`` resource (when present). Requesting the bundle's
        ``TPU`` resource ensures the Raylet waits for killed actors to release
        the bundle and sets ``TPU_VISIBLE_CHIPS`` to only this slice's chips
        before probing ``/dev/vfio``.

        Args:
            timeout_s: Timeout in seconds passed to ``wait_for_tpu_vfio_ready()``
                on each bundle.
            slice_index: Optional zero-based slice index. When set, scopes
                probes to that slice only; ``None`` (default) probes all slices.
        """
        _wait_for_vfio_ready_on_bundles(
            self._bundle_targets(slice_index=slice_index), timeout_s
        )

    def shutdown(self):
        """Remove the worker placement group and all internal head PGs.

        Idempotent. Safe to call on a partially-constructed instance.
        """
        worker_pgs = getattr(self, "_managed_pgs", [])
        self._managed_pgs = []
        for pg in worker_pgs:
            try:
                remove_placement_group(pg)
            except Exception:
                logger.exception(
                    "Failed to remove TPU worker placement group %s.",
                    getattr(pg, "id", pg),
                )
        self.release_head_pgs()


@PublicAPI(stability="alpha")
@client_mode_wrap
def slice_placement_group(
    topology: str,
    accelerator_version: str,
    resources_per_bundle: Optional[Dict[str, float]] = None,
    num_slices: int = 1,
    chips_per_vm: Optional[int] = None,
    pg_per_slice: bool = False,
    tpu_resource_per_chip: Optional[int] = None,
    **kwargs,
) -> SlicePlacementGroup:
    """Asynchronously creates a PlacementGroup for a TPU slice.

    A slice placement group reserves num_slices TPU slice(s) and creates a placement
    group for scheduling tasks or actors.

    Args:
        topology: The desired TPU pod topology (e.g. "4x4", "2x4").
        accelerator_version: The TPU accelerator generation, (e.g. "v4", "v5p", "v6e").
        resources_per_bundle: Specify the number of resources to reserve per bundle.
            If omitted, "CPU" defaults to 1 and "TPU" defaults to <devices_per_host>.
            Ex: Specifying {"TPU": 1} for a 4x4 topology would result in 16 bundles, each with 1 TPU.
            If resources_per_bundle=None for the same topology, there would be 4 bundles with 4 TPU each.
            For multiple actors per bundle, set "CPU" to at least the sum of the actors'
            CPUs in the bundle, use {"TPU": 1} for one actor per bundle, or set
            num_cpus=0 on the actors.
            The TPU count per bundle must evenly divide the TPU devices on one host.
        num_slices: The number of tpu slices within the placement group.
        chips_per_vm: An optional override for the number of chips per TPU VM.
            Useful for ambiguous topologies like v6e 2x4 which have 1 host, but can be provisioned
            as either 1 VM (8 chips) or 2 VMs (4 chips each).
        pg_per_slice: If False, returns a SlicePlacementGroup that manages a single PlacementGroup.
            If True, returns a SlicePlacementGroup that manages a list of per-slice PlacementGroups.
        tpu_resource_per_chip: The number of logical TPU resources per physical chip. Defaults to 1.
            This scales the total logical resources reserved by each slice.
        **kwargs: Additional arguments for the placement group, such as 'name', 'lifetime', or 'strategy'.

    Returns:
        The handle for the created SlicePlacementGroup.
    """

    return SlicePlacementGroup(
        topology=topology,
        accelerator_version=accelerator_version,
        resources_per_bundle=resources_per_bundle,
        num_slices=num_slices,
        chips_per_vm=chips_per_vm,
        pg_per_slice=pg_per_slice,
        tpu_resource_per_chip=tpu_resource_per_chip,
        **kwargs,
    )


@PublicAPI(stability="alpha")
def run_on_slice(
    fn: Any,
    *args: Any,
    topology: Optional[str] = None,
    accelerator_version: Optional[str] = None,
    tpu_slice: Optional[SlicePlacementGroup] = None,
    slice_index: Optional[int] = None,
    num_slices: int = 1,
    chips_per_vm: Optional[int] = None,
    head_reservation_timeout_s: Optional[
        float
    ] = DEFAULT_TPU_HEAD_RESERVATION_TIMEOUT_S,
    pg_ready_timeout_s: Optional[float] = None,
    **kwargs: Any,
) -> "List[ray.ObjectRef]":
    """Run a remote function on every host in a TPU slice.

    Dispatches one task per host in the slice, pinning each task to its
    corresponding placement-group bundle via
    :class:`~ray.util.scheduling_strategies.PlacementGroupSchedulingStrategy`.
    The function blocks until the underlying placement group is scheduled,
    then returns a list of object references — one per host — that can be
    passed directly to ``ray.get``.

    Resource options (``num_cpus=0``, ``resources={"TPU": N}``, and
    ``scheduling_strategy``) are applied automatically via ``.options()``
    and override any values set in the ``@ray.remote`` decorator.

    Args:
        fn: A ``@ray.remote``-decorated function to run on every host.
        *args: Positional arguments broadcast to every task invocation.
        topology: The TPU topology string (e.g. ``"4x4"``, ``"2x2x2"``). Required
            when ``tpu_slice`` is ``None``; ignored otherwise.
        accelerator_version: The TPU accelerator generation
            (e.g. ``"v4"``, ``"v6e"``). Required when ``tpu_slice`` is ``None``;
            ignored otherwise.
        tpu_slice: An existing :class:`SlicePlacementGroup` to schedule
            onto. When provided, the slice is used directly and
            ``run_on_slice`` does **not** create, modify, or tear down
            any placement groups. When ``None`` (default), a new slice
            is reserved internally and its head placement groups are
            released once the worker placement group becomes ready.
        slice_index: Optional. If ``tpu_slice`` was created with ``pg_per_slice=True``,
            specify a ``slice_index`` to dispatch tasks only to that specific
            TPU slice. If ``None``, tasks are dispatched to all slices.
        num_slices: Number of TPU slices to reserve. Ignored when
            ``tpu_slice`` is provided. Defaults to ``1``.
        chips_per_vm: Optional override for the number of chips per VM.
            Ignored when ``tpu_slice`` is provided.
        head_reservation_timeout_s: Seconds to wait for each head
            placement group during slice reservation. Ignored when
            ``tpu_slice`` is provided. Defaults to
            ``DEFAULT_TPU_HEAD_RESERVATION_TIMEOUT_S``.
        pg_ready_timeout_s: Seconds to wait for the worker placement
            group to become ready after reservation. Pass ``None`` to
            wait indefinitely (default).
        **kwargs: Keyword arguments broadcast to every task invocation.

    Returns:
        List[ray.ObjectRef]: One object reference per host in the slice.
            Pass the list to ``ray.get`` to retrieve results.

    Raises:
        TypeError: If ``fn`` is not a ``@ray.remote``-decorated function
            (i.e. it has no ``.options()`` method).
        ValueError: If ``tpu_slice`` is ``None`` and either ``topology`` or
            ``accelerator_version`` is not provided.
        TimeoutError: If the placement group does not become ready within
            ``pg_ready_timeout_s`` seconds. When the slice was created
            internally, it is shut down before the error is raised to
            avoid leaking resources.

    Examples:
        >>> import ray  # doctest: +SKIP_EXAMPLE
        >>> from ray.util.tpu import run_on_slice, slice_placement_group
        >>> @ray.remote
        ... def my_tpu_task():
        ...     import jax
        ...     return jax.device_count()
        >>> # One-shot: reserve a v6e 4x4 slice, run on every host, then
        >>> # release automatically when the driver exits.
        >>> results = ray.get(
        ...     run_on_slice(my_tpu_task, topology="4x4", accelerator_version="v6e")
        ... )
        >>> # Reuse an existing slice across multiple calls.
        >>> slice_handle = slice_placement_group(topology="4x4", accelerator_version="v6e")
        >>> ray.get(slice_handle.slice_placement_group.ready())
        >>> results1 = ray.get(run_on_slice(my_tpu_task, tpu_slice=slice_handle))
        >>> results2 = ray.get(run_on_slice(my_tpu_task, tpu_slice=slice_handle))
        >>> slice_handle.shutdown()
    """

    if not hasattr(fn, "options"):
        raise TypeError(
            f"fn must be a @ray.remote-decorated function, but got "
            f"{type(fn).__name__!r} which has no .options() method."
        )

    _owns_slice = tpu_slice is None
    slice_handle = tpu_slice

    if slice_index is not None:
        if _owns_slice:
            raise ValueError(
                "slice_index can only be used when an existing tpu_slice is provided."
            )
        if not slice_handle._pg_per_slice:
            raise ValueError(
                "slice_index can only be used when tpu_slice was created with pg_per_slice=True."
            )
        if slice_index < 0 or slice_index >= slice_handle.num_slices:
            raise ValueError(
                f"Invalid slice_index {slice_index}. Must be between 0 and {slice_handle.num_slices - 1}."
            )

    if _owns_slice:
        if topology is None or accelerator_version is None:
            raise ValueError(
                "topology and accelerator_version are required when tpu_slice is not provided."
            )
        slice_handle = SlicePlacementGroup(
            topology=topology,
            accelerator_version=accelerator_version,
            num_slices=num_slices,
            chips_per_vm=chips_per_vm,
            head_reservation_timeout_s=head_reservation_timeout_s,
        )

    pgs = (
        slice_handle.slice_placement_groups
        if slice_handle._pg_per_slice
        else [slice_handle.slice_placement_group]
    )

    if not pgs or any(pg is None for pg in pgs):
        raise ValueError(
            "The provided tpu_slice has already been shut down. "
            "Create a new SlicePlacementGroup or pass tpu_slice=None to reserve one automatically."
        )

    if slice_index is not None:
        pgs = [pgs[slice_index]]

    tpu_per_bundle = slice_handle.bundle_resources.get(
        "TPU", slice_handle.devices_per_host
    )

    ready, _ = ray.wait(
        [pg.ready() for pg in pgs], num_returns=len(pgs), timeout=pg_ready_timeout_s
    )
    if len(ready) != len(pgs):
        if _owns_slice:
            slice_handle.shutdown()
        raise TimeoutError(
            f"TPU slice placement group was not ready within {pg_ready_timeout_s}s. "
            "Ensure your cluster has sufficient TPU resources available."
        )

    # ray.wait returns a ref as ready as soon as it resolves, including when
    # it resolves with an exception (e.g. PG removed or failed to schedule).
    # Call ray.get to surface any such error before proceeding.
    try:
        ray.get(ready)
    except Exception:
        if _owns_slice:
            slice_handle.shutdown()
        raise

    if _owns_slice:
        slice_handle.release_head_pgs()

    results = []
    if slice_handle._pg_per_slice:
        bundles_per_slice = slice_handle.num_bundles // slice_handle.num_slices
        for pg in pgs:
            for i in range(bundles_per_slice):
                results.append(
                    fn.options(
                        num_cpus=0,
                        resources={"TPU": tpu_per_bundle},
                        scheduling_strategy=PlacementGroupSchedulingStrategy(
                            placement_group=pg,
                            placement_group_bundle_index=i,
                        ),
                    ).remote(*args, **kwargs)
                )
    else:
        for i in range(slice_handle.num_bundles):
            results.append(
                fn.options(
                    num_cpus=0,
                    resources={"TPU": tpu_per_bundle},
                    scheduling_strategy=PlacementGroupSchedulingStrategy(
                        placement_group=pgs[0],
                        placement_group_bundle_index=i,
                    ),
                ).remote(*args, **kwargs)
            )

    return results


# Deprecated alias — ``dispatch`` was the original name of ``run_on_slice``.
# New code should use ``run_on_slice``.
@PublicAPI(stability="alpha")
@Deprecated(
    message="'dispatch' is deprecated and has been renamed to 'run_on_slice'. "
    "Please use 'run_on_slice' instead.",
    warning=True,
)
def dispatch(*args: Any, **kwargs: Any) -> "List[ray.ObjectRef]":
    """Run a remote function on every host in a TPU slice.

    Deprecated, please use ``run_on_slice`` instead.

    Args:
        *args: Positional arguments passed to ``run_on_slice``.
        **kwargs: Keyword arguments passed to ``run_on_slice``.

    Returns:
        The object refs that ``run_on_slice`` returns, one per host in the slice.
    """
    return run_on_slice(*args, **kwargs)


@PublicAPI(stability="alpha")
def init_jax_profiler(port: Optional[int] = None) -> None:
    """Setup JAX Profiler server for in-process JAX profiling.

    This opens a background gRPC profiling port inside the current worker process
    and automatically registers the port to GCS internal_kv so that the Ray Dashboard
    can discover the profiling endpoint.

    Args:
        port: The port where JAX profiler server should listen. If None, it reads the
              port from JAX_PROFILER_PORT environment variable (default: 9999).

    Note:
        JAX profiling is inherently an in-process operation. The JAX profiler server
        must run inside the memory space of the target worker process executing the
        JAX/XLA code in order to capture trace events, Python thread stacks, and XLA
        execution times.
    """
    logger = logging.getLogger(__name__)

    try:
        import jax

        if port is None:
            port = int(os.getenv("JAX_PROFILER_PORT", "9999"))
        try:
            # NOTE: We assume there is at most one JAX worker process per host/node
            # (which is typical for multi-host JAX/TPU VM training). Therefore, we attempt
            # to bind directly to a single port without dynamically scanning a range.
            # If this assumption is relaxed in the future (e.g. multiple JAX workers per node),
            # we should consider switching to dynamic port scanning/allocation.
            jax.profiler.start_server(port)
            logger.info(f"Started JAX profiler server on port {port}")

            # Register the JAX profiler port in GCS internal_kv so dashboard head can auto-discover it.
            try:
                worker = ray._private.worker.global_worker
                if worker and hasattr(worker, "node") and worker.node:
                    node_id_hex = worker.node.node_id
                    pid = os.getpid()
                    key = f"jax_profiler_port:{node_id_hex}:{pid}"
                    ray.experimental.internal_kv._internal_kv_put(
                        key,
                        str(port).encode(),
                        namespace=ray._private.ray_constants.KV_NAMESPACE_DASHBOARD,
                    )
                    logger.info(
                        f"Registered JAX profiler port {port} in GCS internal_kv"
                    )

                    atexit.register(_cleanup_jax_profiler_kv, key)
            except Exception as e:
                logger.warning(
                    f"Failed to register JAX profiler port in internal_kv: {e}"
                )

        except Exception as e:
            logger.error(f"Failed to start JAX profiler server on port {port}: {e}")
    except ImportError:
        logger.warning("JAX is not installed, skipping JAX profiler setup")
    except Exception as e:
        logger.error(f"Failed to start JAX profiler server: {e}")


def _cleanup_jax_profiler_kv(key: str) -> None:
    try:
        ray.experimental.internal_kv._internal_kv_del(
            key,
            namespace=ray._private.ray_constants.KV_NAMESPACE_DASHBOARD,
        )
    except Exception:
        pass


# Internal KV namespace for subslice topology data.
_TPU_SUBSLICE_KV_NAMESPACE = "tpu_subslice"

# Runtime cache: {slice_name: {worker_id_label: physical_worker_id}}
# Maps each node's ray.io/tpu-worker-id label to its 0-based physical position
# in the slice mesh.
_tpu_subslice_cache: Dict[str, Dict[str, int]] = {}

# Guards all reads and writes of _tpu_subslice_cache. Ray drivers are commonly
# multi-threaded (Serve, Train), so concurrent subslice_placement_group() calls
# can otherwise corrupt the dict. Reentrant so nested access on one thread is
# safe.
_tpu_subslice_cache_lock = threading.RLock()


def _get_subslice_kv_key(slice_name: str) -> bytes:
    """Build internal KV key for subslice topology data."""
    return f"tpu_subslice/{slice_name}".encode()


def _find_valid_parent_topologies(
    subslice_topology: str,
    nodes: List[Dict[str, Any]],
) -> List[str]:
    """Return cluster topologies able to parent *subslice_topology*, smallest-first.

    Consults actual node labels (not a static table) so the result reflects
    what is physically present. A topology is a valid parent when it has
    strictly more chips than *subslice_topology* and each of its worker grid
    dimensions is a multiple of the subslice's.
    """
    sub_worker_dims = _get_worker_dims_for_topology(subslice_topology)

    cluster_topologies: Set[str] = {
        topo
        for node in nodes
        if node.get("Alive")
        and (topo := node.get("Labels", {}).get(ray._raylet.RAY_NODE_TPU_TOPOLOGY_KEY))
        is not None
    }

    sub_chips = get_num_chips_from_topology(subslice_topology)

    candidates: List[Tuple[str, Tuple[int, ...]]] = []
    for topo in cluster_topologies:
        if topo == subslice_topology:
            continue
        try:
            topo_worker_dims = _get_worker_dims_for_topology(topo)
        except ValueError:
            continue  # topology not in the known dims map; skip
        if get_num_chips_from_topology(topo) <= sub_chips:
            continue
        if len(topo_worker_dims) != len(sub_worker_dims):
            continue  # dimensionality mismatch
        if all(pd % sd == 0 for pd, sd in zip(topo_worker_dims, sub_worker_dims)):
            candidates.append((topo, topo_worker_dims))

    candidates.sort(key=lambda x: math.prod(x[1]))
    return [topo for topo, _ in candidates]


def _discover_tpu_node_coords(num_hosts: int) -> Dict[str, Any]:
    """Remote function: discover this TPU worker's physical chip coordinates.

    Args:
        num_hosts: The number of hosts in the slice.

    Returns:
        ``{"node_id": str, "coords": [[x, y, z], ...]}`` with one coordinate
        list per local chip, as reported by ``jax.local_devices(backend="tpu")``.
    """
    return {
        "node_id": ray.get_runtime_context().get_node_id(),
        "coords": _query_local_tpu_chip_coordinates(num_hosts=num_hosts),
    }


def _compute_worker_physical_ids_from_discovery(
    discovery_results: List[Dict[str, Any]],
    nodes: List[Dict[str, Any]],
    parent_topology: str,
) -> Dict[str, int]:
    """Maps each discovered worker's tpu-worker-id label to its physical worker ID.

    GKE's tpu-worker-id node label is what Ray label selectors match against,
    whereas physical_worker_id (derived from chip coordinates) determines which
    hosts are physically adjacent in a subslice and their rank order within it.

    Args:
        discovery_results: The results of _discover_tpu_node_coords, one per host.
        nodes: The Ray node table, used to look up each node's tpu-worker-id label.
        parent_topology: The topology of the discovered slice.

    Returns:
        A mapping from tpu-worker-id label to 0-based physical worker ID.
    """
    node_id_to_wid = {
        n["NodeID"]: n["Labels"][ray._raylet.RAY_NODE_TPU_WORKER_ID_KEY]
        for n in nodes
        if ray._raylet.RAY_NODE_TPU_WORKER_ID_KEY in n.get("Labels", {})
    }
    worker_physical_ids: Dict[str, int] = {}
    for result in discovery_results:
        if not result or not result.get("coords"):
            continue
        wid = node_id_to_wid.get(result["node_id"])
        if wid is None:
            logger.warning(
                "Node %s missing tpu-worker-id label; "
                "skipping physical worker ID assignment.",
                result["node_id"],
            )
            continue
        worker_physical_ids[wid] = _get_physical_worker_id_from_coords(
            result["coords"], parent_topology
        )
    return worker_physical_ids


def _discover_and_persist_subslices(
    parent_topology: str,
    accelerator_version: str,
    chips_per_vm: int,
    head_reservation_timeout_s: Optional[float],
    target_slice_name: Optional[str] = None,
) -> Tuple[str, Dict[str, int]]:
    """Reserve a full slice, run JAX coordinate discovery, persist worker physical IDs
    to internal KV, then release the slice.

    The head PG reservation serializes concurrent discovery of the same slice:
    the loser reuses the winner's persisted result. The worker PG is scheduled
    onto the reserved slice by name, so it does not reserve a second head.

    Returns ``(slice_name, {worker_id_label: physical_worker_id})``.
    """
    logger.info(
        "Running TPU subslice topology discovery for %s (%s)...",
        parent_topology,
        accelerator_version,
    )

    accelerator_type = "TPU-" + accelerator_version.upper()
    reservation = reserve_tpu_slice(
        parent_topology,
        accelerator_type,
        timeout_s=head_reservation_timeout_s,
        slice_name=target_slice_name,
    )
    if not reservation:
        raise RuntimeError(
            f"Failed to reserve TPU slice '{target_slice_name or parent_topology}' "
            f"of topology '{parent_topology}' with accelerator type "
            f"'{accelerator_type}'. Ensure that sufficient TPU resources are "
            "available in the cluster."
        )
    slice_name, head_pg = reservation

    full_slice = None
    try:
        # A concurrent caller may have discovered this slice while we were
        # blocked on the head; persist precedes head release, so any KV entry is
        # complete. Reuse it and skip coordinate discovery.
        try:
            existing = ray.experimental.internal_kv._internal_kv_get(
                _get_subslice_kv_key(slice_name),
                namespace=_TPU_SUBSLICE_KV_NAMESPACE,
            )
            if existing:
                worker_physical_ids = json.loads(existing)
                with _tpu_subslice_cache_lock:
                    _tpu_subslice_cache[slice_name] = worker_physical_ids
                logger.info(
                    "Subslice physical worker IDs for '%s' found in KV after "
                    "slice reservation; skipping coordinate discovery.",
                    slice_name,
                )
                return slice_name, worker_physical_ids
        except Exception:
            logger.warning(
                "KV pre-check for '%s' failed; proceeding with full discovery.",
                slice_name,
            )

        # Schedule the worker PG onto the reserved slice by name.
        num_bundles, _ = get_tpu_worker_resources(
            topology=parent_topology,
            accelerator_type=accelerator_version,
            chips_per_vm=chips_per_vm,
        )
        full_slice = SlicePlacementGroup(
            topology=parent_topology,
            accelerator_version=accelerator_version,
            chips_per_vm=chips_per_vm,
            head_reservation_timeout_s=head_reservation_timeout_s,
            bundle_label_selector=[
                {ray._raylet.RAY_NODE_TPU_SLICE_NAME_KEY: slice_name}
                for _ in range(num_bundles)
            ],
        )
        try:
            ray.get(
                full_slice.placement_group.ready(),
                timeout=head_reservation_timeout_s,
            )
        except ray.exceptions.GetTimeoutError as e:
            raise TimeoutError(
                f"Timed out after {head_reservation_timeout_s}s waiting for the "
                f"full '{parent_topology}' slice to become ready for subslice "
                f"discovery; it may have become busy after being observed idle."
            ) from e

        # Bundle i of the full slice runs on tpu-worker-id i. Every discovery
        # task gets all worker hostnames so PJRT reports global coordinates, and
        # exits afterwards so it releases the TPU devices JAX opened.
        discover_remote = ray.remote(max_calls=1)(_discover_tpu_node_coords)
        jax_env = full_slice.get_jax_env_vars()
        try:
            results = ray.get(
                [
                    discover_remote.options(
                        resources={"TPU": full_slice.devices_per_host},
                        scheduling_strategy=PlacementGroupSchedulingStrategy(
                            placement_group=full_slice.placement_group,
                            placement_group_bundle_index=i,
                        ),
                        runtime_env={"env_vars": jax_env},
                    ).remote(num_hosts=full_slice.num_hosts)
                    for i in range(full_slice.num_hosts)
                ],
                timeout=DEFAULT_TPU_SLICE_DISCOVERY_TIMEOUT_S,
            )
        except ray.exceptions.GetTimeoutError as e:
            raise TimeoutError(
                f"Timed out after {DEFAULT_TPU_SLICE_DISCOVERY_TIMEOUT_S}s waiting "
                f"for TPU coordinate discovery tasks on slice '{slice_name}' "
                f"('{parent_topology}'). To increase this timeout, set "
                "`RAY_TPU_SLICE_DISCOVERY_TIMEOUT_S`."
            ) from e

        worker_physical_ids = _compute_worker_physical_ids_from_discovery(
            results, ray.nodes(), parent_topology
        )

        # Require a complete 0..num_hosts-1 physical worker permutation before
        # persisting (num_hosts handles 8-chip single-host 2x4 slices cleanly).
        expected_workers = full_slice.num_hosts
        physical_ids = sorted(worker_physical_ids.values())
        if physical_ids != list(range(expected_workers)):
            raise RuntimeError(
                f"Subslice discovery for '{slice_name}' is incomplete or returned "
                f"invalid IDs: expected physical worker IDs 0..{expected_workers - 1}, "
                f"got {physical_ids}. Workers may be missing 'tpu-worker-id' labels, "
                "failed to return chip coordinates, or reported overlapping "
                "chip coordinates."
            )

        # Release the discovery worker PG and wait for its TPUs to report free
        # before publishing to KV and releasing the head PG, so concurrent
        # callers taking the KV pre-check fast path never wait for full slice
        # idleness or observe stale busy TPUs.
        full_slice.shutdown()
        full_slice = None
        _wait_for_slice_resources_freed(slice_name, head_reservation_timeout_s)

        # Persist to internal KV.
        ray.experimental.internal_kv._internal_kv_put(
            _get_subslice_kv_key(slice_name),
            json.dumps(worker_physical_ids).encode(),
            namespace=_TPU_SUBSLICE_KV_NAMESPACE,
        )

        # Cache in runtime dict.
        with _tpu_subslice_cache_lock:
            _tpu_subslice_cache[slice_name] = worker_physical_ids

        logger.info(
            "Subslice discovery complete for slice '%s' (%s). Found %d workers.",
            slice_name,
            parent_topology,
            len(worker_physical_ids),
        )

        return slice_name, worker_physical_ids

    finally:
        # Removing the full-slice placement group also kills any discovery
        # tasks still running in its bundles, so no task keeps the TPU open.
        if full_slice is not None:
            full_slice.shutdown()
        try:
            remove_placement_group(head_pg)
        except Exception:
            logger.exception(
                "Failed to remove discovery head PG for slice '%s'", slice_name
            )


def _wait_for_slice_resources_freed(
    slice_name: str,
    timeout_s: Optional[float],
    poll_interval_s: float = 0.5,
) -> None:
    """Block until every node of *slice_name* reports its full TPU capacity as
    available, or *timeout_s* elapses (``None`` waits indefinitely).

    remove_placement_group() is asynchronous, so the discovery reservation's
    bundles can still read as consumed immediately after shutdown(). Without
    this wait the caller would re-read availability, see the slice as busy, and
    wrongly conclude that no subslice is schedulable even though discovery
    succeeded.
    """
    from ray._private.state import available_resources_per_node

    deadline = None if timeout_s is None else time.monotonic() + timeout_s
    while True:
        avail = available_resources_per_node()
        freed = True
        for node in ray.nodes():
            nl = node.get("Labels", {})
            if (
                not node.get("Alive")
                or nl.get(ray._raylet.RAY_NODE_TPU_SLICE_NAME_KEY) != slice_name
            ):
                continue
            total = node.get("Resources", {}).get("TPU", 0)
            if avail.get(node["NodeID"], {}).get("TPU", 0) < total:
                freed = False
                break
        if freed:
            return
        if deadline is not None and time.monotonic() >= deadline:
            logger.warning(
                "Timed out after %ss waiting for the discovery reservation on "
                "slice '%s' to be released; proceeding anyway.",
                timeout_s,
                slice_name,
            )
            return
        time.sleep(poll_interval_s)


def _refresh_cache_from_kv(
    parent_topologies: List[str],
    nodes: List[Dict[str, Any]],
) -> None:
    """Load KV-persisted worker physical IDs into the runtime cache for any
    not-yet-cached slice of a candidate parent topology.

    Isolates the cache-population side effect so that
    :func:`_collect_known_slices` and
    :func:`_find_undiscovered_idle_slice` stay pure reads. Call once before
    them so both observe KV-persisted slices.
    """
    parent_set = set(parent_topologies)

    # Group alive nodes by slice name so intact single-node slices can be
    # hydrated deterministically without full-slice coordinate discovery.
    slice_alive_nodes: Dict[str, List[Dict[str, Any]]] = {}
    for node in nodes:
        if not node.get("Alive"):
            continue
        sname = node.get("Labels", {}).get(ray._raylet.RAY_NODE_TPU_SLICE_NAME_KEY)
        if sname:
            slice_alive_nodes.setdefault(sname, []).append(node)

    # Each slice has one node per worker; deduplicate by slice name to avoid
    # redundant GCS round-trips for the same key.
    seen_slice_names: Set[str] = set()
    for node in nodes:
        if not node.get("Alive"):
            continue
        node_labels = node.get("Labels", {})
        slice_name = node_labels.get(ray._raylet.RAY_NODE_TPU_SLICE_NAME_KEY)
        node_topology = node_labels.get(ray._raylet.RAY_NODE_TPU_TOPOLOGY_KEY)
        if (
            not slice_name
            or node_topology not in parent_set
            or slice_name in seen_slice_names
        ):
            continue
        seen_slice_names.add(slice_name)

        with _tpu_subslice_cache_lock:
            if slice_name in _tpu_subslice_cache:
                continue

        wid = node_labels.get(ray._raylet.RAY_NODE_TPU_WORKER_ID_KEY)
        expected_tpus = (
            get_num_chips_from_topology(node_topology) * get_tpu_resource_per_chip()
        )
        node_tpus = node.get("Resources", {}).get("TPU", 0)
        if (
            len(slice_alive_nodes.get(slice_name, ())) == 1
            and wid is not None
            and node_tpus == expected_tpus > 0
        ):
            with _tpu_subslice_cache_lock:
                _tpu_subslice_cache[slice_name] = {wid: 0}
            continue

        try:
            existing = ray.experimental.internal_kv._internal_kv_get(
                _get_subslice_kv_key(slice_name),
                namespace=_TPU_SUBSLICE_KV_NAMESPACE,
            )
            worker_physical_ids = json.loads(existing) if existing else None
        except Exception:
            # KV is a best-effort cache; a lookup or decode failure (e.g. a
            # transient GCS error or corrupt persisted value) just means we
            # fall back to fresh discovery. Log at debug to avoid noise since
            # this runs per undiscovered slice per call.
            logger.debug(
                "KV lookup for subslice data of '%s' failed; "
                "will fall back to discovery.",
                slice_name,
                exc_info=True,
            )
            continue
        if worker_physical_ids is not None:
            with _tpu_subslice_cache_lock:
                _tpu_subslice_cache[slice_name] = worker_physical_ids
            logger.info("Loaded subslice data for '%s' from KV store.", slice_name)


def _collect_known_slices(
    parent_topology: str,
    nodes: List[Dict[str, Any]],
) -> List[Tuple[str, Dict[str, int]]]:
    """Return ``(slice_name, worker_physical_ids)`` for every cached slice
    whose nodes match parent_topology.

    A pure read of the runtime cache; call :func:`_refresh_cache_from_kv`
    first so KV-persisted slices are present.
    """
    with _tpu_subslice_cache_lock:
        cache_snapshot = dict(_tpu_subslice_cache)

    results: List[Tuple[str, Dict[str, int]]] = []
    for slice_name, worker_physical_ids in cache_snapshot.items():
        for node in nodes:
            if not node.get("Alive"):
                continue
            node_labels = node.get("Labels", {})
            if (
                node_labels.get(ray._raylet.RAY_NODE_TPU_SLICE_NAME_KEY) == slice_name
                and node_labels.get(ray._raylet.RAY_NODE_TPU_TOPOLOGY_KEY)
                == parent_topology
            ):
                results.append((slice_name, worker_physical_ids))
                break

    return results


def _get_pg_reserved_tpus_per_node(
    slice_worker_to_node: Dict[Tuple[str, str], Any],
) -> Dict[str, Tuple[float, float]]:
    """Return ``(acquired_tpus, queued_tpus)`` per node across non-REMOVED PGs."""
    reserved: Dict[str, Tuple[float, float]] = {}
    if not ray.is_initialized():
        return reserved
    try:
        accessor = ray._private.state.state._connect_and_get_accessor()
        raw_pgs = accessor.get_placement_group_table()
    except Exception:
        return reserved

    from ray._common.utils import binary_to_hex
    from ray.core.generated import gcs_pb2

    slice_key = ray._raylet.RAY_NODE_TPU_SLICE_NAME_KEY
    wid_key = ray._raylet.RAY_NODE_TPU_WORKER_ID_KEY
    for raw in raw_pgs:
        msg = gcs_pb2.PlacementGroupTableData.FromString(raw)
        if msg.state == gcs_pb2.PlacementGroupTableData.REMOVED:
            continue
        in_flight_prepare = (
            msg.state == gcs_pb2.PlacementGroupTableData.PENDING
            and msg.stats.scheduling_attempt == 1
            and msg.stats.scheduling_state == gcs_pb2.PlacementGroupStats.QUEUED
        )
        for bundle in msg.bundles:
            tpu_qty = float(bundle.unit_resources.get("TPU", 0.0))
            if tpu_qty <= 0:
                continue
            if bundle.node_id:
                node_id = binary_to_hex(bundle.node_id)
                placed, pending = reserved.get(node_id, (0.0, 0.0))
                reserved[node_id] = (placed + tpu_qty, pending)
            else:
                sel = bundle.label_selector
                target = slice_worker_to_node.get(
                    (sel.get(slice_key), sel.get(wid_key))
                )
                if target is not None:
                    node_id = target["NodeID"]
                    placed, pending = reserved.get(node_id, (0.0, 0.0))
                    if in_flight_prepare:
                        reserved[node_id] = (placed + tpu_qty, pending)
                    else:
                        reserved[node_id] = (placed, pending + tpu_qty)
    return reserved


def _find_available_subslice(
    slice_name: str,
    parent_topology: str,
    subslice_topology: str,
    worker_physical_ids: Dict[str, int],
    avail: Dict[str, Dict[str, float]],
    slice_worker_to_node: Dict[Tuple[str, str], Any],
    subslice_index: Optional[int] = None,
    pg_reserved_tpus: Optional[Dict[str, Tuple[float, float]]] = None,
) -> Tuple[Optional[List[str]], Optional[int]]:
    """Find an available subslice of *subslice_topology* within *slice_name*.

    Multi-host subslices require all workers in the subslice to have their full
    TPU capacity available. Single-host / sub-host subslices (e.g. ``"1x1"`` on
    a 4-chip host, or ``"2x2"`` on an 8-chip host) only require the host to have
    enough free TPU resources for the subslice's chips, allowing multiple
    sub-host subslices to share a host.

    Returns ``(target_worker_ids, subslice_index)`` or ``(None, None)``.
    *slice_worker_to_node* (``(slice_name, worker_id) -> node``) should be
    built once by the caller and reused across calls.
    """
    # Iterate workers in ascending physical_worker_id order so each subslice's
    # worker list is ordered by physical position (x fastest).
    subslice_workers: Dict[int, List[str]] = {}
    for worker_id, physical_id in sorted(
        worker_physical_ids.items(), key=lambda item: item[1]
    ):
        idx = _get_subslice_index(physical_id, parent_topology, subslice_topology)
        if subslice_index is not None and idx != subslice_index:
            continue
        subslice_workers.setdefault(idx, []).append(worker_id)

    expected_host_count = math.prod(_get_worker_dims_for_topology(subslice_topology))
    needed_tpus_per_host = (
        get_num_chips_from_topology(subslice_topology) * get_tpu_resource_per_chip()
        if expected_host_count == 1
        else None
    )

    for idx in sorted(subslice_workers):
        worker_ids = subslice_workers[idx]

        # Skip subslices with the wrong number of workers — these indicate
        # corrupted or partial cache data and would produce a PG that never
        # becomes ready.
        if len(worker_ids) != expected_host_count:
            logger.warning(
                "Subslice %s of '%s' in '%s' has %d workers but %d are "
                "expected; skipping.",
                idx,
                subslice_topology,
                slice_name,
                len(worker_ids),
                expected_host_count,
            )
            continue

        all_idle = True
        for wid in worker_ids:
            node = slice_worker_to_node.get((slice_name, wid))
            if node is None:
                all_idle = False
                break

            total_tpus = node.get("Resources", {}).get("TPU", 0)
            node_id = node["NodeID"]
            avail_tpus = (
                avail[node_id].get("TPU", 0) if node_id in avail else total_tpus
            )
            if pg_reserved_tpus:
                placed, pending = pg_reserved_tpus.get(node_id, (0.0, 0.0))
                avail_tpus = min(avail_tpus, total_tpus - placed) - pending
            required_tpus = (
                needed_tpus_per_host if needed_tpus_per_host is not None else total_tpus
            )
            if total_tpus <= 0 or avail_tpus < required_tpus:
                all_idle = False
                break

        if all_idle:
            return worker_ids, idx

    return None, None


@PublicAPI(stability="alpha")
class SubslicePlacementGroup:
    """A handle to a placement group reservation for a TPU subslice.

    Reserves a contiguous subset of workers within a larger TPU slice.
    The selected subset is guaranteed to be a valid slice and TPU topology;
    i.e. the workers are fully connected with ICI.

    Example for a 4x4 v6e slice (4 workers, 4 TPU chips each):

    .. code-block:: text

        Worker grid:    (0,0) --- (1,0)
                          |         |
                        (0,1) --- (1,1)

        Valid 2x4 subslices:
          Subslice 0: workers (0,0) and (0,1)  (left column)
          Subslice 1: workers (1,0) and (1,1)  (right column)

    Args:
        placement_group: The underlying Ray PlacementGroup.
        parent_topology: Full parent TPU topology (e.g. "4x4").
        subslice_topology: Subslice TPU topology (e.g. "2x4").
        subslice_index: Index of this subslice within the parent.
        slice_name: Name of the physical TPU slice.
        num_hosts: Number of hosts (VM workers) in this subslice.
        chips_per_host: TPU chips this subslice uses on each host.
        bundle_resources: Resources per PG bundle.
        head_placement_groups: Internal head PGs for cleanup.
        bundle_label_selectors: Label selectors used per bundle when
            creating the PG.
        accelerator_version: The TPU accelerator version (e.g. "v6e" or "v7x").
        tpu_resource_per_chip: Logical TPU resources per physical chip.
        is_subhost: Whether this subslice uses fewer chips than its host VM.
            When ``True``, JAX env vars set ``ALLOW_MULTIPLE_LIBTPU_LOAD="1"``.
    """

    def __init__(
        self,
        placement_group: PlacementGroup,
        parent_topology: str,
        subslice_topology: str,
        subslice_index: int,
        slice_name: str,
        num_hosts: int,
        chips_per_host: int,
        bundle_resources: Dict[str, float],
        head_placement_groups: Optional[List[PlacementGroup]] = None,
        bundle_label_selectors: Optional[List[Dict[str, str]]] = None,
        accelerator_version: Optional[str] = None,
        tpu_resource_per_chip: Optional[int] = None,
        *,
        is_subhost: bool = False,
    ):
        self._placement_group = placement_group
        self._parent_topology = parent_topology
        self._subslice_topology = subslice_topology
        self._subslice_index = subslice_index
        self._slice_name = slice_name
        self._num_hosts = num_hosts
        self._chips_per_host = chips_per_host
        self._bundle_resources = bundle_resources
        self._head_placement_groups: List[PlacementGroup] = head_placement_groups or []
        self._bundle_label_selectors: List[Dict[str, str]] = (
            bundle_label_selectors or []
        )
        self._accelerator_version = accelerator_version
        self._tpu_resource_per_chip = (
            tpu_resource_per_chip
            if tpu_resource_per_chip is not None
            else get_tpu_resource_per_chip()
        )
        self._is_subhost = is_subhost

    @property
    def placement_group(self) -> PlacementGroup:
        """The underlying PlacementGroup object."""
        return self._placement_group

    @property
    def parent_topology(self) -> str:
        """The full parent TPU topology."""
        return self._parent_topology

    @property
    def subslice_topology(self) -> str:
        """The requested subslice TPU topology."""
        return self._subslice_topology

    @property
    def subslice_index(self) -> int:
        """The subslice index within the parent."""
        return self._subslice_index

    @property
    def slice_name(self) -> str:
        """The name of the physical TPU slice."""
        return self._slice_name

    @property
    def num_hosts(self) -> int:
        """Number of hosts (VM workers) in this subslice."""
        return self._num_hosts

    def get_worker_addrs(self) -> List[Optional[str]]:
        """Returns the IP addresses of all worker hosts in this subslice.

        Returns:
            A list of IP address strings (or None for unscheduled bundles)
            ordered by host rank (0 to num_hosts - 1).

        Raises:
            RuntimeError: If this SubslicePlacementGroup has been shut down.
        """
        pg = self._placement_group
        if pg is None:
            raise RuntimeError("This SubslicePlacementGroup has been shut down.")
        bundles_per_host = pg.bundle_count // self._num_hosts
        return _get_pg_bundle_node_ips(
            pg, [h * bundles_per_host for h in range(self._num_hosts)]
        )

    def get_hosts(self) -> List[TPUHostInfo]:
        """Returns host metadata in bundle host order matching :meth:`get_worker_addrs`.

        Subslice bundles are constructed in ascending physical worker order (x
        varying fastest) within the parent slice, with ``rank`` in
        ``0..num_hosts - 1`` and ``slice_index == 0``.

        Returns:
            A list of :class:`TPUHostInfo` entries.

        Raises:
            RuntimeError: If this SubslicePlacementGroup has been shut down.
        """
        pg = self._placement_group
        if pg is None:
            raise RuntimeError("This SubslicePlacementGroup has been shut down.")
        bundles_per_host = pg.bundle_count // self._num_hosts
        return _resolve_hosts_from_pg(
            pg=pg,
            bundle_indices=[h * bundles_per_host for h in range(self._num_hosts)],
            slice_index=0,
            fallback_slice_name=self._slice_name,
        )

    def _resolve_placed_worker_addrs(self) -> List[str]:
        """Returns get_worker_addrs(), raising if any bundle is unplaced."""
        worker_addrs = self.get_worker_addrs()
        if None in worker_addrs:
            raise RuntimeError(
                f"Could not resolve {TPU_WORKER_HOSTNAMES_ENV_VAR} for subslice "
                f"{self._subslice_index} of '{self._slice_name}' because its "
                "placement group bundles are not yet placed. Wait for the "
                "placement group to be ready, or pass `worker_hostnames` explicitly."
            )
        return worker_addrs

    @property
    def chips_per_host(self) -> int:
        """TPU chips this subslice uses on each host."""
        return self._chips_per_host

    @property
    def bundle_resources(self) -> Dict[str, float]:
        """Resources assigned to each bundle."""
        return self._bundle_resources

    @property
    def head_placement_groups(self) -> List[PlacementGroup]:
        """Internal head PGs used for slice reservation."""
        return self._head_placement_groups

    @property
    def bundle_label_selector(self) -> List[Dict[str, str]]:
        """Label selectors used for each bundle when creating the PG."""
        return self._bundle_label_selectors

    def get_jax_env_vars(
        self,
        worker_id: Optional[int] = None,
        worker_hostnames: Optional[Union[str, List[str]]] = None,
    ) -> Dict[str, str]:
        """Returns the JAX TPU environment variables for this subslice.

        Process bounds are the subslice's host grid and chips-per-process bounds
        are the chip grid of one host; see :func:`get_jax_env_vars` for the
        remaining variables.

        Args:
            worker_id: Optional integer ID of the worker within the subslice
                (0-indexed), between 0 and num_hosts - 1. Defaults to 0 on a
                single-host subslice; when omitted on a multi-host subslice,
                ``TPU_WORKER_ID`` is not set (pass ``worker_id`` per bundle on
                multi-host subslices so ``TPU_WORKER_ID`` overrides the parent
                slice's worker rank for ``libtpu`` and ``jax.distributed``).
            worker_hostnames: If omitted, resolved from the placement group
                bundles in this subslice.

        Returns:
            A dictionary mapping JAX TPU environment variables to their values.

        Raises:
            ValueError: If worker_id is out of bounds.
            RuntimeError: If worker hostnames cannot be resolved.
        """
        if worker_hostnames is None:
            # Use the placed subslice bundles, not the parent slice's env vars.
            worker_hostnames = self._resolve_placed_worker_addrs()

        w_dims = _get_worker_dims_for_topology(self._subslice_topology)
        bounds_3d = w_dims if len(w_dims) == 3 else (*w_dims, 1)
        env_vars = get_jax_env_vars(
            worker_hostnames=worker_hostnames,
            worker_id=worker_id,
            process_bounds=",".join(str(d) for d in bounds_3d),
            chips_per_process_bounds=TPU_CHIPS_PER_HOST_BOUNDS_MAP[
                self._chips_per_host
            ],
        )
        env_vars[GKE_TPU_TOPOLOGY_ENV_VAR] = self._subslice_topology
        if self._is_subhost:
            env_vars["ALLOW_MULTIPLE_LIBTPU_LOAD"] = "1"
        return env_vars

    def get_torchtpu_env_vars(
        self,
        worker_id: Optional[int] = None,
        worker_hostnames: Optional[Union[str, List[str]]] = None,
        slicebuilder_addresses: Optional[Union[str, List[str]]] = None,
        slicebuilder_port: int = DEFAULT_TORCH_TPU_SLICEBUILDER_PORT,
        master_addr: Optional[str] = None,
        local_rank: Optional[int] = None,
        master_port: Optional[int] = None,
        skip_mds_query: bool = False,
    ) -> Dict[str, str]:
        """Returns the PyTorch/TPU (torch_tpu) environment variables for this subslice.

        See :func:`get_torchtpu_env_vars` for details on address ordering and
        optional per-rank ``torch.distributed`` variables.

        Args:
            worker_id: Optional integer ID of the worker within the subslice
                (0-indexed), between 0 and num_hosts - 1. Defaults to 0 on a
                single-host subslice; when omitted on a multi-host subslice,
                ``TPU_WORKER_ID`` is not set (pass ``worker_id`` per bundle on
                multi-host subslices so ``TPU_WORKER_ID`` overrides the parent
                slice's worker rank).
            worker_hostnames: Optional comma-separated string or list of host IP
                addresses or DNS hostnames. If omitted, resolved from placement
                group bundles in this subslice.
            slicebuilder_addresses: Optional explicit comma-separated string or list
                of address:port strings for this subslice.
            slicebuilder_port: Base port number for slicebuilder addresses (defaults to 8471).
                Callers sharing a host across multi-device TorchTPU subslices
                should pass distinct ``slicebuilder_port`` values or
                worker-probed ``slicebuilder_addresses``.
            master_addr: Optional IP address or hostname of the rank-0 master node.
            local_rank: Optional 0-indexed device rank on the local host. When set,
                requires ``master_port`` and populates ``LOCAL_RANK``, ``RANK``,
                and ``WORLD_SIZE``.
            master_port: Optional TCP port for ``MASTER_PORT``.
            skip_mds_query: If True, sets ``TPU_SKIP_MDS_QUERY="1"``.

        Returns:
            A dictionary mapping PyTorch/TPU environment variables to their values.

        Raises:
            TypeError: If worker_id, slicebuilder_port, local_rank, or
                master_port is not an integer, or if skip_mds_query is not a
                bool.
            ValueError: If worker_id, local_rank, or any address or port
                argument is invalid.
            RuntimeError: If worker hostnames cannot be resolved.
        """
        if worker_hostnames is None and slicebuilder_addresses is None:
            worker_hostnames = self._resolve_placed_worker_addrs()

        env_vars = get_torchtpu_env_vars(
            topology=self._subslice_topology,
            worker_hostnames=worker_hostnames,
            worker_id=worker_id,
            slicebuilder_addresses=slicebuilder_addresses,
            slicebuilder_port=slicebuilder_port,
            master_addr=master_addr,
            tpu_resource_per_chip=self._tpu_resource_per_chip,
            accelerator_type=self._accelerator_version,
            local_rank=local_rank,
            master_port=master_port,
            skip_mds_query=skip_mds_query,
        )
        env_vars[GKE_TPU_TOPOLOGY_ENV_VAR] = self._subslice_topology
        return env_vars

    @DeveloperAPI(stability="alpha")
    def release_head_pgs(self) -> None:
        """Remove all internal head placement groups. Idempotent."""
        head_pgs = self._head_placement_groups
        self._head_placement_groups = []
        for pg in head_pgs:
            try:
                remove_placement_group(pg)
            except Exception:
                logger.exception(
                    "Failed to remove TPU head PG %s",
                    getattr(pg, "id", pg),
                )

    def _bundle_targets(self) -> List[Tuple[PlacementGroup, int, float]]:
        """Return ``(PlacementGroup, bundle_index, tpu_resources)`` for each bundle."""
        pg = self.placement_group
        if pg is None:
            raise RuntimeError("Underlying SubslicePlacementGroup has been shut down.")
        specs = pg.bundle_specs
        targets: List[Tuple[PlacementGroup, int, float]] = []
        for idx in range(pg.bundle_count):
            tpu_qty = float(specs[idx].get("TPU", 0)) if idx < len(specs) else 0.0
            targets.append((pg, idx, tpu_qty))
        return targets

    def wait_for_vfio_ready(
        self, timeout_s: float = DEFAULT_TPU_VFIO_READY_TIMEOUT_S
    ) -> None:
        """Wait for TPU VFIO device release on every bundle in the subslice.

        Schedules a lightweight task into each placement group bundle requesting
        the bundle's ``TPU`` resource (when present). Requesting the bundle's
        ``TPU`` resource ensures the Raylet waits for killed actors to release
        the bundle and sets ``TPU_VISIBLE_CHIPS`` to only this subslice's chips
        before probing ``/dev/vfio``.

        Args:
            timeout_s: Timeout in seconds passed to ``wait_for_tpu_vfio_ready()``
                on each bundle.
        """
        _wait_for_vfio_ready_on_bundles(self._bundle_targets(), timeout_s)

    def shutdown(self):
        """Remove the worker placement group and all head PGs. Idempotent."""
        if self._placement_group is not None:
            try:
                remove_placement_group(self._placement_group)
            except Exception:
                logger.exception(
                    "Failed to remove subslice placement group %s",
                    getattr(self._placement_group, "id", self._placement_group),
                )
            self._placement_group = None
        self.release_head_pgs()


def _build_slice_worker_to_node(
    nodes: List[Dict[str, Any]],
) -> Dict[Tuple[str, str], Any]:
    """Build a ``(slice_name, worker_id) → node`` lookup from live node dicts."""
    return {
        (
            node_labels.get(ray._raylet.RAY_NODE_TPU_SLICE_NAME_KEY),
            node_labels.get(ray._raylet.RAY_NODE_TPU_WORKER_ID_KEY),
        ): node
        for node in nodes
        if node.get("Alive")
        for node_labels in [node.get("Labels", {})]
        if node_labels.get(ray._raylet.RAY_NODE_TPU_SLICE_NAME_KEY)
        and node_labels.get(ray._raylet.RAY_NODE_TPU_WORKER_ID_KEY)
    }


def _slice_head_available(
    slice_nodes: List[Dict[str, Any]],
    avail: Dict[str, Dict[str, float]],
    head_resource: Optional[str],
) -> bool:
    """Return whether the slice's head resource on worker 0 is free.

    Chip idleness alone does not guarantee a slice is reservable: another
    reservation may hold the ``TPU-<pod_type>-head`` resource on worker 0
    while the chips read as free (e.g. between a head reservation and its
    worker-bundle placement, or a leaked head PG). Reserving such a slice
    would then block on the head and time out.

    Conservative: only returns ``False`` when the head resource is explicitly
    reported as unavailable, so an unknown/unreported head never causes a
    genuinely idle slice to be skipped.
    """
    if head_resource is None:
        return True
    for node in slice_nodes:
        if node.get("Labels", {}).get(ray._raylet.RAY_NODE_TPU_WORKER_ID_KEY) != "0":
            continue
        node_id = node["NodeID"]
        if node_id in avail and head_resource in node.get("Resources", {}):
            return avail[node_id].get(head_resource, 0) >= 1
        return True  # head resource not reported; cannot assess, don't reject
    return True  # no worker-0 node found; don't reject


def _find_undiscovered_idle_slice(
    parent_topologies: List[str],
    nodes: List[Dict[str, Any]],
    avail: Dict[str, Dict[str, float]],
    version: str,
    pg_reserved_tpus: Optional[Dict[str, Tuple[float, float]]] = None,
) -> Optional[Tuple[str, str]]:
    """Return ``(parent_topology, slice_name)`` for the first undiscovered
    (absent from cache), fully idle slice, scanning *parent_topologies*
    smallest-first; else ``None``.

    A slice is idle only when all its chips are free *and* its head resource
    on worker 0 is free, so the caller can pin discovery to a slice it can
    actually reserve rather than letting an untargeted reservation grab any
    slice's worker 0.

    Must run after :func:`_refresh_cache_from_kv` so the cache already
    reflects KV-persisted discovery results; otherwise an already-discovered slice may
    be re-discovered.
    """
    parent_set = set(parent_topologies)
    with _tpu_subslice_cache_lock:
        discovered = set(_tpu_subslice_cache)

    # Head resource name (TPU-<pod_type>-head) per parent topology, used to
    # confirm worker 0's head is free before targeting the slice.
    accelerator_type = "TPU-" + version.upper()
    head_resource_by_topo: Dict[str, Optional[str]] = {}
    for topo in parent_set:
        pod_type = infer_tpu_pod_type_from_topology(topo, accelerator_type)
        head_resource_by_topo[topo] = f"TPU-{pod_type}-head" if pod_type else None

    # Group alive nodes by (topology, slice_name).
    topo_slice_nodes: Dict[Tuple[str, str], List[Dict[str, Any]]] = {}
    for node in nodes:
        if not node.get("Alive"):
            continue
        nl = node.get("Labels", {})
        topo = nl.get(ray._raylet.RAY_NODE_TPU_TOPOLOGY_KEY)
        sname = nl.get(ray._raylet.RAY_NODE_TPU_SLICE_NAME_KEY)
        if topo in parent_set and sname:
            topo_slice_nodes.setdefault((topo, sname), []).append(node)

    for parent_topology in parent_topologies:
        for (topo, sname), sns in topo_slice_nodes.items():
            if topo != parent_topology or sname in discovered:
                continue
            idle = True
            for node in sns:
                total = node.get("Resources", {}).get("TPU", 0)
                node_id = node["NodeID"]
                # An omitted "TPU" key in Ray's sparse resource map means 0 available.
                avail_tpus = avail[node_id].get("TPU", 0) if node_id in avail else total
                if pg_reserved_tpus:
                    placed, pending = pg_reserved_tpus.get(node_id, (0.0, 0.0))
                    avail_tpus = min(avail_tpus, total - placed) - pending
                if avail_tpus < total:
                    idle = False
                    break
            if idle and _slice_head_available(
                sns, avail, head_resource_by_topo[parent_topology]
            ):
                return parent_topology, sname

    return None


def _find_available_cached_subslice(
    parent_topologies: List[str],
    subslice_topology: str,
    nodes: List[Dict[str, Any]],
    avail: Dict[str, Dict[str, float]],
    slice_worker_to_node: Dict[Tuple[str, str], Any],
    subslice_index: Optional[int] = None,
    pg_reserved_tpus: Optional[Dict[str, Tuple[float, float]]] = None,
) -> Optional[Tuple[List[str], int, str, str]]:
    """Return the first idle subslice across all cached slices of any valid
    parent topology, or ``None``.

    A pure read of the runtime cache (call :func:`_refresh_cache_from_kv`
    first). On success returns ``(worker_ids, subslice_index, slice_name,
    parent_topology)``.
    """
    for parent_topology in parent_topologies:
        for slice_name, worker_physical_ids in _collect_known_slices(
            parent_topology, nodes
        ):
            worker_ids, idx = _find_available_subslice(
                slice_name,
                parent_topology,
                subslice_topology,
                worker_physical_ids,
                avail,
                slice_worker_to_node,
                subslice_index,
                pg_reserved_tpus,
            )
            if worker_ids is not None:
                return worker_ids, idx, slice_name, parent_topology
    return None


def _build_subslice_pg(
    worker_ids: List[str],
    subslice_index: int,
    slice_name: str,
    subslice_topology: str,
    parent_topology: str,
    chips_per_vm: int,
    resources_per_bundle: Optional[Dict[str, float]],
    strategy: str,
    name: str,
    lifetime: Optional[str],
    accelerator_version: Optional[str] = None,
) -> SubslicePlacementGroup:
    """Create a Ray placement group for the selected subslice workers and
    return a :class:`SubslicePlacementGroup` handle.

    resources_per_bundle defaults to one bundle per host with ``CPU: 1`` and all
    of the subslice's logical TPU devices on that host.
    """
    # A subslice smaller than one host (e.g. 2x2 on an 8-chip v6e host) only
    # uses its own chips on that host.
    chips_per_host = min(chips_per_vm, get_num_chips_from_topology(subslice_topology))
    tpu_resource_per_chip = get_tpu_resource_per_chip()
    logical_devices_per_host = chips_per_host * tpu_resource_per_chip
    resources_per_bundle = {
        "CPU": 1,
        "TPU": logical_devices_per_host,
        **(resources_per_bundle or {}),
    }

    tpus_per_bundle = resources_per_bundle["TPU"]
    if tpus_per_bundle <= 0 or logical_devices_per_host % tpus_per_bundle != 0:
        raise ValueError(
            f"TPU resources per bundle ({tpus_per_bundle}) must be positive and "
            f"evenly divide the logical TPU devices per host ({logical_devices_per_host})."
        )
    bundles_per_host = int(logical_devices_per_host // tpus_per_bundle)

    bundle_label_selectors = [
        {
            ray._raylet.RAY_NODE_TPU_SLICE_NAME_KEY: slice_name,
            ray._raylet.RAY_NODE_TPU_WORKER_ID_KEY: wid,
        }
        for wid in worker_ids
        for _ in range(bundles_per_host)
    ]

    pg = placement_group(
        bundles=[resources_per_bundle.copy() for _ in bundle_label_selectors],
        strategy=strategy,
        name=name,
        lifetime=lifetime,
        bundle_label_selector=bundle_label_selectors,
    )

    return SubslicePlacementGroup(
        placement_group=pg,
        parent_topology=parent_topology,
        subslice_topology=subslice_topology,
        subslice_index=subslice_index,
        slice_name=slice_name,
        num_hosts=len(worker_ids),
        chips_per_host=chips_per_host,
        bundle_resources=resources_per_bundle,
        bundle_label_selectors=bundle_label_selectors,
        accelerator_version=accelerator_version,
        tpu_resource_per_chip=tpu_resource_per_chip,
        is_subhost=chips_per_host < chips_per_vm,
    )


def _resolve_chips_per_vm(
    user_chips_per_vm: Optional[int],
    parent_topology: str,
    version: str,
) -> int:
    """Resolve the effective chips-per-VM for a specific parent topology.

    ``chips_per_vm`` is a property of the parent slice's node type, which
    varies across topologies in a mixed cluster (e.g. v6e single-host 2x4 is
    8 chips/VM while multi-host 4x4 is 4 chips/VM). It must therefore be
    derived from the parent actually being discovered or scheduled, not from
    an arbitrary member of the candidate list. A caller override always wins.
    """
    if user_chips_per_vm is not None:
        return user_chips_per_vm
    return _get_default_chips_per_vm(parent_topology, version)


def _validate_and_resolve(
    subslice_topology: str,
    accelerator_version: str,
    chips_per_vm: Optional[int],
) -> Tuple[str, str, List[str], Optional[int]]:
    """Validate inputs and resolve cluster-dependent parameters, returning
    ``(version, subslice_topology, parent_topologies, chips_per_vm)``.

    Normalises and validates the topology strings and resolves all valid
    parent topologies from live cluster nodes. ``chips_per_vm`` is passed
    through unchanged (validated if given) rather than defaulted here,
    because its correct value depends on the specific parent topology later
    chosen for discovery or scheduling; see :func:`_resolve_chips_per_vm`.

    Raises ``ValueError`` on any validation failure or if no suitable parent
    topology is found in the cluster.
    """
    version = get_tpu_version_from_type(accelerator_version)
    subslice_topology = subslice_topology.strip().lower()

    # Validate the subslice topology string before touching the cluster.
    # Both checks raise ValueError; normalise to a single message format.
    try:
        _parse_topology_dims(subslice_topology)
    except ValueError:
        raise ValueError(
            f"Subslice topology '{subslice_topology}' is not valid for "
            f"accelerator version '{version}'."
        )
    if not TPUAcceleratorManager.is_valid_tpu_accelerator_topology(
        version, subslice_topology
    ):
        raise ValueError(
            f"Subslice topology '{subslice_topology}' is not valid for "
            f"accelerator version '{version}'."
        )

    if chips_per_vm is not None and chips_per_vm <= 0:
        raise ValueError("chips_per_vm must be positive.")

    # Resolve the parent topology from live cluster nodes.
    nodes = ray.nodes()
    parent_topologies = _find_valid_parent_topologies(subslice_topology, nodes)
    if not parent_topologies:
        cluster_topos = sorted(
            {
                topo
                for node in nodes
                if node.get("Alive")
                for topo in [
                    node.get("Labels", {}).get(ray._raylet.RAY_NODE_TPU_TOPOLOGY_KEY)
                ]
                if topo is not None
            }
        )
        msg = (
            f"No topology in the cluster can serve as a parent for subslice "
            f"'{subslice_topology}'. Alive TPU topologies found: "
            f"{cluster_topos or ['(none)']}"
        )
        # If the subslice topology itself is present but has no larger parent,
        # direct the user to the correct API.
        if subslice_topology in cluster_topos:
            msg += "  Use slice_placement_group() instead."
        raise ValueError(msg)

    return version, subslice_topology, parent_topologies, chips_per_vm


@PublicAPI(stability="alpha")
@client_mode_wrap
def subslice_placement_group(
    subslice_topology: str,
    accelerator_version: str,
    chips_per_vm: Optional[int] = None,
    resources_per_bundle: Optional[Dict[str, float]] = None,
    strategy: str = "SPREAD",
    name: str = "",
    lifetime: Optional[str] = None,
    head_reservation_timeout_s: Optional[
        float
    ] = DEFAULT_TPU_HEAD_RESERVATION_TIMEOUT_S,
    subslice_index: Optional[int] = None,
) -> SubslicePlacementGroup:
    """Asynchronously creates a PlacementGroup for a TPU subslice.

    A subslice placement group reserves a contiguous subset of workers within
    a larger TPU slice, enabling multiple workloads to share a physical slice
    while maintaining ICI topology alignment.

    On the first call for a given topology this function temporarily reserves
    a full parent slice to discover the physical chip layout, computes each
    worker's physical position, and releases unused workers. Subsequent calls
    reuse the cached data.

    Multi-host subslices claim whole hosts; sub-host subslices (such as
    ``"1x1"`` on a 4-chip host or ``"2x2"`` on an 8-chip host) can share a host
    as long as enough TPU chips remain available on that host.

    Args:
        subslice_topology: Desired subslice topology (e.g. ``"2x4"``).
        accelerator_version: TPU accelerator generation (e.g. ``"v6e"``).
        chips_per_vm: Optional override for chips per VM. Useful for
            ambiguous topologies like v6e 2x4 which can be 1 VM (8 chips)
            or 2 VMs (4 chips each).
        resources_per_bundle: Per-bundle resources. If omitted, "CPU" defaults to 1 and
            "TPU" defaults to the subslice's logical TPU devices on each host.
            For multiple actors per bundle, set "CPU" to at least the sum of the actors'
            CPUs in the bundle, use {"TPU": 1} for one actor per bundle, or set
            num_cpus=0 on the actors.
        strategy: Placement group strategy (default ``"SPREAD"``).
        name: Optional placement group name.
        lifetime: Placement group lifetime (``None`` or ``"detached"``).
        head_reservation_timeout_s: Maximum seconds to wait for TPU head
            placement groups. Defaults to
            ``DEFAULT_TPU_HEAD_RESERVATION_TIMEOUT_S``.
        subslice_index: Optional index of the subslice to select. If specified,
            only the subslice at this index within the physical slice will be
            considered. If that subslice is busy, the request will fail even if
            other subslices are idle.

    Returns:
        A :class:`SubslicePlacementGroup` handle.

    Raises:
        ValueError: If the subslice topology is invalid for the accelerator,
            or if no suitable parent topology is found in the cluster.
        RuntimeError: If all slices are occupied, or if TPU chip coordinate
            discovery fails (for example, JAX is not installed on the TPU workers).

    Examples:
        >>> import ray  # doctest: +SKIP_EXAMPLE
        >>> from ray.util.scheduling_strategies import PlacementGroupSchedulingStrategy
        >>> from ray.util.tpu import subslice_placement_group
        >>> sg = subslice_placement_group(
        ...     subslice_topology="2x4",
        ...     accelerator_version="v6e",
        ... )
        >>> ray.get(sg.placement_group.ready())
        >>> @ray.remote(num_cpus=0, resources={"TPU": 4})
        ... def train(world, rank):
        ...     ...
        >>> tasks = [
        ...     train.options(
        ...         scheduling_strategy=PlacementGroupSchedulingStrategy(
        ...             placement_group=sg.placement_group,
        ...             placement_group_bundle_index=i,
        ...         ),
        ...         runtime_env={"env_vars": sg.get_jax_env_vars(worker_id=i)},
        ...     ).remote(world=sg.num_hosts, rank=i)
        ...     for i in range(sg.num_hosts)
        ... ]
    """
    (
        version,
        subslice_topology,
        parent_topologies,
        user_chips_per_vm,
    ) = _validate_and_resolve(subslice_topology, accelerator_version, chips_per_vm)

    from ray._private.state import available_resources_per_node

    while True:
        nodes = ray.nodes()
        avail = available_resources_per_node()
        slice_worker_to_node = _build_slice_worker_to_node(nodes)
        pg_reserved_tpus = _get_pg_reserved_tpus_per_node(slice_worker_to_node)

        # Populate the runtime cache from KV first so both the cached-subslice
        # search and the undiscovered-parent check observe persisted slices.
        _refresh_cache_from_kv(parent_topologies, nodes)
        cached_subslice = _find_available_cached_subslice(
            parent_topologies,
            subslice_topology,
            nodes,
            avail,
            slice_worker_to_node,
            subslice_index,
            pg_reserved_tpus,
        )
        discoverable = _find_undiscovered_idle_slice(
            parent_topologies, nodes, avail, version, pg_reserved_tpus
        )

        if cached_subslice is None and discoverable is None:
            raise RuntimeError(
                f"No subslice of '{subslice_topology}' is schedulable across "
                f"any of the candidate parent topologies: {parent_topologies}."
            )

        if cached_subslice is not None:
            worker_ids, subslice_index, slice_name, parent_topology = cached_subslice
            # chips_per_vm depends on the parent's node type, so resolve it
            # against the selected worker's advertised TPU count when omitted.
            resolved_chips_per_vm = _resolve_chips_per_vm(
                user_chips_per_vm, parent_topology, version
            )
            if user_chips_per_vm is None and worker_ids:
                host_tpus = (
                    slice_worker_to_node.get((slice_name, worker_ids[0]), {})
                    .get("Resources", {})
                    .get("TPU", 0)
                )
                tpu_per_chip = get_tpu_resource_per_chip()
                if host_tpus > 0 and host_tpus % tpu_per_chip == 0:
                    resolved_chips_per_vm = int(host_tpus // tpu_per_chip)
            return _build_subslice_pg(
                worker_ids,
                subslice_index,
                slice_name,
                subslice_topology,
                parent_topology,
                resolved_chips_per_vm,
                resources_per_bundle,
                strategy,
                name,
                lifetime,
                accelerator_version=version,
            )

        # No idle cached subslice found — discover the layout of the specific
        # idle slice we found (pinned by name so the head reservation lands on
        # that fully-idle slice) and loop back to claim a subslice from the
        # newly populated cache. chips_per_vm must match the parent discovered.
        assert discoverable is not None  # guaranteed by the check above
        discoverable_parent, discoverable_slice_name = discoverable
        _discover_and_persist_subslices(
            discoverable_parent,
            version,
            _resolve_chips_per_vm(user_chips_per_vm, discoverable_parent, version),
            head_reservation_timeout_s,
            target_slice_name=discoverable_slice_name,
        )


def _wait_tpu_vfio_on_host(timeout_s: float) -> None:
    """Remote helper: wait for kernel VFIO release on the assigned TPU bundle."""
    still_busy = wait_for_tpu_vfio_ready(timeout_s=timeout_s)
    if still_busy:
        raise TimeoutError(
            f"Timed out after {timeout_s:.2f}s waiting for TPU VFIO devices "
            f"to be released: {still_busy}."
        )


_WAIT_TPU_VFIO_REMOTE_FN: Optional[Any] = None


def _get_wait_tpu_vfio_remote_fn() -> Any:
    """Lazily wrap ``_wait_tpu_vfio_on_host`` once to avoid import-time cycles."""
    global _WAIT_TPU_VFIO_REMOTE_FN
    if _WAIT_TPU_VFIO_REMOTE_FN is None:
        _WAIT_TPU_VFIO_REMOTE_FN = ray.remote(num_cpus=0)(_wait_tpu_vfio_on_host)
    return _WAIT_TPU_VFIO_REMOTE_FN


def _wait_for_vfio_ready_on_bundles(
    bundle_targets: Sequence[Tuple[PlacementGroup, int, float]],
    timeout_s: float,
) -> None:
    """Schedule VFIO readiness probes on each target bundle and cancel on error."""
    wait_task = _get_wait_tpu_vfio_remote_fn()
    refs = []
    try:
        for pg, bundle_idx, tpu_qty in bundle_targets:
            opts: Dict[str, Any] = {
                "scheduling_strategy": PlacementGroupSchedulingStrategy(
                    placement_group=pg,
                    placement_group_bundle_index=bundle_idx,
                ),
            }
            if tpu_qty > 0:
                opts["resources"] = {"TPU": tpu_qty}
            refs.append(wait_task.options(**opts).remote(timeout_s))
        if refs:
            ray.get(refs, timeout=max(0.0, timeout_s) + 15.0)
    except BaseException:
        for ref in refs:
            try:
                ray.cancel(ref, force=True)
            except Exception:
                pass
        raise


@PublicAPI(stability="alpha")
class SliceActorGroup:
    """Fate-shared gang actor group for a TPU slice or subslice.

    Manages a gang of Ray actors scheduled on a :class:`SlicePlacementGroup` or
    :class:`SubslicePlacementGroup`. When any actor in the gang fails, all
    sibling actors are torn down together (``ray.kill(..., no_restart=True)``),
    every bundle waits for kernel TPU VFIO teardown via
    ``wait_for_tpu_vfio_ready()`` so restarted actors do not hit ``EBUSY``, and
    a fresh gang is created via ``actor_factory``.

    In-place :meth:`restart` only recovers process crashes on a healthy slice.
    If the TPU host session daemon fails (for example, timing out on
    ``START_SESSION`` after a mid-startup kill even after ``/dev/vfio/*``
    drains), replace the underlying placement group instead of restarting in
    place.

    Example:
        .. code-block:: python

            with SliceActorGroup(spg, make_workers) as gang:
                for attempt in range(max_attempts):
                    try:
                        run_training(gang.actors)
                        break
                    except ray.exceptions.RayError:
                        if attempt == max_attempts - 1:
                            raise
                        gang.restart()

    Args:
        slice_pg: The :class:`SlicePlacementGroup` or
            :class:`SubslicePlacementGroup` hosting the actors.
        actor_factory: Callable ``(slice_pg) -> Sequence[ActorHandle]`` used to
            create the initial gang and to recreate the gang on :meth:`restart`.
        slice_index: Optional zero-based slice index when ``slice_pg`` is a
            :class:`SlicePlacementGroup`. When set, :meth:`wait_for_vfio_ready`
            scopes bundle probes to that slice only (useful when running
            independent actor gangs on separate slices of a multi-slice
            placement group); ``actor_factory`` must target the same slice.
            ``None`` (default) keeps all-slice fate-sharing.
        vfio_ready_timeout_s: Timeout in seconds passed to
            ``wait_for_tpu_vfio_ready()`` on each bundle during :meth:`restart`.
    """

    def __init__(
        self,
        slice_pg: Union[SlicePlacementGroup, SubslicePlacementGroup],
        actor_factory: Callable[
            [Union[SlicePlacementGroup, SubslicePlacementGroup]], Sequence[Any]
        ],
        *,
        slice_index: Optional[int] = None,
        vfio_ready_timeout_s: float = DEFAULT_TPU_VFIO_READY_TIMEOUT_S,
    ):
        if not isinstance(slice_pg, (SlicePlacementGroup, SubslicePlacementGroup)):
            raise TypeError(
                "slice_pg must be a SlicePlacementGroup or SubslicePlacementGroup, "
                f"got {type(slice_pg).__name__!r}."
            )
        if slice_index is not None:
            if isinstance(slice_pg, SubslicePlacementGroup):
                raise ValueError(
                    "slice_index is not supported for SubslicePlacementGroup."
                )
            if not (0 <= slice_index < slice_pg.num_slices):
                raise ValueError(
                    f"slice_index {slice_index} is out of range for "
                    f"{slice_pg.num_slices} slice(s)."
                )
        self._slice_pg = slice_pg
        self._actor_factory = actor_factory
        self._slice_index = slice_index
        self._vfio_ready_timeout_s = vfio_ready_timeout_s
        self._restart_count = 0
        self._closed = False
        self._killed_actors: List[Any] = []
        self._actors: List[Any] = list(actor_factory(slice_pg))

    @property
    def actors(self) -> List[Any]:
        """Current list of actor handles in the gang."""
        return list(self._actors)

    @property
    def slice_pg(self) -> Union[SlicePlacementGroup, SubslicePlacementGroup]:
        """Underlying TPU slice or subslice placement group."""
        return self._slice_pg

    @property
    def restart_count(self) -> int:
        """Number of times this gang has been restarted."""
        return self._restart_count

    def kill_all(self) -> None:
        """Force-kill all actors in the gang with ``no_restart=True``."""
        actors = self._actors
        self._actors = []
        if actors:
            # Retain handles until the next non-empty kill so Python GC does
            # not trigger out-of-scope graceful destruction ahead of the async
            # force-kill RPC.
            self._killed_actors = actors
        for actor in actors:
            try:
                ray.kill(actor, no_restart=True)
            except Exception:
                logger.debug(
                    "Ignoring error while killing gang actor %s",
                    actor,
                    exc_info=True,
                )

    def wait_for_vfio_ready(self, timeout_s: Optional[float] = None) -> None:
        """Wait for TPU VFIO device release on every bundle in the slice.

        Delegates to :meth:`SlicePlacementGroup.wait_for_vfio_ready` or
        :meth:`SubslicePlacementGroup.wait_for_vfio_ready`.

        Args:
            timeout_s: Optional timeout in seconds passed to
                ``wait_for_tpu_vfio_ready()`` on each bundle. Defaults to the
                ``vfio_ready_timeout_s`` configured on this group.
        """
        resolved_timeout = (
            self._vfio_ready_timeout_s if timeout_s is None else timeout_s
        )
        if isinstance(self._slice_pg, SlicePlacementGroup):
            self._slice_pg.wait_for_vfio_ready(
                timeout_s=resolved_timeout, slice_index=self._slice_index
            )
        else:
            self._slice_pg.wait_for_vfio_ready(timeout_s=resolved_timeout)

    def restart(self, *, vfio_ready_timeout_s: Optional[float] = None) -> List[Any]:
        """Tear down all actors, wait for VFIO release on every bundle, and recreate.

        In-place restart only recovers process crashes on a healthy slice;
        host session daemon failures (such as ``START_SESSION`` timeouts)
        require replacing the underlying placement group.

        Args:
            vfio_ready_timeout_s: Optional timeout in seconds passed to
                :meth:`wait_for_vfio_ready`. Defaults to the group's configured
                ``vfio_ready_timeout_s``.

        Returns:
            The newly created list of actor handles.
        """
        if self._closed:
            raise RuntimeError("Cannot restart a shut-down SliceActorGroup.")
        self.kill_all()
        self.wait_for_vfio_ready(timeout_s=vfio_ready_timeout_s)
        self._actors = list(self._actor_factory(self._slice_pg))
        self._restart_count += 1
        return list(self._actors)

    def shutdown(self) -> None:
        """Tear down all actors in the gang. Idempotent."""
        self._closed = True
        self.kill_all()

    def __enter__(self) -> "SliceActorGroup":
        return self

    def __exit__(self, exc_type, exc_val, exc_tb) -> None:
        self.shutdown()
