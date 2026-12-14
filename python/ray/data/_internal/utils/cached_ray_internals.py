from typing import Dict, Optional, Tuple

import ray
import ray._private.internal_api
import ray._private.state
from ray.data._internal.execution.interfaces.common import NodeIdStr
from ray.data._internal.execution.node_trackers.actor_location import (
    get_or_create_actor_location_tracker,
)
from ray.data._internal.utils.cache import timed_cache


@timed_cache(ttl=1)
def get_local_ongoing_lineage_reconstruction_tasks():
    # ResourceManager.update_usages() calls extra_resource_usage() on map
    # operators. Unit tests exercise that path without ray.init(); lineage
    # reconstruction can only exist with a live worker, so treat offline as empty.
    if not ray.is_initialized():
        return []
    return ray._private.internal_api.get_local_ongoing_lineage_reconstruction_tasks()


@timed_cache(ttl=1)
def get_draining_nodes() -> Dict[str, int]:
    """Map draining node IDs (hex strings) to deadline timestamps in ms."""
    return ray._private.state.state.get_draining_nodes()


@timed_cache(ttl=1)
def get_actor_locations(logical_actor_ids: Tuple[str, ...]) -> Dict[str, str]:
    """Get the actor locations from logical actor ids.
    NOTE: This function is not thread-safe"""
    if not logical_actor_ids:
        return {}
    return ray.get(
        get_or_create_actor_location_tracker().get_actor_locations.remote(
            logical_actor_ids
        )
    )


# Node sizes change only as nodes join or leave.
@timed_cache(ttl=10)
def get_max_single_node_memory() -> Optional[int]:
    """Largest ``memory`` capacity of any single node, or ``None`` if it can't be
    determined. A task or actor asking for more never schedules.
    """
    try:
        per_node_resources = ray._private.state.total_resources_per_node()
    except Exception:
        return None

    max_node_memory = max(
        (res.get("memory", 0) for res in per_node_resources.values()),
        default=0,
    )
    return int(max_node_memory) if max_node_memory > 0 else None


@timed_cache(ttl=5)
def get_alive_node_labels() -> Dict[NodeIdStr, Dict[str, str]]:
    """Node labels (``ray.nodes()[...]["Labels"]``) per alive node, keyed by
    node id. Resolves label-selector eligibility for actor placement."""
    node_labels: Dict[NodeIdStr, Dict[str, str]] = {}
    for node_info in ray.nodes():
        if not node_info["alive"]:
            continue
        node_labels[node_info["NodeID"]] = node_info.get("Labels") or {}
    return node_labels
