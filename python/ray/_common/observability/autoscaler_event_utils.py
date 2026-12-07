from collections import OrderedDict
from typing import Dict, List, Optional, Tuple

from ray.core.generated.instance_manager_pb2 import TerminationRequest

TERMINATION_CAUSE_REASON_MAP = {
    TerminationRequest.Cause.OUTDATED: "outdated",
    TerminationRequest.Cause.MAX_NUM_NODES: "max number of worker nodes reached",
    TerminationRequest.Cause.MAX_NUM_NODE_PER_TYPE: (
        "max number of worker nodes per type reached"
    ),
    TerminationRequest.Cause.IDLE: "idle",
}


def _format_label_selectors(label_selectors: List[List[Dict]]) -> str:
    """Format label selectors as ``[k1 IN [v1]; k2 ...] or [...]``.

    Each selector is a list of constraints that must all hold. Multiple
    selectors are fallback options, so they are joined with "or".
    """
    selector_strs = []
    for selector in label_selectors:
        constraint_strs = [
            f"{constraint['label_key']} {constraint['operator']} "
            f"[{','.join(constraint['values'])}]"
            for constraint in selector
        ]
        if constraint_strs:
            selector_strs.append("[" + "; ".join(constraint_strs) + "]")
    return " or ".join(selector_strs)


def _format_resource_bundles(bundles: List[Dict]) -> str:
    """Format resource bundle dicts as ``{resources}*count, ...``, with each
    bundle's label selectors appended when present."""
    bundle_strs = []
    for bundle in bundles:
        bundle_str = (
            f"{bundle['resources']}*{bundle['count']}"
            if "count" in bundle
            else str(bundle["resources"])
        )
        label_selectors_str = _format_label_selectors(bundle.get("label_selectors", []))
        if label_selectors_str:
            bundle_str += f" with label selectors: {label_selectors_str}"
        bundle_strs.append(bundle_str)
    return ", ".join(bundle_strs)


def build_autoscaler_scheduling_update_rows(
    *,
    cluster_resources: Dict[str, float],
    launch_actions: Optional[List[Dict]] = None,
    terminate_actions: Optional[List[Dict]] = None,
    infeasible_resource_requests: Optional[List[Dict]] = None,
    infeasible_gang_resource_requests: Optional[List[Dict]] = None,
    infeasible_cluster_resource_constraints: Optional[List[Dict]] = None,
) -> List[Dict[str, str]]:
    """Build human-readable dashboard rows from a scaling decision payload.

    Used by both the autoscaler event logger (legacy export-event path) and the
    dashboard event storage (ONE-event rendering path).
    """
    rows = []

    if launch_actions:
        for launch_action in launch_actions:
            rows.append(
                {
                    "severity": "INFO",
                    "log_to_logger": True,
                    "message": (
                        "Adding "
                        f"{launch_action['count']} node(s) of type "
                        f"{launch_action['ray_node_type_name']}."
                    ),
                }
            )

    if terminate_actions:
        for terminate_action in terminate_actions:
            cause = terminate_action["cause"]
            cause_reason = TERMINATION_CAUSE_REASON_MAP.get(cause, "unknown")
            rows.append(
                {
                    "severity": "INFO",
                    "log_to_logger": True,
                    "message": (
                        "Removing "
                        f"{terminate_action['count']} nodes of type "
                        f"{terminate_action['ray_node_type_name']} ({cause_reason})."
                    ),
                }
            )

    if launch_actions or terminate_actions:
        num_cpus = cluster_resources.get("CPU", 0)
        resize_message = f"Resized to {int(num_cpus)} CPUs"
        if "GPU" in cluster_resources:
            resize_message += f", {int(cluster_resources['GPU'])} GPUs"
        if "TPU" in cluster_resources:
            resize_message += f", {int(cluster_resources['TPU'])} TPUs"
        rows.append({"severity": "INFO", "message": f"{resize_message}."})
        rows.append(
            {
                "severity": "DEBUG",
                "message": (f"Current cluster resources: {dict(cluster_resources)}."),
            }
        )

    if infeasible_resource_requests:
        log_str = (
            "No available node types can fulfill resource requests "
            + _format_resource_bundles(infeasible_resource_requests)
            + ". Add suitable node types to this cluster to resolve this issue."
        )
        rows.append({"severity": "WARNING", "message": log_str})

    if infeasible_gang_resource_requests:
        for gang_request in infeasible_gang_resource_requests:
            # Multiple bundle selectors are fallback options.
            log_str = (
                "No available node types can fulfill "
                f"placement group requests (detail={gang_request['details']}): "
                + " or ".join(
                    _format_resource_bundles(bundles)
                    for bundles in gang_request["bundle_selectors"]
                )
            )
            log_str += (
                ". Add suitable node types to this cluster to resolve this issue."
            )
            rows.append({"severity": "WARNING", "message": log_str})

    if infeasible_cluster_resource_constraints:
        for infeasible_constraint in infeasible_cluster_resource_constraints:
            log_str = "No available node types can fulfill cluster constraint: "
            resource_requests = infeasible_constraint["resource_requests"]
            for idx, request in enumerate(resource_requests):
                log_str += f"{request['request']}*{request['count']}"
                if idx < len(resource_requests) - 1:
                    log_str += ", "

            log_str += (
                ". Add suitable node types to this cluster to resolve this issue."
            )
            rows.append({"severity": "WARNING", "message": log_str})

    return rows


def _label_selectors_key(label_selectors: List[List[Dict]]) -> Tuple:
    return tuple(
        tuple(
            (
                constraint["label_key"],
                constraint["operator"],
                tuple(constraint["values"]),
            )
            for constraint in selector
        )
        for selector in label_selectors
    )


def group_resource_bundle_dicts(bundles: list[dict]) -> list[dict]:
    """Group resource bundle dicts by (resources, label_selectors), summing counts.

    Each bundle dict is expected to have:
      - "resources": dict[str, float]
      - "label_selectors": list[list[dict]] (optional). Each inner list is one
        selector: label constraint dicts with "label_key", "operator" and
        "values" keys that must all hold. Multiple selectors are fallback options.
      - "count": int (optional, defaults to 1; 0 is treated as 1 for backward compat)

    Returns a list of grouped dicts with "resources", "count", and optionally
    "label_selectors".
    """
    grouped: "OrderedDict[tuple, dict]" = OrderedDict()
    for bundle in bundles:
        resources = bundle.get("resources", {})
        label_selectors = bundle.get("label_selectors", [])
        count = bundle.get("count", 1) or 1  # treat 0 as 1

        bundle_key = (
            tuple(sorted(resources.items())),
            _label_selectors_key(label_selectors),
        )
        if bundle_key not in grouped:
            grouped[bundle_key] = {
                "resources": resources,
                "count": 0,
            }
            if label_selectors:
                grouped[bundle_key]["label_selectors"] = label_selectors
        grouped[bundle_key]["count"] += count
    return list(grouped.values())
