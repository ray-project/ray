import logging
from typing import Dict, Optional

import ray
from ray.data._internal.cluster_autoscaler.base_autoscaling_coordinator import (
    ReservedResources,
    ReservedResourcesBreakdown,
)
from ray.train.v2._internal.execution.scaling_policy import (
    NoopDecision,
    ResizeDecision,
    ScalingDecision,
    ScalingPolicy,
)
from ray.train.v2._internal.execution.scaling_policy.autoscaling_coordinator_client import (  # noqa: E501
    AUTOSCALING_REQUESTS_GET_TIMEOUT_S,
)
from ray.train.v2._internal.execution.worker_group import (
    WorkerGroupPollStatus,
    WorkerGroupState,
)
from ray.train.v2._internal.util import time_monotonic
from ray.train.v2.api.config import ScalingConfig

logger = logging.getLogger(__name__)


def _to_resource_units(amount: float) -> int:
    """Convert a resource amount to the scheduler's fixed-point units."""
    return round(amount * ray._raylet.RESOURCE_UNIT_SCALING)


def _get_free_resources_per_node() -> Optional[Dict[str, Dict[str, float]]]:
    """Return the resources that are currently unused on each live node, or None if
    they can't be read."""
    from ray._private.state import available_resources_per_node

    try:
        return available_resources_per_node()
    except Exception:
        logger.warning(
            "Failed to get the free resources of the cluster's nodes. "
            "Deciding on the reserved resources only.",
            exc_info=True,
        )
        return None


def _limit_to_free_resources(
    reserved_resources: ReservedResources,
    free_resources: Dict[str, Dict[str, float]],
) -> ReservedResources:
    """Limit each node's reserved resources to what is unused on that node.

    Ray can report a negative amount of unused resources, for example when tasks
    that were blocked resume and use more than the node has. Count it as zero, so
    it doesn't take workers away from other nodes.
    """
    return {
        node_id: {
            resource: min(
                amount,
                max(0.0, free_resources.get(node_id, {}).get(resource, 0.0)),
            )
            for resource, amount in resources.items()
        }
        for node_id, resources in reserved_resources.items()
    }


class ElasticScalingPolicy(ScalingPolicy):

    # Minimum interval in seconds between querying the AutoscalingCoordinator for reserved resources.
    GET_RESERVED_RESOURCES_INTERVAL_S = 1
    # Minimum interval in seconds between logging warnings about insufficient workers.
    INSUFFICIENT_WORKERS_WARNING_INTERVAL_S = 30

    def __init__(self, scaling_config: ScalingConfig):
        super().__init__(scaling_config)

        self._latest_monitor_time = float("-inf")
        self._latest_insufficient_workers_warning_time = float("-inf")
        self._latest_reserved_resources_query_time = float("-inf")
        self._latest_reserved_resources: Optional[ReservedResources] = None
        self._latest_free_resources_query_time = float("-inf")
        self._latest_free_resources: Optional[Dict[str, Dict[str, float]]] = None

    def _get_num_workers_for_resource_request(self) -> int:
        return self.scaling_config.max_workers

    def _count_possible_workers(self, reserved_resources: ReservedResources) -> int:
        """Count the number of workers that can be started/restarted with the given
        the list of node resources. The returned number is capped at the maximum
        number of workers.

        For GPUs, this divides raw reserved resources by per-worker requirements.
        For TPUs, an additional check ensures workers align with physically intact
        TPU slices (see ``_get_strict_tpu_worker_count``).

        Args:
            reserved_resources: Per-node reserved resources from the AutoscalingCoordinator.

        Returns:
            The number of workers that can be started/restarted with the current resources.
        """
        single_worker_resources = self.scaling_config._resources_per_worker_not_none
        total_num_workers = 0

        # If workers require no resources, we can run as many as we want.
        if sum(single_worker_resources.values()) == 0:
            return self.scaling_config.max_workers

        for resources in reserved_resources.values():
            # Divide in fixed-point units: in floats, 1 // 0.1 == 9.0.
            num_workers = min(
                [
                    _to_resource_units(resources.get(resource, 0.0))
                    // max(_to_resource_units(single_worker_resources[resource]), 1)
                    for resource in single_worker_resources
                    if single_worker_resources[resource] > 0
                ]
            )
            total_num_workers += num_workers

        total_num_workers = min(int(total_num_workers), self.scaling_config.max_workers)

        # Multi-host TPUs are scheduled atomically in interconnected slices defined by a topology.
        if (
            self.scaling_config.use_tpu
            and self.scaling_config.topology
            and self.scaling_config.accelerator_type
        ):
            total_num_workers = self._get_strict_tpu_worker_count(
                total_num_workers=total_num_workers,
            )

        return total_num_workers

    def _get_strict_tpu_worker_count(self, total_num_workers: int) -> int:
        """Calculate the number of workers that can run on intact TPU slices.

        The Autoscaler's reserved resources might overestimate the number of
        schedulable TPU workers because it counts raw resources. TPUs require
        atomic, interconnected slices. This function checks the cluster for
        physically intact slices to prevent scaling onto fractional/broken
        topologies.

        The worker count is: min(resource_based_slices, intact_slices) *
        workers_per_slice, where resource_based_slices =
        total_num_workers // workers_per_slice.

        Args:
            total_num_workers: The initial estimate of workers based on raw
                reserved resources.

        Returns:
            The number of workers aligned to fully intact TPU slices.
        """
        from ray.util.tpu import get_num_tpu_slices, get_tpu_worker_resources

        single_worker_resources = self.scaling_config._resources_per_worker_not_none

        try:
            workers_per_slice, _ = get_tpu_worker_resources(
                topology=self.scaling_config.topology,
                accelerator_type=self.scaling_config.accelerator_type,
                resources_per_worker=single_worker_resources,
                num_slices=1,
            )

            if workers_per_slice == 0:
                # A single worker requires more resources than exist in a
                # full slice — impossible scheduling configuration for TPU.
                return 0

            num_slices_from_resources = total_num_workers // workers_per_slice

            if num_slices_from_resources > 0:
                try:
                    num_intact_slices = get_num_tpu_slices(
                        topology=self.scaling_config.topology,
                        accelerator_type=self.scaling_config.accelerator_type,
                    )
                    num_slices_from_resources = min(
                        num_slices_from_resources, num_intact_slices
                    )
                except Exception as e:
                    logger.warning(
                        f"Failed to check cluster state for intact TPU slices: {e}"
                    )

            return num_slices_from_resources * workers_per_slice

        except Exception as e:
            logger.warning(
                f"Could not calculate TPU slice boundaries for elastic scaling: {e}. "
                "Worker counts may not align with TPU topology."
            )

        return 0

    def _effective_min_workers(self) -> int:
        # A worker group needs at least one worker, even when min_workers is 0.
        return max(self.scaling_config.min_workers, 1)

    def _get_resize_decision(self, num_workers: int) -> ResizeDecision:
        return ResizeDecision(
            num_workers=num_workers,
            resources_per_worker=self.scaling_config._resources_per_worker_not_none,
        )

    def make_decision_for_non_running_worker_group(self) -> ScalingDecision:
        self._maybe_send_resource_request()

        reserved_resources = self._get_reserved_resources()
        if reserved_resources is None:
            return NoopDecision()

        # The AutoscalingCoordinator reserves from the nodes' total resources, so
        # it counts resources that other actors, tasks or placement groups use.
        # No worker group of this run is alive here, so what is unused on the
        # nodes is what the workers can get.
        free_resources = self._get_free_resources()
        if free_resources is not None:
            reserved_resources = _limit_to_free_resources(
                reserved_resources, free_resources
            )

        num_workers = self._count_possible_workers(reserved_resources)
        min_workers = self._effective_min_workers()

        if num_workers < min_workers:
            now = time_monotonic()
            # Only log this warning periodically to avoid spamming logs
            if (
                now - self._latest_insufficient_workers_warning_time
                >= self.INSUFFICIENT_WORKERS_WARNING_INTERVAL_S
            ):
                logger.info(
                    f"Detected ready resources for {num_workers} workers "
                    "in the cluster. "
                    "Deciding NOT to start/restart training due to the number of workers "
                    f"falling below the minimum of {min_workers} "
                    f"(configured min_workers={self.scaling_config.min_workers})."
                )
                self._latest_insufficient_workers_warning_time = now
            return NoopDecision()

        logger.info(
            f"Detected ready resources for {num_workers} workers "
            "in the cluster. "
            "Deciding to start/restart training with this worker group size."
        )
        return self._get_resize_decision(num_workers)

    def make_decision_for_running_worker_group(
        self,
        worker_group_state: WorkerGroupState,
        worker_group_status: WorkerGroupPollStatus,
    ) -> ScalingDecision:
        self._maybe_send_resource_request()

        # Ensure that we don't make resizing decisions too frequently.
        # The latest restart time and the latest monitor time (whichever is later)
        # determine the time of the next resize consideration.
        latest_consideration_time = max(
            worker_group_state.start_time, self._latest_monitor_time
        )

        now = time_monotonic()
        time_since_latest_consideration = now - latest_consideration_time
        if (
            time_since_latest_consideration
            < self.scaling_config.elastic_resize_monitor_interval_s
        ):
            logger.debug(
                "Skipping resize decision due to the latest resizing consideration "
                "happening too recently: "
                "%.2f seconds < ScalingConfig(elastic_resize_monitor_interval_s=%.2f seconds).",
                time_since_latest_consideration,
                self.scaling_config.elastic_resize_monitor_interval_s,
            )
            return NoopDecision()

        self._latest_monitor_time = now

        reserved_resources = self._get_reserved_resources()
        if reserved_resources is None:
            return NoopDecision()

        num_workers = self._count_possible_workers(reserved_resources)

        if num_workers == worker_group_state.num_workers:
            logger.info(
                "Did not detect any changes in the cluster resources. "
                "Training will continue with the same worker group size "
                f"({num_workers})."
            )
            return NoopDecision()
        elif num_workers < self._effective_min_workers():
            # This covers an edge case where reserved resources decrease to less
            # than the minimum number of workers.
            # This situation is rare, since cluster downsizing typically involves
            # worker failures. However, this check is still useful to fully
            # avoid entering an invalid state with fewer workers than the minimum.
            return NoopDecision()

        logger.info(
            "Detected changes in the cluster resources. "
            "Deciding to resize the worker group from "
            f"{worker_group_state.num_workers} -> {num_workers} workers."
        )
        return self._get_resize_decision(num_workers)

    # ---------------------------------------------------
    # Methods for interacting with AutoscalingCoordinator
    # ---------------------------------------------------

    def _get_free_resources(self) -> Optional[Dict[str, Dict[str, float]]]:
        """Get the unused resources of each node. Return None if they can't be read.
        Queried at most every GET_RESERVED_RESOURCES_INTERVAL_S."""
        now = time_monotonic()
        if (
            now - self._latest_free_resources_query_time
            >= self.GET_RESERVED_RESOURCES_INTERVAL_S
        ):
            self._latest_free_resources = _get_free_resources_per_node()
            self._latest_free_resources_query_time = time_monotonic()
        return self._latest_free_resources

    def _get_reserved_resources(self) -> Optional[ReservedResources]:
        """Get reserved resources from AutoscalingCoordinator.
        Return None if there is an error."""
        now = time_monotonic()
        time_since_last_call = now - self._latest_reserved_resources_query_time

        if time_since_last_call < self.GET_RESERVED_RESOURCES_INTERVAL_S:
            return self._latest_reserved_resources

        total_reserved_resources = None
        try:
            pg_and_non_pg_reserved_resources: ReservedResourcesBreakdown = ray.get(
                self._autoscaling_coordinator.get_reserved_resources.remote(
                    self._requester_id
                ),
                timeout=AUTOSCALING_REQUESTS_GET_TIMEOUT_S,
            )
            # Workers fit in placement-group bundles and packed ones alike.
            total_reserved_resources = pg_and_non_pg_reserved_resources.per_node_total()
        except Exception:
            msg = (
                f"Failed to get reserved resources for {self._requester_id}."
                " Will not resize the worker group."
                " If this only happens transiently during network partition or"
                " CPU being overloaded, it's safe to ignore this error."
                " If this error persists, file a GitHub issue."
            )
            logger.warning(msg, exc_info=True)
        finally:
            self._latest_reserved_resources_query_time = time_monotonic()
            self._latest_reserved_resources = total_reserved_resources

        return self._latest_reserved_resources
