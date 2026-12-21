from typing import Mapping, Optional

from ray._raylet import GcsClient, NodeID

# Query parameter of the GCS health check endpoints. When it is true, the check
# also fails while the GCS is a passive standby, so that it can back a readiness
# probe. Without it, the check only covers liveness.
REQUIRE_LEADER_QUERY_PARAM = "require_leader"

_TRUE_VALUES = ("1", "true")
_FALSE_VALUES = ("0", "false")


def parse_require_leader(query: Mapping[str, str]) -> bool:
    """Parse the `require_leader` query parameter of a health check request.

    Args:
        query: The query parameters of the request.

    Returns:
        Whether the health check must also require the GCS to be the leader.

    Raises:
        ValueError: If the parameter is set to something other than a boolean.
    """
    value = query.get(REQUIRE_LEADER_QUERY_PARAM)
    if value is None:
        return False
    normalized = value.strip().lower()
    if normalized in _TRUE_VALUES:
        return True
    if normalized in _FALSE_VALUES:
        return False
    raise ValueError(
        f"Invalid value {value!r} for query parameter "
        f"'{REQUIRE_LEADER_QUERY_PARAM}'. Expected one of "
        f"{_TRUE_VALUES + _FALSE_VALUES}."
    )


class HealthChecker:
    def __init__(self, gcs_client: GcsClient, local_node_id: Optional[NodeID] = None):
        self._gcs_client = gcs_client
        self._local_node_id = local_node_id

    async def check_local_raylet_liveness(self) -> bool:
        if self._local_node_id is None:
            return False
        liveness = await self._gcs_client.async_check_alive([self._local_node_id], 0.1)
        return liveness[0]

    async def check_gcs_liveness(self) -> bool:
        await self._gcs_client.async_check_alive([], 0.1)
        return True

    async def check_gcs_leadership(self) -> bool:
        """Check that the GCS is alive and is the active leader.

        Always true for a live GCS when GCS leader election is disabled.

        Returns:
            True if the GCS is the leader, False if it is a passive standby.
            Raises if the GCS is unreachable, like check_gcs_liveness().
        """
        # The CheckAlive reply carries the leadership status, which the client
        # caches. The status read below is the one this reply reported, not a
        # stale one, because a failed CheckAlive raises instead.
        await self._gcs_client.async_check_alive([], 0.1)
        return self._gcs_client.is_gcs_leader_local()
