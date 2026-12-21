import functools
from enum import Enum
from typing import Any, Dict, Mapping, Set

from ray.serve import metrics
from ray.serve._private.common import DeploymentID
from ray.util import metrics as util_metrics


class TokenizationBypassOutcome(str, Enum):
    SUCCESS = "success"
    SEND_FAILED = "send_failed"
    MISS = "miss"
    INVALID = "invalid"


@functools.cache
def _tokenization_bypass_counter() -> metrics.Counter:
    counter = metrics.Counter(
        "serve_llm_tokenization_bypass_requests",
        description="Requests forwarding prompt tokens to skip engine tokenization.",
        tag_keys=("outcome",),
    )
    # Export every outcome at 0 so rate() counts its first event.
    for outcome in TokenizationBypassOutcome:
        counter._record(0, tags={"outcome": outcome.value})
    return counter


def init_tokenization_bypass_counter() -> None:
    """Call at replica startup, before any request records an outcome."""
    _tokenization_bypass_counter()


def record_tokenization_bypass(outcome: TokenizationBypassOutcome) -> None:
    _tokenization_bypass_counter().inc(tags={"outcome": outcome.value})


# The KV router's load gauges are tagged with the LLMServer replica they
# describe, not the router replica that records them, like Serve's router
# metrics. So they use ray.util.metrics, which leaves these tags to the caller.
_REPLICA_LOAD_TAG_KEYS = ("deployment", "replica", "application")

# Selection service load field -> (gauge name, description).
_REPLICA_LOAD_GAUGES = {
    "potential_prefill_tokens": (
        "serve_llm_kv_router_queued_prefill_tokens",
        "Uncached prompt tokens of the requests booked on an LLMServer replica "
        "that haven't finished prefill, as the KV router sees them.",
    ),
    "potential_decode_blocks": (
        "serve_llm_kv_router_decode_blocks",
        "Prompt KV blocks of the requests booked on an LLMServer replica, as "
        "the KV router sees them.",
    ),
    "active_requests": (
        "serve_llm_kv_router_active_requests",
        "Requests booked on an LLMServer replica, as the KV router sees them.",
    ),
}


@functools.cache
def _replica_load_gauges() -> Dict[str, util_metrics.Gauge]:
    return {
        field: util_metrics.Gauge(
            name, description=description, tag_keys=_REPLICA_LOAD_TAG_KEYS
        )
        for field, (name, description) in _REPLICA_LOAD_GAUGES.items()
    }


class ReplicaLoadMetrics:
    """Exports a KV tracker's view of the load on its deployment's replicas."""

    def __init__(self, deployment_id: DeploymentID):
        self._deployment_id = deployment_id
        self._replicas: Set[str] = set()

    def _tags(self, replica: str) -> Dict[str, str]:
        return {
            "deployment": self._deployment_id.name,
            "replica": replica,
            "application": self._deployment_id.app_name,
        }

    def record(self, loads: Mapping[str, Mapping[str, Any]]) -> None:
        """Set the load gauges of every replica in ``loads``, which maps a
        replica's unique id to its selection service load."""
        gauges = _replica_load_gauges()
        # A gauge keeps its last value, so zero the replicas that are gone.
        for replica in self._replicas - loads.keys():
            for gauge in gauges.values():
                gauge.set(0, tags=self._tags(replica))
        for replica, load in loads.items():
            for field, gauge in gauges.items():
                gauge.set(load[field], tags=self._tags(replica))
        self._replicas = set(loads)
