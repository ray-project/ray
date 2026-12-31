import logging
import random
from typing import Dict, List, Optional

from ray.llm._internal.serve.core.configs.llm_config import LLMConfig
from ray.llm._internal.serve.routing_policies.kv_aware.constants import (
    DEFAULT_SESSION_AFFINITY_TTL_S,
    REQUEST_TOKEN_IDS_KWARG,
)
from ray.llm._internal.serve.routing_policies.kv_aware.kv_token_tracker import (
    get_kv_token_tracker,
    get_worker_id,
)
from ray.serve._private.common import ReplicaID
from ray.serve._private.constants import SERVE_LOGGER_NAME
from ray.serve._private.request_router.common import PendingRequest
from ray.serve._private.request_router.replica_wrapper import RunningReplica
from ray.serve._private.request_router.request_router import (
    MultiplexMixin,
    RequestRouter,
)
from ray.serve.config import RequestRouterConfig

logger = logging.getLogger(SERVE_LOGGER_NAME)


def _get_expected_output_tokens(pending_request: PendingRequest) -> Optional[int]:
    """The request's output cap from the routing payload, if present."""
    if not pending_request.args:
        return None
    payload = pending_request.args[0]
    for field in ("max_completion_tokens", "max_tokens"):
        value = getattr(payload, field, None)
        if isinstance(value, int) and value > 0:
            return value
    return None


class KVAwareRouter(MultiplexMixin, RequestRouter):
    """Routes each request to the candidate that best balances expected KV-cache
    overlap against the worker's current prefill/decode load.

    Scoring is delegated to the ``KVTokenTracker`` (which owns the
    Dynamo selection service and the global KV index) built by the LLMRouter in
    this same ingress process; this per-handle router stays thin and simply maps
    candidate replicas to/from Dynamo worker ids.

    Send the same ``x-session-id`` header on each conversation turn to keep
    requests on the same replica. The first turn uses token-load scoring and
    KV-cache overlap. Later turns stay on that replica until the session's idle
    timeout expires or the replica becomes unavailable or ineligible.
    """

    def initialize_state(
        self,
        session_affinity_ttl_s: float = DEFAULT_SESSION_AFFINITY_TTL_S,
        kv_overlap_score_credit: Optional[float] = None,
        active_request_weight: Optional[float] = None,
    ):
        """Bind to the ``KVTokenTracker`` the LLMRouter registered in this
        process. When absent (e.g. the proxy's fallback router), KV-aware
        routing degrades to load-balanced selection instead of erroring.

        Args:
            session_affinity_ttl_s: How long to keep an idle session on the same
                replica, in seconds. Defaults to 1800 (30 minutes).
                ``0`` disables session pinning.
            kv_overlap_score_credit: How many KV blocks of load each prompt
                block a replica already holds offsets. Defaults to 1.0, or to 0
                for a P/D decode deployment, whose replicas pull the prompt's KV
                cache from prefill. Overrides ``DYN_ROUTER_KV_OVERLAP_SCORE_CREDIT``.
            active_request_weight: Cost, in KV blocks, of each request a replica
                is serving. Defaults to 0. Overrides
                ``DYN_ROUTER_DECODE_ACTIVE_REQUEST_WEIGHT``.

        The LLMRouter's ``KVTokenTracker`` reads these from the deployment's
        ``request_router_kwargs``.
        """
        self._kv_token_tracker = get_kv_token_tracker(self._deployment_id)
        if self._kv_token_tracker is None:
            logger.warning(
                "No KVTokenTracker in this process (%s); KVAwareRouter "
                "degrades to load-balanced selection here.",
                self._deployment_id,
            )

    _worker_id_to_replica: Optional[Dict[int, RunningReplica]] = None

    @staticmethod
    def _index_workers(replicas: List[RunningReplica]) -> Dict[int, RunningReplica]:
        return {get_worker_id(r.replica_id.unique_id): r for r in replicas}

    def update_replicas(self, replicas: List[RunningReplica]) -> None:
        super().update_replicas(replicas)
        self._worker_id_to_replica = self._index_workers(self._replicas_list)

    def on_replica_actor_died(self, replica_id: ReplicaID) -> None:
        super().on_replica_actor_died(replica_id)
        self._worker_id_to_replica = self._index_workers(self._replicas_list)

    async def choose_replicas(
        self,
        candidate_replicas: List[RunningReplica],
        pending_request: Optional[PendingRequest] = None,
    ) -> List[List[RunningReplica]]:
        """Choose the candidate replica(s) to route ``pending_request`` to.

        Maps the candidate replicas to their Dynamo worker ids, asks the
        ``KVTokenTracker`` to rank them via ``select_worker``, and
        routes to the chosen worker's replica. With direct streaming enabled,
        HAProxy then forwards the original request to that replica.

        Requests with no prompt token ids have nothing to score on, so they
        route to a random candidate (batch prompts, truncated or unparseable
        bodies).

        A LoRA request is narrowed to the replicas already holding the adapter
        before it is scored, and carries the adapter name into scoring.

        Args:
            candidate_replicas: The replicas eligible to serve the request.
            pending_request: The request being routed.

        Returns:
            Ranked groups of replicas.
        """
        if (
            pending_request is not None
            and pending_request.metadata.multiplexed_model_id
        ):
            # Score within the multiplex candidates
            candidate_replica_ids = self.apply_multiplex_routing(
                pending_request=pending_request
            )
            candidate_replicas = [
                replica
                for replica in candidate_replicas
                if replica.replica_id in candidate_replica_ids
            ]
            if not candidate_replicas:
                # No multiplex candidates yet (e.g. the adapter's location is
                # still propagating). Return no ranks so the caller backs off.
                return []

        token_ids = (
            pending_request.kwargs.get(REQUEST_TOKEN_IDS_KWARG)
            if pending_request is not None
            else None
        )
        # No token ids to score on, or no tracker in this process (proxy fallback
        # router): load-balance.
        if not token_ids or self._kv_token_tracker is None:
            return [[random.choice(candidate_replicas)]] if candidate_replicas else []

        # Every candidate is scored in one pick. If Serve asks for another pick
        # because this one can't take the request, it should wait first.
        pending_request.routing_context.should_backoff = True
        # Keep this selection's snapshot across the await. Membership changes
        # replace the index, and LoRA or caller-supplied subsets get their own.
        worker_id_to_replica = self._worker_id_to_replica
        if (
            worker_id_to_replica is None
            or candidate_replicas is not self._replicas_list
        ):
            worker_id_to_replica = self._index_workers(candidate_replicas)
        selection = await self._kv_token_tracker.select_worker(
            pending_request.metadata.request_id,
            token_ids,
            list(worker_id_to_replica),
            _get_expected_output_tokens(pending_request),
            # vLLM stamps this adapter name on the request's KV-cache events and
            # the selection service salts its KV hashes with it, so each adapter
            # gets its own KV namespace. Empty means the base model.
            lora_name=pending_request.metadata.multiplexed_model_id or None,
            session_id=pending_request.metadata.session_id or None,
        )
        return [[worker_id_to_replica[selection["worker_id"]]]]


def is_kv_aware(llm_config: LLMConfig) -> bool:
    """Whether ``llm_config`` selects a ``KVAwareRouter`` for replica selection."""
    request_router_config = llm_config.deployment_config.get("request_router_config")
    if isinstance(request_router_config, dict):
        request_router_config = RequestRouterConfig(**request_router_config)
    return isinstance(request_router_config, RequestRouterConfig) and issubclass(
        request_router_config.get_request_router_class(), KVAwareRouter
    )
