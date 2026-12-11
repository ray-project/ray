"""KV routing behavior: the non-KV warning path, ``select_worker`` guards, the
``KVAwareRouter.choose_replicas`` candidate mapping, and ``_on_deployment_targets``
replica reconciliation.
"""

import asyncio
import sys
from typing import List
from unittest import mock

import pytest

from ray.llm._internal.serve.core.configs.llm_config import LLMConfig
from ray.llm._internal.serve.core.ingress.builder import (
    LLMServingArgs,
    build_openai_app,
)
from ray.llm._internal.serve.routing_policies.kv_aware.constants import (
    OUTSTANDING_EFFECTIVE_PREFILL_TOKENS,
    REQUEST_TOKEN_IDS_KWARG,
)
from ray.llm._internal.serve.routing_policies.kv_aware.kv_aware_router import (
    is_kv_aware,
)
from ray.llm._internal.serve.routing_policies.kv_aware.kv_token_tracker import (
    KVTokenTracker,
    get_worker_id,
)
from ray.serve._private.common import (
    DeploymentHandleSource,
    DeploymentID,
    DeploymentTargetInfo,
    ReplicaID,
    RequestMetadata,
    RunningReplicaInfo,
)
from ray.serve._private.request_router import PendingRequest
from ray.serve._private.test_utils import FakeRunningReplica
from ray.serve.llm.request_router import KVAwareRouter


def build_test_llm_config(experimental_configs=None) -> LLMConfig:
    return LLMConfig(
        model_loading_config={
            "model_id": "qwen3-0.6b",
            "model_source": "Qwen/Qwen3-0.6B",
        },
        accelerator_type=None,
        deployment_config={
            "autoscaling_config": {"min_replicas": 1, "max_replicas": 1},
            "request_router_config": {"request_router_class": KVAwareRouter},
        },
        experimental_configs=experimental_configs or {},
    )


def build_non_kv_llm_config(**engine_kwargs) -> LLMConfig:
    """An LLMConfig whose request router is the default (not a KVAwareRouter)."""
    return LLMConfig(
        model_loading_config={
            "model_id": "qwen3-0.6b",
            "model_source": "Qwen/Qwen3-0.6B",
        },
        accelerator_type=None,
        deployment_config={
            "autoscaling_config": {"min_replicas": 1, "max_replicas": 1}
        },
        engine_kwargs=engine_kwargs,
    )


@pytest.fixture(autouse=True)
def enable_direct_streaming(monkeypatch):
    monkeypatch.setattr(
        "ray.llm._internal.serve.core.ingress.builder."
        "RAY_SERVE_LLM_ENABLE_DIRECT_STREAMING",
        True,
    )


def test_non_kv_router_warns_kv_events_config():
    """Without a KVAwareRouter a user-provided kv_events_config is left untouched
    (just unused), with a warning pointing at how to consume the engine's KV
    events."""
    kv_events_config = {
        "enable_kv_cache_events": True,
        "publisher": "zmq",
        "endpoint": "tcp://*:5557",
    }
    llm_config = build_non_kv_llm_config(kv_events_config=kv_events_config)

    with mock.patch(
        "ray.llm._internal.serve.routing_policies.kv_aware.utils.logger"
    ) as logger:
        build_openai_app(LLMServingArgs(llm_configs=[llm_config]))

    assert llm_config.engine_kwargs["kv_events_config"] == kv_events_config
    logger.warning.assert_called_once()
    assert "KVAwareRouter" in logger.warning.call_args.args[0]


def test_build_openai_app_configures_kv_routing():
    """A KVAwareRouter LLMConfig enables the engine's KV-cache events at build
    time, so the tracker the LLMRouter ingress builds has events to index."""
    llm_config = build_test_llm_config()
    build_openai_app(LLMServingArgs(llm_configs=[llm_config]))

    kv_events_config = llm_config.engine_kwargs.get("kv_events_config")
    assert kv_events_config is not None
    assert kv_events_config["enable_kv_cache_events"] is True


def test_string_router_enables_kv_routing():
    """A dotted-string request_router_class (as YAML configs use) resolves as
    KV-aware and enables the engine's KV-cache events."""
    llm_config = LLMConfig(
        model_loading_config={
            "model_id": "qwen3-0.6b",
            "model_source": "Qwen/Qwen3-0.6B",
        },
        accelerator_type=None,
        deployment_config={
            "autoscaling_config": {"min_replicas": 1, "max_replicas": 1},
            "request_router_config": {
                "request_router_class": "ray.serve.llm.request_router.KVAwareRouter"
            },
        },
    )
    assert is_kv_aware(llm_config) is True

    build_openai_app(LLMServingArgs(llm_configs=[llm_config]))
    assert llm_config.engine_kwargs.get("kv_events_config") is not None


def make_target_info(unique_ids, token_endpoints=None):
    """A DeploymentTargetInfo whose replicas advertise a KV-events endpoint via
    routing_stats, exactly as the controller broadcasts it over LongPoll."""
    deployment_id = DeploymentID(name="d", app_name="app")
    running_replicas = [
        RunningReplicaInfo(
            replica_id=ReplicaID(unique_id=uid, deployment_id=deployment_id),
            node_id="node",
            node_ip="10.0.0.1",
            availability_zone="az",
            actor_name=f"actor-{uid}",
            max_ongoing_requests=1,
            routing_stats={
                "kv_event_metadata": {
                    "endpoint": "tcp://10.0.0.1:25000",
                    "block_size": 16,
                    "max_num_batched_tokens": 8192,
                    "dp_rank": 0,
                },
                **(
                    {"kv_token_metadata": {"endpoint": token_endpoints[uid]}}
                    if token_endpoints
                    else {}
                ),
            },
        )
        for uid in unique_ids
    ]
    return DeploymentTargetInfo(is_available=True, running_replicas=running_replicas)


class _LocalKVTokenTracker(KVTokenTracker):
    """Router-local KVTokenTracker with the selection service and LongPoll disabled,
    to drive ``_on_deployment_targets`` directly with synthetic snapshots.
    """

    def __init__(self):
        with mock.patch("ray.serve.get_replica_context") as get_context:
            get_context.return_value.replica_id = ReplicaID(
                unique_id="router",
                deployment_id=DeploymentID(name="LLMRouter", app_name="app"),
            )
            super().__init__()

    async def get_candidate_worker_ids(self) -> List[int]:
        """The workers currently tracked from running replicas.

        Async so it runs on the ingress event loop, serialized with
        ``_on_deployment_targets`` which mutates the same map on that loop.
        """
        return sorted(self._replica_id_by_worker)

    def _create_selection_service(self) -> None:
        self._svc = None  # reconcile membership without dynamo

    def _start_replica_tracking(self) -> None:
        pass

    def _schedule(self, coro) -> None:
        coro.close()  # _svc is None, so the scheduled upsert is a no-op


class TestOnDeploymentTargets:
    async def test_reconciles_added_and_removed_workers(self):
        tracker = _LocalKVTokenTracker()
        tracker._on_deployment_targets(make_target_info(["a", "b"]))
        assert set(await tracker.get_candidate_worker_ids()) == {
            get_worker_id("a"),
            get_worker_id("b"),
        }
        # "a" departs and "c" joins: the tracked set follows the new snapshot.
        tracker._on_deployment_targets(make_target_info(["b", "c"]))
        assert set(await tracker.get_candidate_worker_ids()) == {
            get_worker_id("b"),
            get_worker_id("c"),
        }

    async def test_subscribe_token_endpoints(self):
        endpoints = {u: f"tcp://10.0.0.1:{27000 + i}" for i, u in enumerate("abc")}
        tracker = _LocalKVTokenTracker()
        calls = []
        tracker.subscribe_token_endpoints(calls.append)
        tracker._on_deployment_targets(make_target_info(["a"], endpoints))
        assert calls == [[endpoints["a"]]]
        # Only workers that just joined are connected.
        tracker._on_deployment_targets(make_target_info(["a", "b", "c"], endpoints))
        assert sorted(calls[1]) == [endpoints["b"], endpoints["c"]]


class _StubReplica:
    """RunningReplica stand-in exposing only replica_id.unique_id."""

    def __init__(self, unique_id: str):
        self.replica_id = ReplicaID(
            unique_id=unique_id, deployment_id=DeploymentID(name="d", app_name="app")
        )


class _SelectWorkerStub:
    def __init__(self, worker_id: int):
        self._worker_id = worker_id
        self.token_ids = None
        self.allowed = None
        self.expected_output_tokens = None
        self.lora_name = None
        self.session_kwargs = None

    async def __call__(
        self,
        request_id,
        token_ids,
        allowed_worker_ids,
        expected_output_tokens=None,
        lora_name=None,
        **session_kwargs,
    ):
        self.token_ids = token_ids
        self.allowed = allowed_worker_ids
        self.expected_output_tokens = expected_output_tokens
        self.lora_name = lora_name
        self.session_kwargs = session_kwargs
        return {
            "worker_id": self._worker_id,
            "dp_rank": 0,
            "overlap_tokens": 1,
            "effective_prefill_tokens": len(token_ids),
        }


class _KVTokenTrackerStub:
    def __init__(self, worker_id: int, prefill_tokens=None):
        self.select_worker = _SelectWorkerStub(worker_id)
        self._prefill_tokens = prefill_tokens or {}

    def prefill_tokens_by_worker(self):
        return self._prefill_tokens


class _StubKVAwareRouter(KVAwareRouter):
    """KVAwareRouter with the router-local tracker injected, bypassing discovery."""

    def __init__(self, kv_token_tracker, **initialize_state_kwargs):
        self._deployment_id = DeploymentID(name="d", app_name="app")
        self.initialize_state(**initialize_state_kwargs)
        self._kv_token_tracker = kv_token_tracker


def _build_kv_aware_router(
    worker_id: int, prefill_tokens=None, **initialize_state_kwargs
) -> KVAwareRouter:
    return _StubKVAwareRouter(
        _KVTokenTrackerStub(worker_id, prefill_tokens), **initialize_state_kwargs
    )


def _pending_request(token_ids) -> PendingRequest:
    return PendingRequest(
        args=[],
        kwargs={REQUEST_TOKEN_IDS_KWARG: token_ids},
        metadata=RequestMetadata(request_id="req", internal_request_id="int"),
    )


@pytest.mark.asyncio
async def test_select_worker_requires_tokens():
    tracker = KVTokenTracker.__new__(KVTokenTracker)
    tracker._svc = object()

    with pytest.raises(ValueError, match="non-empty token_ids"):
        await tracker.select_worker("req-empty", [], [get_worker_id("r1")])


@pytest.mark.asyncio
async def test_select_worker_without_dynamo_raises():
    """Without ai-dynamo the tracker cannot score, so it raises a clear error
    instead of silently degrading to a non-KV-aware pick."""
    tracker = KVTokenTracker.__new__(KVTokenTracker)
    tracker._svc = None

    with pytest.raises(RuntimeError, match="ai-dynamo is not installed"):
        await tracker.select_worker("req", [1, 2, 3], [get_worker_id("r1")])


@pytest.mark.asyncio
async def test_choose_replicas_routes_to_selected_worker():
    """choose_replicas maps candidates to worker ids, asks the tracker to select,
    and returns the chosen worker's replica."""
    replicas = [_StubReplica("r1"), _StubReplica("r2")]
    worker_ids = [get_worker_id("r1"), get_worker_id("r2")]

    router = _build_kv_aware_router(worker_ids[1])
    pending = PendingRequest(
        args=[],
        kwargs={REQUEST_TOKEN_IDS_KWARG: [10, 11, 12]},
        metadata=RequestMetadata(
            request_id="req-1", internal_request_id="int-1", session_id="sess-1"
        ),
    )

    groups = await router.choose_replicas(replicas, pending)

    # The tracker selected r2's worker, so r2 is returned.
    assert groups == [[replicas[1]]]
    # choose_replicas forwarded the prompt token ids and the full candidate set.
    select = router._kv_token_tracker.select_worker
    assert select.token_ids == [10, 11, 12]
    assert sorted(select.allowed) == sorted(worker_ids)
    assert select.expected_output_tokens is None
    assert select.lora_name is None
    assert select.session_kwargs == {"session_id": "sess-1"}


@pytest.mark.asyncio
async def test_cold_adapter_backs_off_then_routes():
    """A LoRA request that momentarily has no multiplex candidates is still routed
    after backing off, and follows the adapter once a replica advertises it."""
    adapter = "base-model:adapter-a"

    async def select_first_allowed(
        request_id,
        token_ids,
        allowed_worker_ids,
        expected_output_tokens=None,
        lora_name=None,
        **session_kwargs,
    ):
        return {
            "worker_id": allowed_worker_ids[0],
            "dp_rank": 0,
            "overlap_tokens": 0,
            "effective_prefill_tokens": len(token_ids),
        }

    router = KVAwareRouter(
        deployment_id=DeploymentID(name="d", app_name="app"),
        handle_source=DeploymentHandleSource.REPLICA,
        self_actor_id="fake-actor-id",
        initial_backoff_s=0.001,
        backoff_multiplier=1,
        max_backoff_s=0.001,
    )
    router.initialize_state()
    router._kv_token_tracker = _KVTokenTrackerStub(0)
    router._kv_token_tracker.select_worker = select_first_allowed
    router.update_replicas([FakeRunningReplica("r1"), FakeRunningReplica("r2")])

    def lora_request():
        return PendingRequest(
            args=[],
            kwargs={REQUEST_TOKEN_IDS_KWARG: [10, 11, 12]},
            metadata=RequestMetadata(
                request_id="req",
                internal_request_id="int",
                multiplexed_model_id=adapter,
            ),
        )

    async def route(pending):
        """Take the first rank the Serve router's retry loop yields."""
        ranks = router._choose_replicas_with_backoff(pending)
        try:
            return (await ranks.__anext__())[0]
        finally:
            await ranks.aclose()

    # The first cold request falls back to any replica. The next one finds no
    # multiplex candidates until its retry; it must back off, not fail.
    await route(lora_request())
    routed = await asyncio.wait_for(route(lora_request()), timeout=5)
    assert routed.replica_id.unique_id in {"r1", "r2"}

    # Once a replica advertises the adapter, requests are scored on it alone.
    router.update_replicas(
        [FakeRunningReplica("r1"), FakeRunningReplica("r2", model_ids={adapter})]
    )
    routed = await asyncio.wait_for(route(lora_request()), timeout=5)
    assert routed.replica_id.unique_id == "r2"


@pytest.mark.asyncio
async def test_missing_token_ids_picks_random_replica():
    """Token-less requests (batch prompts, truncated bodies) route to a single
    random replica so they spread."""
    replicas = [_StubReplica("r1"), _StubReplica("r2")]
    router = _build_kv_aware_router(get_worker_id("r1"))

    picked = set()
    for _ in range(50):
        pending = PendingRequest(
            args=[],
            kwargs={},
            metadata=RequestMetadata(request_id="req", internal_request_id="int"),
        )
        groups = await router.choose_replicas(replicas, pending)
        assert len(groups) == 1 and len(groups[0]) == 1
        assert groups[0][0] in replicas
        picked.add(groups[0][0].replica_id.unique_id)

    # The picked replica varies across calls, so load spreads (not stuck on one).
    assert picked == {"r1", "r2"}
    assert router._kv_token_tracker.select_worker.token_ids is None


@pytest.mark.asyncio
async def test_tokenize_call_picks_random_replica():
    """The pre-routing /tokenize RPC is routed through choose_replicas before any
    token ids exist; it must resolve so KV routing can bootstrap, and picks a random
    replica without scoring."""
    replicas = [_StubReplica("r1"), _StubReplica("r2")]

    router = _build_kv_aware_router(get_worker_id("r2"))
    pending = PendingRequest(
        args=[],
        kwargs={},
        metadata=RequestMetadata(
            request_id="req-tokenize",
            internal_request_id="int-tokenize",
            call_method="tokenize",
        ),
    )

    groups = await router.choose_replicas(replicas, pending)

    assert len(groups) == 1 and len(groups[0]) == 1
    assert groups[0][0] in replicas
    assert router._kv_token_tracker.select_worker.token_ids is None


@pytest.mark.asyncio
async def test_empty_token_ids_picks_random_replica():
    """Empty token ids carry no KV signal, so pick a random replica instead of
    handing an empty prompt to the Dynamo selection service (which rejects it)."""
    replicas = [_StubReplica("r1"), _StubReplica("r2")]

    router = _build_kv_aware_router(get_worker_id("r2"))
    pending = PendingRequest(
        args=[],
        kwargs={REQUEST_TOKEN_IDS_KWARG: []},
        metadata=RequestMetadata(
            request_id="req-empty", internal_request_id="int-empty"
        ),
    )

    groups = await router.choose_replicas(replicas, pending)

    assert len(groups) == 1 and len(groups[0]) == 1
    assert groups[0][0] in replicas
    assert router._kv_token_tracker.select_worker.token_ids is None


@pytest.mark.asyncio
async def test_no_pending_request_picks_random_replica():
    """Serve may ask again after route metadata has been consumed; pick a random
    replica (nothing to score on)."""
    replicas = [_StubReplica("r1"), _StubReplica("r2")]

    router = _build_kv_aware_router(get_worker_id("r1"))

    groups = await router.choose_replicas(replicas, pending_request=None)

    assert len(groups) == 1 and len(groups[0]) == 1
    assert groups[0][0] in replicas
    assert router._kv_token_tracker.select_worker.token_ids is None


@pytest.mark.asyncio
async def test_prefill_cap_excludes_replicas_at_cap():
    """Only replicas under max_prefill_tokens_per_replica are scored."""
    replicas = [_StubReplica("r1"), _StubReplica("r2")]
    full, free = get_worker_id("r1"), get_worker_id("r2")
    router = _build_kv_aware_router(
        free,
        prefill_tokens={full: 100, free: 99},
        max_prefill_tokens_per_replica=100,
    )

    groups = await router.choose_replicas(replicas, _pending_request([1, 2]))

    assert groups == [[replicas[1]]]
    assert router._kv_token_tracker.select_worker.allowed == [free]


@pytest.mark.asyncio
async def test_prefill_cap_queues_when_every_replica_is_at_cap():
    """With every replica at its cap, the request backs off in the handle's queue
    without booking load, so max_queued_requests can reject the excess."""
    replicas = [_StubReplica("r1"), _StubReplica("r2")]
    router = _build_kv_aware_router(
        get_worker_id("r1"),
        prefill_tokens={get_worker_id("r1"): 100, get_worker_id("r2"): 200},
        max_prefill_tokens_per_replica=100,
    )
    pending = _pending_request([1, 2])

    assert await router.choose_replicas(replicas, pending) == []
    assert pending.routing_context.should_backoff
    assert router._kv_token_tracker.select_worker.token_ids is None


@pytest.mark.parametrize("cap", [0, -1, 1.5, True, "100"])
def test_prefill_cap_rejects_invalid_values(cap):
    with pytest.raises(ValueError, match="max_prefill_tokens_per_replica"):
        _build_kv_aware_router(get_worker_id("r1"), max_prefill_tokens_per_replica=cap)


def test_prefill_tokens_by_worker_sums_each_worker_load():
    """Per-worker prefill tokens sum the selection service's loads, such as one
    per data-parallel rank, and the autoscaling snapshot totals them."""
    tracker = KVTokenTracker.__new__(KVTokenTracker)
    tracker._svc = mock.Mock()
    tracker._svc.loads.return_value = [
        {
            "loads": [
                {"worker_id": 1, "potential_prefill_tokens": 10},
                {"worker_id": 1, "potential_prefill_tokens": 5},
                {"worker_id": 2, "potential_prefill_tokens": 7},
            ]
        }
    ]

    assert tracker.prefill_tokens_by_worker() == {1: 15, 2: 7}
    assert tracker._get_autoscaling_snapshot() == {
        OUTSTANDING_EFFECTIVE_PREFILL_TOKENS: 22
    }


if __name__ == "__main__":
    sys.exit(pytest.main(["-v", __file__]))
