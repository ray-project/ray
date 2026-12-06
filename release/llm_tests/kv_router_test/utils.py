"""Shared helpers for the KV-router GPU release tests.

The KVTokenTracker is a plain object built by the LLMRouter ingress replica.
These tests reach it through the LLMRouter deployment handle: ``patch_ingress``
swaps in an ``LLMRouter`` subclass that exposes the tracker's and its selection
service's state as handle-callable methods. The P/D tests reach each stage's
tracker the same way, through ``PDRouter``.
"""

import asyncio
from contextlib import contextmanager
import glob
import http.client
import json
import os
from pathlib import Path
import socket
import sys
from unittest import mock
import uuid

import requests
import yaml

import ray.cloudpickle
from ray import serve
from ray._common.test_utils import wait_for_condition
from ray._common.utils import import_attr
from ray.exceptions import RayActorError
from ray.llm._internal.serve.core.ingress.router import LLMRouter as _LLMRouter
from ray.llm._internal.serve.routing_policies.kv_aware.constants import (
    SELECTION_MODEL_NAME,
    SELECTION_ROUTING_GROUP,
)
from ray.llm._internal.serve.routing_policies.kv_aware.kv_token_tracker import (
    get_kv_token_tracker,
)
from ray.llm._internal.serve.routing_policies.kv_aware.vllm.kv_events import (
    configure_kv_events_for_kv_routing,
)
from ray.llm._internal.serve.serving_patterns.prefill_decode.pd_router import (
    LLMPDRouter,
)
from ray.llm._internal.serve.serving_patterns.prefill_decode.pd_server import (
    PDPrefillServer,
)
from ray.serve._private.constants import (
    RAY_SERVE_HAPROXY_SOCKET_PATH,
    SERVE_NAMESPACE,
)
from ray.serve._private.haproxy import HAProxyApi
from ray.serve.config import RequestRouterConfig
from ray.serve.context import _get_global_client
from ray.serve.schema import ServeDeploySchema
from ray.serve.experimental.round_robin_router import RoundRobinRouter
from ray.serve.llm import LLMConfig, ModelLoadingConfig, build_openai_app
from ray.serve.llm.request_router import KVAwareRouter

MODEL_ID = "Qwen/Qwen3-0.6B"
# KV cache block size the tests count prompt blocks in.
BLOCK_SIZE = 16


def build_kv_config(
    *,
    request_router_class,
    kv_events_port_base,
    num_replicas=1,
    request_router_kwargs=None,
):
    """Config for a direct-streaming KV-aware app with engine KV events enabled.

    Build it outside ``patch_ingress``: serializing the router class clears this
    module from cloudpickle's pickle-by-value registry.
    """
    llm_config = LLMConfig(
        model_loading_config=ModelLoadingConfig(
            model_id=MODEL_ID,
            model_source=MODEL_ID,
        ),
        deployment_config=dict(
            autoscaling_config=dict(
                min_replicas=num_replicas, max_replicas=num_replicas
            ),
            # A KVAwareRouter (subclass) gates engine token tracking and the
            # KV-events plane; the ingress builds the KVTokenTracker.
            request_router_config=RequestRouterConfig(
                request_router_class=request_router_class,
                request_router_kwargs=request_router_kwargs or {},
            ),
        ),
        engine_kwargs=dict(
            block_size=BLOCK_SIZE,
            max_model_len=2048,
            gpu_memory_utilization=0.4,
        ),
        placement_group_config={"bundles": [{"GPU": 1}]},
        experimental_configs={"KV_EVENTS_PORT_BASE": kv_events_port_base},
    )
    # Emit engine KV-cache events so each ingress tracker registers the
    # replica's worker (schedulable, required to book a reservation against it).
    configure_kv_events_for_kv_routing(llm_config)
    return llm_config


def build_kv_app(llm_config):
    """The Serve app for ``llm_config``; call inside ``patch_ingress``."""
    return build_openai_app({"llm_configs": [llm_config]})


async def discover_replica_endpoints(handle, expected_replicas):
    """Map each replica id to its direct-ingress HTTP endpoint."""
    endpoints = {}
    for _ in range(100):
        async with handle.choose_replica() as selection:
            replica = selection._replica
            if replica.backend_http_endpoint is not None:
                endpoints[
                    replica.replica_id.to_full_id_str()
                ] = replica.backend_http_endpoint
        if len(endpoints) == expected_replicas:
            return endpoints
        await asyncio.sleep(0.5)
    raise AssertionError(
        f"Expected {expected_replicas} replicas with backend endpoints, "
        f"found {len(endpoints)}."
    )


class _TestKVAwareRouter(RoundRobinRouter, KVAwareRouter):
    """A ``KVAwareRouter`` subclass that borrows ``RoundRobinRouter``'s selection.

    The KV-events-plane tests send requests directly to each replica's endpoint
    (not through KV scoring) and need to enumerate every replica, so this
    inherits RoundRobinRouter's ``choose_replicas`` (via MRO) while remaining a
    KVAwareRouter subclass so the deployment still enables the KV-events plane
    and the tracker.
    """


class LLMRouter(_LLMRouter):
    """(Test only) LLMRouter that exposes its embedded KVTokenTracker over the
    deployment handle for the KV-router release tests.

    It forwards queries to the tracker and its selection service. Engines'
    lifecycle events reach the selection service directly, without Python;
    ``prefill_complete`` and ``free_reservation`` stand in for them on requests
    no engine serves.
    """

    async def __init__(self, *args, **kwargs):
        await super().__init__(*args, **kwargs)
        self._token_pushes = []
        self._selections = []
        renderer = self._tokenizer._renderer.renderer
        self._chat_render = mock.AsyncMock(wraps=renderer.render_chat_async)
        renderer.render_chat_async = self._chat_render
        # Record KVAwareRouter's choices so tests can see where each session
        # turn routed. Selections a test makes through ``select_worker`` skip
        # the record.
        self._tracker = get_kv_token_tracker(self._handle.deployment_id)
        self._select_worker = select_worker = self._tracker.select_worker

        async def recorded_select_worker(request_id, *args, session_id=None, **kwargs):
            selection = await select_worker(
                request_id, *args, session_id=session_id, **kwargs
            )
            self._selections.append(
                dict(
                    request_id=request_id,
                    session_id=session_id,
                    worker_id=selection["worker_id"],
                )
            )
            return selection

        self._tracker.select_worker = recorded_select_worker

    def _push_prompt_tokens(self, *, token_endpoint, replica_id, request_token_ids):
        key = super()._push_prompt_tokens(
            token_endpoint=token_endpoint,
            replica_id=replica_id,
            request_token_ids=request_token_ids,
        )
        self._token_pushes.append(
            dict(
                endpoint=token_endpoint,
                sent=key is not None,
            )
        )
        return key

    async def prefill_complete(self, request_id):
        """(Test only) Mark this router's booking of ``request_id`` prefilled.
        Returns whether it held one."""
        try:
            await self._tracker._svc.prefill_complete(request_id)
            return True
        except Exception:
            return False

    async def free_reservation(self, request_id):
        """(Test only) Free this router's booking of ``request_id``. Returns
        whether it held one."""
        try:
            await self._tracker._svc.free_reservation(request_id)
            return True
        except Exception:
            return False

    # -- introspection ------------------------------------------------------
    def reset_token_pushes(self):
        self._token_pushes.clear()
        self._chat_render.reset_mock()

    def get_token_push_report(self):
        return dict(
            node_ip=ray.util.get_node_ip_address(),
            pushes=list(self._token_pushes),
            tokenizations=self._chat_render.await_count,
        )

    def get_kv_event_worker_replicas(self):
        """(Test only) Registered Dynamo worker id -> replica full id mapping."""
        return dict(self._tracker._replica_id_by_worker)

    def get_candidate_worker_ids(self):
        """(Test only) Workers currently tracked from running replicas."""
        return sorted(self._tracker._replica_id_by_worker)

    def get_registered_worker_ids(self):
        """(Test only) Worker ids the selection service can currently schedule."""
        svc = self._tracker._svc
        if svc is None:
            return []
        workers = svc.list_workers(
            model_name=SELECTION_MODEL_NAME, routing_group=SELECTION_ROUTING_GROUP
        )
        return sorted(
            w["worker_id"] for w in workers if w["lifecycle"] == "schedulable"
        )

    async def get_kv_overlap_blocks(self, token_ids, lora_name=None):
        """(Test only) Per-worker device-tier KV overlap blocks for a sequence."""
        scores = await self.get_kv_overlap_scores(token_ids, lora_name)
        return {
            worker_id: score["device_blocks"] for worker_id, score in scores.items()
        }

    async def get_kv_overlap_scores(self, token_ids, lora_name=None):
        """(Test only) Per-worker overlap across every KV storage tier.

        ``lora_name`` selects the LoRA namespace to score in; the selection
        service salts its KV hashes with it, so the base model and each adapter
        see disjoint blocks for the same tokens.
        """
        svc = self._tracker._svc
        if svc is None:
            return {}
        scores = await svc.overlap_scores(
            {
                "model_name": SELECTION_MODEL_NAME,
                "routing_group": SELECTION_ROUTING_GROUP,
                "token_ids": list(token_ids),
                "lora_name": lora_name,
            }
        )
        return {worker["worker_id"]: worker for worker in scores["workers"]}

    async def get_worker_active_requests(self, worker_id):
        """(Test only) In-flight requests the service tracks as active load on
        ``worker_id`` -- the count scoring factors in."""
        svc = self._tracker._svc
        if svc is None:
            return 0
        for model in svc.loads(
            model_name=SELECTION_MODEL_NAME, routing_group=SELECTION_ROUTING_GROUP
        ):
            for load in model["loads"]:
                if load["worker_id"] == worker_id:
                    return load["active_requests"]
        return 0

    async def get_worker_load(self, worker_id):
        """(Test only) Full tracked load for ``worker_id`` (active requests plus
        potential prefill tokens and decode blocks -- the token-load state
        scoring consumes), or ``None`` when the worker is untracked."""
        svc = self._tracker._svc
        if svc is None:
            return None
        for model in svc.loads(
            model_name=SELECTION_MODEL_NAME, routing_group=SELECTION_ROUTING_GROUP
        ):
            for load in model["loads"]:
                if load["worker_id"] == worker_id:
                    return load
        return None

    async def get_load_snapshot(self, worker_id):
        """(Test only) This replica's id and node, and the load it books on
        ``worker_id``."""
        load = await self.get_worker_load(worker_id) or {
            "active_requests": 0,
            "potential_prefill_tokens": 0,
        }
        return {
            "replica_id": self.get_replica_id(),
            "node_ip": self.get_node_ip(),
            "active_requests": load["active_requests"],
            "potential_prefill_tokens": load["potential_prefill_tokens"],
        }

    def get_replica_id(self):
        """(Test only) This ingress replica's full id string, to tell the
        per-replica results of a broadcast apart."""
        return serve.get_replica_context().replica_id.to_full_id_str()

    def get_actor_of(self, replica_id):
        """(Test only) This ingress replica's actor if it is ``replica_id``, to
        kill it. Broadcast it; the others return ``None``."""
        if self.get_replica_id() != replica_id:
            return None
        return ray.get_runtime_context().current_actor

    def get_node_ip(self):
        """(Test only) The node this ingress replica runs on."""
        return ray.util.get_node_ip_address()

    def get_replica_mesh_peers(self):
        """(Test only) Mesh endpoints registered with this router's selector."""
        return self._tracker._svc.list_replica_peers()

    def get_lifecycle_sources(self):
        """(Test only) Engine lifecycle endpoints this router's selector
        subscribes to."""
        return self._tracker._svc.list_worker_publishers()

    async def select_worker(
        self,
        request_id,
        token_ids,
        allowed_worker_ids,
        expected_output_tokens=None,
        lora_name=None,
        session_id=None,
    ):
        """(Test only) Score ``allowed_worker_ids`` for a prompt via the tracker."""
        return await self._select_worker(
            request_id,
            token_ids,
            allowed_worker_ids,
            expected_output_tokens,
            lora_name=lora_name,
            session_id=session_id,
        )

    async def select_worker_on(self, replica_id, *args, **kwargs):
        """(Test only) ``select_worker`` on the ingress replica ``replica_id``.

        Broadcast it to pin a selection to one ingress; the others return
        ``None``.
        """
        if self.get_replica_id() != replica_id:
            return None
        return await self.select_worker(*args, **kwargs)

    def get_selections(self):
        """(Test only) Every request KVAwareRouter routed through this ingress."""
        return self._selections

    async def get_session_worker(self, session_id, token_ids, allowed_worker_ids):
        """(Test only) Where this ingress would route ``session_id`` now.

        A query: it neither binds the session nor books load.
        """
        selection = await self._tracker._svc.select(
            {
                "model_name": SELECTION_MODEL_NAME,
                "routing_group": SELECTION_ROUTING_GROUP,
                "token_ids": list(token_ids),
                "allowed_worker_ids": list(allowed_worker_ids),
                "session_id": session_id,
            }
        )
        return selection["worker_id"]


@contextmanager
def patch_ingress():
    """Deploy with the introspection ``LLMRouter`` subclass as the ingress,
    ``PDRouter`` as the P/D router, and ``PDPrefill`` as the prefill server.

    This test-only module is available to the driver, not Serve replicas.
    Pickle it by value so the patched ingress can deserialize there.
    """
    module = sys.modules[__name__]
    ray.cloudpickle.register_pickle_by_value(module)
    try:
        with (
            mock.patch(
                "ray.llm._internal.serve.core.ingress.router.LLMRouter", LLMRouter
            ),
            mock.patch(
                "ray.llm._internal.serve.serving_patterns.prefill_decode.pd_router."
                "LLMPDRouter",
                PDRouter,
            ),
            mock.patch(
                "ray.llm._internal.serve.serving_patterns.prefill_decode.builder."
                "PDPrefillServer",
                PDPrefill,
            ),
        ):
            yield
    finally:
        ray.cloudpickle.unregister_pickle_by_value(module)


PD_URL = "http://127.0.0.1:8000"
PD_BACKEND_APP_NAME = "pd-backend"
PD_ROUTER_APP_NAME = "pd-router"


class PDRouter(LLMPDRouter):
    """(Test only) LLMPDRouter that records its picks and exposes each stage's
    KVTokenTracker over the deployment handle."""

    async def __init__(self, *args, **kwargs):
        await super().__init__(*args, **kwargs)
        self._picks = {}
        for stage in ("prefill", "decode"):
            self._record_picks(stage)

    def _record_picks(self, stage):
        tracker = self._tracker(stage)
        select_worker = tracker.select_worker

        async def select_and_record(request_id, *args, **kwargs):
            selection = await select_worker(request_id, *args, **kwargs)
            picks = self._picks.setdefault(request_id, {})
            picks["router"] = serve.get_replica_context().replica_id.unique_id
            picks[stage] = self._replica_of(stage, selection["worker_id"])
            return selection

        tracker.select_worker = select_and_record

    def _tracker(self, stage):
        if stage == "prefill":
            return self._prefill_tracker
        return get_kv_token_tracker(self._handle.deployment_id)

    def _replica_of(self, stage, worker_id):
        return self._tracker(stage)._replica_id_by_worker[worker_id]

    def get_picks(self):
        """(Test only) {request id: {stage: replica, "router": this router
        replica}} for every request this router routed."""
        return self._picks

    def get_actor_of_request(self, request_id):
        """(Test only) This router replica's actor if it routed ``request_id``,
        to kill it. Broadcast it; the others return ``None``."""
        if request_id not in self._picks:
            return None
        return ray.get_runtime_context().current_actor

    def get_worker_loads(self, stage):
        """(Test only) {replica: load} as this router's ``stage`` selection
        service tracks it."""
        return {
            self._replica_of(stage, load["worker_id"]): load
            for model in self._tracker(stage)._svc.loads()
            for load in model["loads"]
        }

    def get_replica_mesh_peers(self, stage):
        """(Test only) Mesh endpoints registered with this router's ``stage``
        selector."""
        return self._tracker(stage)._svc.list_replica_peers()

    def get_lifecycle_sources(self, stage):
        """(Test only) Engine lifecycle endpoints this router's ``stage``
        selector subscribes to."""
        return self._tracker(stage)._svc.list_worker_publishers()

    async def get_kv_overlap_blocks(self, stage, prompt, lora_name=None):
        """(Test only) {replica: device-tier KV blocks of ``prompt`` it has
        cached}. ``lora_name`` is the adapter the prompt ran with, if any."""
        token_ids = await self._tokenizer.tokenize(
            {"prompt": prompt}, request_path="/v1/completions"
        )
        scores = await self._tracker(stage)._svc.overlap_scores(
            {
                "model_name": SELECTION_MODEL_NAME,
                "routing_group": SELECTION_ROUTING_GROUP,
                "token_ids": token_ids,
                "lora_name": lora_name,
            }
        )
        return {
            self._replica_of(stage, worker["worker_id"]): worker["device_blocks"]
            for worker in scores["workers"]
        }

    async def select_worker(self, stage, num_tokens, replica=None, session_id=None):
        """(Test only) Book a ``num_tokens`` prompt no replica has cached on a
        ``stage`` replica, as routing a request does. ``replica`` limits the
        choice to that replica. Returns (request id, chosen replica)."""
        tracker = self._tracker(stage)
        request_id = uuid.uuid4().hex
        workers = [
            worker_id
            for worker_id, replica_id in tracker._replica_id_by_worker.items()
            if replica in (None, replica_id)
        ]
        start = uuid.uuid4().int % 100_000
        selection = await tracker.select_worker(
            request_id,
            list(range(start, start + num_tokens)),
            workers,
            session_id=session_id,
        )
        return request_id, self._replica_of(stage, selection["worker_id"])

    async def prefill_complete(self, stage, request_id):
        """(Test only) Mark this router's booking of ``request_id`` prefilled."""
        await self._tracker(stage)._svc.prefill_complete(request_id)

    async def free_reservation(self, stage, request_id):
        """(Test only) Free this router's booking of ``request_id``. Returns
        whether it still held one."""
        try:
            await self._tracker(stage)._svc.free_reservation(request_id)
            return True
        except Exception:
            return False


class PDPrefill(PDPrefillServer):
    """(Test only) PDPrefillServer that reports its engine's unfinished
    requests over the deployment handle."""

    def get_num_unfinished_requests(self):
        return self.engine._engine_client.get_num_unfinished_requests()


@serve.deployment(ray_actor_options={"num_cpus": 0})
class Ping:
    """(Test only) A small application to deploy, which makes HAProxy reload."""

    def __call__(self, request):
        return "pong"


def pd_broadcast(method, *args):
    """Call a ``PDRouter`` method on every router replica."""
    router = serve.get_deployment_handle("LLMRouter", app_name=PD_ROUTER_APP_NAME)
    return router.broadcast(method, *args).results()


def pd_prefill_broadcast(method, *, return_exceptions=False, **kwargs):
    """Call a ``PDPrefill`` method on every prefill replica."""
    deployments = serve.status().applications[PD_BACKEND_APP_NAME].deployments
    (prefill,) = [name for name in deployments if name.startswith("Prefill:")]
    handle = serve.get_deployment_handle(prefill, app_name=PD_BACKEND_APP_NAME)
    return handle.broadcast(method, **kwargs).results(
        return_exceptions=return_exceptions
    )


@contextmanager
def pd_prefill_paused():
    """Freeze every prefill replica's engine. Requests wait in its queue until
    the context exits."""
    pd_prefill_broadcast("pause", mode="keep", clear_cache=False)
    try:
        yield
    finally:
        # A replica the test killed can't resume.
        for result in pd_prefill_broadcast("resume", return_exceptions=True):
            if isinstance(result, Exception) and not isinstance(result, RayActorError):
                raise result


def pd_prefill_unfinished():
    """How many requests the prefill replicas' engines hold."""
    return sum(pd_prefill_broadcast("get_num_unfinished_requests"))


class PendingCompletion:
    """A completion sent through the P/D router application. Read its response
    later, or disconnect first."""

    def __init__(self, model, prompt):
        self.request_id = uuid.uuid4().hex
        self._connection = http.client.HTTPConnection(
            PD_URL.removeprefix("http://"), timeout=180
        )
        self._connection.request(
            "POST",
            "/v1/completions",
            body=json.dumps(
                {"model": model, "prompt": prompt, "max_tokens": 8, "temperature": 0}
            ),
            headers={
                "Content-Type": "application/json",
                "x-request-id": self.request_id,
            },
        )

    def response(self):
        """The response's status and ``X-Serve-Reason`` header."""
        response = self._connection.getresponse()
        return response.status, response.getheader("X-Serve-Reason")

    def disconnect(self):
        self._connection.close()


def kill_serve_replica(replica_id):
    ray.kill(ray.get_actor(replica_id, namespace=SERVE_NAMESPACE))


PING_APP_NAME = "ping"


def reload_haproxy():
    """Deploy ``Ping``, which makes HAProxy reload, and wait until the new
    HAProxy process serves it. The caller deletes ``PING_APP_NAME``."""
    module = sys.modules[__name__]
    ray.cloudpickle.register_pickle_by_value(module)
    try:
        serve.run(Ping.bind(), name=PING_APP_NAME, route_prefix="/ping")
    finally:
        ray.cloudpickle.unregister_pickle_by_value(module)
    wait_for_condition(
        lambda: requests.get(f"{PD_URL}/ping", timeout=5).status_code == 200,
        timeout=60,
    )


def wait_until_pd_recovered(model, num_routers, num_replicas, killed=()):
    """Wait until Serve has replaced killed replicas: every router tracks
    ``num_replicas`` replicas of each stage, none of them in ``killed``, and
    HAProxy reaches them all."""
    wait_for_condition(
        lambda: len(pd_broadcast("get_picks")) == num_routers
        and all(
            len(loads) == num_replicas and not set(killed) & set(loads)
            for stage in ("prefill", "decode")
            for loads in pd_loads(stage)
        ),
        timeout=600,
    )
    wait_for_pd_ready(model)


def pd_completion(model, prompt, headers=None, **body):
    """Complete ``prompt`` through the P/D router application. Returns the
    response and the request's picks (see ``PDRouter.get_picks``)."""
    request_id = uuid.uuid4().hex
    response = requests.post(
        f"{PD_URL}/v1/completions",
        json={
            "model": model,
            "prompt": prompt,
            "max_tokens": 8,
            "temperature": 0,
            **body,
        },
        headers={"x-request-id": request_id, **(headers or {})},
        timeout=120,
    )
    assert response.status_code == 200, response.text
    return response.json(), pd_picks(request_id)


def pd_picks(request_id):
    """The picks of a request, from the router that made them."""
    (picks,) = [
        picks[request_id] for picks in pd_broadcast("get_picks") if request_id in picks
    ]
    return picks


def pd_loads(stage):
    """Every router's {replica: load} for ``stage``."""
    return pd_broadcast("get_worker_loads", stage)


def pd_replicas(stage):
    return sorted(pd_loads(stage)[0])


def pd_other_replica(stage, replica):
    (other,) = set(pd_replicas(stage)) - {replica}
    return other


def wait_until_pd_idle(*, except_replica=None, num_requests=0):
    """Wait until no router has load booked on either stage, apart from
    ``num_requests`` bookings on ``except_replica``.

    Engines' lifecycle events free a request's bookings on every router."""
    wait_for_condition(
        lambda: all(
            load["active_requests"] == (num_requests if name == except_replica else 0)
            for stage in ("prefill", "decode")
            for loads in pd_loads(stage)
            for name, load in loads.items()
        ),
        timeout=30,
    )


def pd_book(stage, num_tokens, replica=None, session_id=None, prefill_done=False):
    """Book load on one router and wait until the replica mesh has shared it
    with the others. Returns (request id, chosen replica)."""
    before = pd_loads(stage)[0]
    router = serve.get_deployment_handle("LLMRouter", app_name=PD_ROUTER_APP_NAME)
    request_id, chosen = router.select_worker.remote(
        stage, num_tokens, replica, session_id
    ).result()
    if prefill_done:
        pd_broadcast("prefill_complete", stage, request_id)
    # Only prefill books the prompt's tokens, until its prefill is done.
    prefill_tokens = before[chosen]["potential_prefill_tokens"] + (
        num_tokens if stage == "prefill" and not prefill_done else 0
    )
    wait_for_condition(
        lambda: all(
            loads[chosen]["active_requests"] == before[chosen]["active_requests"] + 1
            and loads[chosen]["potential_prefill_tokens"] == prefill_tokens
            for loads in pd_loads(stage)
        ),
        timeout=30,
    )
    return request_id, chosen


def pd_free(stage, *request_ids):
    for request_id in request_ids:
        pd_broadcast("free_reservation", stage, request_id)


def wait_until_pd_cached(stage, prompt, replica, lora_name=None):
    """Wait until every router has indexed ``replica``'s KV-cache events for
    ``prompt``."""
    wait_for_condition(
        lambda: all(
            overlap[replica] > 0
            for overlap in pd_broadcast(
                "get_kv_overlap_blocks", stage, prompt, lora_name
            )
        ),
        timeout=30,
    )


def _haproxy_decode_servers():
    """How many decode replicas HAProxy routes to, per its admin socket."""
    sockets = os.path.join(
        os.path.dirname(RAY_SERVE_HAPROXY_SOCKET_PATH), "*", "admin.sock"
    )
    for path in glob.glob(sockets):
        try:
            with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as client:
                client.settimeout(5)
                client.connect(path)
                client.sendall(b"show stat\n")
                data = b""
                while chunk := client.recv(65536):
                    data += chunk
        except OSError:
            continue  # A stale socket from an earlier run.
        stats = HAProxyApi._parse_haproxy_csv_stats(data.decode(errors="replace"))
        return sum(
            server.is_up
            for name, server in stats.get("http-pd-backend", {}).items()
            if name.startswith("SERVE_REPLICA")
        )
    return 0


def wait_for_pd_ready(model):
    """Wait until HAProxy routes to every decode replica and reaches a router.

    Serve reports the applications running before HAProxy's last reload. Until
    then the router can pick a decode replica HAProxy doesn't know yet, and
    that request fails with a 503.
    """
    deployments = serve.status().applications[PD_BACKEND_APP_NAME].deployments
    (decode,) = [d for name, d in deployments.items() if name.startswith("Decode:")]
    wait_for_condition(
        lambda: _haproxy_decode_servers() == decode.replica_states["RUNNING"],
        timeout=120,
    )
    wait_for_condition(
        lambda: requests.post(
            f"{PD_URL}/v1/completions",
            json={"model": model, "prompt": "ready", "max_tokens": 1},
            timeout=30,
        ).status_code
        == 200,
        timeout=300,
        retry_interval_ms=1000,
    )


def load_pd_config(config_file):
    """A P/D Serve config next to this file, and its model ID."""
    config = ServeDeploySchema.model_validate(
        yaml.safe_load(Path(__file__).with_name(config_file).read_text())
    )
    model = config.applications[0].args["decode_config"]["model_loading_config"]
    return config, model["model_id"]


def shutdown_serve_and_wait_for_controller() -> None:
    """Shut Serve down and wait until the controller actor exits.

    ``serve.shutdown()`` may return after its client timeout while the controller is
    still finishing a healthy teardown. Waiting on its shutdown method gives us an
    object ref that resolves with ``RayActorError`` when the controller kills itself.
    """
    client = _get_global_client(raise_if_no_controller_running=False)
    controller = client._controller if client is not None else None

    serve.shutdown()
    if controller is None:
        return

    try:
        ray.get(controller.graceful_shutdown.remote())
    except RayActorError:
        pass


def deploy_pd_apps(config_file):
    """Deploy a P/D Serve config's applications with the introspection
    ``PDRouter`` as the router. Returns the model ID."""
    config, model = load_pd_config(config_file)
    if not ray.is_initialized():
        ray.init(address="auto")
    shutdown_serve_and_wait_for_controller()
    with patch_ingress():
        for app in config.applications:
            serve.run(
                import_attr(app.import_path)(app.args),
                name=app.name,
                route_prefix=app.route_prefix,
            )
    wait_for_pd_ready(model)
    return model
