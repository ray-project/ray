"""KV-aware P/D routing through HAProxy, with real NIXL transfers.

Two prefill (P) and two decode (D) replicas behind two router replicas. Each
router tracks the two stages separately.
"""

import sys
import uuid

import pytest
import requests

import ray
from ray import serve
from ray._common.test_utils import wait_for_condition

from utils import (
    PD_URL,
    PING_APP_NAME,
    PendingCompletion,
    deploy_pd_apps,
    kill_serve_replica,
    pd_book,
    pd_broadcast,
    pd_completion,
    pd_free,
    pd_loads,
    pd_other_replica,
    pd_picks,
    pd_prefill_paused,
    pd_prefill_unfinished,
    pd_replicas,
    reload_haproxy,
    shutdown_serve_and_wait_for_controller,
    wait_until_pd_cached,
    wait_until_pd_idle,
    wait_until_pd_recovered,
)


def _new_prompt():
    """A few hundred tokens that no replica has cached."""
    return f"Case {uuid.uuid4().hex}: " + "Notes from a mountain station. " * 60


@pytest.mark.requires_4GPU
class TestPDKVRouting:
    @pytest.fixture(scope="class")
    def model(self):
        model = deploy_pd_apps("serve_pd_kv_router.yaml")
        yield model
        shutdown_serve_and_wait_for_controller()

    @pytest.fixture(autouse=True)
    def idle(self, model):
        """Every test starts and ends with no load booked on any router."""
        wait_until_pd_idle()
        yield
        wait_until_pd_idle()

    def test_stages_sync_separately(self, model):
        """A router's prefill tracker meshes with the other router's prefill
        tracker and hears only prefill replicas' lifecycle events. Likewise
        for decode."""
        endpoints = {}
        for stage in ("prefill", "decode"):
            peers = pd_broadcast("get_replica_mesh_peers", stage)
            sources = pd_broadcast("get_lifecycle_sources", stage)
            assert [len(p) for p in peers] == [1, 1]
            assert [len(s) for s in sources] == [2, 2]
            endpoints[stage] = {e for group in peers + sources for e in group}
        assert endpoints["prefill"].isdisjoint(endpoints["decode"])

    def test_prefill_pick_by_cache_and_load(self, model):
        """A cached prompt returns to its P replica, until that replica's
        prefill queue outweighs the cache hit."""
        prompt = _new_prompt()
        cached_on = pd_completion(model, prompt)[1]["prefill"]
        other = pd_other_replica("prefill", cached_on)
        wait_until_pd_cached("prefill", prompt, cached_on)
        for _ in range(4):
            wait_until_pd_idle()
            assert pd_completion(model, prompt)[1]["prefill"] == cached_on

        # A short queue costs less than prefilling the prompt from scratch.
        wait_until_pd_idle()
        short, _ = pd_book("prefill", 64, cached_on)
        assert pd_completion(model, prompt)[1]["prefill"] == cached_on
        # A long queue costs more.
        wait_until_pd_idle(except_replica=cached_on, num_requests=1)
        long, _ = pd_book("prefill", 4000, cached_on)
        assert pd_completion(model, prompt)[1]["prefill"] == other
        for _ in range(4):
            wait_until_pd_idle(except_replica=cached_on, num_requests=2)
            assert pd_completion(model, _new_prompt())[1]["prefill"] == other
        pd_free("prefill", short, long)

    def test_prefill_pick_ignores_decode_load(self, model):
        """A request leaves the prefill trackers once its prefill is done, while
        it's still decoding. The KV blocks a P replica holds for such requests
        only break ties."""
        prompt = _new_prompt()
        request_id = uuid.uuid4().hex
        with requests.post(
            f"{PD_URL}/v1/completions",
            json={
                "model": model,
                "prompt": prompt,
                "max_tokens": 2000,
                "ignore_eos": True,
                "stream": True,
            },
            headers={"x-request-id": request_id},
            stream=True,
            timeout=120,
        ) as stream:
            # Dropping the iterator would close the connection and abort decode.
            lines = stream.iter_lines()
            next(line for line in lines if line.startswith(b"data: "))
            picks = pd_picks(request_id)
            wait_for_condition(
                lambda: all(
                    load["active_requests"] == 0
                    for loads in pd_loads("prefill")
                    for load in loads.values()
                ),
                timeout=30,
            )
            for loads in pd_loads("decode"):
                assert loads[picks["decode"]]["active_requests"] == 1
            wait_until_pd_cached("prefill", prompt, picks["prefill"])
            assert pd_completion(model, prompt)[1]["prefill"] == picks["prefill"]
        wait_until_pd_idle()

        # One P replica holds many KV blocks for a request past prefill, the
        # other a short prefill queue. The queue decides.
        blocks_only, holder = pd_book("prefill", 4000, prefill_done=True)
        queued, _ = pd_book("prefill", 64, pd_other_replica("prefill", holder))
        assert pd_completion(model, _new_prompt())[1]["prefill"] == holder
        pd_free("prefill", blocks_only, queued)

    def test_decode_pick_by_decode_load(self, model):
        """A little decode load on the D replica that has the prompt cached
        sends the prompt to the other one: the cache hit earns no credit."""
        prompt = _new_prompt()
        cached_on = pd_completion(model, prompt)[1]["decode"]
        wait_until_pd_cached("decode", prompt, cached_on)
        wait_until_pd_idle()
        light, _ = pd_book("decode", 64, cached_on)
        other = pd_other_replica("decode", cached_on)
        assert pd_completion(model, prompt)[1]["decode"] == other
        pd_free("decode", light)

    @pytest.mark.parametrize(
        "body",
        [
            # Rejected before it reaches P's engine, which never reports it.
            {"n": 0},
            # Rejected by P's engine, which reports it finished.
            {"logprobs": 100},
        ],
    )
    def test_prefill_error_reaches_client(self, model, body):
        """A request P rejects comes back as P's error. Its prefill booking is
        freed either way, which the ``idle`` fixture checks."""
        response = requests.post(
            f"{PD_URL}/v1/completions",
            json={"model": model, "prompt": _new_prompt(), **body},
            timeout=120,
        )
        assert response.status_code == 400, response.text
        assert response.json()["error"]["code"] == 400

    @pytest.mark.parametrize("stage", ["prefill", "decode"])
    def test_session_sticks_to_replica(self, model, stage):
        """A session keeps its replica of each stage on every router, even when
        the stage's other replica has the prompt cached and less load."""
        session = uuid.uuid4().hex
        headers = {"x-session-id": session}
        home = pd_completion(model, _new_prompt(), headers=headers)[1][stage]
        other = pd_other_replica(stage, home)
        wait_until_pd_idle()

        booked_home, _ = pd_book(stage, 4000, home)
        prompt = _new_prompt()
        assert pd_completion(model, prompt)[1][stage] == other
        wait_until_pd_cached(stage, prompt, other)

        # Without the session the prompt returns to the other replica.
        wait_until_pd_idle(except_replica=home, num_requests=1)
        assert pd_completion(model, prompt)[1][stage] == other
        for _ in range(4):
            wait_until_pd_idle(except_replica=home, num_requests=1)
            picks = pd_completion(model, prompt, headers=headers)[1]
            assert picks[stage] == home
        # The replica mesh shares the binding with every router's tracker.
        booked = pd_broadcast("select_worker", stage, 64, None, session)
        assert {replica for _, replica in booked} == {home}
        wait_until_pd_idle(except_replica=home, num_requests=1 + len(booked))
        pd_free(stage, booked_home, *(request_id for request_id, _ in booked))

    def test_session_sticks_to_router_replica(self, model):
        """HAProxy hashes a session to one router replica. Requests without a
        session take turns."""
        headers = {"x-session-id": uuid.uuid4().hex}
        session_routers = {
            pd_completion(model, _new_prompt(), headers=headers)[1]["router"]
            for _ in range(6)
        }
        assert len(session_routers) == 1
        other_routers = {
            pd_completion(model, _new_prompt())[1]["router"] for _ in range(6)
        }
        assert len(other_routers) == 2

    def test_messages_request_is_split(self, model):
        """The router runs an Anthropic messages request's prefill on a prefill
        replica, and the decode replica pulls its KV cache from there."""
        request_id = uuid.uuid4().hex
        response = requests.post(
            f"{PD_URL}/v1/messages",
            json={
                "model": model,
                "max_tokens": 8,
                "messages": [{"role": "user", "content": _new_prompt()}],
            },
            headers={"x-request-id": request_id},
            timeout=120,
        )
        assert response.status_code == 200, response.text
        body = response.json()
        assert body["type"] == "message"
        assert set(pd_picks(request_id)) == {"prefill", "decode", "router"}

    @pytest.mark.parametrize("fault", ["client_disconnect", "route_timeout"])
    def test_fault_during_prefill_frees_it(self, model, fault):
        """A fault while a request waits for prefill fails the request, frees
        its bookings on every router, and drops it from the prefill replica's
        engine, all before prefill runs."""
        with pd_prefill_paused():
            request = PendingCompletion(model, _new_prompt())
            wait_for_condition(lambda: pd_prefill_unfinished() == 1)
            if fault == "client_disconnect":
                request.disconnect()
            else:
                assert request.response() == (503, "router_timeout")
            wait_until_pd_idle()
            wait_for_condition(lambda: pd_prefill_unfinished() == 0)

    def test_router_dies_during_prefill(self, model):
        """A router replica that dies while its request waits for prefill fails
        the request. The prefill replica still runs it, and its completion
        frees the request's bookings on the other router."""
        num_routers = len(pd_broadcast("get_picks"))
        num_replicas = len(pd_replicas("prefill"))
        with pd_prefill_paused():
            request = PendingCompletion(model, _new_prompt())
            wait_for_condition(lambda: pd_prefill_unfinished() == 1)
            (router,) = [
                actor
                for actor in pd_broadcast("get_actor_of_request", request.request_id)
                if actor is not None
            ]
            ray.kill(router)
            assert request.response() == (503, "router_timeout")
        wait_for_condition(lambda: pd_prefill_unfinished() == 0)
        wait_until_pd_recovered(model, num_routers, num_replicas)

    def test_haproxy_reload_during_prefill(self, model):
        """An HAProxy reload while a request waits for prefill doesn't cut it:
        the old HAProxy process finishes it."""
        try:
            with pd_prefill_paused():
                request = PendingCompletion(model, _new_prompt())
                wait_for_condition(lambda: pd_prefill_unfinished() == 1)
                reload_haproxy()
            assert request.response()[0] == 200
        finally:
            # Deleting it waits out the replica's drain, longer than the
            # route timeout, so it runs after the request finishes.
            serve.delete(PING_APP_NAME)

    def test_prefill_replica_dies_during_prefill(self, model):
        """A prefill replica that dies while a request waits for prefill fails
        the request and frees its bookings on every router.

        The decode replicas still hold the dead replica's GPU memory, so the
        test restarts them too. Only then can Serve start the replacement.
        """
        num_routers = len(pd_broadcast("get_picks"))
        num_replicas = len(pd_replicas("prefill"))
        decode_replicas = pd_replicas("decode")
        with pd_prefill_paused():
            request = PendingCompletion(model, _new_prompt())
            wait_for_condition(lambda: pd_prefill_unfinished() == 1)
            prefill = pd_picks(request.request_id)["prefill"]
            kill_serve_replica(prefill)
            assert request.response()[0] == 503
            wait_until_pd_idle()
        for replica in decode_replicas:
            kill_serve_replica(replica)
        wait_until_pd_recovered(
            model, num_routers, num_replicas, killed=[prefill, *decode_replicas]
        )


if __name__ == "__main__":
    sys.exit(pytest.main(["-v", "-s", __file__]))
