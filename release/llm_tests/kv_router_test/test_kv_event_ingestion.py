import contextlib
import itertools
import sys
from typing import Dict, List, Optional
from unittest.mock import patch

import pytest
from vllm.distributed.kv_events import (
    BlockRemoved,
    BlockStored,
    KVEventBatch,
    ZmqEventPublisher,
)

from ray import serve
from ray._common.test_utils import async_wait_for_condition
from ray.llm._internal.serve.routing_policies.kv_aware.constants import (
    DECODE_SELECTION_SVC_ENV,
    PREFILL_SELECTION_SVC_ENV,
    REQUEST_TOKEN_IDS_KWARG,
    SELECTION_MODEL_NAME,
    SELECTION_ROUTING_GROUP,
)
from ray.llm._internal.serve.routing_policies.kv_aware.kv_token_tracker import (
    KVTokenTracker,
    get_selection_svc_env,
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

BLOCK_SIZE = 16
MAX_NUM_BATCHED_TOKENS = 8192


class _TestKVTokenTracker(KVTokenTracker):
    """KVTokenTracker augmented with test-only introspection.

    The tracker is a plain object built by the LLMRouter, so these tests
    construct it and drive its methods directly (no actor, no ``.remote()``).
    """

    async def get_candidate_worker_ids(self) -> List[int]:
        """(Test only) The workers currently tracked from running replicas."""
        return sorted(self._replica_id_by_worker)

    def get_registered_worker_ids(self) -> List[int]:
        """(Test only) Worker ids the selection service can currently schedule."""
        if self._svc is None:
            return []
        workers = self._svc.list_workers(
            model_name=SELECTION_MODEL_NAME, routing_group=SELECTION_ROUTING_GROUP
        )
        return sorted(
            w["worker_id"] for w in workers if w["lifecycle"] == "schedulable"
        )

    async def get_kv_overlap_blocks(
        self, token_ids: List[int], lora_name: Optional[str] = None
    ) -> Dict[int, int]:
        """(Test only) Per-worker device-tier KV overlap blocks for a token sequence.

        Returns the number of leading blocks of ``token_ids`` each worker has cached.
        """
        scores = await self.get_kv_overlap_scores(token_ids, lora_name)
        return {
            worker_id: score["device_blocks"] for worker_id, score in scores.items()
        }

    async def get_kv_overlap_scores(
        self, token_ids: List[int], lora_name: Optional[str] = None
    ) -> Dict[int, dict]:
        """(Test only) Per-worker overlap across every KV storage tier.

        ``lora_name`` picks the LoRA namespace to score in; the selection
        service salts its KV hashes with it.
        """
        if self._svc is None:
            return {}
        scores = await self._svc.overlap_scores(
            {
                "model_name": SELECTION_MODEL_NAME,
                "routing_group": SELECTION_ROUTING_GROUP,
                "token_ids": list(token_ids),
                "lora_name": lora_name,
            }
        )
        return {worker["worker_id"]: worker for worker in scores["workers"]}

    async def get_potential_loads(self, token_ids: List[int]) -> Dict[int, dict]:
        """(Test only) Per-worker projected load for routing ``token_ids``."""
        if self._svc is None:
            return {}
        loads = await self._svc.potential_loads(
            {
                "model_name": SELECTION_MODEL_NAME,
                "routing_group": SELECTION_ROUTING_GROUP,
                "token_ids": list(token_ids),
            }
        )
        return {load["worker_id"]: load for load in loads}

    def get_loads(self) -> Dict[int, dict]:
        """(Test only) Current per-worker active load."""
        if self._svc is None:
            return {}
        model_loads = self._svc.loads(
            model_name=SELECTION_MODEL_NAME, routing_group=SELECTION_ROUTING_GROUP
        )
        if not model_loads:
            return {}
        return {load["worker_id"]: load for load in model_loads[0]["loads"]}


class _LocalKVTokenTracker(_TestKVTokenTracker):
    """The real KVTokenTracker with Serve LongPoll tracking disabled as there is
    no Serve controller in these tests; tests drive _on_deployment_targets
    directly with synthetic replica snapshots."""

    def __init__(self, selection_svc_env: Optional[Dict[str, str]] = None):
        with patch.object(serve, "get_replica_context") as get_context:
            get_context.return_value.replica_id = ReplicaID(
                unique_id="local-router",
                deployment_id=DeploymentID(name="LLMRouter", app_name="app"),
            )
            super().__init__(selection_svc_env=selection_svc_env)

    def _start_replica_tracking(self) -> None:
        pass


class FakeReplica:
    """Mocks a real LLM replica's engine KV-event emission.

    It runs no engine; instead it publishes synthetic KV events through vLLM's
    real ``ZmqEventPublisher`` -- the exact path and wire format a real engine
    uses to emit KV events over ZMQ -- so the selection service's connect-out
    listener ingests them identically to production.
    """

    def __init__(self, port: int):
        self._port = port
        self._replay_port = port + 1000
        self._pub = ZmqEventPublisher(
            data_parallel_rank=0,
            endpoint=f"tcp://*:{port}",
            replay_endpoint=f"tcp://*:{self._replay_port}",
            topic="",
        )

    def endpoint(self) -> str:
        return f"tcp://127.0.0.1:{self._port}"

    def replay_endpoint(self) -> str:
        return f"tcp://127.0.0.1:{self._replay_port}"

    def publish_stored(
        self,
        block_hashes,
        token_ids,
        medium="GPU",
        lora_name=None,
        parent_block_hash=None,
    ) -> None:
        self._pub.publish(
            KVEventBatch(
                ts=1.0,
                events=[
                    BlockStored(
                        block_hashes=list(block_hashes),
                        parent_block_hash=parent_block_hash,
                        token_ids=list(token_ids),
                        block_size=BLOCK_SIZE,
                        lora_id=None,
                        medium=medium,
                        # vLLM sets this to the name of the request's adapter.
                        lora_name=lora_name,
                    )
                ],
            )
        )

    def publish_removed(self, block_hashes, medium="GPU") -> None:
        self._pub.publish(
            KVEventBatch(
                ts=2.0,
                events=[BlockRemoved(block_hashes=list(block_hashes), medium=medium)],
            )
        )

    def close(self) -> None:
        self._pub.shutdown()


def running_replica(
    unique_id: str, endpoint: str, replay_endpoint: str, dp_rank: int = 0
):
    """A RunningReplicaInfo whose routing_stats advertise a KV-events endpoint,
    exactly as a real replica's record_routing_stats would surface it."""
    return RunningReplicaInfo(
        replica_id=ReplicaID(
            unique_id=unique_id,
            deployment_id=DeploymentID(name="llm", app_name="app"),
        ),
        node_id="node-1",
        node_ip="127.0.0.1",
        availability_zone=None,
        actor_name=f"actor-{unique_id}",
        max_ongoing_requests=10,
        routing_stats={
            "kv_event_metadata": {
                "endpoint": endpoint,
                "block_size": BLOCK_SIZE,
                "max_num_batched_tokens": MAX_NUM_BATCHED_TOKENS,
                "dp_rank": dp_rank,
                "replay_endpoint": replay_endpoint,
            }
        },
    )


def targets(*replicas):
    return DeploymentTargetInfo(is_available=True, running_replicas=list(replicas))


async def wait_registered(tracker, worker_ids):
    await async_wait_for_condition(
        lambda: tracker.get_registered_worker_ids() == sorted(worker_ids),
        timeout=15,
    )


async def wait_for_overlap(
    tracker, token_ids, predicate, publish=None, timeout=30, lora_name=None
):
    """Poll the tracker's overlap view until ``predicate`` holds."""

    async def condition():
        if publish is not None:
            publish()
        try:
            overlap = await tracker.get_kv_overlap_blocks(list(token_ids), lora_name)
        except Exception:
            return False
        return predicate(overlap)

    await async_wait_for_condition(condition, timeout=timeout, retry_interval_ms=500)


async def wait_for_overlap_scores(
    tracker, token_ids, predicate, publish=None, timeout=30
):
    """Poll the tracker's tiered overlap view until ``predicate`` holds."""

    async def condition():
        if publish is not None:
            publish()
        try:
            scores = await tracker.get_kv_overlap_scores(list(token_ids))
        except Exception:
            return False
        return predicate(scores)

    await async_wait_for_condition(condition, timeout=timeout, retry_interval_ms=500)


async def book_uncached_load(tracker, worker_id, count, base):
    """Book ``count`` reservations of distinct, uncached tokens onto ``worker_id``
    so each adds full prefill load to it; returns their reservation ids."""
    reservation_ids = []
    for i in range(count):
        reservation_id = f"load-{base}-{i}"
        start = base + i * 4 * BLOCK_SIZE
        token_ids = list(range(start, start + 4 * BLOCK_SIZE))
        selection = await tracker.select_worker(reservation_id, token_ids, [worker_id])
        assert selection["worker_id"] == worker_id
        assert selection["effective_prefill_tokens"] == len(token_ids)
        reservation_ids.append(reservation_id)
    return reservation_ids


async def book_decode_load(tracker, worker_id, reservation_id, token_ids):
    """Book a request and mark its prefill complete, so its blocks count as
    decode load."""
    selection = await tracker.select_worker(reservation_id, token_ids, [worker_id])
    assert selection["worker_id"] == worker_id
    await tracker._svc.prefill_complete(reservation_id)
    return reservation_id


@contextlib.asynccontextmanager
async def two_replicas(selection_svc_env, port):
    """A tracker with ``selection_svc_env`` and two registered replicas, A and
    B. Yields the tracker and each replica with its worker id."""
    tracker = _LocalKVTokenTracker(selection_svc_env)
    a, b = FakeReplica(port), FakeReplica(port + 1)
    worker_a, worker_b = get_worker_id("replica-A"), get_worker_id("replica-B")
    try:
        tracker._on_deployment_targets(
            targets(
                running_replica("replica-A", a.endpoint(), a.replay_endpoint()),
                running_replica("replica-B", b.endpoint(), b.replay_endpoint()),
            )
        )
        await wait_registered(tracker, [worker_a, worker_b])
        yield tracker, (a, worker_a), (b, worker_b)
    finally:
        a.close()
        b.close()


async def cache_prefix(tracker, replica, token_ids, num_blocks):
    """Store the first ``num_blocks`` blocks of ``token_ids`` on ``replica``."""
    replica, worker_id = replica
    prefix = token_ids[: num_blocks * BLOCK_SIZE]
    await wait_for_overlap(
        tracker,
        prefix,
        lambda overlap: overlap.get(worker_id) == num_blocks,
        publish=lambda: replica.publish_stored(range(1, num_blocks + 1), prefix),
    )


# First token of each booked request's prompt, so no two prompts share a block.
_BOOKED_PROMPT_STARTS = itertools.count(10**6, 10**4)


async def book_blocks(tracker, worker_id, request_id, num_blocks, prefill_done):
    """Book a request of ``num_blocks`` uncached blocks on ``worker_id``."""
    start = next(_BOOKED_PROMPT_STARTS)
    token_ids = list(range(start, start + num_blocks * BLOCK_SIZE))
    selection = await tracker.select_worker(request_id, token_ids, [worker_id])
    assert selection["worker_id"] == worker_id
    if prefill_done:
        await tracker._svc.prefill_complete(request_id)


class TestKvEventIngestion:
    """Validates that a replica advertises its vLLM ZMQ PUB endpoint on the
    LongPoll snapshot -> the KVTokenTracker registers it -> the selection
    service's connect-out listener -> the global KV indexer."""

    @pytest.mark.asyncio
    async def test_register_then_ingest_events(self):
        """A replica appearing on the snapshot with a KV-events endpoint makes the
        selection service dial it and index the KV events it publishes."""
        tracker = _LocalKVTokenTracker()
        replica = FakeReplica(23901)
        try:
            worker_id = get_worker_id("replica-A")
            # The LongPoll snapshot now carries this replica's KV-events endpoint.
            tracker._on_deployment_targets(
                targets(
                    running_replica(
                        "replica-A", replica.endpoint(), replica.replay_endpoint()
                    )
                )
            )
            await wait_registered(tracker, [worker_id])

            # Two full blocks of prompt; once ingested both overlap the query.
            token_ids = list(range(2 * BLOCK_SIZE))
            await wait_for_overlap(
                tracker,
                token_ids,
                lambda overlap: overlap.get(worker_id) == 2,
                publish=lambda: replica.publish_stored([101, 102], token_ids),
            )

            # Removing the leaf block drops it from the worker's overlap.
            await wait_for_overlap(
                tracker,
                token_ids,
                lambda overlap: overlap.get(worker_id) == 1,
                publish=lambda: replica.publish_removed([102]),
            )
        finally:
            replica.close()

    @pytest.mark.asyncio
    async def test_per_worker_isolation(self):
        """Each worker's overlap reflects only the blocks its own replica cached."""
        tracker = _LocalKVTokenTracker()
        a = FakeReplica(23902)
        b = FakeReplica(23903)
        workers = {
            "replica-A": get_worker_id("replica-A"),
            "replica-B": get_worker_id("replica-B"),
        }
        try:
            # Both replicas advertise their endpoints in a single snapshot.
            tracker._on_deployment_targets(
                targets(
                    running_replica("replica-A", a.endpoint(), a.replay_endpoint()),
                    running_replica("replica-B", b.endpoint(), b.replay_endpoint()),
                )
            )
            await wait_registered(tracker, list(workers.values()))

            tokens_a = list(range(BLOCK_SIZE))
            tokens_b = list(range(BLOCK_SIZE, 2 * BLOCK_SIZE))

            await wait_for_overlap(
                tracker,
                tokens_a,
                lambda overlap: overlap.get(workers["replica-A"]) == 1,
                publish=lambda: a.publish_stored([201], tokens_a),
            )
            await wait_for_overlap(
                tracker,
                tokens_b,
                lambda overlap: overlap.get(workers["replica-B"]) == 1,
                publish=lambda: b.publish_stored([301], tokens_b),
            )
            # A's content does not overlap B's worker and vice versa.
            overlap_a = await tracker.get_kv_overlap_blocks(tokens_a)
            assert overlap_a.get(workers["replica-B"], 0) == 0
        finally:
            a.close()
            b.close()

    @pytest.mark.asyncio
    async def test_departed_replica_is_evicted(self):
        """A replica dropping off the snapshot tears down its listener and drops
        it from the selection service catalog."""
        tracker = _LocalKVTokenTracker()
        replica = FakeReplica(23904)
        worker_id = get_worker_id("replica-A")
        try:
            tracker._on_deployment_targets(
                targets(
                    running_replica(
                        "replica-A", replica.endpoint(), replica.replay_endpoint()
                    )
                )
            )
            token_ids = list(range(2 * BLOCK_SIZE))
            await wait_for_overlap(
                tracker,
                token_ids,
                lambda overlap: overlap.get(worker_id) == 2,
                publish=lambda: replica.publish_stored([401, 402], token_ids),
            )

            # The replica departs: an empty snapshot evicts its worker.
            tracker._on_deployment_targets(targets())
            await wait_registered(tracker, [])
            assert await tracker.get_candidate_worker_ids() == []
        finally:
            replica.close()

    @pytest.mark.asyncio
    async def test_select_worker_prefers_overlap(self):
        """select_worker scores via the selection service and picks the worker
        whose cached blocks overlap the prompt, within the allowed candidate set."""
        tracker = _LocalKVTokenTracker()
        a = FakeReplica(23905)
        b = FakeReplica(23906)
        worker_a = get_worker_id("replica-A")
        worker_b = get_worker_id("replica-B")
        try:
            tracker._on_deployment_targets(
                targets(
                    running_replica("replica-A", a.endpoint(), a.replay_endpoint()),
                    running_replica("replica-B", b.endpoint(), b.replay_endpoint()),
                )
            )
            await wait_registered(tracker, [worker_a, worker_b])

            # A caches the prompt's two blocks; B caches nothing.
            token_ids = list(range(2 * BLOCK_SIZE))
            await wait_for_overlap(
                tracker,
                token_ids,
                lambda overlap: overlap.get(worker_a) == 2,
                publish=lambda: a.publish_stored([501, 502], token_ids),
            )

            selection = await tracker.select_worker(
                "req-1", token_ids, [worker_a, worker_b]
            )
            assert selection["worker_id"] == worker_a
            assert selection["overlap_tokens"] >= BLOCK_SIZE
        finally:
            a.close()
            b.close()

    @pytest.mark.asyncio
    async def test_lora_adapters_index_into_separate_namespaces(self):
        """Two replicas cache the same tokens under different adapter names.

        vLLM stamps the adapter name on its KV events and the selection service
        salts its block hashes with it, so each adapter matches only the replica
        that served it and the base model matches neither.
        """
        tracker = _LocalKVTokenTracker()
        a = FakeReplica(23915)
        b = FakeReplica(23916)
        worker_a = get_worker_id("replica-A")
        worker_b = get_worker_id("replica-B")
        try:
            tracker._on_deployment_targets(
                targets(
                    running_replica("replica-A", a.endpoint(), a.replay_endpoint()),
                    running_replica("replica-B", b.endpoint(), b.replay_endpoint()),
                )
            )
            await wait_registered(tracker, [worker_a, worker_b])

            # Identical tokens on both replicas; only the adapter name differs.
            token_ids = list(range(2 * BLOCK_SIZE))
            await wait_for_overlap(
                tracker,
                token_ids,
                lambda overlap: overlap.get(worker_a) == 2,
                publish=lambda: a.publish_stored(
                    [601, 602], token_ids, lora_name="adapter-a"
                ),
                lora_name="adapter-a",
            )
            await wait_for_overlap(
                tracker,
                token_ids,
                lambda overlap: overlap.get(worker_b) == 2,
                publish=lambda: b.publish_stored(
                    [701, 702], token_ids, lora_name="adapter-b"
                ),
                lora_name="adapter-b",
            )

            # Neither adapter sees the other's blocks
            overlap_a = await tracker.get_kv_overlap_blocks(token_ids, "adapter-a")
            overlap_b = await tracker.get_kv_overlap_blocks(token_ids, "adapter-b")
            assert overlap_a[worker_b] == 0
            assert overlap_b[worker_a] == 0
            # The base model sees neither.
            base_overlap = await tracker.get_kv_overlap_blocks(token_ids)
            assert set(base_overlap.values()) == {0}

            # Scoring the same prompt under each adapter picks its replica.
            for index, (lora_name, expected) in enumerate(
                (("adapter-a", worker_a), ("adapter-b", worker_b))
            ):
                selection = await tracker.select_worker(
                    f"req-lora-{index}",
                    token_ids,
                    [worker_a, worker_b],
                    lora_name=lora_name,
                )
                assert selection["worker_id"] == expected
                assert selection["effective_prefill_tokens"] == 0

            # The base model has nothing cached, so it still pays full prefill.
            selection = await tracker.select_worker(
                "req-lora-base", token_ids, [worker_a, worker_b]
            )
            assert selection["effective_prefill_tokens"] == len(token_ids)
        finally:
            a.close()
            b.close()

    @pytest.mark.asyncio
    async def test_cpu_offload_routing(self):
        """CPU overlap breaks GPU-overlap ties but loses to a larger GPU hit."""
        tracker = _LocalKVTokenTracker()
        a = FakeReplica(23913)
        b = FakeReplica(23914)
        worker_a = get_worker_id("replica-A")
        worker_b = get_worker_id("replica-B")
        block_hashes = [701, 702, 703]
        token_ids = list(range(3 * BLOCK_SIZE))
        try:
            tracker._on_deployment_targets(
                targets(
                    running_replica("replica-A", a.endpoint(), a.replay_endpoint()),
                    running_replica("replica-B", b.endpoint(), b.replay_endpoint()),
                )
            )
            await wait_registered(tracker, [worker_a, worker_b])

            a.publish_stored(block_hashes, token_ids)
            a.publish_stored(block_hashes, token_ids, medium="CPU")
            a.publish_removed(block_hashes[1:])
            b.publish_stored(block_hashes[:1], token_ids[:BLOCK_SIZE])
            await wait_for_overlap_scores(
                tracker,
                token_ids,
                lambda scores: (
                    scores.get(worker_a, {}).get("device_blocks") == 1
                    and scores.get(worker_a, {}).get("host_pinned_extension_blocks")
                    == 2
                    and scores.get(worker_b, {}).get("device_blocks") == 1
                ),
            )

            cpu_selection = await tracker.select_worker(
                "cpu-tiebreak", token_ids, [worker_a, worker_b]
            )
            assert cpu_selection["worker_id"] == worker_a
            await tracker._svc.free_reservation("cpu-tiebreak")

            # Like an engine, B stores only the blocks it doesn't hold yet.
            b.publish_stored(
                block_hashes[1:],
                token_ids[BLOCK_SIZE:],
                parent_block_hash=block_hashes[0],
            )
            await wait_for_overlap_scores(
                tracker,
                token_ids,
                lambda scores: scores.get(worker_b, {}).get("device_blocks") == 3,
            )

            scores = await tracker.get_kv_overlap_scores(token_ids)
            assert scores[worker_a]["host_pinned_extension_blocks"] == 2

            gpu_selection = await tracker.select_worker(
                "gpu-hit", token_ids, [worker_a, worker_b]
            )
            assert gpu_selection["worker_id"] == worker_b
            assert gpu_selection["effective_prefill_tokens"] == 0
            await tracker._svc.free_reservation("gpu-hit")

            b.publish_removed(block_hashes)
            await wait_for_overlap(
                tracker,
                token_ids,
                lambda overlap: overlap.get(worker_b) == 0,
            )

            cpu_selection = await tracker.select_worker(
                "cpu-reload", token_ids, [worker_a, worker_b]
            )
            assert cpu_selection["worker_id"] == worker_a
            assert 0 < cpu_selection["effective_prefill_tokens"] < len(token_ids)
        finally:
            a.close()
            b.close()

    @pytest.mark.asyncio
    async def test_select_worker_prefers_lower_load(self):
        """With equal KV overlap on both workers, select_worker routes to the
        worker carrying less active load. Booking heavy load onto one worker
        sends the next equally-overlapping request to the other."""
        tracker = _LocalKVTokenTracker()
        a = FakeReplica(23907)
        b = FakeReplica(23908)
        worker_a = get_worker_id("replica-A")
        worker_b = get_worker_id("replica-B")
        try:
            tracker._on_deployment_targets(
                targets(
                    running_replica("replica-A", a.endpoint(), a.replay_endpoint()),
                    running_replica("replica-B", b.endpoint(), b.replay_endpoint()),
                )
            )
            await wait_registered(tracker, [worker_a, worker_b])

            # Both replicas cache the same prompt blocks: overlap is equal, so the
            # selection turns purely on each worker's active load.
            token_ids = list(range(2 * BLOCK_SIZE))
            await wait_for_overlap(
                tracker,
                token_ids,
                lambda overlap: overlap.get(worker_a) == 2,
                publish=lambda: a.publish_stored([601, 602], token_ids),
            )
            await wait_for_overlap(
                tracker,
                token_ids,
                lambda overlap: overlap.get(worker_b) == 2,
                publish=lambda: b.publish_stored([601, 602], token_ids),
            )

            # Heavy active load on A (uncached prompts -> full prefill load): the
            # equally-overlapping request is routed to the idle worker B.
            load_a = await book_uncached_load(tracker, worker_a, count=8, base=100_000)
            loads = await tracker.get_potential_loads(token_ids)
            assert (
                loads[worker_a]["potential_prefill_tokens"]
                > loads[worker_b]["potential_prefill_tokens"]
            )
            selection = await tracker.select_worker(
                "probe-1", token_ids, [worker_a, worker_b]
            )
            assert selection["worker_id"] == worker_b

            # Free A and load B instead: the choice flips to A.
            for reservation_id in load_a:
                await tracker._svc.free_reservation(reservation_id)
            await book_uncached_load(tracker, worker_b, count=8, base=500_000)
            loads = await tracker.get_potential_loads(token_ids)
            assert (
                loads[worker_b]["potential_prefill_tokens"]
                > loads[worker_a]["potential_prefill_tokens"]
            )
            selection = await tracker.select_worker(
                "probe-2", token_ids, [worker_a, worker_b]
            )
            assert selection["worker_id"] == worker_a
        finally:
            a.close()
            b.close()

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "selection_svc_env,cached_replica_wins",
        [({}, True), ({"DYN_ROUTER_KV_OVERLAP_SCORE_CREDIT": "0"}, False)],
    )
    async def test_selection_svc_env_reaches_selection_service(
        self, selection_svc_env, cached_replica_wins
    ):
        """The tracker's selection_svc_env sets its selection service's router
        config. A caches the prompt but already has a request booked. With the
        default overlap credit, A's cache outweighs that load. With no credit,
        the idle replica B wins."""
        tracker = _LocalKVTokenTracker(selection_svc_env)
        a = FakeReplica(23927)
        b = FakeReplica(23928)
        worker_a = get_worker_id("replica-A")
        worker_b = get_worker_id("replica-B")
        try:
            tracker._on_deployment_targets(
                targets(
                    running_replica("replica-A", a.endpoint(), a.replay_endpoint()),
                    running_replica("replica-B", b.endpoint(), b.replay_endpoint()),
                )
            )
            await wait_registered(tracker, [worker_a, worker_b])

            token_ids = list(range(16 * BLOCK_SIZE))
            await wait_for_overlap(
                tracker,
                token_ids,
                lambda overlap: overlap.get(worker_a) == 16,
                publish=lambda: a.publish_stored(range(801, 817), token_ids),
            )
            await book_uncached_load(tracker, worker_a, count=1, base=900_000)

            selection = await tracker.select_worker(
                "probe", token_ids, [worker_a, worker_b]
            )
            expected = worker_a if cached_replica_wins else worker_b
            assert selection["worker_id"] == expected
        finally:
            a.close()
            b.close()

    @pytest.mark.asyncio
    async def test_select_worker_prefers_lower_decode_load(self):
        """With equal KV overlap and no active prefill, a decoding request on
        one worker makes the selector choose the lower decode-load worker."""
        tracker = _LocalKVTokenTracker()
        a = FakeReplica(23909)
        b = FakeReplica(23910)
        worker_a = get_worker_id("replica-A")
        worker_b = get_worker_id("replica-B")
        try:
            tracker._on_deployment_targets(
                targets(
                    running_replica("replica-A", a.endpoint(), a.replay_endpoint()),
                    running_replica("replica-B", b.endpoint(), b.replay_endpoint()),
                )
            )
            await wait_registered(tracker, [worker_a, worker_b])

            token_ids = list(range(2 * BLOCK_SIZE))
            await wait_for_overlap(
                tracker,
                token_ids,
                lambda overlap: overlap.get(worker_a) == 2,
                publish=lambda: a.publish_stored([701, 702], token_ids),
            )
            await wait_for_overlap(
                tracker,
                token_ids,
                lambda overlap: overlap.get(worker_b) == 2,
                publish=lambda: b.publish_stored([701, 702], token_ids),
            )

            # Blocks the probe doesn't share, so they add to A's decode load.
            decode_token_ids = list(range(10_000, 10_000 + 8 * BLOCK_SIZE))
            await book_decode_load(tracker, worker_a, "decode-load-a", decode_token_ids)

            loads = await tracker.get_potential_loads(token_ids)
            assert (
                loads[worker_a]["potential_prefill_tokens"]
                == loads[worker_b]["potential_prefill_tokens"]
            )
            assert (
                loads[worker_a]["potential_decode_blocks"]
                > loads[worker_b]["potential_decode_blocks"]
            )

            selection = await tracker.select_worker(
                "probe-decode", token_ids, [worker_a, worker_b]
            )
            assert selection["worker_id"] == worker_b
        finally:
            a.close()
            b.close()


async def register_replicas(
    tracker, replicas: Dict[str, FakeReplica]
) -> Dict[str, int]:
    """Advertise ``replicas`` to the tracker; return their worker ids by name."""
    tracker._on_deployment_targets(
        targets(
            *(
                running_replica(name, replica.endpoint(), replica.replay_endpoint())
                for name, replica in replicas.items()
            )
        )
    )
    worker_ids = {name: get_worker_id(name) for name in replicas}
    await wait_registered(tracker, list(worker_ids.values()))
    return worker_ids


async def cache_for_adapter(
    tracker, replica, worker_id, block_hashes, token_ids, adapter
):
    """Publish ``token_ids`` from ``replica`` under ``adapter`` until indexed."""
    await wait_for_overlap(
        tracker,
        token_ids,
        lambda overlap: overlap.get(worker_id) == len(block_hashes),
        publish=lambda: replica.publish_stored(
            block_hashes, token_ids, lora_name=adapter
        ),
        lora_name=adapter,
    )


def kv_aware_router(tracker, replica_adapters: Dict[str, set]) -> KVAwareRouter:
    """A KVAwareRouter over Serve replicas advertising the given adapter ids."""
    router = KVAwareRouter(
        deployment_id=DeploymentID(name="llm", app_name="app"),
        handle_source=DeploymentHandleSource.REPLICA,
        self_actor_id="fake-actor-id",
    )
    router._kv_token_tracker = tracker
    router.update_replicas(
        [
            FakeRunningReplica(name, model_ids=adapters)
            for name, adapters in replica_adapters.items()
        ]
    )
    return router


async def route(router, request_id, adapter, token_ids) -> str:
    """Route one LoRA request; return the chosen replica's unique id."""
    pending = PendingRequest(
        args=[],
        kwargs={REQUEST_TOKEN_IDS_KWARG: list(token_ids)},
        metadata=RequestMetadata(
            request_id=request_id,
            internal_request_id=request_id,
            multiplexed_model_id=adapter,
        ),
    )
    ranks = await router.choose_replicas(router._replicas_list, pending)
    return ranks[0][0].replica_id.unique_id


class TestPDStageScoring:
    """Each P/D stage's scoring, with the selection service settings the P/D
    router gives that stage and the scoring weights of its
    request_router_kwargs."""

    PROMPT = list(range(16 * BLOCK_SIZE))

    @pytest.mark.asyncio
    @pytest.mark.parametrize("busy", [0, 1])
    async def test_prefill_equal_overlap_lower_queue_wins(self, busy):
        """Both P replicas hold the whole prompt. The one with prefill queued
        loses."""
        async with two_replicas(PREFILL_SELECTION_SVC_ENV, 23940) as (
            tracker,
            *replicas,
        ):
            for replica in replicas:
                await cache_prefix(tracker, replica, self.PROMPT, 16)
            busy_worker = replicas[busy][1]
            await book_blocks(tracker, busy_worker, "queued", 4, prefill_done=False)
            selection = await tracker.select_worker(
                "probe", self.PROMPT, [worker for _, worker in replicas]
            )
            assert selection["worker_id"] == replicas[1 - busy][1]

    @pytest.mark.asyncio
    @pytest.mark.parametrize("warmer", [0, 1])
    async def test_prefill_equal_queue_more_overlap_wins(self, warmer):
        """Both P replicas have the same prefill queued. The one holding more
        of the prompt has fewer tokens to prefill and wins."""
        async with two_replicas(PREFILL_SELECTION_SVC_ENV, 23940) as (
            tracker,
            *replicas,
        ):
            await cache_prefix(tracker, replicas[warmer], self.PROMPT, 16)
            await cache_prefix(tracker, replicas[1 - warmer], self.PROMPT, 8)
            for i, (_, worker) in enumerate(replicas):
                await book_blocks(tracker, worker, f"queued-{i}", 4, prefill_done=False)
            selection = await tracker.select_worker(
                "probe", self.PROMPT, [worker for _, worker in replicas]
            )
            assert selection["worker_id"] == replicas[warmer][1]

    @pytest.mark.asyncio
    async def test_decode_ignores_prefill_state(self):
        """A D replica's load is its KV blocks, whether its requests still wait
        for their KV cache or already decode. A has a 32-block request waiting
        and B a 40-block request decoding, so A wins. Counting A's request as
        prefill work too would send the probe to B."""
        async with two_replicas(DECODE_SELECTION_SVC_ENV, 23940) as (
            tracker,
            (_, worker_a),
            (_, worker_b),
        ):
            await book_blocks(tracker, worker_a, "waiting", 32, prefill_done=False)
            await book_blocks(tracker, worker_b, "decoding", 40, prefill_done=True)
            selection = await tracker.select_worker(
                "probe", self.PROMPT[: 8 * BLOCK_SIZE], [worker_a, worker_b]
            )
            assert selection["worker_id"] == worker_a

    @pytest.mark.asyncio
    @pytest.mark.parametrize("credit,cached_replica_wins", [(None, False), (1, True)])
    async def test_decode_overlap_credit(self, credit, cached_replica_wins):
        """A holds the prompt and serves a 4-block request, and B is idle. By
        default, the cache earns no credit, so A's load sends the probe to B. A
        credit of 1 makes A's 16 cached blocks outweigh that load."""
        env = get_selection_svc_env(
            {"kv_overlap_score_credit": credit}, DECODE_SELECTION_SVC_ENV
        )
        async with two_replicas(env, 23940) as (tracker, a, (_, worker_b)):
            await cache_prefix(tracker, a, self.PROMPT, 16)
            await book_blocks(tracker, a[1], "decoding", 4, prefill_done=True)
            selection = await tracker.select_worker(
                "probe", self.PROMPT, [a[1], worker_b]
            )
            assert selection["worker_id"] == (a[1] if cached_replica_wins else worker_b)

    @pytest.mark.asyncio
    @pytest.mark.parametrize("weight,fewer_requests_win", [(None, False), (4, True)])
    async def test_decode_active_request_weight(self, weight, fewer_requests_win):
        """A serves one 40-block request and B four 8-block ones. By default, B
        has fewer blocks and wins. Charging 4 blocks per request makes B's
        requests cost more than A's extra blocks."""
        env = get_selection_svc_env(
            {"active_request_weight": weight}, DECODE_SELECTION_SVC_ENV
        )
        async with two_replicas(env, 23940) as (
            tracker,
            (_, worker_a),
            (_, worker_b),
        ):
            await book_blocks(tracker, worker_a, "long", 40, prefill_done=True)
            for i in range(4):
                await book_blocks(tracker, worker_b, f"short-{i}", 8, prefill_done=True)
            selection = await tracker.select_worker(
                "probe", self.PROMPT[: 8 * BLOCK_SIZE], [worker_a, worker_b]
            )
            assert selection["worker_id"] == (
                worker_a if fewer_requests_win else worker_b
            )


class TestLoraRouting:
    """LoRA requests are scored in their adapter's KV namespace, among the
    replicas that hold the adapter."""

    @pytest.mark.asyncio
    async def test_routes_to_adapter_replica_with_most_overlap(self):
        """Among replicas holding the adapter, the one caching the most of the
        prompt for that adapter wins. Base-model cache on an adapter replica and
        a larger adapter cache on a replica without the adapter do not count."""
        tracker = _LocalKVTokenTracker()
        replicas = {
            "r1": FakeReplica(23922),
            "r2": FakeReplica(23923),
            "r3": FakeReplica(23924),
        }
        adapter = "base:adapter-a"
        try:
            workers = await register_replicas(tracker, replicas)
            token_ids = list(range(3 * BLOCK_SIZE))
            await cache_for_adapter(
                tracker, replicas["r1"], workers["r1"], [911, 912, 913], token_ids, None
            )
            await cache_for_adapter(
                tracker,
                replicas["r2"],
                workers["r2"],
                [914, 915],
                token_ids[: 2 * BLOCK_SIZE],
                adapter,
            )
            await cache_for_adapter(
                tracker,
                replicas["r3"],
                workers["r3"],
                [914, 915, 916],
                token_ids,
                adapter,
            )
            router = kv_aware_router(
                tracker, {"r1": {adapter}, "r2": {adapter}, "r3": set()}
            )

            assert await route(router, "req-overlap", adapter, token_ids) == "r2"
        finally:
            for replica in replicas.values():
                replica.close()

    @pytest.mark.asyncio
    async def test_routes_to_least_loaded_adapter_replica(self):
        """With equal adapter overlap, the less loaded adapter replica wins."""
        tracker = _LocalKVTokenTracker()
        replicas = {"r1": FakeReplica(23925), "r2": FakeReplica(23926)}
        adapter = "base:adapter-a"
        try:
            workers = await register_replicas(tracker, replicas)
            token_ids = list(range(2 * BLOCK_SIZE))
            for name, replica in replicas.items():
                await cache_for_adapter(
                    tracker,
                    replica,
                    workers[name],
                    [921, 922],
                    token_ids,
                    adapter,
                )
            router = kv_aware_router(tracker, {"r1": {adapter}, "r2": {adapter}})

            await book_uncached_load(tracker, workers["r2"], count=8, base=700_000)
            assert await route(router, "req-load", adapter, token_ids) == "r1"
        finally:
            for replica in replicas.values():
                replica.close()


if __name__ == "__main__":
    sys.exit(pytest.main(["-v", __file__]))
