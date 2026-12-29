"""Tests for _ExperimentalActorPool heap-based scheduling."""

import time
import unittest
from collections import Counter
from dataclasses import replace
from types import SimpleNamespace
from typing import Any, Callable, Dict, List, Optional, Set, Tuple, cast
from unittest import mock

import pyarrow as pa
import pytest
from typing_extensions import override

import ray
import ray.exceptions
from ray._common.test_utils import wait_for_condition
from ray._raylet import PlacementGroupID
from ray.actor import ActorHandle
from ray.data._internal.actor_autoscaler.autoscaling_actor_pool import (
    AutoscalingActorConfig,
    AutoscalingActorPool,
)
from ray.data._internal.compute import ActorPoolStrategy
from ray.data._internal.execution.execution_flags import (
    BLOCK_SIZE_TO_OBJECT_STORE_BUDGET_RATIO,
    PER_ACTOR_INPUT_BACKPRESSURE_LIMIT,
)
from ray.data._internal.execution.interfaces import ExecutionResources, NodeIdStr
from ray.data._internal.execution.interfaces.common import ActorStatus
from ray.data._internal.execution.interfaces.ref_bundle import (
    BlockEntry,
    ReconstructionStamp,
    RefBundle,
)
from ray.data._internal.execution.operators.input_data_buffer import InputDataBuffer
from ray.data._internal.execution.operators.map_transformer import (
    BlockMapTransformFn,
    MapTransformer,
)
from ray.data._internal.execution.resource_bank import (
    ActorOutputCounts,
    LiveObjStore,
    ResourceBankBase,
    TaskBytesEstimate,
)
from ray.data._internal.experimental.execution.operators import (
    actor_pool as pool_mod,
    actor_pool_map_operator as op_mod,
)
from ray.data._internal.experimental.execution.operators.actor_pool import (
    _ExperimentalActorPool,
)
from ray.data._internal.experimental.execution.operators.actor_pool_map_operator import (
    ExperimentalActorPoolMapOperator,
)
from ray.data._internal.experimental.execution.operators.actor_pool_models import (
    _ACTOR_STATE_ALIVE,
    _ACTOR_STATE_DEAD,
    DrainReason,
    HeadroomFunding,
    HeadroomReason,
    ScaleDownRequest,
    ScaleUpRequest,
)
from ray.data._internal.util import MiB
from ray.data.block import UNKNOWN_NODE_ID, Block, BlockMetadata
from ray.data.context import DataContext
from ray.data.exceptions import LineageReconstructionError
from ray.types import ObjectRef
from ray.util.placement_group import PlacementGroup
from ray.util.scheduling_strategies import (
    In,
    NodeAffinitySchedulingStrategy,
    NodeLabelSchedulingStrategy,
    PlacementGroupSchedulingStrategy,
)


@ray.remote
class PoolWorker:
    def __init__(self, node_id: str = "node1"):
        self.node_id = node_id

    def get_location(self) -> str:
        return self.node_id

    def __ray_shutdown__(self):
        pass


class _RecordingResourceBank(ResourceBankBase):
    """Minimal ``ResourceBankBase`` for the pool scheduling tests."""

    def __init__(self, node_resources: Optional[ExecutionResources] = None):
        self.deregistered: List[str] = []
        # Refs reported consumed through ``on_block_consumed``, in order.
        self.consumed: List[ObjectRef[Any]] = []
        # Refs that ``is_block_moved`` reports as moved.
        self.moved: Set[ObjectRef[Any]] = set()
        self._node_resources = node_resources or ExecutionResources(
            cpu=4, object_store_memory=1024**3
        )
        # Per-actor live object store the drain gate reads; tests set an
        # actor's outstanding output blocks here.
        self.live_by_actor: Dict[str, LiveObjStore] = {}
        # Free object store per node, for escape-hatch grants; reservations
        # come out of it.
        self.free_bytes_by_node: Dict[str, float] = {}
        # What ``task_bytes_estimate`` reports for every actor.
        self.task_estimate = TaskBytesEstimate()

    @override
    def task_bytes_estimate(self, *, actor_id: str) -> TaskBytesEstimate:
        return self.task_estimate

    @override
    def free_object_store_bytes(self, *, node_id: NodeIdStr) -> float:
        return self.free_bytes_by_node.get(node_id, 0)

    @override
    def reserve_headroom(self, *, node_id: NodeIdStr, num_bytes: int) -> int:
        self.free_bytes_by_node[node_id] = (
            self.free_bytes_by_node.get(node_id, 0) - num_bytes
        )
        return num_bytes

    @override
    def release_headroom(self, *, node_id: NodeIdStr, num_bytes: int) -> None:
        self.free_bytes_by_node[node_id] = (
            self.free_bytes_by_node.get(node_id, 0) + num_bytes
        )

    @override
    def live_object_store(self, op=None, node_id=None, actor_id=None) -> LiveObjStore:
        if actor_id is not None:
            return self.live_by_actor.get(actor_id, LiveObjStore())
        return LiveObjStore()

    @override
    def on_block_consumed(self, input_ref: ObjectRef[Any]) -> None:
        self.consumed.append(input_ref)

    @override
    def is_block_moved(self, *, ref: ObjectRef[Any]) -> bool:
        return ref in self.moved

    @override
    def node_capacity(self, node_id: NodeIdStr) -> ExecutionResources:
        return self._node_resources

    @override
    def deregister_actor(self, actor_id: str) -> None:
        self.deregistered.append(actor_id)


class _RecordingActorOnlyMetrics:
    """Structural ``_ActorOnlyOpMetrics`` fake that records every drain event
    as ``(kind, op_tag, reason, ...)``."""

    def __init__(self):
        self.events: List[Tuple[Any, ...]] = []

    def record_block_size_overshoot(self, op_tag: str) -> None:
        self.events.append(("block_size_overshoot", op_tag))

    def record_output_limit_overshoot(self, op_tag: str) -> None:
        self.events.append(("output_limit_overshoot", op_tag))

    def record_backpressure_deadlock_grant(self, op_tag: str) -> None:
        self.events.append(("backpressure_deadlock_grant", op_tag))

    def record_withheld_deadlock_grant(self, op_tag: str) -> None:
        self.events.append(("withheld_deadlock_grant", op_tag))

    def record_withheld_deadlock_wait(self, op_tag: str) -> None:
        self.events.append(("withheld_deadlock_wait", op_tag))

    def record_loan_orphaned(self, op_tag: str, num_bytes: int) -> None:
        self.events.append(("loan_orphaned", op_tag, num_bytes))

    def record_loan_adopted(self, op_tag: str, num_bytes: int) -> None:
        self.events.append(("loan_adopted", op_tag, num_bytes))

    def record_headroom_grant(
        self,
        op_tag: str,
        reason: str,
        *,
        bytes_from_free_space: int,
        bytes_by_lender: int,
        bytes_unbacked: int,
    ) -> None:
        self.events.append(
            (
                "headroom_grant",
                op_tag,
                reason,
                bytes_from_free_space,
                bytes_by_lender,
                bytes_unbacked,
            )
        )

    def record_drain_started(self, op_tag: str, reason: str) -> None:
        self.events.append(("started", op_tag, reason))

    def record_drain_completed(
        self, op_tag: str, reason: str, duration_s: float
    ) -> None:
        self.events.append(("completed", op_tag, reason, duration_s))

    def record_drain_interrupted(
        self, op_tag: str, reason: str, duration_s: float
    ) -> None:
        self.events.append(("interrupted", op_tag, reason, duration_s))

    def record_drain_cancelled(self, op_tag: str, reason: str, cause: str) -> None:
        self.events.append(("cancelled", op_tag, reason, cause))

    def count(self, kind: str, *tags: str) -> int:
        """Events of ``kind`` whose ``(reason[, cause])`` start with ``tags``."""
        return sum(
            1
            for event in self.events
            if event[0] == kind and tuple(event[2 : 2 + len(tags)]) == tags
        )


def _make_bundle(size_bytes: int, node_id: Optional[str] = "node1") -> RefBundle:
    """Create a RefBundle with controlled size_bytes and node_id metadata.

    ``node_id=None`` marks the producing node as unknown, the shape a source
    operator's inputs have.
    """
    block = pa.table({"col": [0] * max(1, size_bytes // 8)})
    block_ref = ray.put(block)
    metadata = BlockMetadata(
        num_rows=block.num_rows,
        size_bytes=size_bytes,
        exec_stats=None,
        node_id=node_id if node_id is not None else UNKNOWN_NODE_ID,
    )
    return RefBundle(
        blocks=(BlockEntry(cast("ObjectRef[Block]", block_ref), metadata),),
        owns_blocks=False,
        schema=block.schema,
    )


class TestExperimentalActorPool(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls._last_created_actor_and_ready_ref: Optional[Tuple[ActorHandle, Any]] = None
        cls._actor_node_id = "node1"
        ray.init(num_cpus=4)

    @classmethod
    def tearDownClass(cls):
        # Shut the shared cluster down so later test files (e.g. the
        # multi-node integration tests) can start their own.
        ray.shutdown()

    def _create_actor_fn(
        self,
        labels: Dict[str, Any],
        logical_actor_id: str = "Actor1",
        scheduling_strategy: NodeAffinitySchedulingStrategy | str | None = None,
    ) -> Tuple[ActorHandle, Any, ExecutionResources]:
        # pyrefly: ignore[missing-attribute]  # ray.remote-decorated class
        actor = PoolWorker.options(_labels=labels).remote(self._actor_node_id)
        ready_ref = actor.get_location.remote()
        self._last_created_actor_and_ready_ref = actor, ready_ref
        return actor, ready_ref, ExecutionResources(cpu=1)

    def _create_pool(
        self,
        max_tasks_in_flight=4,
        min_size=1,
        max_size=4,
        initial_size=1,
        max_num_output_bytes_per_actor: Optional[int] = 10_000_000,
        per_actor_resource_usage=None,
        node_resources=None,
        slot_clock: Callable[[], float] = time.monotonic,
    ) -> _ExperimentalActorPool:
        config = AutoscalingActorConfig(
            min_size=min_size,
            max_size=max_size,
            initial_size=initial_size,
            max_tasks_in_flight_per_actor=max_tasks_in_flight,
            max_actor_concurrency=1,
            per_actor_resource_usage=(
                per_actor_resource_usage or ExecutionResources(cpu=1)
            ),
            max_num_output_bytes_per_actor=max_num_output_bytes_per_actor,
        )
        pool = _ExperimentalActorPool(
            create_actor_fn=self._create_actor_fn,
            config=config,
            slot_clock=slot_clock,
        )
        pool.set_resource_bank(_RecordingResourceBank(node_resources))
        return pool

    def _create_pool_with_metrics(
        self, metrics: _RecordingActorOnlyMetrics, **kwargs
    ) -> _ExperimentalActorPool:
        pool = self._create_pool(**kwargs)
        pool.set_metrics(metrics, "Map")
        return pool

    @staticmethod
    def _set_outstanding_outputs(
        pool: _ExperimentalActorPool, actor: ActorHandle, num_blocks: int
    ) -> None:
        """Make the fake bank report ``num_blocks`` pulled-but-unconsumed output
        blocks for ``actor``, which is what the drain gate reads."""
        bank = cast(_RecordingResourceBank, pool.resource_bank)
        bank.live_by_actor[pool.get_actor_logical_id(actor)] = LiveObjStore(
            num_pulled_output_blocks=num_blocks
        )

    def _add_pending_actor(
        self, pool: _ExperimentalActorPool, node_id="node1"
    ) -> Tuple[ActorHandle, Any]:
        self._actor_node_id = node_id
        num_actors = pool.scale(ScaleUpRequest.untargeted(1, reason="test"))
        assert num_actors == 1
        assert self._last_created_actor_and_ready_ref is not None
        actor, ready_ref = self._last_created_actor_and_ready_ref
        self._last_created_actor_and_ready_ref = None
        return actor, ready_ref

    def _add_ready_actor(
        self, pool: _ExperimentalActorPool, node_id="node1"
    ) -> ActorHandle:
        actor, ready_ref = self._add_pending_actor(pool, node_id)
        ray.get(ready_ref)
        pool.pending_to_running(ready_ref)
        return actor

    def _object_store_budget(
        self,
        *,
        node_resources: ExecutionResources,
        max_num_output_bytes_per_actor: Optional[int],
        per_actor_resource_usage: Optional[ExecutionResources] = None,
    ) -> float:
        """Build a one-actor pool, bring the actor up (which derives its budget
        in ``pending_to_running``), and return its object store budget."""
        pool = self._create_pool(
            max_num_output_bytes_per_actor=max_num_output_bytes_per_actor,
            per_actor_resource_usage=per_actor_resource_usage,
            node_resources=node_resources,
        )
        actor = self._add_ready_actor(pool)
        return pool.object_store_budget(pool.get_actor_logical_id(actor))

    # ---- dynamic per-actor object store budget tests ----

    def test_object_store_budget_derived_from_object_store_size(self):
        """With no explicit per-actor output limit, the limit is derived from the
        node's (coordinator-allocated) object store: a fraction of it, split by
        the actor's CPU share of the node, rounded to MiB. It scales with the
        object-store size. The fraction is pinned so expectations don't depend on
        the module default."""
        # 4-CPU node, 1-CPU actor, fraction 0.5 -> (object_store * 0.5) / 4 cpu.
        cases = [
            (1 * 1024**3, 128 * MiB),  # 0.5 GiB usable / 4 = 128 MiB
            (2 * 1024**3, 256 * MiB),
            (8 * 1024**3, 1024 * MiB),
        ]
        with mock.patch.object(pool_mod, "ACTOR_OBJECT_STORE_FRACTION", 0.5):
            for object_store_bytes, expected in cases:
                with self.subTest(object_store_bytes=object_store_bytes):
                    limit = self._object_store_budget(
                        node_resources=ExecutionResources(
                            cpu=4, object_store_memory=object_store_bytes
                        ),
                        max_num_output_bytes_per_actor=None,
                    )
                    self.assertEqual(limit, expected)

    def test_object_store_budget_scales_with_per_actor_cpu_share(self):
        """The derived limit is the actor's CPU share of the node's usable object
        store: a 2-CPU actor on a 4-CPU node gets twice a 1-CPU actor's budget."""
        node = ExecutionResources(cpu=4, object_store_memory=8 * 1024**3)
        with mock.patch.object(pool_mod, "ACTOR_OBJECT_STORE_FRACTION", 0.5):
            one_cpu = self._object_store_budget(
                node_resources=node,
                max_num_output_bytes_per_actor=None,
                per_actor_resource_usage=ExecutionResources(cpu=1),
            )
            two_cpu = self._object_store_budget(
                node_resources=node,
                max_num_output_bytes_per_actor=None,
                per_actor_resource_usage=ExecutionResources(cpu=2),
            )
        self.assertEqual(one_cpu, 1024 * MiB)  # 4 GiB usable / 4 cpu * 1
        self.assertEqual(two_cpu, 2048 * MiB)  # * 2

    def test_object_store_budget_normalizes_on_cpu_only(self):
        """The derived budget normalizes on CPU alone; memory and GPU are
        ignored. This avoids handing an actor nearly the whole object store when
        a non-CPU dimension is tiny relative to the node (e.g. a small memory
        reservation, or a single-GPU actor on a single-GPU node).

        Node: cpu=8, memory=512 GiB, 1 GPU, object_store=100 GiB (usable 50 GiB
        at fraction 0.5). The budget is the actor's CPU share (1/8) of 50 GiB
        regardless of how large its memory/GPU footprint is.
        """
        node = ExecutionResources(
            cpu=8,
            gpu=1,
            memory=512 * 1024**3,
            object_store_memory=100 * 1024**3,
        )
        # 50 GiB usable / 8 CPUs, floored to MiB (matches the implementation's
        # ``int(x / MiB) * MiB``). Raise the max bound so the clamp doesn't mask
        # the CPU-share derivation this test is exercising (6.25 GiB > 2 GiB).
        expected = int((50 * 1024**3 / 8) / MiB) * MiB
        with (
            mock.patch.object(pool_mod, "ACTOR_OBJECT_STORE_FRACTION", 0.5),
            mock.patch.object(
                pool_mod, "PER_ACTOR_OBJECT_STORE_MAX_BYTES", 100 * 1024**3
            ),
        ):
            # A tiny memory reservation would, under the old cross-dimension
            # max, have claimed nearly the whole store; here it's ignored.
            for per_actor in (
                ExecutionResources(cpu=1),
                ExecutionResources(cpu=1, memory=4 * 1024**3),
                ExecutionResources(cpu=1, memory=1, gpu=1),
            ):
                with self.subTest(per_actor=per_actor):
                    limit = self._object_store_budget(
                        node_resources=node,
                        max_num_output_bytes_per_actor=None,
                        per_actor_resource_usage=per_actor,
                    )
                    self.assertEqual(limit, expected)

    def test_explicit_object_store_budget_overrides_derivation(self):
        """An explicit ``max_num_output_bytes_per_actor`` (within the system
        bounds) is used verbatim, so the node object-store size does not affect it
        (derivation is bypassed)."""
        explicit = 100 * MiB
        for object_store_bytes in (1 * 1024**3, 100 * 1024**3):
            with self.subTest(object_store_bytes=object_store_bytes):
                limit = self._object_store_budget(
                    node_resources=ExecutionResources(
                        cpu=4, object_store_memory=object_store_bytes
                    ),
                    max_num_output_bytes_per_actor=explicit,
                )
                self.assertEqual(limit, explicit)

    def test_object_store_budget_clamped_to_system_max(self):
        """A derived budget above the system ceiling is clamped down to it."""
        # 100 GiB object store, fraction 0.5, 1-CPU/4-CPU share -> ~12.5 GiB
        # derived, well above the system ceiling.
        with mock.patch.object(pool_mod, "ACTOR_OBJECT_STORE_FRACTION", 0.5):
            limit = self._object_store_budget(
                node_resources=ExecutionResources(
                    cpu=4, object_store_memory=100 * 1024**3
                ),
                max_num_output_bytes_per_actor=None,
            )
        self.assertEqual(limit, pool_mod.PER_ACTOR_OBJECT_STORE_MAX_BYTES)

    def test_object_store_budget_clamped_to_system_min(self):
        """A derived budget below the system floor is clamped up to it (and no
        longer errors on a tiny node)."""
        # 4 MiB object store, fraction 0.5, 1-CPU/4-CPU share -> 0.5 MiB derived
        # (floors to 0), well below the system floor.
        with mock.patch.object(pool_mod, "ACTOR_OBJECT_STORE_FRACTION", 0.5):
            limit = self._object_store_budget(
                node_resources=ExecutionResources(cpu=4, object_store_memory=4 * MiB),
                max_num_output_bytes_per_actor=None,
            )
        self.assertEqual(limit, pool_mod.PER_ACTOR_OBJECT_STORE_MIN_BYTES)

    def test_object_store_budget_zero_cpu_share_floored_to_min(self):
        """A zero per-actor CPU share (num_cpus=0), or a CPU-less landing node,
        can't yield a CPU-proportional budget -- it falls back to 0 (no divide-
        by-zero, no error) and the MIN floor pins it to the system minimum."""
        with mock.patch.object(pool_mod, "ACTOR_OBJECT_STORE_FRACTION", 0.5):
            # num_cpus=0 actor on a CPU-bearing node.
            zero_cpu_actor = self._object_store_budget(
                node_resources=ExecutionResources(
                    cpu=4, object_store_memory=8 * 1024**3
                ),
                max_num_output_bytes_per_actor=None,
                per_actor_resource_usage=ExecutionResources(cpu=0),
            )
            # 1-CPU actor landing on a CPU:0 node (e.g. a GPU-only node).
            zero_cpu_node = self._object_store_budget(
                node_resources=ExecutionResources(
                    cpu=0, gpu=4, object_store_memory=8 * 1024**3
                ),
                max_num_output_bytes_per_actor=None,
                per_actor_resource_usage=ExecutionResources(cpu=1),
            )
        self.assertEqual(zero_cpu_actor, pool_mod.PER_ACTOR_OBJECT_STORE_MIN_BYTES)
        self.assertEqual(zero_cpu_node, pool_mod.PER_ACTOR_OBJECT_STORE_MIN_BYTES)

    def test_explicit_object_store_budget_escapes_bounds(self):
        """An explicit ``max_num_output_bytes_per_actor`` is an override used
        verbatim -- it is NOT clamped into the system [min, max] range (only the
        auto-derived budget is). So a user value above the ceiling or below the
        floor is honored as-is."""
        node = ExecutionResources(cpu=4, object_store_memory=8 * 1024**3)
        for explicit in (
            5 * 1024**3,  # above the system ceiling
            100,  # below the system floor
        ):
            with self.subTest(explicit=explicit):
                limit = self._object_store_budget(
                    node_resources=node,
                    max_num_output_bytes_per_actor=explicit,
                )
                self.assertEqual(limit, explicit)

    def test_object_store_budget_bounds_are_overridable(self):
        """The clamp on the derived budget reads the (env-backed) bound constants,
        so overriding them moves the ceiling/floor the derived budget is pinned
        to."""
        with (
            mock.patch.object(pool_mod, "ACTOR_OBJECT_STORE_FRACTION", 0.5),
            mock.patch.object(pool_mod, "PER_ACTOR_OBJECT_STORE_MAX_BYTES", 256 * MiB),
            mock.patch.object(pool_mod, "PER_ACTOR_OBJECT_STORE_MIN_BYTES", 64 * MiB),
        ):
            # Derived is 4 GiB usable / 4 cpu = 1 GiB, clamped down to the 256 MiB
            # ceiling.
            self.assertEqual(
                self._object_store_budget(
                    node_resources=ExecutionResources(
                        cpu=4, object_store_memory=8 * 1024**3
                    ),
                    max_num_output_bytes_per_actor=None,
                ),
                256 * MiB,
            )
            # Derived is 128 MiB usable / 4 cpu = 32 MiB, clamped up to the 64 MiB
            # floor.
            self.assertEqual(
                self._object_store_budget(
                    node_resources=ExecutionResources(
                        cpu=4, object_store_memory=256 * MiB
                    ),
                    max_num_output_bytes_per_actor=None,
                ),
                64 * MiB,
            )

    def _select_and_submit(
        self,
        pool: _ExperimentalActorPool,
        bundle: RefBundle,
        actor_locality_enabled: bool = False,
    ) -> Optional[ActorHandle]:
        actor = pool.select_actors(
            bundle=bundle, actor_locality_enabled=actor_locality_enabled
        )
        if actor is not None:
            pool.on_task_submitted(actor, bundle)
        return actor

    def test_submit_releases_moved_remote_inputs_from_producer(self):
        """A local input is released from its producer at submit time. A
        remote input is too when the block is moved; otherwise it stays charged
        until the task completes."""
        for moved in (False, True):
            with self.subTest(moved=moved):
                pool = self._create_pool()
                self._add_ready_actor(pool, node_id="node1")
                local = _make_bundle(100, node_id="node1")
                remote = _make_bundle(100, node_id="node2")
                bank = cast(_RecordingResourceBank, pool.resource_bank)
                if moved:
                    bank.moved.update(remote.block_refs)

                assert self._select_and_submit(pool, local) is not None
                assert bank.consumed == list(local.block_refs)

                bank.consumed.clear()
                assert self._select_and_submit(pool, remote) is not None
                expected = list(remote.block_refs) if moved else []
                assert bank.consumed == expected

    def test_moved_inputs_count_against_the_object_store_budget(self):
        """With moved inputs, an actor's tasks' inputs count against its object
        store budget: they shrink its pull budget, and it takes another task
        only if the budget fits one more input and output. An idle actor takes
        any input. An undrainable-budget grant lets it pull more but not take
        more input, and is given back once the actor is idle."""
        for inputs_moved in (False, True):
            with self.subTest(inputs_moved=inputs_moved):
                pool = self._create_pool(max_tasks_in_flight=3)
                pool.set_inputs_moved(inputs_moved)
                bank = cast(_RecordingResourceBank, pool.resource_bank)
                bank.task_estimate = TaskBytesEstimate(
                    input_bytes=600, output_bytes=400
                )
                bank.free_bytes_by_node["node1"] = 10**9
                actor = self._add_ready_actor(pool)
                actor_id = pool.get_actor_logical_id(actor)
                budget = int(pool.object_store_budget(actor_id))

                big = _make_bundle(budget - 500)
                assert self._select_and_submit(pool, big) == actor
                charged = big.size_bytes() if inputs_moved else 0
                pull_budget = pool.output_pull_budget(actor_id).bytes_to_read
                assert pull_budget == budget - charged
                admitted = pool.select_actors(bundle=_make_bundle(100))
                assert (admitted is None) is inputs_moved

                pool.grant_output_headroom(
                    actor_id,
                    reason=HeadroomReason.UNDRAINABLE_BUDGET,
                    num_bytes=5000,
                    num_outputs=1,
                )
                pull_budget = pool.output_pull_budget(actor_id).bytes_to_read
                assert pull_budget == budget + 5000 - charged
                admitted = pool.select_actors(bundle=_make_bundle(100))
                assert (admitted is None) is inputs_moved

                pool.on_task_completed(actor, big)
                # Idle again: the grant is given back.
                assert pool.object_store_budget(actor_id) == budget
                assert self._select_and_submit(pool, _make_bundle(100)) == actor

    # ---- max_tasks_in_flight tests ----

    def test_cap_blocks_actor_at_max_tasks_in_flight(self):
        """An actor takes tasks while under its cap and is unavailable at it;
        completing a task re-admits it."""
        pool = self._create_pool(max_tasks_in_flight=2)
        actor = self._add_ready_actor(pool)

        b1, b2, b3 = _make_bundle(1000), _make_bundle(1000), _make_bundle(1000)
        assert self._select_and_submit(pool, b1) == actor
        assert self._select_and_submit(pool, b2) == actor
        # At the cap: blocked, whatever the bundle sizes.
        assert pool.select_actors(bundle=b3) is None

        pool.on_task_completed(actor, b1)
        assert self._select_and_submit(pool, b3) == actor

    def test_admission_spreads_across_actors(self):
        pool = self._create_pool(max_tasks_in_flight=2)
        actor1 = self._add_ready_actor(pool, node_id="node1")
        actor2 = self._add_ready_actor(pool, node_id="node2")

        assigned = []
        for _ in range(4):
            a = self._select_and_submit(pool, _make_bundle(1000))
            assert a is not None
            assigned.append(a)

        assert sum(1 for a in assigned if a == actor1) == 2
        assert sum(1 for a in assigned if a == actor2) == 2

        # Both actors at the cap.
        assert pool.select_actors(bundle=_make_bundle(1000)) is None

    def test_output_backpressured_actor_takes_no_tasks(self):
        """An actor whose object store budget is used up takes no tasks, free slots
        or not. A change to its budget re-syncs it at once, without waiting
        for the next ``refresh_actor_state``."""
        pool = self._create_pool(max_tasks_in_flight=2)
        actor = self._add_ready_actor(pool)
        actor_id = pool.get_actor_logical_id(actor)
        backpressured = {"value": True}
        with mock.patch.object(
            pool,
            "_recompute_output_backpressure",
            lambda _id, _counts: (backpressured["value"], backpressured["value"]),
        ):
            # An idle actor's budget changes only through its outputs, which
            # report it; ``refresh_actor_state`` re-syncs only busy actors.
            pool.on_object_store_usage_changed(actor_id)
            assert pool.select_actors(bundle=_make_bundle(1000)) is None

            # Its output is consumed: budget freed.
            backpressured["value"] = False
            pool.on_object_store_usage_changed(actor_id)
            assert self._select_and_submit(pool, _make_bundle(1000)) == actor

            # Its output is pulled: budget used up again.
            backpressured["value"] = True
            pool.on_object_store_usage_changed(actor_id)
            assert pool.select_actors(bundle=_make_bundle(1000)) is None

    def test_releasing_withheld_outputs_resyncs_idle_producer(self):
        """Releasing a withheld output makes it count toward its producer's
        backpressure. An idle producer must be re-synced right away, because
        ``refresh_actor_state`` skips idle actors."""
        for path in ("released", "enqueued"):
            with self.subTest(path=path):
                pool = self._create_pool()
                actor = self._add_ready_actor(pool)
                actor_id = pool.get_actor_logical_id(actor)
                bundle = _make_bundle(1000)
                ref = cast(Any, bundle.block_refs[0])
                bank = cast(Any, pool.resource_bank)
                # The withheld output alone uses up the actor's budget.
                withheld = LiveObjStore(
                    num_pulled_output_bytes=2**62,
                    num_pulled_output_blocks=1,
                    num_withheld_output_bytes=2**62,
                    num_withheld_output_blocks=1,
                )
                bank.live_by_actor[actor_id] = withheld

                def release(*, ref):
                    bank.live_by_actor[actor_id] = replace(
                        withheld,
                        num_withheld_output_bytes=0,
                        num_withheld_output_blocks=0,
                    )

                bank.on_output_released = release
                op = cast(Any, object.__new__(ExperimentalActorPoolMapOperator))
                op._actor_pool = pool
                op._resource_bank = bank
                op._reconstruction_outputs = {}
                op._withheld_producer = {ref.hex(): actor_id}
                pool.on_object_store_usage_changed(actor_id)
                assert pool.is_output_backpressured(actor_id)
                assert not pool.is_output_backpressured(actor_id, count_withheld=False)

                if path == "released":
                    op._on_withheld_outputs_released([ref])
                else:
                    # Only the re-sync matters here, not the output queue.
                    with mock.patch.object(
                        op_mod.ActorPoolMapOperator, "_enqueue_reconstruction_output"
                    ):
                        op._enqueue_reconstruction_output(bundle, 0)

                assert pool.is_output_backpressured(actor_id, count_withheld=False)
                assert op._withheld_producer == {}

    def test_status_counts_by_node_follow_registration_status_and_release(self):
        """The per-node status histogram is kept as actors join, change status
        and leave, and a node drops out with its last actor."""
        pool = self._create_pool(max_tasks_in_flight=2, max_size=3)
        self._add_ready_actor(pool, "node1")
        busy = self._add_ready_actor(pool, "node1")
        self._add_ready_actor(pool, "node2")
        pool.on_task_submitted(busy, _make_bundle(100))
        assert pool.running_actor_status_counts_by_node() == {
            "node1": Counter({ActorStatus.IDLE: 1, ActorStatus.ACTIVE: 1}),
            "node2": Counter({ActorStatus.IDLE: 1}),
        }

        # Draining node2's idle actor, then tearing it down, removes node2.
        pool.scale(ScaleDownRequest.on_nodes(("node2",), force=True, reason="test"))
        assert pool.running_actor_status_counts_by_node()["node2"] == Counter(
            {ActorStatus.DRAINING: 1}
        )
        pool.refresh_actor_state()
        assert pool.running_actor_status_counts_by_node() == {
            "node1": Counter({ActorStatus.IDLE: 1, ActorStatus.ACTIVE: 1}),
        }

    def test_output_backpressured_counts_follow_status_and_tasks(self):
        """The serving count covers IDLE / ACTIVE actors; the active count
        covers actors with tasks in flight, DRAINING ones included, since
        their stuck tasks are the deadlock hatch's case at the pipeline tail."""
        pool = self._create_pool(max_tasks_in_flight=2, max_size=3)
        self._add_ready_actor(pool)  # idle, with budget
        busy = self._add_ready_actor(pool)
        busy_id = pool.get_actor_logical_id(busy)
        with mock.patch.object(
            pool,
            "_recompute_output_backpressure",
            lambda actor_id, _counts: (actor_id == busy_id, actor_id == busy_id),
        ):
            pool.on_task_submitted(busy, _make_bundle(100))
            pool.refresh_actor_state()
            assert (
                pool.num_output_backpressured_actors(),
                pool.num_output_backpressured_active_actors(),
                pool.num_active_actors(),
            ) == (1, 1, 1)

            # Drain both: the idle actor first (no tasks), then the busy one.
            for _ in range(2):
                pool.scale(
                    ScaleDownRequest.on_nodes(("node1",), force=True, reason="test")
                )
            assert pool._running_actors[busy].status == ActorStatus.DRAINING
            assert (
                pool.num_output_backpressured_actors(),
                pool.num_output_backpressured_active_actors(),
                pool.num_active_actors(),
            ) == (0, 1, 1)

    # ---- scheduling priority tests ----

    def test_least_loaded_actor_preferred(self):
        pool = self._create_pool(max_tasks_in_flight=4)
        actor1 = self._add_ready_actor(pool, node_id="node1")
        actor2 = self._add_ready_actor(pool, node_id="node2")

        # Submit four tasks; the pool always hands the next one to the
        # least-loaded actor, so picks must alternate. That the sequence is
        # A, B, A, B is the observable proof of an even 2/2 split -- no need to
        # reach into the pool's private per-actor state to confirm the counts.
        picks = [self._select_and_submit(pool, _make_bundle(100)) for _ in range(4)]

        assert None not in picks
        assert {picks[0], picks[1]} == {actor1, actor2}, picks
        # Rounds alternate: pick 3 returns to pick 1's actor, pick 4 to pick 2's.
        assert picks[2] == picks[0], picks
        assert picks[3] == picks[1], picks
        # Total load is what the pool reports publicly: 4 tasks, 2 per actor.
        assert pool.num_tasks_in_flight() == 4

    def test_completing_task_reprioritizes_actor(self):
        pool = self._create_pool(max_tasks_in_flight=4)
        actor1 = self._add_ready_actor(pool, node_id="node1")
        _actor2 = self._add_ready_actor(pool, node_id="node2")

        bundles = [_make_bundle(100) for _ in range(4)]
        for b in bundles[:4]:
            self._select_and_submit(pool, b)
        # Both actors have 2 tasks each

        # Complete both tasks on actor1
        for b in bundles[:2]:
            pool.on_task_completed(actor1, b)
        # actor1: 0 tasks, actor2: 2 tasks

        # Next 2 picks should both go to actor1 (lower rank)
        b5 = _make_bundle(100)
        a5 = self._select_and_submit(pool, b5)
        b6 = _make_bundle(100)
        a6 = self._select_and_submit(pool, b6)
        assert a5 == actor1
        assert a6 == actor1

    @staticmethod
    def _drain_metrics() -> _RecordingActorOnlyMetrics:
        return _RecordingActorOnlyMetrics()

    def test_downscale_on_node_picks_cheapest_drain(self):
        """A node-shaped downscale picks victims by drain cost: pendings
        first (cancelled outright), then fewest in-flight tasks (each must run
        to completion and adds more outstanding outputs when it finishes),
        then fewest output blocks the ResourceBank still counts against the
        actor (queued blocks drain fast). An actor with fewer outputs but MORE
        tasks in flight is the more expensive drain."""
        pool = self._create_pool(max_tasks_in_flight=4, max_size=5)
        idle = self._add_ready_actor(pool, node_id="node1")
        one_task_many_outputs = self._add_ready_actor(pool, node_id="node1")
        two_tasks_no_outputs = self._add_ready_actor(pool, node_id="node1")
        # A pending actor targeted at node1 (the request path validates hex
        # node ids, so register it directly).
        pending, ready_ref, usage = pool._create_actor()
        pool._add_pending_actor(pending, ready_ref, usage, target_node_id="node1")

        pool.on_task_submitted(one_task_many_outputs, _make_bundle(100))
        self._set_outstanding_outputs(pool, one_task_many_outputs, 5)
        for _ in range(2):
            pool.on_task_submitted(two_tasks_no_outputs, _make_bundle(100))

        def _downscale_one() -> Optional[int]:
            # force: bypass the post-upscale debounce (the capacity-transfer
            # donor path sets force=True for the same reason).
            return pool.scale(
                ScaleDownRequest.on_nodes(("node1",), force=True, reason="test")
            )

        def _status(actor) -> ActorStatus:
            return pool._running_actors[actor].status

        # 1st victim: the pending actor (cancelled, nothing to drain).
        assert _downscale_one() == -1
        assert pool.num_pending_actors() == 0
        assert pool.num_draining_actors() == 0

        # 2nd victim: the idle actor (0 tasks sorts first).
        assert _downscale_one() == -1
        assert _status(idle) == ActorStatus.DRAINING

        # 3rd victim: one task in flight beats two, despite its queued outputs.
        assert _downscale_one() == -1
        assert _status(one_task_many_outputs) == ActorStatus.DRAINING
        assert _status(two_tasks_no_outputs) != ActorStatus.DRAINING

    def test_scale_down_cancels_untargeted_pendings_by_id(self):
        """An untargeted pending (placement-group or initial-size actor) has no
        node, so no node-shaped shed reaches it; ``pending_ids`` cancels it
        directly, and the running actor is left alone."""
        pool = self._create_pool(max_size=4)
        running = self._add_ready_actor(pool, node_id="node1")
        pending, ready_ref, usage = pool._create_actor()
        pool._add_pending_actor(pending, ready_ref, usage, target_node_id=None)
        (pending_id,) = pool.untargeted_pending_ids()

        applied = pool.scale(
            ScaleDownRequest.on_nodes((), pending_ids=(pending_id,), force=True)
        )

        assert applied == -1
        assert pool.num_pending_actors() == 0
        assert pool.untargeted_pending_ids() == []
        assert pool._running_actors[running].status != ActorStatus.DRAINING

    def test_scale_down_reports_node_shortfall(self):
        """Asking a node for more actors than it holds sheds what is there;
        the applied delta reports the shortfall (the next tick re-requests)."""
        pool = self._create_pool(max_size=4)
        self._add_ready_actor(pool, node_id="node1")
        self._add_ready_actor(pool, node_id="node1")
        self._add_ready_actor(pool, node_id="node2")

        applied = pool.scale(
            ScaleDownRequest.on_nodes(("node1",) * 3, force=True, reason="test")
        )
        assert applied == -2
        assert pool.num_draining_actors() == 2
        assert pool.num_serving_actors() == 1
        assert pool.num_running_actors() == 3

    def test_backpressure_grant_goes_to_the_busy_draining_actor(self):
        """The deadlock grant goes to the actor holding the in-flight task,
        even when that actor is draining: raising an idle peer's caps relieves
        nothing."""
        pool = self._create_pool(max_tasks_in_flight=4, max_size=4)
        busy = self._add_ready_actor(pool, node_id="node1")
        idle = self._add_ready_actor(pool, node_id="node1")
        pool.on_task_submitted(busy, _make_bundle(100))
        pool.begin_draining(busy, reason=DrainReason.RESIZE)
        before = pool._running_actors[busy].max_num_outputs

        assert pool.grant_backpressure_deadlock_headroom(
            node_id="node1", delta_bytes=1024, delta_outputs=1
        )

        assert pool._running_actors[busy].max_num_outputs == before + 1
        assert pool._running_actors[idle].max_num_outputs == before

    def test_reclaim_takes_busiest_draining_actor_first(self):
        """A reclaim takes the busiest draining actor first: it rescues the
        most in-flight work from a slow drain. ``reclaimable_node_ids`` reports
        the same order so the sizer's placement view matches apply."""
        pool = self._create_pool(max_tasks_in_flight=4, max_size=4)
        idle = self._add_ready_actor(pool, node_id="node1")
        busy = self._add_ready_actor(pool, node_id="node2")
        pool.on_task_submitted(busy, _make_bundle(100))
        pool.begin_draining(idle, reason=DrainReason.RESIZE)
        pool.begin_draining(busy, reason=DrainReason.RESIZE)

        assert pool.reclaimable_node_ids(limit=2) == ["node2", "node1"]
        assert pool.reclaim_draining_actors(limit=1) == 1
        assert pool._running_actors[busy].status == ActorStatus.ACTIVE
        assert pool._running_actors[idle].status == ActorStatus.DRAINING

    def test_busy_slot_seconds_integrates_tasks_in_flight(self):
        """The busy-slot integral counts each serving actor's
        min(max_concurrency, tasks in flight) over time, updated on every
        submit, completion and status change, so a task shorter than a sizer
        tick still counts. A draining actor is not serving and adds nothing."""
        clock = [100.0]
        pool = self._create_pool(
            max_tasks_in_flight=4, max_size=4, slot_clock=lambda: clock[0]
        )
        a = self._add_ready_actor(pool, node_id="node1")
        b = self._add_ready_actor(pool, node_id="node2")
        start = pool.busy_slot_seconds()

        # A 0.5s task on a: counted though it starts and ends between reads.
        pool.on_task_submitted(a, _make_bundle(100))
        clock[0] += 0.5
        pool.on_task_completed(a, _make_bundle(100))
        # Two tasks on b with max_concurrency=1: one slot, for 2s.
        pool.on_task_submitted(b, _make_bundle(100))
        pool.on_task_submitted(b, _make_bundle(100))
        clock[0] += 2.0
        assert pool.busy_slot_seconds() - start == 2.5

        # Draining b stops its contribution though its tasks still run.
        pool.begin_draining(b, reason=DrainReason.RESIZE)
        clock[0] += 3.0
        assert pool.busy_slot_seconds() - start == 2.5

    def test_slot_seconds_integrates_serving_actors(self):
        """The slot integral counts each serving (IDLE/ACTIVE) actor's slots
        for the time it serves, so an actor that joins, drains, comes back or
        leaves between two reads counts for only its part of the interval."""
        clock = [100.0]
        pool = self._create_pool(
            max_tasks_in_flight=4, max_size=4, slot_clock=lambda: clock[0]
        )
        self._add_ready_actor(pool, node_id="node1")
        start = pool.slot_seconds()

        clock[0] += 1.0  # a alone: 1
        b = self._add_ready_actor(pool, node_id="node2")
        clock[0] += 2.0  # a and b: 4
        pool.begin_draining(b, reason=DrainReason.RESIZE)
        clock[0] += 1.0  # a alone; draining b adds nothing: 1
        assert pool.slot_seconds() - start == 6.0

        assert pool.reclaim_draining_actors(limit=1) == 1
        clock[0] += 0.5  # a and b again: 1
        pool.begin_draining(b, reason=DrainReason.RESIZE)
        assert pool.process_draining_actors() == 1
        clock[0] += 1.0  # a alone: 1
        assert pool.slot_seconds() - start == 8.0

    def test_drained_actor_is_killed_even_with_stray_handle(self):
        """A fully drained actor is killed at teardown, not just dereferenced.
        ``actor`` below is a handle outside the pool; ref counting alone would
        keep the actor alive and holding node capacity the sizer has already
        released."""
        pool = self._create_pool()
        actor = self._add_ready_actor(pool, node_id="node1")
        assert ray.get(actor.get_location.remote()) == "node1"

        pool.begin_draining(actor, reason=DrainReason.RESIZE)
        assert pool.process_draining_actors() == 1
        assert pool.num_running_actors() == 0

        # ray.kill is asynchronous: a call racing it can still be served, so
        # poll until the actor is gone.
        def actor_is_dead() -> bool:
            try:
                ray.get(actor.get_location.remote(), timeout=10)
            except ray.exceptions.RayActorError:
                return True
            return False

        wait_for_condition(actor_is_dead, timeout=30)

    def test_drain_metrics_graceful_completion(self):
        metrics = self._drain_metrics()
        pool = self._create_pool_with_metrics(metrics)
        actor = self._add_ready_actor(pool)

        pool.begin_draining(actor, reason=DrainReason.RESIZE)
        assert metrics.count("started") == 1
        assert metrics.events[0][1] == "Map"  # tagged with the operator
        assert pool.num_draining_actors() == 1

        # Nothing in flight, nothing outstanding -> torn down on the next pass.
        assert pool.process_draining_actors() == 1
        assert metrics.count("completed") == 1
        assert pool.num_draining_actors() == 0
        assert metrics.count("interrupted") == 0

    def test_drain_metrics_death_mid_drain_counts_interrupted(self):
        metrics = self._drain_metrics()
        pool = self._create_pool_with_metrics(metrics)
        actor = self._add_ready_actor(pool)
        self._set_outstanding_outputs(pool, actor, 1)  # one outstanding block

        pool.begin_draining(actor, reason=DrainReason.ALLOC_SHRINK)
        # DEAD: nothing is coming back to serve the work, so the drain is
        # interrupted.
        with mock.patch.object(
            ActorHandle, "_get_local_state", return_value=_ACTOR_STATE_DEAD
        ):
            pool.refresh_actor_state()

        assert metrics.count("interrupted") == 1
        assert pool.num_draining_actors() == 0
        assert metrics.count("completed") == 0

    def test_drain_metrics_death_after_fully_drained_counts_completed(self):
        metrics = self._drain_metrics()
        pool = self._create_pool_with_metrics(metrics)
        actor = self._add_ready_actor(pool)

        pool.begin_draining(actor, reason=DrainReason.ALLOC_SHRINK)
        # Fully drained when it died: this is the teardown the next pass would
        # have done anyway, so it counts as a completed drain, not a loss.
        with mock.patch.object(
            ActorHandle, "_get_local_state", return_value=_ACTOR_STATE_DEAD
        ):
            pool.refresh_actor_state()

        assert metrics.count("completed") == 1
        assert metrics.count("interrupted") == 0
        assert pool.num_draining_actors() == 0

    def test_dead_running_actor_is_released(self):
        """An actor that dies while serving (not draining) is released, not
        left in the pool: it leaves the heaps, the status counts and the
        committed usage, and is deregistered from the bank, so the sizer sees
        the capacity gone and places a replacement."""
        pool = self._create_pool(max_tasks_in_flight=4)
        dead = self._add_ready_actor(pool, node_id="node1")
        alive = self._add_ready_actor(pool, node_id="node2")
        dead_id = pool.get_actor_logical_id(dead)
        pool.on_task_submitted(dead, _make_bundle(100, node_id="node1"))

        def local_state(handle):
            return _ACTOR_STATE_DEAD if handle is dead else _ACTOR_STATE_ALIVE

        with mock.patch.object(
            ActorHandle, "_get_local_state", autospec=True, side_effect=local_state
        ):
            pool.refresh_actor_state()

        assert pool.num_running_actors() == 1
        assert pool.num_active_actors() == 0
        assert pool.num_tasks_in_flight() == 0
        assert not pool.has_actor(dead_id)
        assert "node1" not in pool.committed_usage_by_node
        assert cast(_RecordingResourceBank, pool.resource_bank).deregistered == [
            dead_id
        ]
        assert pool.select_actors() is alive

    def test_unknown_actor_state_does_not_release(self):
        """``_get_local_state`` returns None when the state is unknown
        (possibly transiently); only a reported death releases the actor."""
        pool = self._create_pool(max_tasks_in_flight=4)
        actor = self._add_ready_actor(pool)

        with mock.patch.object(ActorHandle, "_get_local_state", return_value=None):
            pool.refresh_actor_state()

        assert pool.num_running_actors() == 1
        assert pool.has_actor(pool.get_actor_logical_id(actor))

    def test_release_if_dead_keeps_an_actor_not_reported_dead(self):
        """A failed task doesn't mean that its actor died: a lost input block fails
        the task on a healthy actor. The pool releases only a dead actor."""
        pool = self._create_pool(max_tasks_in_flight=4)
        actor = self._add_ready_actor(pool)

        for state, released in [
            (_ACTOR_STATE_ALIVE, False),
            (None, False),  # Unknown state.
            (_ACTOR_STATE_DEAD, True),
        ]:
            with self.subTest(state=state), mock.patch.object(
                ActorHandle, "_get_local_state", return_value=state
            ):
                assert pool.release_if_dead(actor) is released
                assert pool.num_running_actors() == (0 if released else 1)

    def test_failed_task_on_released_dead_actor_is_a_noop(self):
        """``release_dead_actor`` (called when a task fails with an actor-death
        error) releases the actor at once; its other in-flight tasks complete
        later and must not touch the pool or re-admit it to the heaps."""
        pool = self._create_pool(max_tasks_in_flight=4)
        actor = self._add_ready_actor(pool)
        b1, b2 = _make_bundle(100), _make_bundle(100)
        pool.on_task_submitted(actor, b1)
        pool.on_task_submitted(actor, b2)

        pool.release_dead_actor(actor)
        pool.on_task_completed(actor, b1)
        pool.release_dead_actor(actor)  # second failed task: idempotent
        pool.on_task_completed(actor, b2)

        assert pool.num_running_actors() == 0
        assert pool.num_tasks_in_flight() == 0
        assert pool.select_actors() is None

    def _cap(self, pool: _ExperimentalActorPool, actor: ActorHandle) -> float:
        return pool._running_actors[actor].object_store_budget

    def test_grant_takes_free_node_store_first_and_reserves_it(self):
        """A grant comes out of the node's free object store first, and that
        part is reserved, so the next grant can't count it again. Giving it
        back lowers the cap and frees the reservation."""
        pool = self._create_pool()
        bank = cast(_RecordingResourceBank, pool.resource_bank)
        bank.free_bytes_by_node["node1"] = 1000
        actor = self._add_ready_actor(pool, node_id="node1")
        actor_id = pool.get_actor_logical_id(actor)
        default = self._cap(pool, actor)

        granted = pool.grant_output_headroom(
            actor_id,
            reason=HeadroomReason.WITHHELD_DEADLOCK,
            num_bytes=300,
            num_outputs=2,
        )

        assert granted == 300
        assert self._cap(pool, actor) == default + 300
        assert bank.free_bytes_by_node["node1"] == 700
        assert pool.holds_headroom(actor_id, HeadroomReason.WITHHELD_DEADLOCK)

        pool.release_output_headroom(
            actor_id, reason_filter=HeadroomReason.WITHHELD_DEADLOCK
        )
        assert self._cap(pool, actor) == default
        assert bank.free_bytes_by_node["node1"] == 1000
        assert not pool.holds_headroom(actor_id, HeadroomReason.WITHHELD_DEADLOCK)

    def test_grant_borrows_unused_budget_from_node_peers(self):
        """With no free store on the node, the grant borrows unused budget
        from other actors on the same node, whose caps go down by the same
        amount, so the node total is unchanged. Giving it back restores the
        lender; a lender that died first is skipped."""
        pool = self._create_pool()
        borrower = self._add_ready_actor(pool, node_id="node1")
        lender = self._add_ready_actor(pool, node_id="node1")
        other_node = self._add_ready_actor(pool, node_id="node2")
        borrower_id = pool.get_actor_logical_id(borrower)
        default = self._cap(pool, borrower)
        node1_total = self._cap(pool, borrower) + self._cap(pool, lender)

        granted = pool.grant_output_headroom(
            borrower_id,
            reason=HeadroomReason.WITHHELD_DEADLOCK,
            num_bytes=300,
            num_outputs=1,
        )

        assert granted == 300
        assert self._cap(pool, borrower) == default + 300
        assert self._cap(pool, lender) == default - 300
        assert self._cap(pool, borrower) + self._cap(pool, lender) == node1_total
        assert self._cap(pool, other_node) == default  # other nodes never lend

        pool.release_output_headroom(borrower_id)
        assert self._cap(pool, borrower) == default
        assert self._cap(pool, lender) == default

        # Alone on a full node: nothing to reserve or borrow, so the grant is
        # unfunded rather than leaving the actor stuck.
        other_id = pool.get_actor_logical_id(other_node)
        assert (
            pool.grant_output_headroom(
                other_id,
                reason=HeadroomReason.BACKPRESSURE_DEADLOCK,
                num_bytes=300,
                num_outputs=1,
            )
            == 300
        )
        assert self._cap(pool, other_node) == default + 300
        pool.release_output_headroom(other_id)

        # A lender that is released before the grant is given back.
        pool.grant_output_headroom(
            borrower_id,
            reason=HeadroomReason.WITHHELD_DEADLOCK,
            num_bytes=300,
            num_outputs=1,
        )
        pool._release_running_actor(lender, force=False)
        pool.release_output_headroom(borrower_id)
        assert self._cap(pool, borrower) == default

    def test_withheld_grant_waits_for_peers_before_oversubscribing(self):
        """A withheld-output grant waits while a neighbour's budget is busy
        but would cover the need once its outputs are consumed, and
        oversubscribes the node only for a need beyond every neighbour's whole
        budget."""
        pool = self._create_pool()
        bank = cast(_RecordingResourceBank, pool.resource_bank)
        borrower = self._add_ready_actor(pool, node_id="node1")
        lender = self._add_ready_actor(pool, node_id="node1")
        borrower_id = pool.get_actor_logical_id(borrower)
        lender_id = pool.get_actor_logical_id(lender)
        default = int(self._cap(pool, borrower))

        # The lender's whole budget is in use: wait, and change nothing.
        bank.live_by_actor[lender_id] = LiveObjStore(num_pulled_output_bytes=default)
        assert (
            pool.grant_output_headroom(
                borrower_id,
                reason=HeadroomReason.WITHHELD_DEADLOCK,
                num_bytes=300,
                num_outputs=1,
                funding=HeadroomFunding.WAIT_FOR_PEERS,
            )
            == 0
        )
        assert self._cap(pool, borrower) == default
        assert self._cap(pool, lender) == default

        # Its outputs are consumed: the grant is borrowed.
        bank.live_by_actor[lender_id] = LiveObjStore()
        assert (
            pool.grant_output_headroom(
                borrower_id,
                reason=HeadroomReason.WITHHELD_DEADLOCK,
                num_bytes=300,
                num_outputs=1,
                funding=HeadroomFunding.WAIT_FOR_PEERS,
            )
            == 300
        )
        assert self._cap(pool, lender) == default - 300
        pool.release_output_headroom(borrower_id)

        # More than the lender's whole budget: no amount of waiting covers it,
        # so take what it has and oversubscribe the rest.
        need = default + 300
        assert (
            pool.grant_output_headroom(
                borrower_id,
                reason=HeadroomReason.WITHHELD_DEADLOCK,
                num_bytes=need,
                num_outputs=1,
                funding=HeadroomFunding.WAIT_FOR_PEERS,
            )
            == need
        )
        assert self._cap(pool, lender) == 0
        assert self._cap(pool, borrower) == default + need

    def test_withheld_grant_does_not_wait_on_deadlocked_peers(self):
        """A neighbour in the same deadlock never frees its budget by waiting,
        so the grant goes through instead of waiting on it."""
        pool = self._create_pool()
        bank = cast(_RecordingResourceBank, pool.resource_bank)
        borrower = self._add_ready_actor(pool, node_id="node1")
        lender = self._add_ready_actor(pool, node_id="node1")
        borrower_id = pool.get_actor_logical_id(borrower)
        lender_id = pool.get_actor_logical_id(lender)
        default = int(self._cap(pool, borrower))
        bank.live_by_actor[lender_id] = LiveObjStore(num_pulled_output_bytes=default)

        def grant(stuck_peer_ids):
            return pool.grant_output_headroom(
                borrower_id,
                reason=HeadroomReason.WITHHELD_DEADLOCK,
                num_bytes=300,
                num_outputs=1,
                funding=HeadroomFunding.WAIT_FOR_PEERS,
                stuck_peer_ids=stuck_peer_ids,
            )

        # A busy neighbour that will drain: wait.
        assert grant(frozenset()) == 0
        # The same neighbour, deadlocked: grant now, unfunded.
        assert grant(frozenset({lender_id})) == 300
        assert self._cap(pool, lender) == default
        assert self._cap(pool, borrower) == default + 300

    def test_withheld_grant_does_not_wait_on_pinned_peer_bytes(self):
        """A neighbour's withheld blocks of a plan that won't complete never
        free up by waiting, even when the neighbour still has budget left and
        is not deadlocked itself. Those pinned bytes don't count toward what
        it could lend later; withheld blocks of a plan that will complete do."""
        pool = self._create_pool()
        bank = cast(_RecordingResourceBank, pool.resource_bank)
        borrower = self._add_ready_actor(pool, node_id="node1")
        lender = self._add_ready_actor(pool, node_id="node1")
        borrower_id = pool.get_actor_logical_id(borrower)
        lender_id = pool.get_actor_logical_id(lender)
        default = int(self._cap(pool, borrower))
        bank.live_by_actor[lender_id] = LiveObjStore(
            num_pulled_output_bytes=default,
            num_withheld_output_bytes=default - 100,
        )

        def grant(num_bytes, pinned_bytes_by_peer):
            return pool.grant_output_headroom(
                borrower_id,
                reason=HeadroomReason.WITHHELD_DEADLOCK,
                num_bytes=num_bytes,
                num_outputs=1,
                funding=HeadroomFunding.WAIT_FOR_PEERS,
                pinned_bytes_by_peer=pinned_bytes_by_peer,
            )

        # The withheld plan will complete: its bytes free up, so wait.
        assert grant(300, {}) == 0
        pinned = {lender_id: default - 100}
        # Pinned, draining still frees 100 bytes: enough here, so wait.
        assert grant(100, pinned) == 0
        # Draining can never free 300: grant now, unfunded.
        assert grant(300, pinned) == 300
        assert self._cap(pool, lender) == default
        assert self._cap(pool, borrower) == default + 300

    def test_new_actor_takes_over_a_departed_lenders_loan(self):
        """A lender that leaves can't be repaid. The next actor on its node
        takes the loan over, starting with that much less budget, so the
        node's total doesn't grow by the loan. Giving the grant back repays
        the new lender."""
        pool = self._create_pool()
        borrower = self._add_ready_actor(pool, node_id="node1")
        lender = self._add_ready_actor(pool, node_id="node1")
        borrower_id = pool.get_actor_logical_id(borrower)
        default = int(self._cap(pool, borrower))
        node1_total = 2 * default

        assert (
            pool.grant_output_headroom(
                borrower_id,
                reason=HeadroomReason.WITHHELD_DEADLOCK,
                num_bytes=300,
                num_outputs=1,
            )
            == 300
        )
        pool._release_running_actor(lender, force=False)
        # The borrower keeps the room: its blocks may already be using it.
        assert self._cap(pool, borrower) == default + 300
        self._check_node_caps(pool, "node1")

        # An actor on another node doesn't take it over.
        other_node = self._add_ready_actor(pool, node_id="node2")
        assert self._cap(pool, other_node) == default

        replacement = self._add_ready_actor(pool, node_id="node1")
        assert self._cap(pool, replacement) == default - 300
        assert self._cap(pool, borrower) + self._cap(pool, replacement) == (node1_total)
        self._check_node_caps(pool, "node1")

        pool.release_output_headroom(borrower_id)
        assert self._cap(pool, borrower) == default
        assert self._cap(pool, replacement) == default

    def _check_node_caps(self, pool: _ExperimentalActorPool, node_id: str) -> None:
        """Loans cancel out: a node's caps add up to its actors' base caps plus
        what grants took from free space, left unbacked, or lost to departed
        lenders. Each actor's lent bytes match the grants that hold them."""
        states = list(pool._node_to_actor_states.get(node_id, {}).values())
        grants = [grant for state in states for grant in state.grants]
        assert sum(state.object_store_budget for state in states) == sum(
            state.default_object_store_budget for state in states
        ) + sum(
            grant.bytes_from_free_space + grant.bytes_unbacked + grant.bytes_orphaned
            for grant in grants
        )
        for state in states:
            assert state.lent_bytes == sum(
                grant.bytes_by_lender.get(state.actor_id, 0) for grant in grants
            )

    def test_within_node_budget_grant_never_oversubscribes(self):
        """A within-node-budget grant takes free space and peers' unused
        budget, and grants nothing at all when those fall short."""
        pool = self._create_pool()
        bank = cast(_RecordingResourceBank, pool.resource_bank)
        borrower = self._add_ready_actor(pool, node_id="node1")
        lender = self._add_ready_actor(pool, node_id="node1")
        borrower_id = pool.get_actor_logical_id(borrower)
        lender_id = pool.get_actor_logical_id(lender)
        default = int(self._cap(pool, borrower))
        bank.free_bytes_by_node["node1"] = 100
        bank.live_by_actor[lender_id] = LiveObjStore(
            num_pulled_output_bytes=default - 100
        )

        def grant(num_bytes):
            return pool.grant_output_headroom(
                borrower_id,
                reason=HeadroomReason.WITHHELD_DEADLOCK,
                num_bytes=num_bytes,
                num_outputs=1,
                funding=HeadroomFunding.WITHIN_NODE_BUDGET,
            )

        # 100 free plus the peer's 100 unused don't cover 300: nothing changes.
        assert grant(300) == 0
        assert self._cap(pool, borrower) == default
        assert self._cap(pool, lender) == default
        assert bank.free_bytes_by_node["node1"] == 100
        # They cover 200 exactly.
        assert grant(200) == 200
        assert self._cap(pool, borrower) == default + 200
        assert self._cap(pool, lender) == default - 100
        assert bank.free_bytes_by_node["node1"] == 0
        self._check_node_caps(pool, "node1")

    def test_draining_peer_lends_before_a_serving_one(self):
        """A draining peer's budget is leaving the node anyway, so it lends
        first even with less unused budget than a serving peer."""
        pool = self._create_pool()
        bank = cast(_RecordingResourceBank, pool.resource_bank)
        borrower = self._add_ready_actor(pool, node_id="node1")
        serving = self._add_ready_actor(pool, node_id="node1")
        draining = self._add_ready_actor(pool, node_id="node1")
        borrower_id = pool.get_actor_logical_id(borrower)
        draining_id = pool.get_actor_logical_id(draining)
        default = int(self._cap(pool, borrower))
        bank.live_by_actor[draining_id] = LiveObjStore(
            num_pulled_output_bytes=default - 100
        )
        pool.begin_draining(draining, reason=DrainReason.RESIZE)

        assert (
            pool.grant_output_headroom(
                borrower_id,
                reason=HeadroomReason.WITHHELD_DEADLOCK,
                num_bytes=150,
                num_outputs=1,
            )
            == 150
        )
        assert self._cap(pool, draining) == default - 100
        assert self._cap(pool, serving) == default - 50
        self._check_node_caps(pool, "node1")

    def test_adoption_leaves_a_new_actor_the_floor(self):
        """A new actor takes over orphaned loans only down to one block of
        budget (its whole budget if a block is bigger), so it can always make
        progress. The rest waits for the next arrival. The node's caps add up
        either way."""
        default = 10_000_000
        # Target block size -> floor. Unknown target: budget-derived blocks.
        cases = [
            (None, int(default * BLOCK_SIZE_TO_OBJECT_STORE_BUDGET_RATIO)),
            (1_000_000, 1_000_000),
            (128 * MiB, default),
        ]
        for target, floor in cases:
            with self.subTest(target=target):
                pool = self._create_pool(max_num_output_bytes_per_actor=default)
                pool._target_block_size_fn = lambda: target
                borrower = self._add_ready_actor(pool, node_id="node1")
                lender = self._add_ready_actor(pool, node_id="node1")
                borrower_id = pool.get_actor_logical_id(borrower)

                # Borrow the lender's whole budget, then lose the lender.
                assert (
                    pool.grant_output_headroom(
                        borrower_id,
                        reason=HeadroomReason.WITHHELD_DEADLOCK,
                        num_bytes=default,
                        num_outputs=1,
                    )
                    == default
                )
                assert self._cap(pool, lender) == 0
                pool._release_running_actor(lender, force=False)
                self._check_node_caps(pool, "node1")

                first = self._add_ready_actor(pool, node_id="node1")
                assert self._cap(pool, first) == floor
                self._check_node_caps(pool, "node1")
                second = self._add_ready_actor(pool, node_id="node1")
                # The first adopted ``default - floor``; ``floor`` is left.
                assert self._cap(pool, second) == default - min(floor, default - floor)
                self._check_node_caps(pool, "node1")

                pool.release_output_headroom(borrower_id)
                for actor in (borrower, first, second):
                    assert self._cap(pool, actor) == default
                self._check_node_caps(pool, "node1")

    def test_block_bytes_follows_the_real_block_size(self):
        """Without budget-based sizing, a block is the operator's target
        block size whatever the budget; with it, the smaller of the two. With
        no known target, the budget-derived size is the guess."""
        pool = self._create_pool()
        limit = 64 * MiB
        budget_based = limit * BLOCK_SIZE_TO_OBJECT_STORE_BUDGET_RATIO
        cases = [
            (None, False, budget_based),
            (None, True, budget_based),
            (128 * MiB, False, 128 * MiB),
            (128 * MiB, True, budget_based),
            (4 * MiB, True, 4 * MiB),
        ]
        for target, budget_sizing, expected in cases:
            with self.subTest(target=target, budget_sizing=budget_sizing):
                pool._target_block_size_fn = lambda: target
                with mock.patch.object(
                    pool_mod, "BUDGET_BASED_BLOCK_SIZING", budget_sizing
                ):
                    assert pool.block_bytes(limit) == pytest.approx(expected)

    def test_reset_output_limit_gives_back_only_upgrade_grants(self):
        """The output-limit hatch's bumps are given back on release;
        withheld-output grants stay until their withheld outputs are released."""
        pool = self._create_pool()
        cast(_RecordingResourceBank, pool.resource_bank).free_bytes_by_node[
            "node1"
        ] = 10_000
        actor = self._add_ready_actor(pool, node_id="node1")
        actor_id = pool.get_actor_logical_id(actor)
        default = self._cap(pool, actor)
        pool.grant_output_headroom(
            actor_id,
            reason=HeadroomReason.BACKPRESSURE_DEADLOCK,
            num_bytes=100,
            num_outputs=1,
        )
        pool.grant_output_headroom(
            actor_id,
            reason=HeadroomReason.WITHHELD_DEADLOCK,
            num_bytes=200,
            num_outputs=1,
        )

        pool.release_backpressure_deadlock_headroom()

        assert self._cap(pool, actor) == default + 200
        assert pool.holds_headroom(actor_id, HeadroomReason.WITHHELD_DEADLOCK)
        assert not pool.holds_headroom(actor_id, HeadroomReason.BACKPRESSURE_DEADLOCK)

    def test_hatch_grant_is_given_back_when_a_new_actor_is_ready(self):
        """A starting actor brings its own object store budget only once it is ready,
        so the hatch's grant stays while it starts and is given back then."""
        pool = self._create_pool()
        cast(_RecordingResourceBank, pool.resource_bank).free_bytes_by_node[
            "node1"
        ] = 10_000
        actor = self._add_ready_actor(pool, node_id="node1")
        actor_id = pool.get_actor_logical_id(actor)
        default = self._cap(pool, actor)
        pool.grant_output_headroom(
            actor_id,
            reason=HeadroomReason.BACKPRESSURE_DEADLOCK,
            num_bytes=100,
            num_outputs=1,
        )

        _, ready_ref = self._add_pending_actor(pool, node_id="node1")
        assert self._cap(pool, actor) == default + 100

        ray.get(ready_ref)
        pool.pending_to_running(ready_ref)
        assert self._cap(pool, actor) == default

    def test_drain_metrics_cancelled_on_reclaim(self):
        metrics = self._drain_metrics()
        pool = self._create_pool_with_metrics(metrics, max_tasks_in_flight=4)

        # Sizer reclaims a draining actor: drain cancelled.
        reclaimed = self._add_ready_actor(pool)
        pool.begin_draining(reclaimed, reason=DrainReason.RESIZE)
        assert pool.reclaim_draining_actors(limit=1) == 1
        assert metrics.count("cancelled") == 1
        assert metrics.count("cancelled", "resize", "reclaimed") == 1
        assert pool.num_draining_actors() == 0
        assert metrics.count("interrupted") == 0

    def test_drain_metrics_reason_per_entry_point(self):
        """Each drain entry point stamps its reason on the started counter,
        and the outcome inherits it."""
        cases = [
            (
                lambda pool, actor: pool.scale(
                    ScaleDownRequest.on_nodes(("node1",), force=True, reason="test")
                ),
                "resize",
            ),
            (
                lambda pool, actor: pool._downscale_actor_by_id(
                    pool.get_actor_logical_id(actor), DrainReason.RESIZE
                ),
                "resize",
            ),
            (
                lambda pool, actor: pool._downscale_actor_by_id(
                    pool.get_actor_logical_id(actor), DrainReason.ALLOC_SHRINK
                ),
                "alloc_shrink",
            ),
            (
                lambda pool, actor: pool.begin_draining(
                    actor, reason=DrainReason.PREEMPTION
                ),
                "preemption",
            ),
        ]
        for start_drain, expected_reason in cases:
            with self.subTest(expected_reason=expected_reason):
                metrics = self._drain_metrics()
                pool = self._create_pool_with_metrics(metrics)
                actor = self._add_ready_actor(pool)

                start_drain(pool, actor)
                assert metrics.count("started", expected_reason) == 1
                assert metrics.count("started") == 1

                # Idle actor -> torn down next pass; the outcome carries the
                # same reason.
                assert pool.process_draining_actors() == 1
                assert metrics.count("completed", expected_reason) == 1

    def test_status_counts_track_running_actors(self):
        """The ``num_*_actors`` views are served from the status histogram
        ``_status_counts``; after every lifecycle transition they must equal a
        brute-force scan of ``_running_actors``. IDLE means schedulable with
        nothing in flight, so DRAINING actors are never idle."""

        def oracle(pool: _ExperimentalActorPool) -> int:
            return sum(
                1
                for state in pool._running_actors.values()
                if state.status is not ActorStatus.DRAINING
                and state.num_tasks_in_flight == 0
            )

        def check(pool: _ExperimentalActorPool, expected: int, label: str) -> None:
            assert oracle(pool) == expected, f"{label}: oracle {oracle(pool)}"
            assert (
                pool.num_idle_actors() == expected
            ), f"{label}: num_idle_actors {pool.num_idle_actors()}"
            states = list(pool._running_actors.values())
            assert sum(pool._status_counts.values()) == len(states), label
            assert pool.num_draining_actors() == len(pool._draining_actors), label
            assert pool.num_restarting_actors() == 0, label
            assert pool.num_active_actors() == sum(
                1 for st in states if st.num_tasks_in_flight > 0
            ), label

        pool = self._create_pool(max_tasks_in_flight=4)
        check(pool, 0, "empty pool")

        # Actor add: joins the pool idle.
        actor1 = self._add_ready_actor(pool, node_id="node1")
        check(pool, 1, "one ready actor")
        actor2 = self._add_ready_actor(pool, node_id="node2")
        check(pool, 2, "two ready actors")

        # Task submit: 0 -> 1 in flight leaves idle; 1 -> 2 must not
        # double-count.
        b1 = _make_bundle(100, node_id="node1")
        pool.on_task_submitted(actor1, b1)
        check(pool, 1, "actor1 first task")
        b2 = _make_bundle(100, node_id="node1")
        pool.on_task_submitted(actor1, b2)
        check(pool, 1, "actor1 second task")

        # Task completion: only the 1 -> 0 transition returns it to idle.
        pool.on_task_completed(actor1, b2)
        check(pool, 1, "actor1 one task left")
        pool.on_task_completed(actor1, b1)
        check(pool, 2, "actor1 drained")

        # Draining an idle actor, then reclaiming it.
        pool.begin_draining(actor1, reason=DrainReason.RESIZE)
        check(pool, 1, "actor1 draining")
        assert pool.reclaim_draining_actors(limit=1) == 1
        check(pool, 2, "actor1 reclaimed")

        # Draining an ACTIVE actor does not change the idle count, and a
        # task completing on a draining actor must not return it to idle.
        b3 = _make_bundle(100, node_id="node2")
        pool.on_task_submitted(actor2, b3)
        check(pool, 1, "actor2 active")
        pool.begin_draining(actor2, reason=DrainReason.RESIZE)
        check(pool, 1, "actor2 draining while active")
        pool.on_task_completed(actor2, b3)
        check(pool, 1, "actor2 drained but draining")

        # Reclaiming the now-idle draining actor restores it.
        assert pool.reclaim_draining_actors(limit=1) == 1
        check(pool, 2, "actor2 reclaimed")

        # Release of an idle actor decrements; release of an active actor
        # (forced shutdown with tasks in flight) does not.
        b4 = _make_bundle(100, node_id="node1")
        pool.on_task_submitted(actor1, b4)
        check(pool, 1, "actor1 active again")
        pool._release_running_actor(actor1, force=False)
        check(pool, 1, "active actor1 released")
        pool._release_running_actor(actor2, force=False)
        check(pool, 0, "idle actor2 released")

    def test_active_nodes_tracks_actors_with_tasks(self):
        """``active_nodes`` is served from ``_node_to_active_actor_count`` and
        must match a scan of nodes hosting actors with in-flight tasks after
        every lifecycle transition."""

        def oracle(pool: _ExperimentalActorPool) -> set:
            return {
                state.actor_location
                for state in pool._running_actors.values()
                if state.num_tasks_in_flight > 0
            }

        def check(pool: _ExperimentalActorPool, expected: set, label: str) -> None:
            assert oracle(pool) == expected, f"{label}: oracle {oracle(pool)}"
            assert (
                pool.active_nodes() == expected
            ), f"{label}: active_nodes {pool.active_nodes()}"
            assert (
                set(pool._node_to_active_actor_count) == expected
            ), f"{label}: count keys {set(pool._node_to_active_actor_count)}"
            assert sum(pool._node_to_active_actor_count.values()) == sum(
                1
                for state in pool._running_actors.values()
                if state.num_tasks_in_flight > 0
            ), f"{label}: count total {pool._node_to_active_actor_count}"

        pool = self._create_pool(max_tasks_in_flight=4)
        check(pool, set(), "empty pool")

        actor1 = self._add_ready_actor(pool, node_id="node1")
        actor2 = self._add_ready_actor(pool, node_id="node2")
        check(pool, set(), "idle actors do not activate nodes")
        assert pool.nodes() == {"node1", "node2"}

        # 0 -> 1 in flight activates the node; 1 -> 2 must not double-count.
        b1 = _make_bundle(100, node_id="node1")
        pool.on_task_submitted(actor1, b1)
        check(pool, {"node1"}, "actor1 first task")
        b2 = _make_bundle(100, node_id="node1")
        pool.on_task_submitted(actor1, b2)
        check(pool, {"node1"}, "actor1 second task")
        assert pool._node_to_active_actor_count["node1"] == 1

        # A second actor on another node adds that node.
        b3 = _make_bundle(100, node_id="node2")
        pool.on_task_submitted(actor2, b3)
        check(pool, {"node1", "node2"}, "both nodes active")

        # Completing the last task on a node drops it from active_nodes.
        pool.on_task_completed(actor1, b2)
        check(pool, {"node1", "node2"}, "actor1 still has a task")
        pool.on_task_completed(actor1, b1)
        check(pool, {"node2"}, "node1 idle again")
        pool.on_task_completed(actor2, b3)
        check(pool, set(), "all drained")

        # Two active actors on the same node: releasing one must not drop
        # the node until the other finishes.
        actor3 = self._add_ready_actor(pool, node_id="node1")
        b4 = _make_bundle(100, node_id="node1")
        b5 = _make_bundle(100, node_id="node1")
        pool.on_task_submitted(actor1, b4)
        pool.on_task_submitted(actor3, b5)
        check(pool, {"node1"}, "two active actors on node1")
        assert pool._node_to_active_actor_count["node1"] == 2
        pool._release_running_actor(actor1, force=False)
        check(pool, {"node1"}, "one active actor remains on node1")
        assert pool._node_to_active_actor_count["node1"] == 1
        pool._release_running_actor(actor3, force=False)
        check(pool, set(), "last active actor released")

        # Draining with in-flight work still counts as active until the
        # task completes.
        b6 = _make_bundle(100, node_id="node2")
        pool.on_task_submitted(actor2, b6)
        pool.begin_draining(actor2, reason=DrainReason.RESIZE)
        check(pool, {"node2"}, "draining actor still active")
        pool.on_task_completed(actor2, b6)
        check(pool, set(), "draining actor drained")

    # ---- locality tests ----

    def test_locality_preferred_over_fallback(self):
        # Locality is derived from the bundle's own block metadata
        # (get_preferred_object_locations_from_metadata reads bm.node_id),
        # so building node1-local bundles is the seam -- no mocking needed.
        pool = self._create_pool(max_tasks_in_flight=4)
        actor1 = self._add_ready_actor(pool, node_id="node1")
        actor2 = self._add_ready_actor(pool, node_id="node2")

        # Submit a task to actor2 first so it has lower rank
        b0 = _make_bundle(100, node_id="node1")
        pool.on_task_submitted(actor2, b0)  # manually push actor2 to rank 1

        b1 = _make_bundle(100, node_id="node1")
        a1 = pool.select_actors(bundle=b1, actor_locality_enabled=True)
        # Should pick actor1 (on preferred node) even though actor2
        # would be fallback choice at equal load
        assert a1 == actor1

    def test_locality_falls_back_when_local_at_capacity(self):
        pool = self._create_pool(max_tasks_in_flight=1)
        actor1 = self._add_ready_actor(pool, node_id="node1")
        actor2 = self._add_ready_actor(pool, node_id="node2")

        b1 = _make_bundle(100, node_id="node1")
        a1 = self._select_and_submit(pool, b1, actor_locality_enabled=True)
        assert a1 == actor1

        # actor1 at the floor and over the bytes cap: locality can't find it.
        b2 = _make_bundle(100, node_id="node1")
        a2 = self._select_and_submit(pool, b2, actor_locality_enabled=True)
        assert a2 == actor2

    def test_no_locality_info_uses_fallback(self):
        pool = self._create_pool(max_tasks_in_flight=4)
        actor1 = self._add_ready_actor(pool, node_id="node1")

        # A bundle with an unknown producing node reports no preferred
        # locations, so
        # selection must fall back to the global heap (the only actor).
        b1 = _make_bundle(100, node_id=None)
        a1 = pool.select_actors(bundle=b1, actor_locality_enabled=True)
        assert a1 == actor1

    def test_scale_up_reports_actual_reclaims_and_creations(self):
        """``scale()`` must report what actually happened, not the request:
        with a targeted upscale, a reclaim shortfall is not topped up with
        extra creations (the shortfall actors were planned onto specific
        nodes), so the applied delta can be smaller than requested. A caller
        keeping a ledger must see the real number."""
        pool = self._create_pool(max_size=10)
        draining = self._add_ready_actor(pool, node_id="node1")
        self._add_ready_actor(pool, node_id="node1")
        pool.begin_draining(draining, reason=DrainReason.RESIZE)

        # Ask for 3 total: reclaim 2 (only 1 is reclaimable) + create 1.
        # NodeAffinitySchedulingStrategy validates hex node ids.
        target_node = ray.NodeID.from_random().hex()
        applied = pool.scale(
            ScaleUpRequest.on_nodes((target_node,), num_to_reclaim=2, reason="test")
        )
        assert applied == 2
        assert pool.num_draining_actors() == 0
        assert pool.num_pending_actors() == 1

    def test_estimate_bytes_per_output_is_node_scoped(self):
        """The estimate only looks at the actors on the requested node (budgets
        are derived per node), and an actor with an unbounded budget (explicit
        override or a raised cap) carries no block-size information, so it is
        skipped rather than poisoning the estimate (or crashing on ``inf``)."""
        limit = 10_000_000
        pool = self._create_pool(max_num_output_bytes_per_actor=limit)
        a1 = self._add_ready_actor(pool, node_id="node1")
        a2 = self._add_ready_actor(pool, node_id="node1")
        b1 = self._add_ready_actor(pool, node_id="node2")
        pool._running_actors[b1].object_store_budget = 2 * limit

        expected = limit * BLOCK_SIZE_TO_OBJECT_STORE_BUDGET_RATIO
        assert pool.estimate_bytes_per_output(node_id="node1") == pytest.approx(
            expected
        )
        assert pool.estimate_bytes_per_output(node_id="node2") == pytest.approx(
            2 * expected
        )
        assert pool.estimate_bytes_per_output(node_id="node3") is None

        pool._running_actors[a1].object_store_budget = float("inf")
        assert pool.estimate_bytes_per_output(node_id="node1") == pytest.approx(
            expected
        )

        pool._running_actors[a2].object_store_budget = float("inf")
        assert pool.estimate_bytes_per_output(node_id="node1") is None
        assert pool.estimate_bytes_per_output(node_id="node2") == pytest.approx(
            2 * expected
        )


def _new_pg() -> PlacementGroup:
    """A placement group handle with a fresh id; no cluster needed."""
    return PlacementGroup(PlacementGroupID.from_random())


def _make_actor_op(
    ray_remote_args: Dict[str, Any],
    ray_remote_args_fn=None,
    compute_strategy: Optional[ActorPoolStrategy] = None,
    generator_backpressure_disabled: bool = False,
    is_read_op: bool = False,
) -> ExperimentalActorPoolMapOperator:
    """Build a real ExperimentalActorPoolMapOperator the way the planner does."""
    ctx = DataContext.get_current()
    input_op = InputDataBuffer(ctx, input_data=[])
    transformer = MapTransformer(
        [BlockMapTransformFn(lambda blocks, _ctx: iter(blocks))]
    )
    return ExperimentalActorPoolMapOperator(
        map_transformer=transformer,
        input_op=input_op,
        data_context=ctx,
        compute_strategy=compute_strategy or ActorPoolStrategy(),
        ray_remote_args=ray_remote_args,
        ray_remote_args_fn=ray_remote_args_fn,
        name="Infer",
        generator_backpressure_disabled=generator_backpressure_disabled,
        is_read_op=is_read_op,
    )


@pytest.mark.parametrize(
    "on_start, on_start_called, consume_once",
    [
        pytest.param(None, False, True, id="no-hook-moves"),
        pytest.param(lambda schema: None, False, False, id="before-hook-copies"),
        pytest.param(lambda schema: None, True, True, id="after-hook-moves"),
    ],
)
def test_moves_into_a_write_only_after_its_on_start(
    on_start, on_start_called, consume_once
):
    """A write's ``on_start`` may probe its first input in a normal task, which
    can't take a moved block, so the producer copies until the hook has run."""
    op = _make_actor_op({"num_cpus": 1})
    write = _make_actor_op({"num_cpus": 1})
    write._on_start = on_start
    write._on_start_called = on_start_called
    op.set_moved_outputs_consumer(write)
    op.__dict__["_data_context_ref"] = None  # Skip the cached ``ray.put``.
    actor = mock.Mock()

    op._submit_to_actor(
        actor,
        _make_bundle(100),
        mock.Mock(),
        move_outputs=op._should_move_outputs(),
    )

    options = actor.submit.options.call_args.kwargs
    assert options.get("_consume_once", False) is consume_once


@pytest.mark.parametrize("on_start_called", [False, True])
def test_launched_task_tells_the_bank_whether_its_outputs_move(on_start_called):
    """The bank records the same choice the task was submitted with. A block
    copied before the consumer's ``on_start`` ran must not count as moved, or
    its producer's budget is released while the copy is still there."""
    op = _make_actor_op({"num_cpus": 1})
    write = _make_actor_op({"num_cpus": 1})
    write._on_start = lambda schema: None
    write._on_start_called = on_start_called
    op.set_moved_outputs_consumer(write)
    op._resource_bank = mock.Mock()

    def submit_data_task(**kwargs):
        op._data_tasks[op._next_data_task_idx] = mock.Mock()

    with (
        mock.patch.object(
            op, "_pick_next_actor", return_value=(mock.Mock(), _make_bundle(100))
        ),
        mock.patch.object(op, "_actor_pool", mock.Mock(spec=_ExperimentalActorPool)),
        mock.patch.object(op, "_dequeue_bundle_for_dispatch"),
        mock.patch.object(op, "_create_task_context"),
        mock.patch.object(op, "_submit_to_actor") as submit_to_actor,
        mock.patch.object(op, "_submit_data_task", side_effect=submit_data_task),
        mock.patch.object(op, "_record_locality_metrics"),
    ):
        op.launch_task()

    reported = op._resource_bank.on_task_submitted.call_args.kwargs["outputs_moved"]
    assert reported is on_start_called
    assert submit_to_actor.call_args.kwargs["move_outputs"] is on_start_called


@pytest.mark.parametrize("uses_fn", [False, True])
def test_only_a_ray_remote_args_fn_mints_a_pg_per_actor(uses_fn):
    """An op mints a PG per actor only when it has a ``ray_remote_args_fn``;
    otherwise the sizer must place its actors itself."""
    op = _make_actor_op({}, ray_remote_args_fn=(lambda: {}) if uses_fn else None)
    assert op.placement_constraint().mints_pg_per_actor is uses_fn


def test_system_object_store_budget_env_setting():
    """The system default (RAY_DATA_PER_ACTOR_OBJECT_STORE_BUDGET,
    surfaced as PER_ACTOR_OBJECT_STORE_BUDGET) is used as the actor
    object store budget when the ActorPoolStrategy doesn't set one; an explicit
    strategy value wins over it.

    There is no public getter for the computed pool config, so the assertions
    read ``_config`` directly."""
    env_limit = 123 * MiB
    with mock.patch.object(op_mod, "PER_ACTOR_OBJECT_STORE_BUDGET", env_limit):
        # Strategy leaves it unset -> the system env value is used.
        op = _make_actor_op({"num_cpus": 1})
        assert op.actor_pool._config.max_num_output_bytes_per_actor == env_limit

        # Explicit strategy value takes precedence over the system env value.
        strategy_limit = 7 * MiB
        op_override = _make_actor_op(
            {"num_cpus": 1},
            compute_strategy=ActorPoolStrategy(
                max_num_output_bytes_per_actor=strategy_limit
            ),
        )
        assert (
            op_override.actor_pool._config.max_num_output_bytes_per_actor
            == strategy_limit
        )


def test_generator_backpressure_disabled_suppresses_actor_wide_default():
    """The opt-out kwarg must suppress the experimental operator's actor-wide
    generator cap: no backpressure keys at all (absent means disabled)."""
    op = _make_actor_op({"num_cpus": 1})
    assert "_actor_generator_backpressure_num_objects" in op._ray_remote_args

    op = _make_actor_op({"num_cpus": 1}, generator_backpressure_disabled=True)
    assert "_actor_generator_backpressure_num_objects" not in op._ray_remote_args
    assert "_generator_backpressure_num_objects" not in op._ray_actor_task_remote_args


def test_max_tasks_in_flight_defaults_and_overrides():
    """With nothing configured the per-actor task cap scales with actor
    concurrency; an ActorPoolStrategy value wins over the DataContext value,
    which wins over the derived default."""
    op = _make_actor_op({"num_cpus": 1})
    assert (
        op.actor_pool._config.max_tasks_in_flight_per_actor
        == PER_ACTOR_INPUT_BACKPRESSURE_LIMIT
    )
    op = _make_actor_op({"num_cpus": 1, "max_concurrency": 4})
    assert (
        op.actor_pool._config.max_tasks_in_flight_per_actor
        == 4 * PER_ACTOR_INPUT_BACKPRESSURE_LIMIT
    )

    ctx = DataContext.get_current()
    original = ctx.max_tasks_in_flight_per_actor
    ctx.max_tasks_in_flight_per_actor = 7
    try:
        op = _make_actor_op({"num_cpus": 1})
        assert op.actor_pool._config.max_tasks_in_flight_per_actor == 7
        op = _make_actor_op(
            {"num_cpus": 1},
            compute_strategy=ActorPoolStrategy(max_tasks_in_flight_per_actor=3),
        )
        assert op.actor_pool._config.max_tasks_in_flight_per_actor == 3
    finally:
        ctx.max_tasks_in_flight_per_actor = original


def test_scale_to_initial_size_is_a_no_op():
    """Pools must NOT scale themselves to their initial size at start(): those
    actors would be created untargeted (Ray core places them) before the
    sizer's first tick, bypassing constraint-aware placement -- a busy
    unconstrained actor landing on a labeled/pinned node is never evicted and
    can wedge a constrained pool below its target for the whole run. The
    sizer brings each pool to its min size once its first input arrives."""
    op = _make_actor_op({"num_cpus": 1})
    calls = []

    class _RecordingPool:
        def initial_size(self):
            return 3

        def scale(self, request):
            calls.append(request)

    op._actor_pool = cast(AutoscalingActorPool, _RecordingPool())

    op._scale_to_initial_size()
    assert calls == []


def test_create_task_context_ignores_budget_by_default(restore_data_context):
    """By default a task's block size does not depend on its actor's budget,
    so a lineage re-run on an actor with a different budget cuts the same
    blocks as the original task."""
    restore_data_context.target_max_block_size = 10 * MiB
    op = _make_actor_op({"num_cpus": 1})
    with mock.patch.object(op.actor_pool, "object_store_budget") as output_limit:
        ctx = op._create_task_context(mock.Mock(name="actor"))
    output_limit.assert_not_called()
    assert ctx.target_max_block_size_override == op.target_max_block_size_override


@pytest.mark.parametrize(
    "budget_sizing, lineage_enabled, warns",
    [(True, True, True), (True, False, False), (False, True, False)],
)
def test_start_warns_on_budget_block_sizing_with_lineage(
    monkeypatch, budget_sizing, lineage_enabled, warns
):
    """Budget-based block sizing can cut a reconstructed task's rows into
    different blocks than the original, so starting with it while lineage
    reconstruction is on logs a warning."""
    monkeypatch.setattr(op_mod, "BUDGET_BASED_BLOCK_SIZING", budget_sizing)
    monkeypatch.setattr(op_mod, "log_once", lambda _key: True)
    logger = mock.Mock()
    monkeypatch.setattr(op_mod, "logger", logger)
    op = _make_actor_op({"num_cpus": 1})
    with (
        mock.patch.object(op.actor_pool, "set_resource_bank"),
        mock.patch.object(op_mod.ActorPoolMapOperator, "start"),
    ):
        op.start(
            mock.Mock(),
            mock.Mock(),
            mock.Mock() if lineage_enabled else None,
            resource_bank=mock.Mock(),
        )
    warnings = " ".join(str(c.args) for c in logger.warning.call_args_list)
    assert ("BUDGET_BASED_BLOCK_SIZING" in warnings) == warns


def test_create_task_context_clamps_block_size_to_configured_target(
    restore_data_context, monkeypatch
):
    """With budget-based sizing on, ``_create_task_context`` sizes blocks as
    ``min(output_limit * ratio, configured target)``: the actor's output
    budget may shrink the target block size, but must not raise it above the
    configured DataContext / op override.
    """
    monkeypatch.setattr(op_mod, "BUDGET_BASED_BLOCK_SIZING", True)
    configured = 10 * MiB
    restore_data_context.target_max_block_size = configured
    op = _make_actor_op({"num_cpus": 1})
    actor = mock.Mock(name="actor")

    # Large object store budget: ratio-derived size would exceed the configured
    # target; keep the configured target.
    large_limit = 128 * MiB
    with (
        mock.patch.object(
            op.actor_pool, "get_actor_logical_id", return_value="actor-1"
        ),
        mock.patch.object(
            op.actor_pool, "object_store_budget", return_value=large_limit
        ),
    ):
        ctx = op._create_task_context(actor)
    assert ctx.target_max_block_size_override == configured

    # Small object store budget: ratio-derived size is below the configured target;
    # shrink to fit under the actor's object store budget.
    small_limit = 4 * MiB
    expected = int(small_limit * BLOCK_SIZE_TO_OBJECT_STORE_BUDGET_RATIO)
    assert expected < configured
    with (
        mock.patch.object(
            op.actor_pool, "get_actor_logical_id", return_value="actor-1"
        ),
        mock.patch.object(
            op.actor_pool, "object_store_budget", return_value=small_limit
        ),
    ):
        ctx = op._create_task_context(actor)
    assert ctx.target_max_block_size_override == expected


def test_ray_remote_args_fn_must_only_assign_a_placement_group():
    """With the sizer on, a ray_remote_args_fn is allowed ONLY if
    it assigns a placement group and nothing else. A fn that assigns a PG merges
    cleanly (the PG strategy is preserved); a fn that overrides the resource
    footprint or sets a non-PG strategy would break the sizer's accounting and is
    rejected at merge time (the one point the fn's realized output is
    available). Each PG the fn creates is recorded, for registration with the
    coordinator."""
    # (a) fn assigns a PG -> merge OK, PG strategy preserved.
    ok = _make_actor_op(
        {"num_gpus": 0},
        ray_remote_args_fn=lambda: {
            "scheduling_strategy": PlacementGroupSchedulingStrategy(
                placement_group=_new_pg()
            )
        },
    )
    merged = ok._merge_ray_remote_args()
    assert isinstance(merged["scheduling_strategy"], PlacementGroupSchedulingStrategy)
    second = ok._merge_ray_remote_args()["scheduling_strategy"].placement_group
    assert ok.fn_placement_groups() == [
        merged["scheduling_strategy"].placement_group,
        second,
    ]

    # (b) fn overrides the resource footprint -> rejected (takeover).
    takeover = _make_actor_op(
        {"num_gpus": 0},
        ray_remote_args_fn=lambda: {
            "scheduling_strategy": PlacementGroupSchedulingStrategy(
                placement_group=_new_pg()
            ),
            "num_gpus": 4,
        },
    )
    with pytest.raises(NotImplementedError, match="num_gpus"):
        takeover._merge_ray_remote_args()

    # (c) fn assigns a non-PG strategy -> rejected.
    non_pg = _make_actor_op(
        {"num_gpus": 0}, ray_remote_args_fn=lambda: {"scheduling_strategy": "SPREAD"}
    )
    with pytest.raises(NotImplementedError, match="placement group"):
        non_pg._merge_ray_remote_args()


def test_user_remote_args_are_captured_when_passed_by_position():
    """The operator keeps its own copy of the user's ray_remote_args (and
    whether a ray_remote_args_fn was set); it must match what the superclass
    receives even when a caller passes them by position."""
    ctx = DataContext.get_current()
    remote_args_fn = lambda: {}  # noqa: E731
    op = ExperimentalActorPoolMapOperator(
        MapTransformer([BlockMapTransformFn(lambda blocks, _ctx: iter(blocks))]),
        InputDataBuffer(ctx, input_data=[]),
        ctx,
        ActorPoolStrategy(),
        "Infer",
        None,  # min_rows_per_bundle
        None,  # ref_bundler
        True,  # supports_fusion
        None,  # map_task_kwargs
        remote_args_fn,
        {"num_cpus": 2},
    )
    assert op._user_set_ray_remote_args == {"num_cpus": 2}
    assert op._user_set_ray_remote_args_fn


def test_unsupported_config_error_redacts_runtime_env_env_vars():
    """The unsupported-config error echoes the user's ray_remote_args, so it
    must mask runtime_env env_vars (they can hold credentials) without touching
    the args Ray launches actors from."""
    runtime_env = {"env_vars": {"API_TOKEN": "hunter2"}, "pip": ["requests"]}
    op = _make_actor_op(
        {"num_gpus": 0, "runtime_env": runtime_env},
        ray_remote_args_fn=lambda: {"scheduling_strategy": "SPREAD"},
    )
    with pytest.raises(NotImplementedError) as exc_info:
        op._merge_ray_remote_args()
    message = str(exc_info.value)
    assert "hunter2" not in message
    assert "API_TOKEN" in message
    assert runtime_env["env_vars"]["API_TOKEN"] == "hunter2"


def test_actors_are_never_restarted_by_ray_core():
    """Ray core never restarts actor-only actors (``max_restarts=0``): a dead
    actor is replaced by the sizer and its work redone by Ray Data lineage
    recovery. Core still retries tasks on a live actor, so
    ``max_task_retries`` stays on unless the user set it. A
    ``ray_remote_args_fn`` cannot turn restarts back on."""
    op = _make_actor_op({"num_cpus": 1})
    merged = op._merge_ray_remote_args()
    assert merged["max_restarts"] == 0
    assert merged["max_task_retries"] == -1

    user_retries = _make_actor_op({"num_cpus": 1, "max_task_retries": 2})
    assert user_retries._merge_ray_remote_args()["max_task_retries"] == 2

    fn_restarts = _make_actor_op(
        {"num_cpus": 1},
        ray_remote_args_fn=lambda: {
            "scheduling_strategy": PlacementGroupSchedulingStrategy(
                placement_group=_new_pg()
            ),
            "max_restarts": -1,
        },
    )
    with pytest.raises(NotImplementedError, match="max_restarts"):
        fn_restarts._merge_ray_remote_args()


@pytest.mark.parametrize(
    "error",
    [
        pytest.param(
            ray.exceptions.ActorUnschedulableError("hard affinity rejected"),
            id="placement-rejected",
        ),
        # A lost node is one cause; the error doesn't say which.
        pytest.param(
            ray.exceptions.RayActorError(actor_init_failed=False),
            id="lost-while-starting",
        ),
    ],
)
def test_failed_placement_refreshes_allocation_without_charging_budget(
    restore_data_context, error
):
    """A rejected placement or an actor lost while starting doesn't charge
    ``max_consecutive_actor_init_deaths``. It flags the op to refresh its
    allocation, since the actor's node may be gone. Taking the flag clears
    it."""
    restore_data_context.max_consecutive_actor_init_deaths = 0
    op = _make_actor_op({"num_cpus": 1})

    op._on_actor_init_death(error)

    assert (
        op._consecutive_actor_init_deaths,
        op.get_and_reset_placement_failed_flag(),
        op.get_and_reset_placement_failed_flag(),
    ) == (0, True, False)


def test_init_death_budget_charges_init_failures(restore_data_context):
    """An actor whose ``__init__`` raised (a broken UDF) charges
    ``max_consecutive_actor_init_deaths``."""
    restore_data_context.max_consecutive_actor_init_deaths = 0
    op = _make_actor_op({"num_cpus": 1})

    broken_udf = ray.exceptions.RayActorError(actor_init_failed=True)
    with pytest.raises(ray.exceptions.RayActorError):
        op._on_actor_init_death(broken_udf)


@pytest.mark.parametrize(
    "exception, expected_calls",
    [
        pytest.param(None, ["complete"], id="success"),
        pytest.param(
            ray.exceptions.ActorDiedError(), ["release", "complete"], id="failure"
        ),
        pytest.param(
            LineageReconstructionError(ray.exceptions.ActorDiedError(), "disabled"),
            ["release", "complete"],
            id="reconstruction-could-not-start",
        ),
    ],
)
def test_failed_task_releases_a_dead_actor_first(exception, expected_calls):
    """A draining actor that dies on its last task must record its drain as
    interrupted. The pool decides that from the tasks still in flight, so the
    operator releases a dead actor before it reverses the task's in-flight count."""
    op = _make_actor_op({"num_cpus": 1})
    calls = []
    pool = mock.create_autospec(_ExperimentalActorPool, instance=True)
    pool.release_if_dead.side_effect = lambda actor: calls.append("release")
    pool.on_task_completed.side_effect = lambda *_, **__: calls.append("complete")
    op._actor_pool = pool
    op._resource_bank = mock.Mock()
    op._task_ray_id[0] = ray.TaskID.nil()

    op._on_task_done(
        _make_bundle(100),
        task_index=0,
        exception=exception,
        actor_to_return=mock.Mock(name="actor"),
    )

    assert calls == expected_calls


def test_init_death_budget_counts_runtime_env_failures(restore_data_context):
    """A runtime_env that can't be set up (a bad pip package, a typo) fails
    every replacement too, so it is charged like a broken ``__init__``. It
    surfaces as ``RuntimeEnvSetupError``, which is not a ``RayActorError``."""
    restore_data_context.max_consecutive_actor_init_deaths = 0
    op = _make_actor_op({"num_cpus": 1})

    with pytest.raises(ray.exceptions.RuntimeEnvSetupError):
        op._on_actor_init_death(ray.exceptions.RuntimeEnvSetupError("bad pip"))


def test_default_scheduling_strategy_never_reaches_actors():
    """Under the actor-only backend the sizer owns placement, so an op with no
    ``scheduling_strategy`` gets none from Ray Data's default either: an
    untargeted creation passes none to ``ray.remote``, and a sizer-targeted
    one passes the sizer's placement.
    """
    op = _make_actor_op({"num_cpus": 1})
    assert "scheduling_strategy" not in op._ray_remote_args
    # Untargeted creation: nothing leaks through.
    assert "scheduling_strategy" not in op._merge_ray_remote_args()
    # Sizer-targeted creation: the resolved placement is what ray.remote sees.
    pin = NodeAffinitySchedulingStrategy(node_id="ab" * 28, soft=False)
    assert (
        op._merge_ray_remote_args(scheduling_strategy=pin)["scheduling_strategy"] is pin
    )


@pytest.mark.parametrize("strategy", ["SPREAD", "DEFAULT", "PACK"])
def test_user_scheduling_strategy_string_is_rejected(strategy):
    """A string strategy can only have come from the user, on reads too:
    ``read_api`` doesn't stamp the default under this backend. The backend
    doesn't honor it, so say so instead of ignoring it."""
    op = _make_actor_op({"num_cpus": 1, "scheduling_strategy": strategy})
    with pytest.raises(NotImplementedError, match="scheduling_strategy"):
        op.validate_ray_remote_args()


def test_user_custom_scheduling_strategy_is_rejected():
    custom = NodeLabelSchedulingStrategy(hard={"k": In("v")})
    user_op = _make_actor_op({"num_cpus": 1, "scheduling_strategy": custom})
    assert user_op._user_set_ray_remote_args["scheduling_strategy"] is custom
    with pytest.raises(NotImplementedError, match="scheduling_strategy"):
        user_op.validate_ray_remote_args()


def test_refresh_state_keeps_hatch_grants_while_an_actor_starts(monkeypatch):
    # A starting actor brings no object store budget until it is ready, so refreshing
    # the op must not give back the hatch's grants (pending_to_running does).
    from ray.data._internal.execution.operators.actor_pool_map_operator import (
        ActorPoolMapOperator,
    )

    monkeypatch.setattr(ActorPoolMapOperator, "refresh_state", lambda self: None)
    op = cast(Any, object.__new__(ExperimentalActorPoolMapOperator))
    op._actor_pool = mock.MagicMock(spec=_ExperimentalActorPool)
    op._actor_pool.num_pending_actors.return_value = 1
    op._sync_draining_priorities = lambda: None

    op.refresh_state()

    op._actor_pool.release_backpressure_deadlock_headroom.assert_not_called()


def _fake_pool_counts(
    *,
    serving: int = 0,
    draining: int = 0,
    pending: int = 0,
    active: int = 0,
    blocked_active: int = 0,
):
    """A pool stand-in reporting only actor counts. ``active``: actors with
    tasks in flight; ``blocked_active``: those of them output-backpressured."""
    return SimpleNamespace(
        num_serving_actors=lambda: serving,
        num_running_actors=lambda: serving + draining,
        num_draining_actors=lambda: draining,
        num_pending_actors=lambda: pending,
        num_active_actors=lambda: active,
        num_output_backpressured_active_actors=lambda: blocked_active,
    )


def _patch_actor_pool(pool):
    """Make every ``ExperimentalActorPoolMapOperator.actor_pool`` read ``pool``."""
    return mock.patch.object(
        ExperimentalActorPoolMapOperator, "actor_pool", property(lambda self: pool)
    )


@pytest.mark.parametrize(
    "blocked_active, expected",
    [
        pytest.param(2, True, id="every-active-actor-blocked"),
        pytest.param(1, False, id="one-active-actor-can-still-emit"),
    ],
)
def test_all_active_actors_output_backpressured_counts_active_actors(
    blocked_active, expected
):
    # all_active_actors_output_backpressured() is the deadlock hatch's
    # trigger: is every task in flight blocked on its object store budget? Tasks on
    # an actor share its budget, so that is every actor with tasks in flight
    # being blocked. At the pipeline tail 2 actors hold blocked tasks on a
    # 38-actor pool that is otherwise idle: counting the idle actors would read
    # 2/38 and switch the hatch off in exactly the state it exists for.
    op = cast(Any, object.__new__(ExperimentalActorPoolMapOperator))
    op._data_tasks = {0: object(), 1: object()}
    pool = _fake_pool_counts(serving=38, active=2, blocked_active=blocked_active)
    with _patch_actor_pool(pool):
        assert op.all_active_actors_output_backpressured() is expected


@pytest.mark.parametrize(
    "serving, draining, pending, expected",
    [
        # Once an op launches no more tasks the sizer drains its whole pool;
        # the blocked tasks still in flight need the hatch.
        pytest.param(0, 2, 0, True, id="all_draining"),
        pytest.param(1, 1, 0, True, id="serving_and_draining"),
        # A starting actor brings no object store budget until it's ready, so it
        # doesn't switch the hatch off.
        pytest.param(0, 2, 1, True, id="pending"),
    ],
)
def test_all_active_actors_output_backpressured_counts_draining_actors(
    serving, draining, pending, expected
):
    # The two actors holding the blocked tasks may be draining.
    op = cast(Any, object.__new__(ExperimentalActorPoolMapOperator))
    op._data_tasks = {0: object(), 1: object()}
    pool = _fake_pool_counts(
        serving=serving,
        draining=draining,
        pending=pending,
        active=2,
        blocked_active=2,
    )
    with _patch_actor_pool(pool):
        assert op.all_active_actors_output_backpressured() is expected


def test_all_active_actors_output_backpressured_needs_a_live_task():
    # Every task's actor was released: no actor has a task in flight.
    op = cast(Any, object.__new__(ExperimentalActorPoolMapOperator))
    op._data_tasks = {0: object()}
    with _patch_actor_pool(_fake_pool_counts(draining=1)):
        assert op.all_active_actors_output_backpressured() is False


def test_slot_usage_counts_output_backpressured_actors_whole():
    """Serving (IDLE / ACTIVE) actors' slots: an output-backpressured actor
    contributes all its slots to obp (and its held tasks to obp_busy_slots),
    whether or not it holds tasks; non-serving actors are left out."""

    def actor(status, in_flight):
        return SimpleNamespace(status=status, num_tasks_in_flight=in_flight)

    states = {
        "busy": actor(ActorStatus.ACTIVE, 2),
        "blocked_busy": actor(ActorStatus.ACTIVE, 3),
        "blocked_idle": actor(ActorStatus.IDLE, 0),
        "idle": actor(ActorStatus.IDLE, 0),
        "draining": actor(ActorStatus.DRAINING, 1),
    }
    blocked = {"blocked_busy", "blocked_idle", "draining"}
    op = cast(Any, object.__new__(ExperimentalActorPoolMapOperator))
    pool = cast(Any, object.__new__(_ExperimentalActorPool))
    pool.alive_actor_states_by_node = lambda: {"node1": states}
    pool.max_actor_concurrency = lambda: 2
    pool.current_tasks_in_flight_limit = lambda: 4
    pool.busy_slot_seconds = lambda: 42.0
    pool.slot_seconds = lambda: 50.0
    pool.is_output_backpressured = lambda actor_id, count_withheld=True: (
        actor_id in blocked
    )
    op._actor_pool = pool

    usage = op.slot_usage()
    assert (usage.serving_actors, usage.slots) == (4, 8)
    # blocked_busy holds 3 tasks but has only 2 slots.
    assert (usage.obp_slots, usage.obp_busy_slots) == (4, 2)
    # busy holds 2 tasks on 2 slots, blocked_busy 2; idle holds none.
    assert usage.busy_slots == 4
    # Only idle's 2 slots can start a task.
    assert usage.idle_slots == 2
    assert usage.busy_slot_seconds == 42.0
    assert usage.slot_seconds == 50.0


def test_slot_usage_leaves_out_actors_blocked_only_by_withheld_outputs():
    """Outputs withheld by lineage reconstruction wait for the plan's other
    tasks, not for the op's consumers, so an actor they alone block is not
    output-backpressured for the sizer."""
    states = {
        "consumer_blocked": SimpleNamespace(
            status=ActorStatus.ACTIVE, num_tasks_in_flight=1
        ),
        "withheld_blocked": SimpleNamespace(
            status=ActorStatus.ACTIVE, num_tasks_in_flight=1
        ),
    }
    op = cast(Any, object.__new__(ExperimentalActorPoolMapOperator))
    pool = cast(Any, object.__new__(_ExperimentalActorPool))
    pool.alive_actor_states_by_node = lambda: {"node1": states}
    pool.max_actor_concurrency = lambda: 1
    pool.current_tasks_in_flight_limit = lambda: 2
    pool.busy_slot_seconds = lambda: 0.0
    pool.slot_seconds = lambda: 0.0
    pool.is_output_backpressured = lambda actor_id, count_withheld=True: (
        actor_id == "consumer_blocked" or count_withheld
    )
    op._actor_pool = pool

    usage = op.slot_usage()
    assert (usage.obp_slots, usage.obp_busy_slots) == (1, 1)


@pytest.mark.parametrize(
    "count_withheld, expected",
    [
        pytest.param(True, (0, 0), id="withheld-counted"),
        pytest.param(False, (60, 3), id="withheld-left-out"),
    ],
)
def test_output_pull_budget_with_and_without_withheld_outputs(count_withheld, expected):
    """Withheld outputs count as pulled; leaving them out gives back their
    bytes and blocks."""
    live = LiveObjStore(
        num_pulled_output_bytes=100,
        num_pulled_output_blocks=4,
        num_withheld_output_bytes=60,
        num_withheld_output_blocks=3,
    )
    pool = cast(Any, object.__new__(_ExperimentalActorPool))
    pool._resource_bank = SimpleNamespace(
        get_actor_output_counts=lambda actor_id: ActorOutputCounts.from_live(live)
    )
    pool.object_store_budget = lambda actor_id: 100
    pool.output_count_limit = lambda actor_id: 4
    pool._inputs_moved = False

    budget = pool.output_pull_budget("a", count_withheld=count_withheld)
    assert (budget.bytes_to_read, budget.blocks_to_read) == expected
    backpressured, without_withheld = pool._recompute_output_backpressure(
        "a", ActorOutputCounts.from_live(live)
    )
    assert (backpressured if count_withheld else without_withheld) is (
        expected == (0, 0)
    )


def test_expired_pending_actor_is_released_and_killed(monkeypatch):
    # A pending actor whose ready-ref never resolves (e.g. an actor wedged in
    # failed restarts, ray#53727) must not hold the pool's pending count -- and
    # with it every sizer arm -- forever. After the expiry bound the pool kills
    # the handle, unwinds the bookkeeping, and frees the pending slot.

    import ray
    from ray.data._internal.execution.interfaces import ExecutionResources
    from ray.data._internal.experimental.execution.operators.actor_pool import (
        _ExperimentalActorPool,
    )
    from ray.data._internal.experimental.execution.operators.actor_pool_models import (  # noqa: E501
        _PendingActorInfo,
    )

    killed = []
    monkeypatch.setattr(ray, "kill", lambda a: killed.append(a))

    class _Handle:
        pass

    pool = cast(Any, object.__new__(_ExperimentalActorPool))
    actor = _Handle()
    ref = object()
    usage = ExecutionResources(cpu=1, gpu=1, memory=0)
    pool._pending_actors = {ref: actor}
    pool._pending_actor_info = {
        ref: _PendingActorInfo(
            actor_id="la-1", target_node_id="nodeA", created_at=1000.0
        )
    }
    pool._actor_resource_usage = {actor: usage}
    pool._actor_resource_requests = {actor: {"CPU": 1, "GPU": 1}}
    pool._total_usage = usage
    pool._pending_usage = usage
    pool._actor_to_id = {actor: "la-1"}
    removed_committed = []
    pool._remove_committed_usage = lambda node, u: removed_committed.append((node, u))

    # Before the bound: nothing happens.
    assert pool.release_expired_pending_actors(expiry_s=300.0, now=1200.0) == 0
    assert pool.num_pending_actors() == 1

    # Past the bound: released, killed, bookkeeping unwound.
    assert pool.release_expired_pending_actors(expiry_s=300.0, now=1301.0) == 1
    assert pool.num_pending_actors() == 0
    assert killed == [actor]
    assert removed_committed == [("nodeA", usage)]
    assert pool._total_usage.cpu == 0
    assert not pool.get_resource_requests()
    assert pool._pending_usage.cpu == 0
    assert actor not in pool._actor_to_id


def test_input_queue_bytes_by_node_tracks_queued_bundles():
    """The per-node byte accounting of the internal task-submission queue
    increments when a bundle is enqueued and decrements when it is dispatched;
    a node drops out once its queued bytes reach zero."""
    op = _make_actor_op({"num_cpus": 1})
    bundle = _make_bundle(100, node_id="node1")

    # Through the real input path so the metrics inqueue mirror stays
    # consistent (_maybe_dispatch_next_bundle enqueues rather than dispatching).
    op._add_input_inner(bundle, 0)
    assert op.input_queue_bytes_by_node() == {"node1": 100}

    queued = op._bundle_queue.peek_next()
    assert queued is not None
    op._dequeue_bundle_for_dispatch(queued)
    assert op.input_queue_bytes_by_node() == {}


@pytest.mark.parametrize("has_on_start", [False, True])
def test_awaiting_first_input_until_a_bundle_is_queued(has_on_start):
    """The sizer starts no actors for an op until it is no longer awaiting its
    first input. That flips when the first bundle is queued for dispatch --
    the same point ``on_start`` runs, so an op with one has run it by then."""
    op = _make_actor_op({"num_cpus": 1})
    calls = []
    if has_on_start:
        op._on_start = calls.append
    assert op.awaiting_first_input()

    op._add_input_inner(_make_bundle(100, node_id="node1"), 0)
    assert not op.awaiting_first_input()
    assert len(calls) == int(has_on_start)


def test_reconstruction_tasks_queue_ahead_of_normal_input():
    """A lineage reconstruction task is dispatched before queued normal input,
    and reconstruction tasks keep their arrival order among themselves."""
    op = _make_actor_op({"num_cpus": 1})

    def _stamped(task: str) -> RefBundle:
        return replace(
            _make_bundle(100),
            reconstruction_stamp=ReconstructionStamp(task, frozenset({"plan"})),
        )

    normal1, normal2 = _make_bundle(100), _make_bundle(100)
    rebuild1, rebuild2 = _stamped("task:1"), _stamped("task:2")
    for bundle in (normal1, rebuild1, normal2, rebuild2):
        op._add_input_inner(bundle, 0)

    assert [op._bundle_queue.get_next() for _ in range(4)] == [
        rebuild1,
        rebuild2,
        normal1,
        normal2,
    ]


@pytest.mark.parametrize(
    "blocked, expected",
    [
        pytest.param(2, "[blocked=2/5]", id="some-blocked"),
        pytest.param(0, "", id="none-blocked"),
    ],
)
def test_backpressure_progress_str_reports_blocked_share(blocked, expected):
    """The progress tag reports the share of the pool blocked on output
    budget (actionable), not just the tripped policy name (boolean)."""
    op = cast(Any, object.__new__(ExperimentalActorPoolMapOperator))
    pool = SimpleNamespace(
        num_output_backpressured_actors=lambda: blocked, total_size=lambda: 5
    )
    with _patch_actor_pool(pool):
        assert op.backpressure_progress_str() == expected


@pytest.mark.parametrize(
    "pool_cls", [_ExperimentalActorPool, pool_mod._NodeAwareExperimentalActorPool]
)
@pytest.mark.parametrize(
    "removal",
    ["pending", "all_pending", "expired", "init_failed", "running", "drained"],
)
def test_exact_resource_requests_lifecycle(pool_cls, removal, monkeypatch):
    """Exact requests survive readiness/draining, but not actor removal."""
    pool = pool_cls(
        create_actor_fn=mock.Mock(),
        config=AutoscalingActorConfig(
            min_size=1,
            max_size=2,
            initial_size=1,
            max_tasks_in_flight_per_actor=1,
            max_actor_concurrency=1,
            per_actor_resource_usage=ExecutionResources(cpu=1),
            max_num_output_bytes_per_actor=1024,
        ),
    )
    pool.set_resource_bank(_RecordingResourceBank())
    if isinstance(pool, pool_mod._NodeAwareExperimentalActorPool):
        pool._get_draining_nodes = lambda: {}
    actor, ready_ref = mock.Mock(), mock.Mock()
    request = {"CPU": 1, "GPU": 0.5, "custom": 2}
    assert pool.get_resource_requests() == []
    # Mirrors the operator callback, which records before _add_pending_actor.
    pool.record_resource_request(actor, request)
    pool._actor_to_id[actor] = "actor1"
    pool._add_pending_actor(actor, ready_ref, ExecutionResources(cpu=1, gpu=0.5))
    assert pool.get_resource_requests() == [request]
    monkeypatch.setattr(ray, "kill", mock.Mock())
    if removal == "pending":
        assert pool._downscale_actor_by_id("actor1", pool_mod.DrainReason.RESIZE)
    elif removal == "all_pending":
        pool._release_pending_actors(force=True)
    elif removal == "expired":
        assert pool.release_expired_pending_actors(now=float("inf")) == 1
    elif removal == "init_failed":
        monkeypatch.setattr(
            ray, "get", mock.Mock(side_effect=ValueError("init failed"))
        )
        with pytest.raises(ValueError, match="init failed"):
            pool.pending_to_running(ready_ref)
    else:
        monkeypatch.setattr(ray, "get", lambda ref: "node1")
        pool.pending_to_running(ready_ref)
        assert pool.get_resource_requests() == [request]
        if removal == "drained":
            pool.begin_draining(actor, reason=pool_mod.DrainReason.RESIZE)
            assert pool.get_resource_requests() == [request]
            pool.process_draining_actors()
        else:
            pool._release_running_actor(actor, force=False)
    assert pool.get_resource_requests() == []


@pytest.mark.parametrize(
    "configured, backpressure_disabled, expected",
    [(2, False, 3), (3, False, 3), (1, True, 1)],
)
def test_output_count_limit_clamped_above_prebuffer_reserve(
    configured, backpressure_disabled, expected
):
    """A cap at or below the 2-block prebuffer reserve is raised to one block
    above it; with generator backpressure off there is no reserve."""
    op = _make_actor_op(
        {"num_cpus": 1},
        compute_strategy=ActorPoolStrategy(
            size=1, max_num_outputs_per_actor=configured
        ),
        generator_backpressure_disabled=backpressure_disabled,
    )
    assert op.actor_pool._config.max_num_outputs_per_actor == expected


if __name__ == "__main__":
    import sys

    sys.exit(pytest.main(["-v", __file__]))
