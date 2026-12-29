"""The actor-only backend's actor pool.

``_ExperimentalActorPool`` tracks per-actor scheduling state for
``ExperimentalActorPoolMapOperator`` and owns:

- **Actor selection**: prefers an actor on the bundle's producing node
  (per-node locality heaps) and falls back to the globally least-loaded actor
  (``_ExperimentalActorRank``: fewest tasks in flight, earliest last
  submission).

- **Per-actor budgets**: on the input side, an actor accepts tasks while it
  has fewer than ``current_tasks_in_flight_limit`` in flight
  (``_is_available_for_scheduling``). On the output side each actor carries
  bytes/blocks budgets that bound how much of its generator output may be
  pulled. When its inputs are moved, the bytes budget also counts the inputs
  its tasks hold, and an actor with tasks in flight takes another only if the
  budget fits one more input and output. The bytes budget is derived per node
  from object-store capacity,
  clamped into
  [``PER_ACTOR_OBJECT_STORE_MIN_BYTES``, ``PER_ACTOR_OBJECT_STORE_MAX_BYTES``],
  and can be raised at runtime by ``grant_backpressure_deadlock_headroom`` -- the deadlock
  hatch when every task is blocked on object store budget.

  the resource bank is in charge of tracking per-actor object store budgets, but
  the actor pool is in charge of enforcing limits on those budgets + adding additional budgets

- **Draining**: a downscaled actor is marked ``DRAINING``: it takes no new
  tasks but keeps its node resources until it has no in-flight tasks AND the
  ResourceBank no longer counts any output blocks against it
  (``_is_fully_drained``), at which point ``process_draining_actors`` tears it
  down. A drain can end early (the actor died) or be cancelled by an upscale
  reclaim. ``draining_generation`` lets the operator cheaply detect changes to
  the draining set.

- **Death**: actors are never restarted by Ray core (``max_restarts=0``). A
  dead actor is released like any other; the sizer places its replacement and
  Ray Data lineage recovery redoes its lost work.
"""

from __future__ import annotations

import functools
import logging
import math
import time
from collections import Counter, defaultdict
from typing import (
    AbstractSet,
    Callable,
    DefaultDict,
    Dict,
    List,
    Mapping,
    Optional,
    Set,
    Tuple,
)

from typing_extensions import override

import ray
from ray import ObjectRef
from ray.actor import ActorHandle
from ray.data._internal.actor_autoscaler import AutoscalingActorPool
from ray.data._internal.actor_autoscaler.autoscaling_actor_pool import (
    ActorPoolScalingRequest,
    AutoscalingActorConfig,
)
from ray.data._internal.execution.execution_flags import (
    ACTOR_OBJECT_STORE_FRACTION,
    BLOCK_SIZE_TO_OBJECT_STORE_BUDGET_RATIO,
    BUDGET_BASED_BLOCK_SIZING,
    DRAIN_STALL_WARN_S,
    PENDING_ACTOR_EXPIRY_S,
    PER_ACTOR_OBJECT_STORE_MAX_BYTES,
    PER_ACTOR_OBJECT_STORE_MIN_BYTES,
)
from ray.data._internal.execution.interfaces import (
    ExecutionResources,
    NodeIdStr,
    RefBundle,
)
from ray.data._internal.execution.interfaces.common import ActorId, ActorStatus
from ray.data._internal.execution.interfaces.execution_options import safe_or
from ray.data._internal.execution.interfaces.physical_operator import (
    TaskPullRequest,
)
from ray.data._internal.execution.resource_bank import (
    ActorOutputCounts,
    ResourceBankBase,
    is_cross_node_transfer,
)
from ray.data._internal.execution.util import FireAndForgetRunner, memory_string
from ray.data._internal.experimental.execution.actor_only_op_metrics import (
    _ActorOnlyOpMetrics,
)
from ray.data._internal.experimental.execution.operators.actor_pool_models import (
    _ACTOR_STATE_DEAD,
    DrainReason,
    HeadroomFunding,
    HeadroomReason,
    ScaleDownRequest,
    ScaleUpRequest,
    _DrainingActorInfo,
    _ExperimentalActorRank,
    _ExperimentalActorState,
    _HeadroomGrant,
    _PendingActorInfo,
)
from ray.data._internal.util import MiB
from ray.data._internal.utils.cached_ray_internals import get_draining_nodes
from ray.data._internal.utils.heapdict import heapdict
from ray.util.debug import log_once
from ray.util.scheduling_strategies import (
    NodeAffinitySchedulingStrategy,
)

logger = logging.getLogger(__name__)


class _ExperimentalActorPool(AutoscalingActorPool):
    """A pool of actors for map task execution.

    This class is in charge of tracking the number of in-flight tasks per
    actor, providing the least heavily loaded actor to the operator, and
    draining actors when the pool scales down (see the module docstring for
    the drain lifecycle).
    """

    _ACTOR_POOL_SCALE_DOWN_DEBOUNCE_PERIOD_S = 3

    def __init__(
        self,
        create_actor_fn: "Callable[..., Tuple[ActorHandle, ObjectRef, ExecutionResources]]",
        config: AutoscalingActorConfig,
        map_worker_cls_name: str = "MapWorker",
        debounce_period_s: int = _ACTOR_POOL_SCALE_DOWN_DEBOUNCE_PERIOD_S,
        target_block_size_fn: Callable[[], Optional[int]] = lambda: None,
        slot_clock: Callable[[], float] = time.monotonic,
    ):
        """Initialize the actor pool.

        Args:
            create_actor_fn: Callable that takes key-value labels, a logical actor
                ID, and an optional scheduling strategy, then creates an actor.
                Returns the actor handle, a reference to the actor's node ID, and
                the actor's resource usage.
            config: Configuration for the autoscaling actor pool, including
                min/max/initial pool sizes, concurrency, and resource usage.
            map_worker_cls_name: Name of the map worker class for logging
                purposes.
            debounce_period_s: Debounce period for scaling down after scaling
                up.
            target_block_size_fn: The operator's configured target block
                size, or None if unknown. Sizes the adoption floor and the
                bytes-per-output estimate (see ``block_bytes``).
            slot_clock: Monotonic clock, in seconds, that times the
                ``slot_seconds`` and ``busy_slot_seconds`` integrals. Tests
                pass a fake one.
        """
        super().__init__(config=config)
        # Actor-only metrics the pool records drain outcomes on, injected by
        # the operator via ``set_metrics`` (see ``_ActorOnlyOpMetrics``).
        self._metrics: Optional[_ActorOnlyOpMetrics] = None
        self._metrics_op_tag: Optional[str] = None
        self._resource_bank: Optional[ResourceBankBase] = None
        # Kills drained actors off the scheduling loop. The executor owns it and
        # injects it via ``set_actor_killer``.
        self._actor_killer: Optional[FireAndForgetRunner] = None
        # Whether the planner has this pool's producers move their outputs into
        # it (``set_inputs_moved``). Its first inputs may still be copies; the
        # bank knows which (``ResourceBankBase.is_block_moved``).
        self._inputs_moved: bool = False
        self._create_actor_fn = create_actor_fn
        self._map_worker_cls_name = map_worker_cls_name
        self._debounce_period_s = debounce_period_s
        self._target_block_size_fn = target_block_size_fn
        # Timestamp of the last scale up action; drives the downscale debounce.
        self._last_upscaled_at: Optional[float] = None
        self._last_downscaling_debounce_warning_ts: Optional[float] = None
        # Actors that have started running (draining ones included).
        self._running_actors: Dict[ActorHandle, _ExperimentalActorState] = {}
        # Actors that are not yet ready (still pending creation).
        self._pending_actors: Dict[ObjectRef, ActorHandle] = {}
        # Placement bookkeeping for pending actors, parallel to
        # ``_pending_actors``.
        self._pending_actor_info: Dict[ObjectRef, _PendingActorInfo] = {}
        # Draining state machines, keyed by actor. Entries also
        # remain in ``_running_actors`` (with ``status == ActorStatus.
        # DRAINING``) until the actor is observed dead.
        self._draining_actors: Dict[ActorHandle, _DrainingActorInfo] = {}
        # Bumped on every change to the set of draining actors (add on
        # draining start, remove on reclaim/release). A monotonic Python int
        # (unbounded, never wraps): readers keep their last-seen value and skip
        # work while it is unchanged -- e.g. the operator's output-queue
        # priority sync only reconciles when this moves.
        self.draining_generation: int = 0
        # Debounce clock for the stalled-drain WARNING (see
        # ``process_draining_actors``): at most one line per
        # ``DRAIN_STALL_WARN_S`` for the whole pool.
        self._last_drain_stall_warn_ts: float = 0.0
        # Time integrals for the bottleneck observer, advanced on every
        # change so events shorter than a sizer tick still count:
        # ``_slot_seconds`` integrates the serving (IDLE/ACTIVE) actors'
        # slots, ``_busy_slot_seconds`` the ACTIVE actors'
        # min(slots_per_actor, tasks in flight). Busy contributions keyed by
        # actor id.
        self._busy_slots_now = 0
        self._busy_slot_seconds = 0.0
        self._slot_seconds = 0.0
        self._slot_clock = slot_clock
        self._slot_clock_t = slot_clock()
        self._busy_slots_by_actor: Dict[ActorId, int] = {}
        # Map from actor handle to its Ray actor id (hex).
        self._actor_to_id: Dict[ActorHandle, ActorId] = {}
        # Per-actor resource usage, needed because ray_remote_args_fn can
        # produce different resources for each actor.
        self._actor_resource_usage: Dict[ActorHandle, ExecutionResources] = {}
        # Exact creation requests retain custom resources for cluster autoscaling.
        self._actor_resource_requests: Dict[ActorHandle, Dict[str, float]] = {}
        # Cached aggregate resource counters.
        self._total_usage = ExecutionResources.zero()
        self._pending_usage = ExecutionResources.zero()
        # Resources this pool occupies (or has promised) per node. Running and
        # pending actors both count: they hold their resources until they are
        # actually dead. Maintained incrementally at the
        # create/ready/death sites (``_add_committed_usage`` /
        # ``_remove_committed_usage``) so readers pay nothing per tick. Running
        # actors are counted at their actual location; pending actors at their
        # ``target_node_id`` (only when one was set -- untargeted pendings
        # contribute nothing until they become running). Public: the sizer reads
        # it directly.
        self.committed_usage_by_node: Dict[NodeIdStr, ExecutionResources] = {}
        # Running actors by status (IDLE / ACTIVE / DRAINING).
        # ``_set_status`` is the only writer of a running actor's status, and
        # ``_register_running_actor`` / ``_release_running_actor`` are the only
        # places an actor enters or leaves the histogram, so the
        # ``num_*_actors()`` views cannot drift from ``_running_actors``.
        self._status_counts: Counter[ActorStatus] = Counter()
        # The same histogram per node, updated in the same places, so
        # ``running_actor_status_counts_by_node`` doesn't walk every actor.
        # A status leaves its node's counter at zero, and a node leaves the
        # map once it has no running actors.
        self._status_counts_by_node: Dict[NodeIdStr, Counter[ActorStatus]] = {}
        self._total_num_tasks_in_flight: int = 0
        # Running actors (any status) whose object store budget is used up. Kept in
        # step with each actor's heap entry (``_sync_actor_to_heaps``), so
        # counting them never scans budgets. It's cached here because we check
        # this pretty frequently.
        self._output_backpressured_ids: Set[ActorId] = set()
        # The most tasks each actor may have in flight now, at most
        # ``max_tasks_in_flight_per_actor``.
        self._current_tasks_in_flight_limit: int = self.max_tasks_in_flight_per_actor()
        # The same, leaving out outputs that lineage reconstruction withholds,
        # for the sizer (``is_output_backpressured(count_withheld=False)``).
        self._output_backpressured_ids_without_withheld: Set[ActorId] = set()

        # Global fallback heap of all alive actors that may accept another
        # task (see ``_is_available_for_scheduling``: under the per-actor
        # tasks-in-flight cap).
        self._available_actors_to_tasks_fallback_heap = heapdict[
            ActorHandle, _ExperimentalActorRank
        ]()

        # ALIVE node -> per-node heap of ALIVE actors that may accept another
        # task. Same membership gate as the fallback heap; this one indexes by
        # node for locality-preferring selection.
        self._alive_node_to_available_actor_heap: DefaultDict[
            NodeIdStr, heapdict[ActorHandle, _ExperimentalActorRank]
        ] = defaultdict(heapdict[ActorHandle, _ExperimentalActorRank])

        # NOTE: Only contains ALIVE actors.
        self._id_to_actor: Dict[ActorId, ActorHandle] = {}
        # The same actors' states, by Ray actor id: what ``_running_actors``
        # holds, reachable without hashing an ``ActorHandle`` (done in Python,
        # and these lookups run several times per actor per step).
        self._running_state_by_id: Dict[ActorId, _ExperimentalActorState] = {}
        # Running actors holding at least one escape-hatch grant, so giving
        # every grant back visits only them rather than every actor.
        self._grant_holder_ids: Set[ActorId] = set()

        # NOTE: Only contains ALIVE actors.
        self._node_to_actor_states: Dict[
            NodeIdStr, Dict[ActorId, _ExperimentalActorState]
        ] = {}
        # Nodes hosting at least one actor with ``num_tasks_in_flight > 0``.
        self._node_to_active_actor_count: Dict[NodeIdStr, int] = {}

    def set_resource_bank(self, resource_bank: ResourceBankBase) -> None:
        self._resource_bank = resource_bank
        # Consuming an actor's output frees its budget, which can make it
        # schedulable again.
        resource_bank.add_object_consumed_listener(self.on_object_store_usage_changed)

    def set_inputs_moved(self, inputs_moved: bool) -> None:
        """Set whether this pool's inputs are moved by Ray Core (produced with
        ``_consume_once=True``). See
        ``input_bytes_charged_to_object_store_budget``."""
        self._inputs_moved = inputs_moved

    def set_metrics(self, metrics: _ActorOnlyOpMetrics, op_tag: str) -> None:
        """Inject the actor-only metrics the pool records drain outcomes on."""
        self._metrics = metrics
        self._metrics_op_tag = op_tag

    def set_actor_killer(self, actor_killer: FireAndForgetRunner) -> None:
        """Set the background runner that kills this pool's drained actors.

        NOTE: Without a runner, the pool kills drained actors inline.

        Args:
            actor_killer: The runner. The caller owns it and shuts it down.
        """
        self._actor_killer = actor_killer

    @property
    def _op_tag(self) -> str:
        assert self._metrics_op_tag is not None, "set_metrics() provides the op tag"
        return self._metrics_op_tag

    @property
    def resource_bank(self) -> ResourceBankBase:
        assert self._resource_bank is not None
        return self._resource_bank

    @property
    def map_worker_cls_name(self) -> str:
        return self._map_worker_cls_name

    def _set_status(self, state: _ExperimentalActorState, status: ActorStatus) -> bool:
        """Move a running actor to ``status``, keeping ``_status_counts`` in
        step; returns whether the status changed."""
        if state.status is status:
            return False
        self._advance_slot_clock()
        self._status_counts[state.status] -= 1
        self._status_counts[status] += 1
        self._count_status_on_node(state.actor_location, state.status, -1)
        self._count_status_on_node(state.actor_location, status, 1)
        state.status = status
        self._update_busy_slots(state)
        return True

    def slots_per_actor(self) -> int:
        """Task slots per actor: its ``max_concurrency`` seats, at least 1.
        Every slot count and slot integral uses this."""
        return max(1, self.max_actor_concurrency())

    def _advance_slot_clock(self) -> None:
        """Bring both slot integrals up to now. Call before any change to
        ``_busy_slots_now`` or the serving actors' status counts."""
        now = self._slot_clock()
        dt = now - self._slot_clock_t
        self._busy_slot_seconds += self._busy_slots_now * dt
        self._slot_seconds += self.num_serving_actors() * self.slots_per_actor() * dt
        self._slot_clock_t = now

    def _update_busy_slots(self, state: _ExperimentalActorState) -> None:
        """Re-read one actor's busy slots after its in-flight count or status
        changed. Only ACTIVE actors count: an IDLE one has no task in flight,
        and a DRAINING one is outside the slots ``slot_usage`` counts. Callers
        update the status before calling, so it matches the in-flight count."""
        new = (
            min(self.slots_per_actor(), state.num_tasks_in_flight)
            if state.status is ActorStatus.ACTIVE
            else 0
        )
        old = self._busy_slots_by_actor.get(state.actor_id, 0)
        if new == old:
            return
        self._advance_slot_clock()
        self._busy_slots_now += new - old
        if new:
            self._busy_slots_by_actor[state.actor_id] = new
        else:
            self._busy_slots_by_actor.pop(state.actor_id, None)

    def busy_slot_seconds(self) -> float:
        """Cumulative busy-slot seconds since the pool was created: the time
        integral of each ACTIVE actor's min(slots_per_actor, tasks in
        flight). Callers difference two reads to get a window's busy time."""
        self._advance_slot_clock()
        return self._busy_slot_seconds

    def slot_seconds(self) -> float:
        """Cumulative slot seconds since the pool was created: the time
        integral of the serving (IDLE/ACTIVE) actors' slots. Callers
        difference two reads to get a window's capacity, which counts actors
        that joined or left the serving set partway through it."""
        self._advance_slot_clock()
        return self._slot_seconds

    def _is_available_for_scheduling(
        self,
        state: _ExperimentalActorState,
        *,
        output_backpressured: bool,
        counts: ActorOutputCounts,
    ) -> bool:
        """Whether this actor may accept another task. Used by both scheduling
        heaps (per-node locality and global fallback). The caller passes
        whether the actor is output-backpressured and its output counts, which
        it has just worked out: computing the pull budget is the costly part.

        A DRAINING actor never may (the draining gate), nor may an
        output-backpressured one: its outputs cannot move, so a new task could
        not emit, and it only lengthens the actor's drain. Otherwise the actor
        is admitted while it has fewer than ``current_tasks_in_flight_limit`` tasks
        in flight and, when its inputs are moved, while its object store budget
        fits another task (``_fits_another_task``).

        The heaps cache this answer. It changes when the actor's task count or
        status changes, when its outputs are pulled or consumed, and when an
        escape-hatch grant or loan moves its output limit; each of those
        re-syncs the actor (``on_task_submitted``, ``on_task_completed``,
        ``on_object_store_usage_changed``, ``_resync_actor``). The prebuffered
        estimate also drifts as the op's output statistics change, and so does
        the per-task estimate ``_fits_another_task`` reads, but only for an
        actor with tasks in flight, so ``refresh_actor_state`` re-syncs those
        every step.
        """
        if state.status == ActorStatus.DRAINING:
            return False
        if output_backpressured:
            return False
        if state.num_tasks_in_flight >= self._current_tasks_in_flight_limit:
            return False
        return self._fits_another_task(state, counts)

    def _fits_another_task(
        self, state: _ExperimentalActorState, counts: ActorOutputCounts
    ) -> bool:
        """Whether an actor whose inputs are moved has object store budget for
        another task: one input and one output on top of what it holds.

        The sizes are the operator's estimates
        (``ResourceBankBase.task_bytes_estimate``). Escape-hatch grants are left
        out: when the backpressure deadlock hatch raises a stuck actor's budget,
        that lets its tasks pull outputs past the budget, and the actor takes no
        new input until it is back under. An actor with no tasks in flight
        always fits, so an input bigger than the budget can't stall the
        operator; if that task's outputs then can't be pulled, the hatch grants
        headroom
        (``ExperimentalActorPoolMapOperator.relieve_undrainable_budget_deadlock``).
        """
        if not self._inputs_moved or state.num_tasks_in_flight == 0:
            return True
        remaining_bytes = (
            state.object_store_budget
            - sum(grant.num_bytes for grant in state.grants)
            - self._object_store_usage_bytes(state.actor_id, counts)
        )
        task = self.resource_bank.task_bytes_estimate(actor_id=state.actor_id)
        return remaining_bytes >= task.input_bytes + task.output_bytes

    def _object_store_usage_bytes(
        self, actor_id: ActorId, counts: ActorOutputCounts, *, count_withheld=True
    ) -> float:
        """Bytes counted against ``actor_id``'s object store budget: its pulled
        and prebuffered outputs, plus its inputs when they are moved
        (``input_bytes_charged_to_object_store_budget``).

        Outputs withheld by lineage reconstruction are part of the pulled
        outputs; with ``count_withheld=False`` they are left out."""
        pulled_bytes = counts.pulled_bytes
        if not count_withheld:
            # Clamp at zero so a negative difference can't inflate the budget.
            pulled_bytes = max(0, pulled_bytes - counts.withheld_bytes)
        return (
            pulled_bytes
            + counts.prebuffered_bytes
            + self.input_bytes_charged_to_object_store_budget(actor_id)
        )

    def input_bytes_charged_to_object_store_budget(self, actor_id: ActorId) -> int:
        """Bytes of ``actor_id``'s task inputs counted against its object store
        budget: all of them when its inputs are moved, else none.

        A moved block's primary copy moves to the consumer: its node pulls the
        block and pins it until the task completes, and Ray Core frees the
        producer's copy. So the producer's budget is released at submit
        (``on_task_submitted``) and the consumer's counts the block instead. A
        copied input stays primary on its producer, whose budget keeps counting
        it."""
        if not self._inputs_moved:
            return 0
        state = self._running_state_by_id.get(actor_id)
        return 0 if state is None else state.num_input_bytes_in_flight

    def current_tasks_in_flight_limit(self) -> int:
        """Return the most tasks each actor may have in flight now."""
        return self._current_tasks_in_flight_limit

    def set_current_tasks_in_flight_limit(self, num_tasks: int) -> None:
        """Set the most tasks each actor may have in flight from now on. Tasks
        already submitted stay on their actors.

        Args:
            num_tasks: The new limit, from 1 to ``max_tasks_in_flight_per_actor``.
        """
        assert 1 <= num_tasks <= self.max_tasks_in_flight_per_actor(), num_tasks
        self._current_tasks_in_flight_limit = num_tasks
        # The scheduling heaps cache which actors may take another task.
        for actor, state in self._running_actors.items():
            self._sync_actor_to_heaps(actor, state)

    def output_pull_budget(
        self, actor_id: ActorId, *, count_withheld: bool = True
    ) -> TaskPullRequest:
        """Remaining per-actor pull budget: limit minus the actor's object store
        usage (``_object_store_usage_bytes``), clamped at zero. All tasks on an
        actor share it.

        Outputs withheld by lineage reconstruction count as pulled. With
        ``count_withheld=False`` they are left out: the budget the actor would
        have once its plans release them."""
        return self._pull_budget(
            actor_id,
            self.resource_bank.get_actor_output_counts(actor_id=actor_id),
            count_withheld=count_withheld,
        )

    def _pull_budget(
        self, actor_id: ActorId, counts: ActorOutputCounts, *, count_withheld: bool
    ) -> TaskPullRequest:
        """``output_pull_budget`` from the actor's output counts."""
        pulled_blocks = counts.pulled_blocks
        if not count_withheld:
            # Withheld outputs are part of the pulled counts; take them out.
            # Clamp at zero so a negative difference can't inflate the budget.
            pulled_blocks = max(0, pulled_blocks - counts.withheld_blocks)
        max_bytes_to_read = max(
            0.0,
            self.object_store_budget(actor_id=actor_id)
            - self._object_store_usage_bytes(
                actor_id, counts, count_withheld=count_withheld
            ),
        )
        # NOTE: This can go below 0 when the user specified a max_output_per_actor
        # less than _generator_backpressure_num_objects
        max_blocks_to_read = max(
            0.0,
            self.output_count_limit(actor_id=actor_id)
            - pulled_blocks
            - counts.prebuffered_blocks,
        )
        return TaskPullRequest(
            bytes_to_read=max_bytes_to_read,
            blocks_to_read=max_blocks_to_read,
        )

    def is_output_backpressured(
        self, actor_id: ActorId, *, count_withheld: bool = True
    ) -> bool:
        """Whether ``actor_id``'s output pull budget is used up, as of the
        pool's last sync of the actor (``_sync_actor_to_heaps``): every step
        while it has tasks in flight, and on every change to its admission
        otherwise. Reads a cached answer rather than recomputing the budget.

        With ``count_withheld=False`` an actor blocked only by outputs that
        lineage reconstruction withholds is not backpressured (see
        ``output_pull_budget``)."""
        if count_withheld:
            return actor_id in self._output_backpressured_ids
        return actor_id in self._output_backpressured_ids_without_withheld

    def _recompute_output_backpressure(
        self, actor_id: ActorId, counts: ActorOutputCounts
    ) -> Tuple[bool, bool]:
        """Whether ``actor_id`` is output-backpressured with withheld outputs
        counted, and with them left out, from one read of its object store
        use (``counts``)."""
        zero = TaskPullRequest.zero()
        counted = not self._pull_budget(
            actor_id, counts, count_withheld=True
        ).all_fields_gt(zero)
        # Leaving withheld outputs out only adds budget, so it changes the
        # answer only for a backpressured actor that withholds some.
        if not counted or (counts.withheld_bytes == 0 and counts.withheld_blocks == 0):
            return counted, counted
        left_out = not self._pull_budget(
            actor_id, counts, count_withheld=False
        ).all_fields_gt(zero)
        return counted, left_out

    def on_object_store_usage_changed(self, actor_id: ActorId) -> None:
        """Re-sync ``actor_id``'s place in the scheduling heaps after its
        object store budget changed: an output was pulled (budget down), consumed
        (budget up), or withheld or released by lineage reconstruction. Ignores
        actors this pool does not run."""
        actor = self._id_to_actor.get(actor_id)
        if actor is None:
            return
        self._sync_actor_to_heaps(actor, self._running_state_by_id[actor_id])

    def _remove_from_heaps(self, actor: ActorHandle, node_id: NodeIdStr) -> None:
        """Drop the actor from both scheduling heaps if present."""
        if actor in self._available_actors_to_tasks_fallback_heap:
            del self._available_actors_to_tasks_fallback_heap[actor]
        node_heap = self._alive_node_to_available_actor_heap.get(node_id)
        if node_heap is not None and actor in node_heap:
            del node_heap[actor]

    def _sync_actor_to_heaps(
        self, actor: ActorHandle, state: _ExperimentalActorState
    ) -> None:
        """Reconcile ``actor``'s membership in both scheduling heaps.

        Both heaps share the ``_is_available_for_scheduling`` gate, so their
        membership is identical; they differ only in what they index (per-node
        for locality vs. global for fallback). Also records whether the actor is
        output-backpressured, with and without withheld outputs, for
        ``is_output_backpressured`` and the counts.
        """
        counts = self.resource_bank.get_actor_output_counts(actor_id=state.actor_id)
        output_backpressured, without_withheld = self._recompute_output_backpressure(
            state.actor_id, counts
        )
        for ids, backpressured in (
            (self._output_backpressured_ids, output_backpressured),
            (self._output_backpressured_ids_without_withheld, without_withheld),
        ):
            if backpressured:
                ids.add(state.actor_id)
            else:
                ids.discard(state.actor_id)
        if self._is_available_for_scheduling(
            state, output_backpressured=output_backpressured, counts=counts
        ):
            rank = _ExperimentalActorRank(
                num_tasks_in_flight=state.num_tasks_in_flight,
                latest_task_submission_ts=state.latest_task_submission_ts,
            )
            self._alive_node_to_available_actor_heap[state.actor_location][actor] = rank
            self._available_actors_to_tasks_fallback_heap[actor] = rank
        else:
            node_heap = self._alive_node_to_available_actor_heap.get(
                state.actor_location
            )
            if node_heap is not None and actor in node_heap:
                del node_heap[actor]
            if actor in self._available_actors_to_tasks_fallback_heap:
                del self._available_actors_to_tasks_fallback_heap[actor]

    def _mark_node_actor_active(self, state: _ExperimentalActorState) -> None:
        """Record that one more actor on ``state.actor_location`` has in-flight
        tasks.

        Invariant: an actor is counted at its ``actor_location`` iff
        ``num_tasks_in_flight > 0``. ``actor_location`` never changes (actors
        are not restarted), so the paired decrement reads the same node.
        """
        node_id = state.actor_location
        self._node_to_active_actor_count[node_id] = (
            self._node_to_active_actor_count.get(node_id, 0) + 1
        )

    def _mark_node_actor_inactive(self, state: _ExperimentalActorState) -> None:
        """Record that one actor on ``state.actor_location`` no longer has
        in-flight tasks."""
        node_id = state.actor_location
        count = self._node_to_active_actor_count[node_id] - 1
        if count == 0:
            del self._node_to_active_actor_count[node_id]
        else:
            self._node_to_active_actor_count[node_id] = count

    def nodes(self) -> Set[NodeIdStr]:
        """Nodes hosting any alive actor in this pool (idle or active)."""
        return set(self._node_to_actor_states.keys())

    def active_nodes(self) -> Set[NodeIdStr]:
        """Nodes hosting at least one actor with in-flight tasks."""
        return set(self._node_to_active_actor_count.keys())

    # === Overriding methods of AutoscalingActorPool ===

    @override
    def num_running_actors(self) -> int:
        """Serving actors plus draining actors."""
        return len(self._running_actors)

    @override
    def num_serving_actors(self) -> int:
        """IDLE and ACTIVE actors; DRAINING ones take no new tasks."""
        return (
            self._status_counts[ActorStatus.IDLE]
            + self._status_counts[ActorStatus.ACTIVE]
        )

    @override
    def num_draining_actors(self) -> int:
        """Actors draining prior to release."""
        return self._status_counts[ActorStatus.DRAINING]

    @override
    def num_restarting_actors(self) -> int:
        """Always 0: actors are never restarted (``max_restarts=0``)."""
        return 0

    @override
    def num_active_actors(self) -> int:
        """Running actors with tasks in flight, DRAINING ones included (they
        still hold work even though they take no new tasks). Read off the
        per-node active map, whose invariant is "counted iff
        ``num_tasks_in_flight > 0``"."""
        return sum(self._node_to_active_actor_count.values())

    @override
    def num_output_backpressured_actors(self) -> int:
        """Serving (IDLE / ACTIVE) actors whose object store budget is used up: the
        part of the serving pool that cannot take or finish work until its
        outputs are consumed."""
        return sum(
            1
            for actor_id in self._output_backpressured_ids
            if self._running_state_by_id[actor_id].status
            in (ActorStatus.IDLE, ActorStatus.ACTIVE)
        )

    def num_output_backpressured_active_actors(self) -> int:
        """Actors with tasks in flight, DRAINING ones included (the population
        of ``num_active_actors``), whose object store budget is used up. Their tasks
        cannot hand off outputs until those are consumed."""
        return sum(
            1
            for actor_id in self._output_backpressured_ids
            if self._running_state_by_id[actor_id].num_tasks_in_flight > 0
        )

    @override
    def num_idle_actors(self) -> int:
        # IDLE = schedulable with nothing in flight. DRAINING actors are not
        # schedulable, so they are not idle.
        return self._status_counts[ActorStatus.IDLE]

    @override
    def num_pending_actors(self) -> int:
        return len(self._pending_actors)

    @override
    def num_tasks_in_flight(self) -> int:
        return self._total_num_tasks_in_flight

    @override
    def scale(self, req: ActorPoolScalingRequest) -> int:
        """Apply a ``ScaleUpRequest`` / ``ScaleDownRequest``; returns the
        *applied* delta, which can fall short of ``req.delta``."""
        if not self._can_apply_request(req):
            return 0
        if isinstance(req, ScaleUpRequest):
            return self._scale_up(req)
        assert isinstance(req, ScaleDownRequest), (
            f"Unexpected scaling request {req!r}: the actor-only backend only "
            "sends ScaleUpRequest / ScaleDownRequest"
        )
        return self._scale_down(req)

    @override
    def refresh_actor_state(self):
        """Release dead actors, re-sync actors with tasks in flight to the
        scheduling heaps, and tear down draining actors that have finished
        draining. Runs once per scheduling step.

        Only actors with tasks in flight are re-synced: their prebuffered
        estimate drifts as the op's output statistics change, which no hook
        reports. Every other change to an actor's admission re-syncs it when it
        happens (see ``_is_available_for_scheduling``).
        """
        # NOTE: Copy the keys -- releasing a dead actor removes it from
        # ``_running_actors`` mid-iteration.
        for actor in list(self._running_actors):
            self._update_running_actor_state(actor)
        self.process_draining_actors()

    @override
    def on_task_submitted(self, actor: ActorHandle, input_bundle: RefBundle):
        state = self._running_actors[actor]
        state.num_tasks_in_flight += 1
        state.num_input_bytes_in_flight += input_bundle.size_bytes()
        state.latest_task_submission_ts = time.perf_counter()
        self._total_num_tasks_in_flight += 1
        if state.num_tasks_in_flight == 1:
            self._mark_node_actor_active(state)
            # 0 -> 1 in flight is IDLE -> ACTIVE: only IDLE actors are
            # selectable (DRAINING actors stay out of the heaps).
            assert state.status is ActorStatus.IDLE, state.status
            self._set_status(state, ActorStatus.ACTIVE)
        self._update_busy_slots(state)

        # Transfer ownership of primary (local) inputs to this actor by
        # withdrawing them from the ResourceBank now: the producing actor's
        # outstanding output stats drop immediately rather than waiting for
        # the bundle to be fully consumed when the downstream task is done.
        # The withdraw at task-done is idempotent, so it'll be a no-op
        # for these refs.
        #
        # Moved inputs are withdrawn now even when remote: Ray Core frees the
        # producer's copy once this actor's node pulls the block, so the
        # producer's budget is released at submit time, ahead of the actual
        # free, and this actor's budget counts it from now until the task
        # completes (``input_bytes_charged_to_object_store_budget``). The bank is eventually
        # consistent with the object store here; the window is the cross-node
        # pull, which grows while the consumer node's object store is full.
        target_node_id = state.actor_location
        for entry in input_bundle.blocks:
            if not is_cross_node_transfer(
                bm=entry.metadata, target_node_id=target_node_id
            ) or self.resource_bank.is_block_moved(ref=entry.ref):
                self.resource_bank.on_block_consumed(input_ref=entry.ref)

        # Selected by `select_actors`, so it must have been available and thus
        # present in the scheduling heaps (both share the same membership).
        assert actor in self._alive_node_to_available_actor_heap[state.actor_location]
        self._sync_actor_to_heaps(actor=actor, state=state)

    @override
    def get_actor_location(self, actor: ActorHandle) -> NodeIdStr:
        return self._running_actors[actor].actor_location

    @override
    def shutdown(self, force: bool = False):
        """Kills all actors, including running/active actors.

        This is called once the operator is shutting down.
        """
        self._release_pending_actors(force=force)
        self._release_running_actors(force=force)

    @override
    def pending_to_running(self, ready_ref: ray.ObjectRef) -> Optional[ActorHandle]:
        """Mark the actor corresponding to the provided ready future as running,
        making the actor pickable.

        Args:
            ready_ref: The ready future for the actor that we wish to mark as
                running.

        Returns:
            The actor handle of the pending/now ready actor. Otherwise, returns
            `None` if actor has already been killed.

        Raises:
            RayError: If the actor initialization failed. The actor is cleaned up
                from internal tracking before re-raising.
        """
        if ready_ref not in self._pending_actors:
            # The actor has been removed from the pool before becoming running.
            return None
        actor = self._pending_actors.pop(ready_ref)
        pending_info = self._pending_actor_info.pop(ready_ref, None)
        # Target node this pending actor was committed to (None if untargeted,
        # in which case it contributed nothing to the committed-usage map).
        pending_target_node = (
            pending_info.target_node_id if pending_info is not None else None
        )
        try:
            actor_location: NodeIdStr = ray.get(ready_ref)
            assert actor_location is not None
            actor_id = self.get_actor_logical_id(actor)
            # Building the state also derives the actor's per-actor
            # object store budget from its landing node's capacity. Done inside
            # this try so a failure there (e.g. the actor landed off-target on
            # a node the bank cannot resolve) is cleaned up exactly like an
            # init failure, rather than leaking pending/committed usage.
            state = self._make_running_state(actor_id, actor_location)
        except Exception:
            self._rollback_failed_pending(actor, pending_target_node)
            raise
        self._register_running_actor(actor, state, pending_target_node)
        # The new actor brings its own object store budget, which replaces the hatch's.
        self.release_backpressure_deadlock_headroom()
        self._adopt_orphaned_loans(state)
        # Adopting loans lowers its output limit after the first sync.
        self._resync_actor(state)
        return actor

    @override
    def get_pending_actor_refs(self) -> List[ObjectRef]:
        return list(self._pending_actors.keys())

    def record_resource_request(
        self, actor: ActorHandle, request: Dict[str, float]
    ) -> None:
        """Record the exact remote-args resource request at actor creation."""
        self._actor_resource_requests[actor] = request

    @override
    def get_resource_requests(self) -> List[Dict[str, float]]:
        return list(self._actor_resource_requests.values())

    @override
    def select_actors(
        self,
        bundle: Optional[RefBundle] = None,
        actor_locality_enabled: bool = False,
    ) -> Optional[ActorHandle]:
        """Select an actor to process the given bundle.

        When ``bundle`` is ``None``, returns any available actor with spare
        capacity (used by ``can_schedule_task`` to probe schedulability).
        When ``bundle`` is provided, returns the best actor for that bundle
        (considering locality when ``actor_locality_enabled`` is True).

        This method peeks (does not pop) from the heap, so
        ``on_task_submitted()`` must be called for the returned actor before
        the next ``select_actors()`` call. Otherwise the same actor will be
        selected repeatedly. The caller in
        ``ExperimentalActorPoolMapOperator.launch_task()`` upholds this
        contract.

        Args:
            bundle: The bundle to schedule. When ``None``, returns any
                available actor with spare capacity.
            actor_locality_enabled: Whether to consider data locality
                when selecting an actor.

        Returns:
            An actor handle if an actor with capacity is available, otherwise
            ``None``.
        """

        # Locality path first: prefer an actor on a node that already holds
        # the bundle's blocks.
        if bundle is not None and actor_locality_enabled:
            target_actor = self._find_actor_with_locality(bundle)
            if target_actor is not None:
                return target_actor

        # Fallback (non-local) path: pick the actor with the lowest rank.
        # Both heaps share the ``_is_available_for_scheduling`` membership
        # gate, so an empty fallback heap means no actor anywhere has capacity.
        if not self._available_actors_to_tasks_fallback_heap:
            return None
        (
            fallback_actor,
            _fallback_rank,
        ) = self._available_actors_to_tasks_fallback_heap.peekitem()
        return fallback_actor

    @override
    def on_task_completed(self, actor: ActorHandle, input_bundle: RefBundle):
        """Called when a task completes. Returns the provided actor to the pool."""
        if actor not in self._running_actors:
            # The actor was already released while this task was still in
            # flight (e.g. an external death -- OOM / preemption / lost node).
            # Releasing the actor already reversed its in-flight accounting,
            # so there is nothing more to do here.
            return
        state = self._running_actors[actor]
        assert state.num_tasks_in_flight > 0
        state.num_tasks_in_flight -= 1
        state.num_input_bytes_in_flight -= input_bundle.size_bytes()
        assert state.num_input_bytes_in_flight >= 0, (
            f"num_input_bytes_in_flight underflow on actor={actor}: "
            f"{state.num_input_bytes_in_flight}"
        )

        self._total_num_tasks_in_flight -= 1
        if state.num_tasks_in_flight == 0:
            self._mark_node_actor_inactive(state)
            # 1 -> 0 in flight: ACTIVE -> IDLE. A DRAINING actor finishing its
            # last task keeps its status; it is not schedulable.
            if state.status is ActorStatus.ACTIVE:
                self._set_status(state, ActorStatus.IDLE)
            # Its tasks' inputs are released, so it no longer needs room past
            # them.
            self.release_output_headroom(
                state.actor_id, reason_filter=HeadroomReason.UNDRAINABLE_BUDGET
            )
        self._update_busy_slots(state)

        # Reconcile both heaps: the completed task decreased
        # ``num_tasks_in_flight``, which may make the actor available for
        # scheduling again.
        self._sync_actor_to_heaps(actor, state)

    @override
    def get_actor_logical_id(self, actor: ActorHandle) -> ActorId:
        """The actor's Ray actor id (hex). The base-class name is kept for the
        shared ``AutoscalingActorPool`` interface."""
        return self._actor_to_id[actor]

    @override
    def get_logical_ids(self) -> List[ActorId]:
        """Ray actor ids (hex) of the pending and running actors."""
        return list(self._actor_to_id.values())

    @override
    def current_logical_usage(self) -> ExecutionResources:
        return self._total_usage

    @override
    def pending_logical_usage(self) -> ExecutionResources:
        return self._pending_usage

    # === End of overriding methods of AutoscalingActorPool ===

    def _scale_up(self, req: ScaleUpRequest) -> int:
        """Reclaim draining actors first, then create the rest.

        Reclaiming is free capacity-wise (a draining actor already holds its
        node's resources) and skips startup.
        """
        reclaimed = self.reclaim_draining_actors(limit=req.num_to_reclaim)
        num_new = len(req.nodes) if req.nodes else req.delta - reclaimed

        logger.debug(
            f"Scaling up {self._map_worker_cls_name} actor pool by {req.delta} "
            f"(reclaimed={reclaimed}, new={num_new}, reason={req.reason}, "
            f"{self.get_actor_info()})"
        )

        for i in range(num_new):
            target_node_id = req.nodes[i] if req.nodes else None
            # Hard affinity: the bank and the sizer account for the actor on
            # its target node, and actors never move afterwards. If the node
            # goes away first, ``release_expired_pending_actors`` frees the
            # claim and the sizer re-places it.
            scheduling_strategy = (
                NodeAffinitySchedulingStrategy(target_node_id, soft=False)
                if target_node_id is not None
                else None
            )
            actor, ready_ref, resource_usage = self._create_actor(
                scheduling_strategy=scheduling_strategy
            )
            self._add_pending_actor(
                actor, ready_ref, resource_usage, target_node_id=target_node_id
            )

        # Capture last scale up timestamp
        self._last_upscaled_at = time.time()

        applied = reclaimed + num_new
        if applied != req.delta:
            logger.debug(
                "Upscale applied partially: requested=%d reclaimed=%d created=%d",
                req.delta,
                reclaimed,
                num_new,
            )
        return applied

    def _scale_down(self, req: ScaleDownRequest) -> int:
        """Shed victims; returns the (negative) applied delta.

        A pending victim is cancelled (and released) immediately; a running
        victim only BEGINS draining here -- it is released later by
        ``process_draining_actors`` once fully drained. The returned delta
        counts victims acted on, not actors released.
        """
        num_downscaled = sum(
            1
            for actor_id in req.pending_ids
            if self._downscale_actor_by_id(actor_id, req.drain_reason)
        )
        num_downscaled += sum(
            self._shed_on_node(node_id, count, req.drain_reason)
            for node_id, count in Counter(req.nodes).items()
        )

        if num_downscaled > 0:
            logger.debug(
                f"Scaled down {self._map_worker_cls_name} actor pool by "
                f"{num_downscaled} (reason={req.reason}; {self.get_actor_info()})"
            )

        return -num_downscaled

    def _shed_on_node(self, node_id: NodeIdStr, count: int, reason: DrainReason) -> int:
        """Shed up to ``count`` actors on ``node_id``, picked from live state.

        Pendings targeted at the node go first (cancelled outright), then
        running actors cheapest drain first: fewest tasks in flight (each must
        run to completion and tends to add outputs), then fewest output blocks
        the ResourceBank still counts against the actor. Sheds fewer if the
        node holds fewer eligible actors than asked.
        """
        victims: List[ActorId] = [
            info.actor_id
            for info in self._pending_actor_info.values()
            if info.target_node_id == node_id
        ]
        ranked = sorted(
            (
                state.num_tasks_in_flight,
                self._num_outstanding_outputs(state),
                actor_id,
            )
            for actor_id, state in self._node_to_actor_states.get(node_id, {}).items()
            if state.status != ActorStatus.DRAINING
        )
        victims.extend(actor_id for _, _, actor_id in ranked)

        num_downscaled = 0
        for actor_id in victims[:count]:
            if self._downscale_actor_by_id(actor_id, reason):
                num_downscaled += 1
        return num_downscaled

    def _make_running_state(
        self, actor_id: ActorId, actor_location: NodeIdStr
    ) -> _ExperimentalActorState:
        """Build the initial state for an actor that just became ready."""
        default_object_store_budget = self._derive_default_object_store_budget(
            actor_location
        )
        # From here on the per-actor caps are concrete: the bytes budget was
        # configured or derived from the node's object store, and the block cap
        # is configured (unbounded only when the pool is built without one).
        assert (
            math.isfinite(default_object_store_budget)
            and default_object_store_budget > 0
        ), f"invalid per-actor object store budget {default_object_store_budget}"
        max_num_outputs = safe_or(self._config.max_num_outputs_per_actor, float("inf"))
        assert max_num_outputs > 0, f"invalid per-actor output cap {max_num_outputs}"
        return _ExperimentalActorState(
            actor_id=actor_id,
            num_tasks_in_flight=0,
            num_input_bytes_in_flight=0,
            actor_location=actor_location,
            max_num_outputs=max_num_outputs,
            object_store_budget=default_object_store_budget,
            default_object_store_budget=default_object_store_budget,
            # NOTE: We assume any actor that goes from pending to running is IDLE
            status=ActorStatus.IDLE,
            latest_task_submission_ts=0,
        )

    def _rollback_failed_pending(
        self, actor: ActorHandle, pending_target_node: Optional[NodeIdStr]
    ) -> None:
        """Undo a failed pending actor's bookkeeping.

        Actor init failed, or its per-actor object store budget couldn't be derived.
        Clean up the actor from ``_actor_to_id`` (for all exceptions,
        not just RayError) to prevent memory leaks where dead actor handles
        remain, and roll back its pending/committed usage.
        """
        usage = self._actor_resource_usage.pop(actor)
        self._actor_resource_requests.pop(actor, None)
        self._total_usage = self._total_usage.subtract(usage)
        self._pending_usage = self._pending_usage.subtract(usage)
        if pending_target_node is not None:
            self._remove_committed_usage(pending_target_node, usage)
        self._actor_to_id.pop(actor, None)

    def _register_running_actor(
        self,
        actor: ActorHandle,
        state: _ExperimentalActorState,
        pending_target_node: Optional[NodeIdStr],
    ) -> None:
        """Install a just-ready actor into the pool's running-actor indexes."""
        self._running_actors[actor] = state
        # New running actors join the pool IDLE with nothing in flight.
        assert state.status is ActorStatus.IDLE and state.num_tasks_in_flight == 0
        self._advance_slot_clock()
        self._status_counts[state.status] += 1
        self._count_status_on_node(state.actor_location, state.status, 1)
        # Mirror the new actor into the logical-id and node indexes. These
        # two maps are the source of truth for "which actors / nodes does
        # the pool currently keep alive" -- maintained explicitly here
        # (not via defaultdict-on-access) so cluster autoscaling and the
        # output-limit upgrader can trust their keysets.
        self._id_to_actor[state.actor_id] = actor
        self._running_state_by_id[state.actor_id] = state
        self._node_to_actor_states.setdefault(state.actor_location, {})[
            state.actor_id
        ] = state
        # Actor is no longer pending -- subtract from pending usage.
        usage = self._actor_resource_usage[actor]
        self._pending_usage = self._pending_usage.subtract(usage)
        # Re-attribute committed usage from the (optional) pending target node to
        # the actual landing node now that placement is resolved.
        if pending_target_node is not None:
            self._remove_committed_usage(pending_target_node, usage)
        self._add_committed_usage(state.actor_location, usage)
        self._sync_actor_to_heaps(actor, state)

    def _can_apply_request(self, req: ActorPoolScalingRequest) -> bool:
        """Returns whether Actor Pool is able to execute scaling request"""

        if req.delta < 0:
            # To prevent bouncing back and forth, we disallow scale down for
            # a "cool-off" period after the most recent scaling up, with an intention
            # to allow application to actually utilize newly provisioned resources
            # before making decisions on subsequent actions.
            #
            # Note that this action is unidirectional and doesn't apply to
            # scaling up, ie if actor pool just scaled down, it'd still be able
            # to scale back up immediately.
            if (
                not req.force
                and self._last_upscaled_at is not None
                and (time.time() <= self._last_upscaled_at + self._debounce_period_s)
            ):
                # NOTE: To avoid spamming logs unnecessarily, debounce log is
                #       produced once per upscaling event
                if self._last_upscaled_at != self._last_downscaling_debounce_warning_ts:
                    logger.debug(
                        f"Ignoring scaling down request (request={req}; "
                        f"reason=debounced from scaling up at {self._last_upscaled_at})"
                    )
                    self._last_downscaling_debounce_warning_ts = self._last_upscaled_at

                return False

        return True

    def _create_actor(
        self,
        scheduling_strategy: NodeAffinitySchedulingStrategy | str | None = None,
    ) -> Tuple[ActorHandle, ObjectRef, ExecutionResources]:
        actor, ready_ref, resource_usage = self._create_actor_fn(
            {}, None, scheduling_strategy=scheduling_strategy
        )
        self._actor_to_id[actor] = actor._actor_id.hex()
        return actor, ready_ref, resource_usage

    def _update_running_actor_state(self, actor: ActorHandle) -> None:
        """Release a running actor if it is dead. Otherwise, sync the actor to the
        scheduling heaps if it has tasks in flight.

        Args:
            actor: The running actor to refresh.
        """
        if self.release_if_dead(actor):
            return
        state = self._running_actors[actor]
        if state.num_tasks_in_flight > 0:
            self._sync_actor_to_heaps(actor, state)

    def _resync_actor(self, state: _ExperimentalActorState) -> None:
        """Re-sync a running actor to the scheduling heaps after a change
        that no hook reports, such as an escape-hatch grant or loan moving its
        output limit."""
        actor = self._id_to_actor.get(state.actor_id)
        if actor is not None:
            self._sync_actor_to_heaps(actor, state)

    def release_if_dead(self, actor: ActorHandle) -> bool:
        """Release an actor if Ray Core reports it dead.

        Args:
            actor: The actor to check.

        Returns:
            Whether Ray Core reports the actor dead.

        NOTE: Ray Core can fail a preempted actor's task before it reports the actor
        dead. ``refresh_actor_state`` releases that actor on a later step.
        """
        # The state is None while it is unknown. Keep the actor in that case.
        if actor._get_local_state() != _ACTOR_STATE_DEAD:
            return False
        self.release_dead_actor(actor)
        return True

    def release_dead_actor(self, actor: ActorHandle) -> None:
        """Release an actor that died (any status). Its in-flight tasks fail
        and are handed to Ray Data's recovery; their completion callbacks find
        the actor gone and skip the pool bookkeeping. No-op if already
        released."""
        state = self._running_actors.get(actor)
        if state is None:
            return
        if state.status == ActorStatus.DRAINING:
            self._record_drain_outcome_on_death(actor, state)
        else:
            logger.warning(
                "%s actor %s on node %s died with %d task(s) in flight; "
                "releasing it.",
                self._map_worker_cls_name,
                state.actor_id,
                state.actor_location,
                state.num_tasks_in_flight,
            )
        self._release_running_actor(actor, force=False)

    def _add_pending_actor(
        self,
        actor: ActorHandle,
        ready_ref: ObjectRef,
        resource_usage: ExecutionResources,
        target_node_id: Optional[NodeIdStr] = None,
    ):
        """Adds a pending actor to the pool.

        This actor won't be pickable until it is marked as running via a
        pending_to_running() call.

        Args:
            actor: The not-yet-ready actor to add as pending to the pool.
            ready_ref: The ready future for the actor.
            resource_usage: The actual resource usage for this actor.
            target_node_id: Node the actor was pinned to via
                NodeAffinitySchedulingStrategy, or None if core-scheduled.
        """
        self._pending_actors[ready_ref] = actor
        self._pending_actor_info[ready_ref] = _PendingActorInfo(
            actor_id=self._actor_to_id[actor],
            target_node_id=target_node_id,
        )
        self._actor_resource_usage[actor] = resource_usage
        self._total_usage = self._total_usage.add(resource_usage)
        self._pending_usage = self._pending_usage.add(resource_usage)
        # A pending actor is committed to its target node (if one was set);
        # untargeted/core-scheduled pendings contribute nothing until ready.
        if target_node_id is not None:
            self._add_committed_usage(target_node_id, resource_usage)

    def _remove_pending_actor_by_ref(self, ready_ref: ObjectRef) -> None:
        """Drop a specific pending actor and its bookkeeping.

        The pool's references are dropped and Ray core garbage-collects the
        actor; an explicit kill would make its outputs unreconstructable.
        """
        actor = self._pending_actors.pop(ready_ref)
        info = self._pending_actor_info.pop(ready_ref, None)
        usage = self._actor_resource_usage.pop(actor)
        self._actor_resource_requests.pop(actor, None)
        self._total_usage = self._total_usage.subtract(usage)
        self._pending_usage = self._pending_usage.subtract(usage)
        if info is not None and info.target_node_id is not None:
            self._remove_committed_usage(info.target_node_id, usage)
        del self._actor_to_id[actor]

    def release_expired_pending_actors(
        self, expiry_s: float = PENDING_ACTOR_EXPIRY_S, now: Optional[float] = None
    ) -> int:
        """Release pending actors older than ``expiry_s``, returning the count.

        A pending whose ready-ref never resolves -- its target node went away
        (placement is hard node affinity), a stuck runtime-env install, or a
        ghost -- otherwise holds the pool's pending count until the job dies.
        The handle is force-killed: a never-ready actor cannot be gracefully
        released. The freed claim lets the caller re-place the actor with
        current cluster information.
        """
        now = time.time() if now is None else now
        expired = [
            ready_ref
            for ready_ref, info in self._pending_actor_info.items()
            if now - info.created_at > expiry_s
        ]
        for ready_ref in expired:
            actor = self._pending_actors.pop(ready_ref)
            info = self._pending_actor_info.pop(ready_ref)
            usage = self._actor_resource_usage.pop(actor)
            self._actor_resource_requests.pop(actor, None)
            self._total_usage = self._total_usage.subtract(usage)
            self._pending_usage = self._pending_usage.subtract(usage)
            if info.target_node_id is not None:
                self._remove_committed_usage(info.target_node_id, usage)
            self._actor_to_id.pop(actor, None)
            logger.warning(
                "Releasing pending actor %s: not ready after %.0fs "
                "(target_node=%s). Killing the handle and freeing its claim so "
                "it can be re-placed.",
                info.actor_id,
                now - info.created_at,
                info.target_node_id,
            )
            ray.kill(actor)
        return len(expired)

    def _release_pending_actors(self, force: bool):
        # Release pending actors from the set of pending ones
        pending = dict(self._pending_actors)
        # Capture target-node bookkeeping before clearing so we can release each
        # pending actor's committed-usage contribution.
        pending_info = dict(self._pending_actor_info)
        self._pending_actors.clear()
        self._pending_actor_info.clear()
        for ready_ref, actor in pending.items():
            usage = self._actor_resource_usage.pop(actor)
            self._actor_resource_requests.pop(actor, None)
            self._total_usage = self._total_usage.subtract(usage)
            self._pending_usage = self._pending_usage.subtract(usage)
            info = pending_info.get(ready_ref)
            if info is not None and info.target_node_id is not None:
                self._remove_committed_usage(info.target_node_id, usage)
            self._actor_to_id.pop(actor, None)

        if force:
            for actor in pending.values():
                # NOTE: Actors can't be brought back after being ``ray.kill``-ed,
                #       hence we're only doing that if this is a forced release
                ray.kill(actor)

    def _release_running_actors(self, force: bool):
        running = list(self._running_actors.keys())

        for actor in running:
            self._release_running_actor(actor, force=force)

    def _release_running_actor(self, actor: ActorHandle, *, force: bool):
        """Remove the given actor from the pool by dropping all pool references.

        Without ``force``, ref counting then garbage collects the actor. With
        ``force``, also ``ray.kill`` it, which can't be undone: use it only when
        the actor must die now, even if a handle to it is still held elsewhere.
        No-op if the actor isn't running in the pool.
        """
        if actor not in self._running_actors:
            return

        # Update cached statistics before removing the actor
        actor_state = self._running_actors[actor]

        # Give back escape-hatch grants: free the node reservation and restore
        # any lenders. Loans this actor made are orphaned, for the next actor
        # on the node to take over.
        for grant in actor_state.grants:
            self._return_grant(actor_state.actor_location, grant)
        actor_state.grants = []
        self._grant_holder_ids.discard(actor_state.actor_id)
        self._orphan_loans(actor_state)

        # Update total tasks in flight
        self._total_num_tasks_in_flight -= actor_state.num_tasks_in_flight
        self._advance_slot_clock()
        self._busy_slots_now -= self._busy_slots_by_actor.pop(actor_state.actor_id, 0)

        # The per-node active map counts any running actor (incl. draining)
        # with in-flight tasks, so unmark whenever the released actor still
        # had tasks in flight (e.g. forced shutdown).
        if actor_state.num_tasks_in_flight > 0:
            self._mark_node_actor_inactive(actor_state)
        # Leave the status histograms.
        self._status_counts[actor_state.status] -= 1
        self._count_status_on_node(actor_state.actor_location, actor_state.status, -1)

        # Retire the draining state machine, if any.
        if actor_state.status is ActorStatus.DRAINING:
            self._draining_actors.pop(actor, None)
            self.draining_generation += 1

        self._remove_from_heaps(actor, actor_state.actor_location)

        # Drop logical-id and node-keyed views in lockstep with
        # ``_running_actors`` so the two maps never reference a freed
        # actor (or a node that no longer hosts any). Drop the node
        # entry entirely once its last actor is gone -- the keyset of
        # ``_node_to_actor_states`` is meant to reflect "nodes the pool
        # is currently keeping alive".
        node_id = actor_state.actor_location
        actor_id = actor_state.actor_id
        self._id_to_actor.pop(actor_id, None)
        self._running_state_by_id.pop(actor_id, None)
        self._output_backpressured_ids.discard(actor_id)
        self._output_backpressured_ids_without_withheld.discard(actor_id)
        node_states = self._node_to_actor_states.get(node_id)
        if node_states is not None:
            node_states.pop(actor_id, None)
            if not node_states:
                del self._node_to_actor_states[node_id]

        del self._running_actors[actor]
        del self._actor_to_id[actor]

        # Tell ResourceBank to drop this actor from the live-actor
        # indexes. Outputs the actor produced may still be in flight
        # downstream
        self.resource_bank.deregister_actor(actor_id=actor_id)

        usage = self._actor_resource_usage.pop(actor)
        self._actor_resource_requests.pop(actor, None)
        self._total_usage = self._total_usage.subtract(usage)
        # Release this running actor's committed usage at its node.
        self._remove_committed_usage(node_id, usage)

        if force:
            ray.kill(actor)

    def _teardown_drained_actor(self, actor: ActorHandle) -> None:
        """Tear down a fully-drained actor (no in-flight tasks, no outstanding
        outputs): drop the pool's references and kill it.

        The kill is explicit because releasing drops the actor's committed
        usage from the sizer's view right away, while ref counting frees the
        actor's node resources only once every handle is gone. A stray handle
        left the actor alive and idle, holding capacity the sizer had already
        handed out, so an actor pinned there could never schedule. Killing is
        safe here: nothing is in flight and every output has been consumed.

        The kill runs on the executor's background thread (see
        ``set_actor_killer``), because ``ray.kill`` can stall the scheduling loop.
        Deferring it is safe: the release above already drops the actor's
        usage and indexes, so no decision waits on the kill, and the pool never
        hands the actor another task. The only effect is that the actor holds
        its node's resources until the background thread kills it.
        """
        if self._metrics is not None:
            info = self._draining_actors[actor]
            self._metrics.record_drain_completed(
                self._op_tag, info.reason.value, time.time() - info.since
            )
        self._release_running_actor(actor, force=False)
        if self._actor_killer is not None:
            self._actor_killer.submit(functools.partial(ray.kill, actor))
        else:
            ray.kill(actor)

    def begin_draining(self, actor: ActorHandle, *, reason: DrainReason) -> None:
        """Mark an actor for draining. While draining, no new tasks can be
        submitted to it.

        The actor is removed from both scheduling heaps immediately (no new
        task submissions; ``_is_available_for_scheduling`` keeps it out) but
        stays in ``_running_actors`` and the capacity maps as it occupies its
        node's resources until it is actually dead. ``process_draining_actors``
        releases it once it is fully drained (no in-flight tasks AND no
        outstanding outputs).

        ``reason`` tags the drain metrics and decides whether a later upscale
        may reclaim the actor (``DrainReason.reclaimable``): an actor losing
        its node (preemption, allocation shrink) drains and dies like any
        other but is never resurrected."""
        state = self._running_actors[actor]
        assert (
            state.status != ActorStatus.DRAINING
        ), f"Actor {state.actor_id} already draining"
        self._set_status(state, ActorStatus.DRAINING)
        self._remove_from_heaps(actor, state.actor_location)
        self._draining_actors[actor] = _DrainingActorInfo(
            since=time.time(), reason=reason
        )
        self.draining_generation += 1
        if self._metrics is not None:
            self._metrics.record_drain_started(self._op_tag, reason.value)

    def _record_drain_outcome_on_death(
        self, actor: ActorHandle, state: _ExperimentalActorState
    ) -> None:
        """Record how a draining actor's death ends its drain.

        A fully drained one just finished early. One that still owed work is
        recorded as interrupted, with how long it had been draining so a
        stalled drain is distinguishable from plain bad luck (e.g. preemption).
        Note the drain age runs until the death was *detected*, so under
        abrupt node loss it includes the failure-detection latency.
        """
        info = self._draining_actors[actor]
        drain_age_s = time.time() - info.since
        reason = info.reason.value
        if self._is_fully_drained(state):
            if self._metrics is not None:
                self._metrics.record_drain_completed(self._op_tag, reason, drain_age_s)
            return
        if self._metrics is not None:
            self._metrics.record_drain_interrupted(self._op_tag, reason, drain_age_s)
        # No per-drain "outputs lost" accounting here: the output queue keeps
        # draining (driver-side) between the node failing and its death being
        # detected, so outstanding counts are ~always 0 by now. The real losses
        # -- block data on the dead node -- surface downstream as
        # ObjectLostError/RayActorError and are counted where they are
        # detected.
        logger.warning(
            "Draining %s actor %s (drain reason: %s) died after %.0fs with %d "
            "outstanding output block(s); they are discarded and recomputed "
            "where lineage allows.",
            self._map_worker_cls_name,
            actor,
            reason,
            drain_age_s,
            self._num_outstanding_outputs(state),
        )

    def _is_fully_drained(self, state: _ExperimentalActorState) -> bool:
        """Whether a draining actor has nothing left to serve: no in-flight
        tasks, and no output blocks the ResourceBank still counts against it
        (pulled but not yet consumed downstream, or prebuffered in its
        generators).

        Both must hold before it is safe to tear the actor down. The in-flight
        check is the pool's own: the bank's
        prebuffered estimate reads zero when the generator buffer is configured
        to zero, so it cannot stand in for it.
        """
        if state.num_tasks_in_flight > 0:
            return False
        return self._num_outstanding_outputs(state) == 0

    def _num_outstanding_outputs(self, state: _ExperimentalActorState) -> int:
        """Output blocks the ResourceBank still counts against this actor."""
        return self.resource_bank.get_actor_output_counts(
            actor_id=state.actor_id
        ).output_blocks()

    def _cancel_draining(self, actor: ActorHandle, cause: str) -> None:
        """Return a draining actor to the normal lifecycle.

        Inverse of ``begin_draining``'s bookkeeping; the caller re-syncs the
        scheduling heaps.

        ``cause`` says why the drain was cancelled ("reclaimed" for an upscale
        reclaim); the drain reason only records why it started.
        """
        state = self._running_actors[actor]
        assert (
            state.status == ActorStatus.DRAINING
        ), f"Actor {state.actor_id} is not draining"
        drain_reason = self._draining_actors[actor].reason
        del self._draining_actors[actor]
        self.draining_generation += 1
        if self._metrics is not None:
            self._metrics.record_drain_cancelled(
                self._op_tag, drain_reason.value, cause
            )
        # Leaving DRAINING: back to IDLE (nothing in flight) or ACTIVE.
        self._set_status(
            state,
            ActorStatus.IDLE if state.num_tasks_in_flight == 0 else ActorStatus.ACTIVE,
        )

    def _reclaimable_draining_actors(self) -> List[ActorHandle]:
        """Draining actors a reclaim may take, in reclaim order: busiest first
        (most tasks in flight, then most outstanding outputs), since reclaiming
        that actor rescues the most work from a slow drain. Ties keep
        drain-start order. Actors losing their node are excluded."""
        candidates = [
            actor for actor, info in self._draining_actors.items() if info.reclaimable
        ]
        candidates.sort(
            key=lambda actor: (
                -self._running_actors[actor].num_tasks_in_flight,
                -self._num_outstanding_outputs(self._running_actors[actor]),
            )
        )
        return candidates

    def num_reclaimable_draining_actors(self) -> int:
        """Draining actors a later upscale may still reclaim."""
        return sum(1 for info in self._draining_actors.values() if info.reclaimable)

    def reclaimable_node_ids(self, *, limit: int) -> List[NodeIdStr]:
        """Node id of each of the first ``limit`` draining actors a reclaim
        would take, in reclaim order (one entry per actor, so a node repeats
        once per actor on it). Placement counts these back onto their nodes
        before deciding where new actors go."""
        return [
            self._running_actors[actor].actor_location
            for actor in self._reclaimable_draining_actors()[:limit]
        ]

    def alive_actor_states_by_node(
        self,
    ) -> Mapping[NodeIdStr, Mapping[ActorId, _ExperimentalActorState]]:
        """Per-node states of the alive actors (draining ones included, with
        ``status == DRAINING``). Read-only: for placement snapshots."""
        return self._node_to_actor_states

    def draining_actor_ids(self) -> Set[ActorId]:
        """Logical ids of actors currently draining (marked draining, not yet
        released). Used to keep the output queue's prioritized set in sync."""
        return {self._running_actors[actor].actor_id for actor in self._draining_actors}

    def reclaim_draining_actors(self, *, limit: int) -> int:
        """Reclaim up to ``limit`` draining actors back into the running pool
        (inverse of ``begin_draining``), busiest first. Returns the number
        reclaimed. Saves actor startup + capacity churn vs killing and
        recreating."""
        if limit <= 0:
            return 0
        reclaimed = 0
        for actor in self._reclaimable_draining_actors()[:limit]:
            state = self._running_actors[actor]
            self._cancel_draining(actor, cause="reclaimed")
            # Re-admit to the scheduling heaps (it now passes the draining
            # gate in _is_available_for_scheduling again).
            self._sync_actor_to_heaps(actor, state)
            reclaimed += 1
        if reclaimed:
            logger.debug(
                "Reclaimed %d draining %s actor(s) back into the running pool",
                reclaimed,
                self._map_worker_cls_name,
            )
        return reclaimed

    def process_draining_actors(self) -> int:
        """Release every draining actor that is now fully drained.

        Called from ``refresh_actor_state`` once per scheduling step. An actor is "fully drained" once it has
        no in-flight tasks AND no output blocks the ResourceBank still counts
        against it.

        Returns:
            The number of actors released this call.
        """
        if not self._draining_actors:
            return 0

        now = time.time()
        num_finalized = 0
        stalled = []
        for actor in list(self._draining_actors):
            state = self._running_actors[actor]
            if self._is_fully_drained(state):
                self._teardown_drained_actor(actor)
                num_finalized += 1
            elif now - self._draining_actors[actor].since >= DRAIN_STALL_WARN_S:
                stalled.append(
                    (state.num_tasks_in_flight, self._num_outstanding_outputs(state))
                )

        if stalled and now - self._last_drain_stall_warn_ts >= DRAIN_STALL_WARN_S:
            max_age = max(now - info.since for info in self._draining_actors.values())
            total_in_flight = sum(in_flight for in_flight, _ in stalled)
            total_outstanding = sum(unconsumed for _, unconsumed in stalled)
            logger.warning(
                f"{len(stalled)} draining {self._map_worker_cls_name} actor(s) have not "
                f"finished draining after {DRAIN_STALL_WARN_S}s "
                f"(longest {max_age:.0f}s; {total_in_flight} task(s) still in flight, "
                f"{total_outstanding} outstanding output block(s)). They hold their node "
                "capacity until their tasks finish and their outputs are consumed "
                "downstream."
            )
            self._last_drain_stall_warn_ts = now

        return num_finalized

    def _downscale_actor_by_id(self, actor_id: ActorId, reason: DrainReason) -> bool:
        """Shed one actor: a pending one is cancelled, a running one begins
        draining with ``reason``. False if it is gone or already draining."""
        for ready_ref, info in self._pending_actor_info.items():
            if info.actor_id == actor_id:
                self._remove_pending_actor_by_ref(ready_ref)
                return True

        actor = self._id_to_actor.get(actor_id)
        if actor is None or self._running_actors[actor].status == ActorStatus.DRAINING:
            logger.debug(
                f"Skipping {reason.value} downscale of actor {actor_id}: "
                f"{'not found' if actor is None else 'already draining'}."
            )
            return False
        self.begin_draining(actor, reason=reason)
        return True

    def has_actor(self, actor_id: ActorId) -> bool:
        """Whether the pool still holds a running actor with this logical id.

        False once the actor has been released (downscaled or reaped), even if
        in-flight task refs for it are still resolving.
        """
        return actor_id in self._id_to_actor

    def pending_ids_by_target_node(self) -> Dict[NodeIdStr, List[ActorId]]:
        """Logical ids of pending actors, grouped by their target node."""
        result: DefaultDict[NodeIdStr, List[ActorId]] = defaultdict(list)
        for info in self._pending_actor_info.values():
            if info.target_node_id is not None:
                result[info.target_node_id].append(info.actor_id)
        return dict(result)

    def untargeted_pending_ids(self) -> List[ActorId]:
        """Logical ids of pending actors with no target node (placement-group
        or initial-size actors); ``pending_ids_by_target_node`` omits them."""
        return [
            info.actor_id
            for info in self._pending_actor_info.values()
            if info.target_node_id is None
        ]

    def running_actor_status_counts_by_node(
        self,
    ) -> Dict[NodeIdStr, "Counter[ActorStatus]"]:
        """Per-node counts of running actors by status (pendings excluded --
        see ``pending_ids_by_target_node``). A copy the caller may change;
        costs one entry per node, not per actor."""
        return {
            node_id: Counter(counts)
            for node_id, counts in self._status_counts_by_node.items()
        }

    def _count_status_on_node(
        self, node_id: NodeIdStr, status: ActorStatus, delta: int
    ) -> None:
        """Add ``delta`` actors in ``status`` to ``node_id``'s histogram,
        dropping a status, then the node, once it reaches zero."""
        counts = self._status_counts_by_node.setdefault(node_id, Counter())
        counts[status] += delta
        assert counts[status] >= 0, f"{status} count on {node_id} went negative"
        if counts[status] == 0:
            del counts[status]
            if not counts:
                del self._status_counts_by_node[node_id]

    def draining_usage_by_node(self) -> Dict[NodeIdStr, ExecutionResources]:
        """Resources draining actors still hold, per node: the part of
        ``committed_usage_by_node`` that is already on its way out."""
        usage_by_node: Dict[NodeIdStr, ExecutionResources] = {}
        for actor in self._draining_actors:
            usage = self._actor_resource_usage.get(actor)
            if usage is None:
                continue
            node_id = self._running_actors[actor].actor_location
            usage_by_node[node_id] = usage_by_node.get(
                node_id, ExecutionResources.zero()
            ).add(usage)
        return usage_by_node

    def _add_committed_usage(
        self, node_id: NodeIdStr, usage: ExecutionResources
    ) -> None:
        """Credit ``usage`` to ``node_id`` in the committed-usage map."""
        self.committed_usage_by_node[node_id] = self.committed_usage_by_node.get(
            node_id, ExecutionResources.zero()
        ).add(usage)

    def _remove_committed_usage(
        self, node_id: NodeIdStr, usage: ExecutionResources
    ) -> None:
        """Debit ``usage`` from ``node_id``, dropping the entry once it hits zero
        so the map never accumulates stale zero-valued nodes (matching the
        empty-node-omitting semantics callers expect)."""
        # Every debit follows a credit for the same node (pending target,
        # or ready location), so the entry must exist.
        assert (
            node_id in self.committed_usage_by_node
        ), f"no committed usage recorded for node={node_id}"
        remaining = self.committed_usage_by_node[node_id].subtract(usage)
        assert remaining.is_non_negative(), (
            f"committed usage for node={node_id} went negative: {remaining} "
            f"(debited {usage})"
        )
        if remaining.is_zero():
            self.committed_usage_by_node.pop(node_id, None)
        else:
            self.committed_usage_by_node[node_id] = remaining

    def _find_actor_with_locality(self, bundle: RefBundle) -> Optional[ActorHandle]:
        """Find an alive actor on the most-preferred node for the bundle.

        Preferred nodes are visited in descending order of on-node bytes; for
        each node, the per-node heap's peek gives the locality-best actor
        (see ``_ExperimentalActorRank``: ascending ``num_tasks_in_flight``).

        Args:
            bundle: The bundle to find an actor for.

        Returns:
            The locality-preferred actor, or None if no preferred node has any
            alive actor with capacity.
        """
        preferred_locs = bundle.get_preferred_object_locations_from_metadata()
        if not preferred_locs:
            return None

        for node_id, _ in sorted(
            preferred_locs.items(), key=lambda item: (-item[1], item[0])
        ):
            node_heap = self._alive_node_to_available_actor_heap.get(node_id)
            if not node_heap:
                continue
            actor, _ = node_heap.peekitem()
            return actor

        return None

    def _derive_default_object_store_budget(self, actor_location: NodeIdStr) -> int:
        """Derive the per-actor object store budget for an actor on
        ``actor_location``.

        Uses an explicit ``max_num_output_bytes_per_actor`` if configured;
        otherwise derives a CPU-proportional share of the node's usable object
        store and clamps it into the system [MIN, MAX] bounds.
        """
        if self._config.max_num_output_bytes_per_actor is not None:
            return self._config.max_num_output_bytes_per_actor

        res = self.resource_bank.node_capacity(node_id=actor_location)
        per_actor_usage = self._config.per_actor_resource_usage
        usable_object_store_for_actors = (
            res.object_store_memory * ACTOR_OBJECT_STORE_FRACTION
        )
        # NOTE: Normalize the object-store budget on CPU alone. We deliberately
        # do NOT also normalize on memory/GPU since normalizing across multiple
        # dimensions makes the budget hard to reason about (e.g. a num_cpus=0,
        # num_gpus=1 actor on a single-GPU node would take the entire object
        # store).
        node_cpu = res.cpu
        actor_cpu = per_actor_usage.cpu
        if node_cpu > 0 and actor_cpu > 0:
            obj_store_per_actor = (
                int(usable_object_store_for_actors * (actor_cpu / node_cpu) / MiB) * MiB
            )
        else:
            # Default to 0 when node_cpu == 0. This can happen with
            # custom compute configs.
            obj_store_per_actor = 0

        # Clamp into the system [MIN, MAX] so high-cpu / low-cpu actors don't
        # get unbounded or tiny budgets. Clamping up to MIN can cause spilling
        # if the node's object store cannot hold the floor.
        default_object_store_budget = min(
            PER_ACTOR_OBJECT_STORE_MAX_BYTES,
            max(PER_ACTOR_OBJECT_STORE_MIN_BYTES, obj_store_per_actor),
        )
        if default_object_store_budget != obj_store_per_actor and log_once(
            f"actor_only_object_store_budget_clamped_{id(self)}"
        ):
            logger.warning(
                f"{self._map_worker_cls_name}: derived per-actor "
                f"object store budget {memory_string(obj_store_per_actor)} "
                f"is outside the system range "
                f"[{memory_string(PER_ACTOR_OBJECT_STORE_MIN_BYTES)}, "
                f"{memory_string(PER_ACTOR_OBJECT_STORE_MAX_BYTES)}]; "
                f"clamping to {memory_string(default_object_store_budget)}. "
                "Clamping up may cause spilling if the node's object store "
                "cannot hold the floor. Override with "
                "RAY_DATA_PER_ACTOR_OBJECT_STORE_MIN_BYTES / "
                "RAY_DATA_PER_ACTOR_OBJECT_STORE_MAX_BYTES or set "
                "max_num_output_bytes_per_actor explicitly. Logged once "
                "per actor pool."
            )
        return default_object_store_budget

    def release_backpressure_deadlock_headroom(self):
        """Give back every grant the output-limit hatch made. Withheld-output
        grants stay: they are given back once their actor's withheld outputs
        are released (``release_output_headroom``)."""
        for actor_id in list(self._grant_holder_ids):
            self.release_output_headroom(
                actor_id, reason_filter=HeadroomReason.BACKPRESSURE_DEADLOCK
            )

    def grant_backpressure_deadlock_headroom(
        self, node_id: NodeIdStr, delta_bytes: int, delta_outputs: int = 1
    ) -> bool:
        """Raise output bp caps on the most-constrained actor on ``node_id``.

        Picks the actor on the given node with the lowest current
        ``(object_store_budget, max_num_outputs)`` tuple and grants it
        ``delta_bytes`` / ``delta_outputs`` (see ``grant_output_headroom``).
        The caller has already chosen ``node_id`` based on cluster-wide
        signals; we only need to fan that decision out to a specific actor.
        Returns whether any bytes were granted.
        """
        node_states = self._node_to_actor_states.get(node_id)
        assert node_states, (
            f"grant_backpressure_deadlock_headroom called for node={node_id} with no "
            f"running actors; pool has nodes={list(self._node_to_actor_states)}"
        )

        # Prefer actors with tasks in flight, draining ones included: they hold
        # the stalled outputs, and raising an idle actor's caps relieves
        # nothing. Otherwise prefer actors that are not draining.
        candidate_states = (
            [s for s in node_states.values() if s.num_tasks_in_flight > 0]
            or [s for s in node_states.values() if s.status != ActorStatus.DRAINING]
            or list(node_states.values())
        )
        best_state = min(
            candidate_states,
            key=lambda s: (s.object_store_budget, s.max_num_outputs),
        )
        return (
            self.grant_output_headroom(
                best_state.actor_id,
                reason=HeadroomReason.BACKPRESSURE_DEADLOCK,
                num_bytes=delta_bytes,
                num_outputs=delta_outputs,
            )
            > 0
        )

    def grant_output_headroom(
        self,
        actor_id: ActorId,
        *,
        reason: HeadroomReason,
        num_bytes: int,
        num_outputs: float,
        funding: HeadroomFunding = HeadroomFunding.IMMEDIATE,
        stuck_peer_ids: AbstractSet[ActorId] = frozenset(),
        pinned_bytes_by_peer: Optional[Mapping[ActorId, int]] = None,
    ) -> int:
        """Raise ``actor_id``'s output caps by ``num_bytes``, raising its node's
        total only as a last resort.

        The bytes come from, in order:

        1. the node's free object store, reserved in the ResourceBank;
        2. unused budget of the other live actors on the same node, whose caps
           go down by what they lend: draining peers first, then the most
           unused;
        3. unfunded bytes on top of the node's total (may spill).

        Step 3 depends on ``funding``:

        - WITHIN_NODE_BUDGET: never. If steps 1 and 2 fall short, nothing is
          granted.
        - WAIT_FOR_PEERS: only once the node's peers can't free what is still
          missing by draining; until then nothing is granted and the caller
          retries later. Peers in ``stuck_peer_ids`` never free budget by
          waiting, and neither do the ``pinned_bytes_by_peer`` of the others
          (withheld blocks of plans that won't complete), so those don't
          count.
        - IMMEDIATE: right away. The caller is breaking a deadlock, and a
          spill beats a stuck pipeline.

        The grant is kept until ``release_output_headroom`` (or the actor's
        release) gives it back. Returns the bytes granted.
        """
        state = self._running_state_by_id.get(actor_id)
        if state is None:
            return 0
        node_id = state.actor_location

        free = int(
            max(0.0, self.resource_bank.free_object_store_bytes(node_id=node_id))
        )
        granted_bytes_from_free_space = min(free, num_bytes)
        shortfall = num_bytes - granted_bytes_from_free_space
        lenders = [
            lender
            for lender in self._node_to_actor_states.get(node_id, {}).values()
            if lender.actor_id != actor_id and math.isfinite(lender.object_store_budget)
        ]
        unused_by_lender: Dict[ActorId, int] = {}
        for lender in lenders:
            lender_counts = self.resource_bank.get_actor_output_counts(
                actor_id=lender.actor_id
            )
            unused_by_lender[lender.actor_id] = int(
                lender.object_store_budget
                - self._object_store_usage_bytes(lender.actor_id, lender_counts)
            )
        # Draining peers lend first: their budget is leaving the node anyway,
        # so the loan costs nothing that stays. Then the most unused, so a
        # grant touches as few peers as it can.
        lenders.sort(
            key=lambda lender: (
                lender.status is not ActorStatus.DRAINING,
                -unused_by_lender[lender.actor_id],
                lender.actor_id,
            )
        )
        granted_bytes_by_lender: Dict[ActorId, int] = {}
        # What the peers could lend once their outputs are consumed, beyond
        # what they lend now. Pinned bytes never free up by waiting.
        pinned_bytes_by_peer = pinned_bytes_by_peer or {}
        lendable_bytes_after_drain = 0
        for lender in lenders:
            loan = min(max(0, unused_by_lender[lender.actor_id]), shortfall)
            if loan > 0:
                granted_bytes_by_lender[lender.actor_id] = loan
                shortfall -= loan
            if lender.actor_id not in stuck_peer_ids:
                lendable_bytes_after_drain += max(
                    0,
                    int(lender.object_store_budget)
                    - pinned_bytes_by_peer.get(lender.actor_id, 0)
                    - loan,
                )

        if shortfall > 0:
            if funding is HeadroomFunding.WITHIN_NODE_BUDGET:
                return 0
            if (
                funding is HeadroomFunding.WAIT_FOR_PEERS
                and lendable_bytes_after_drain >= shortfall
            ):
                return 0

        granted_bytes_unbacked = max(0, shortfall)
        grant = _HeadroomGrant(
            reason=reason,
            bytes_from_free_space=granted_bytes_from_free_space,
            bytes_by_lender=granted_bytes_by_lender,
            bytes_unbacked=granted_bytes_unbacked,
            num_outputs=num_outputs,
        )
        if grant.num_bytes == 0:
            return 0
        if granted_bytes_from_free_space:
            reserved = self.resource_bank.reserve_headroom(
                node_id=node_id, num_bytes=granted_bytes_from_free_space
            )
            # Sized from ``free_object_store_bytes`` above, in the same tick.
            assert reserved == granted_bytes_from_free_space, (
                reserved,
                granted_bytes_from_free_space,
            )
        for lender in lenders:
            loan = granted_bytes_by_lender.get(lender.actor_id, 0)
            lender.object_store_budget -= loan
            lender.lent_bytes += loan
            if loan:
                self._resync_actor(lender)
        state.object_store_budget += grant.num_bytes
        state.max_num_outputs += num_outputs
        state.grants.append(grant)
        self._grant_holder_ids.add(state.actor_id)
        self._resync_actor(state)
        if self._metrics is not None:
            self._metrics.record_headroom_grant(
                self._op_tag,
                reason.value,
                bytes_from_free_space=granted_bytes_from_free_space,
                bytes_by_lender=sum(granted_bytes_by_lender.values()),
                bytes_unbacked=granted_bytes_unbacked,
            )
        logger.debug(
            "%s: %s grant of %s (free space %s, lent %s, unbacked %s) to "
            "actor %s on %s; new limit %s / %s outputs",
            self._map_worker_cls_name,
            reason.value,
            memory_string(grant.num_bytes),
            memory_string(granted_bytes_from_free_space),
            memory_string(sum(granted_bytes_by_lender.values())),
            memory_string(granted_bytes_unbacked),
            actor_id,
            node_id,
            memory_string(state.object_store_budget),
            state.max_num_outputs,
        )
        return grant.num_bytes

    def release_output_headroom(
        self, actor_id: ActorId, *, reason_filter: Optional[HeadroomReason] = None
    ) -> None:
        """Give back ``actor_id``'s grants (only those for ``reason_filter``,
        if given): lower its caps, release the node reservation, and restore
        each lender that is still alive. Re-syncs the actor only if it gave a
        grant back."""
        state = self._running_state_by_id.get(actor_id)
        if state is None or not state.grants:
            return
        grants_to_keep = []
        for grant in state.grants:
            if reason_filter is not None and grant.reason is not reason_filter:
                grants_to_keep.append(grant)
                continue
            state.object_store_budget -= grant.num_bytes
            state.max_num_outputs -= grant.num_outputs
            self._return_grant(state.actor_location, grant)
        if len(grants_to_keep) == len(state.grants):
            return
        state.grants = grants_to_keep
        if not grants_to_keep:
            self._grant_holder_ids.discard(actor_id)
        self._resync_actor(state)

    def actor_node(self, actor_id: ActorId) -> Optional[NodeIdStr]:
        """Node of a running actor, or None if it was released."""
        state = self._running_state_by_id.get(actor_id)
        return None if state is None else state.actor_location

    def holds_headroom(self, actor_id: ActorId, reason: HeadroomReason) -> bool:
        state = self._running_state_by_id.get(actor_id)
        if state is None:
            return False
        return any(g.reason is reason for g in state.grants)

    def _orphan_loans(self, lender: _ExperimentalActorState) -> None:
        """Move what ``lender`` lent into its borrowers' orphaned bytes: it
        can't be repaid, and the borrowers' blocks may already be using it."""
        if lender.lent_bytes <= 0:
            return
        orphaned = 0
        for borrower in self._node_to_actor_states.get(
            lender.actor_location, {}
        ).values():
            for grant in borrower.grants:
                loan = grant.bytes_by_lender.pop(lender.actor_id, 0)
                grant.bytes_orphaned += loan
                orphaned += loan
        lender.lent_bytes = 0
        if orphaned and self._metrics is not None:
            self._metrics.record_loan_orphaned(self._op_tag, orphaned)

    def _adopt_orphaned_loans(self, state: _ExperimentalActorState) -> None:
        """Make a new actor the lender of its node's orphaned loans, lowering
        its budget by what it takes over, so the node's total stays what it
        was before the old lender left. It keeps room for one block (capped at
        its whole budget), so it can always make progress; what that leaves
        stays orphaned for the next arrival. Given back with the grant as
        usual."""
        floor = int(
            min(
                state.default_object_store_budget,
                self.block_bytes(state.default_object_store_budget),
            )
        )
        available = int(state.object_store_budget) - floor
        adopted = 0
        for borrower_id, borrower in sorted(
            self._node_to_actor_states.get(state.actor_location, {}).items()
        ):
            if available <= 0:
                break
            if borrower_id == state.actor_id:
                continue
            for grant in borrower.grants:
                take = min(grant.bytes_orphaned, available)
                if take <= 0:
                    continue
                grant.bytes_orphaned -= take
                grant.bytes_by_lender[state.actor_id] = (
                    grant.bytes_by_lender.get(state.actor_id, 0) + take
                )
                state.object_store_budget -= take
                state.lent_bytes += take
                available -= take
                adopted += take
        if adopted and self._metrics is not None:
            self._metrics.record_loan_adopted(self._op_tag, adopted)

    def _return_grant(self, node_id: NodeIdStr, grant: _HeadroomGrant) -> None:
        if grant.bytes_from_free_space:
            self.resource_bank.release_headroom(
                node_id=node_id, num_bytes=grant.bytes_from_free_space
            )
        for lender_id, loan in grant.bytes_by_lender.items():
            lender = self._running_state_by_id.get(lender_id)
            if lender is None:
                # Unreachable: a leaving lender's loans are orphaned
                # (``_orphan_loans``). Defensive only.
                continue
            lender.object_store_budget += loan
            lender.lent_bytes -= loan
            self._resync_actor(lender)

    def object_store_budget(self, actor_id: ActorId) -> float:
        state = self._running_state_by_id.get(actor_id)
        if state is None:
            # The actor was released (killed / died) while one of its data
            # tasks lingers; callers like the output-backpressure path may still
            # ask for its limit -- impose no constraint rather than KeyError.
            return float("inf")
        return state.object_store_budget

    def running_actor_ids(self) -> List[ActorId]:
        """Ray actor ids of running actors, draining ones included."""
        return [state.actor_id for state in self._running_actors.values()]

    def block_bytes(self, output_limit: float) -> float:
        """Expected size of one output block from an actor whose output
        budget is ``output_limit``.

        Blocks are cut at the operator's target block size, or at
        ``output_limit * BLOCK_SIZE_TO_OBJECT_STORE_BUDGET_RATIO`` if that is smaller
        and ``BUDGET_BASED_BLOCK_SIZING`` is on. With no known target, the
        budget-derived size is the best guess.
        """
        budget_based = output_limit * BLOCK_SIZE_TO_OBJECT_STORE_BUDGET_RATIO
        target = self._target_block_size_fn()
        if target is None:
            return budget_based
        if BUDGET_BASED_BLOCK_SIZING:
            return min(budget_based, target)
        return target

    def estimate_bytes_per_output(self, node_id: NodeIdStr) -> float | None:
        """Estimated bytes per output block for the actors on ``node_id``, or
        None if none of them has a finite object store budget.

        This is a prediction, not a measurement: the mean ``block_bytes`` over
        the node's actors. Budgets are derived per node (a CPU share of that
        node's object store), so the estimate is scoped to one node.
        """
        total: float = 0.0
        count: int = 0
        for state in self._node_to_actor_states.get(node_id, {}).values():
            limit = state.object_store_budget
            if not math.isfinite(limit):
                # Unbounded budget (explicit override, or a raised cap):
                # carries no block-size information, so skip it rather than
                # poison the mean.
                continue
            total += self.block_bytes(limit)
            count += 1
        if count == 0:
            return None
        return total / count

    def output_count_limit(self, actor_id: ActorId) -> float:
        state = self._running_state_by_id.get(actor_id)
        if state is None:
            return float("inf")
        return state.max_num_outputs


class _NodeAwareExperimentalActorPool(_ExperimentalActorPool):
    """An actor pool that drains actors off nodes that are going away. Ray
    reports a node as DRAINING once it is scheduled for removal -- for a spot
    instance, when the cloud provider issues the preemption notice. Actors
    there are put on the draining path (see
    ``_drain_actors_on_draining_nodes``), which both stops new task submissions
    to them and hands their work back before the node is reclaimed.

    The actor-only counterpart of ``_NodeAwareActorPool``.
    """

    _draining_nodes_snapshot: Dict[NodeIdStr, int] = {}

    def __init__(
        self,
        *args,
        get_draining_nodes: Callable[[], Dict[NodeIdStr, int]] = get_draining_nodes,
        **kwargs,
    ):
        """``get_draining_nodes`` defaults to the cached Ray internal; tests
        inject a fake instead of patching module globals."""
        super().__init__(*args, **kwargs)
        self._get_draining_nodes = get_draining_nodes

    @override
    def refresh_actor_state(self):
        self._draining_nodes_snapshot = self._get_draining_nodes()
        super().refresh_actor_state()
        # Runs after the parent pass so dead actors are already released.
        self._drain_actors_on_draining_nodes()

    @override
    def pending_to_running(self, ready_ref: ray.ObjectRef) -> Optional[ActorHandle]:
        actor = super().pending_to_running(ready_ref)
        if actor is None:
            return actor

        # The base class makes every newly ready actor schedulable. Actor-ready
        # callbacks are processed before dispatch, so without this an actor that
        # came up on a draining node takes tasks until the next refresh.
        state = self._running_actors[actor]
        if state.actor_location in self._get_draining_nodes():
            self.begin_draining(actor, reason=DrainReason.PREEMPTION)

        return actor

    def _drain_actors_on_draining_nodes(self) -> None:
        """Begin draining every actor on a draining node.

        Victims are marked non-reclaimable: their node is going away, so a later
        upscale must never reclaim them. Draining is one-way for the same reason
        -- if a drain were ever cancelled, the actor still dies and gets
        replaced elsewhere.

        NOTE: tearing a fully-drained actor down is driven by
        ``process_draining_actors``, which the operator runs each scheduling
        tick. Failing that, the actor simply stops taking work and is retired
        when the node takes it down.
        """
        if not self._draining_nodes_snapshot:
            return

        drained: Counter[NodeIdStr] = Counter()
        # Snapshot the items: begin_draining mutates pool state
        # (heaps, counters, actor status) as we go.
        for actor, state in list(self._running_actors.items()):
            if state.actor_location not in self._draining_nodes_snapshot:
                continue
            if state.status == ActorStatus.DRAINING:
                # Already draining (e.g. an ordinary downscale): the node is
                # going away, so a later upscale must never reclaim it here,
                # whatever started the drain.
                self._draining_actors[actor].reclaimable = False
                continue
            self.begin_draining(actor, reason=DrainReason.PREEMPTION)
            drained[state.actor_location] += 1

        if drained:
            logger.info(
                "Draining %d %s actor(s) off %d node(s) being taken down "
                "(e.g. spot preemption): %s",
                sum(drained.values()),
                self.map_worker_cls_name,
                len(drained),
                dict(drained),
            )
