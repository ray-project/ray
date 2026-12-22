"""The actor-only backend's ``ActorPoolMapOperator``.

``ExperimentalActorPoolMapOperator`` subclasses the base ``ActorPoolMapOperator``
through explicit seams and swaps its push-based dispatch for a pull-based
protocol:

- **Dispatch**: ``_maybe_dispatch_next_bundle`` only enqueues full bundles onto
  the operator's internal task-submission queue. The streaming executor drives
  submission through ``can_submit_task()`` / ``launch_task()``. Actor selection
  and per-actor input/output budgets live in ``_ExperimentalActorPool`` (see
  ``actor_pool.py``); the operator turns the output budgets into
  ``task_pull_request``s that bound how much generator output the executor may
  pull per actor.

- **Draining**: the pool owns the drain lifecycle; the operator keeps the
  output queue in sync (``_sync_draining_priorities`` prioritizes draining
  actors' blocks so the outputs the ResourceBank still counts against them are
  consumed sooner) and tags each queued output with its producing actor.

- **ResourceBank**: the operator reports task/output/consumption events into
  the per-execution ``ResourceBank`` and reads back live per-actor/per-node
  object-store usage to compute pull budgets. Operator and pool satisfy the
  bank's structural ``ActorPoolOperator`` / ``ActorPoolAccounting`` protocols.
"""

from __future__ import annotations

import functools
import inspect
import logging
import math
import time
import types
from collections import Counter, defaultdict
from dataclasses import dataclass
from typing import (
    TYPE_CHECKING,
    AbstractSet,
    Any,
    DefaultDict,
    Dict,
    List,
    NoReturn,
    Optional,
    Set,
    Tuple,
    cast,
)

from typing_extensions import override

if TYPE_CHECKING:
    from ray.data._internal.execution.lineage_tracker import (
        LineageTaskId,
        LineageTracker,
        ParentBlockOutput,
        ReconstructionPlanId,
    )
    from ray.types import ObjectRef as BlockRef
    from ray.util.placement_group import PlacementGroup

import ray
from ray._private.runtime_env.redaction import redact_runtime_env
from ray.actor import ActorHandle
from ray.data._internal.actor_autoscaler import AutoscalingActorPool
from ray.data._internal.actor_autoscaler.autoscaling_actor_pool import (
    AutoscalingActorConfig,
)
from ray.data._internal.compute import ActorPoolStrategy
from ray.data._internal.execution.block_ref_counter import BlockRefCounter
from ray.data._internal.execution.bundle_queue import BaseBundleQueue
from ray.data._internal.execution.execution_flags import (
    BLOCK_SIZE_TO_OUTPUT_BYTES_RATIO,
    BUDGET_BASED_BLOCK_SIZING,
    CORE_ACTOR_BACKPRESSURE_NUM_OBJECTS_PER_YIELD,
    PER_ACTOR_INPUT_BACKPRESSURE_LIMIT,
    PER_ACTOR_OUTPUT_BACKPRESSURE_LIMIT,
    PER_ACTOR_OUTPUT_BYTES_BACKPRESSURE_LIMIT,
    WITHHELD_DEADLOCK_WAIT_MAX_S,
)
from ray.data._internal.execution.interfaces import (
    ExecutionOptions,
    ExecutionResources,
    NodeIdStr,
    PhysicalOperator,
    RefBundle,
    TaskContext,
)
from ray.data._internal.execution.interfaces.common import (
    ActorId,
    ActorStatus,
    PlacementGroupIdStr,
)
from ray.data._internal.execution.interfaces.physical_operator import TaskPullRequest
from ray.data._internal.execution.interfaces.ref_bundle import BlockEntry, BlockSlice
from ray.data._internal.execution.interfaces.resource_request import (
    actor_resource_dict,
)
from ray.data._internal.execution.operators.actor_pool_map_operator import (
    ActorPoolMapOperator,
)
from ray.data._internal.execution.operators.map_operator import MapOperator
from ray.data._internal.execution.resource_bank import (
    ResourceBankBase,
    _prebuffer_blocks_from_object_cap,
)
from ray.data._internal.execution.util import (
    alive_input_indices,
    memory_string,
    merge_label_selector,
)
from ray.data._internal.experimental.execution.actor_only_op_metrics import (
    _ActorOnlyOpMetrics,
)
from ray.data._internal.experimental.execution.bundle_queue import (
    DrainingActorPriorityBundleQueue,
)
from ray.data._internal.experimental.execution.operators.actor_pool import (
    _ExperimentalActorPool,
    _NodeAwareExperimentalActorPool,
)
from ray.data._internal.experimental.execution.operators.actor_pool_models import (
    HeadroomFunding,
    HeadroomReason,
)
from ray.data._internal.experimental.execution.operators.placement_constraints import (
    PlacementConstraint,
)
from ray.data._internal.experimental.execution.withheld_deadlock import (
    ActorWaits,
    PlanWaits,
    WithheldDeadlock,
    find_withheld_deadlock,
)
from ray.data._internal.util import MiB
from ray.data.context import DataContext
from ray.data.exceptions import LineageReconstructionError
from ray.exceptions import (
    ActorUnavailableError,
    ActorUnschedulableError,
    RayActorError,
)
from ray.util.debug import log_once
from ray.util.scheduling_strategies import (
    NodeAffinitySchedulingStrategy,
    PlacementGroupSchedulingStrategy,
    SchedulingStrategyT,
)

if TYPE_CHECKING:
    from ray.data._internal.execution.lineage_tracker import (
        LineageTaskId,
        LineageTracker,
        ParentBlockOutput,
        ReconstructionPlanId,
    )
    from ray.types import ObjectRef as BlockRef

logger = logging.getLogger(__name__)

# Floor on how much ``relieve_backpressure_deadlock`` raises an actor's output-bytes cap
# per call, so a tiny mean block size still makes progress.
_MIN_BACKPRESSURE_DEADLOCK_GRANT_BYTES = MiB

# Scheduling strategies the base operator fills in from
# ``DataContext.scheduling_strategy``, not placement the user asked for. The
# default is "SPREAD" (deprecated in the actor-only backend -- Data manages
# scheduling internally). They are hints rather than pins, so
# ``_apply_default_remote_args`` drops them and the sizer places actors itself.
_IGNORED_SCHEDULING_STRATEGIES = frozenset({"DEFAULT", "SPREAD"})

# The node-id label Ray core stamps on every node; a label_selector on it is a
# node pin.
# pyrefly: ignore[missing-attribute]  # Cython module attribute.
_NODE_ID_LABEL_KEY: str = ray._raylet.RAY_NODE_ID_KEY


def _ref_hex(ref: BlockRef) -> str:
    # pyrefly: ignore[missing-attribute]  # ``ray.types`` alias lacks ``hex``.
    return ref.hex()


def _configure_map_worker_for_core_backpressure(
    map_worker_cls: type, data_context: DataContext
) -> type:
    """Configure a map-worker class for the grouped yields the actor-only
    backend's actor-wide generator cap counts against.

    Wraps ``submit`` with ``_num_objects_per_yield`` so the block and its
    metadata are reserved atomically against the actor-wide generator cap, and
    flips the context flag that makes ``yield_block_with_stats`` produce the
    matching grouped tuples on the worker.
    """
    if getattr(map_worker_cls.submit, "__ray_num_objects_per_yield__", None) == (
        CORE_ACTOR_BACKPRESSURE_NUM_OBJECTS_PER_YIELD
    ):
        data_context._use_grouped_streaming_generator_yields = True
        return map_worker_cls
    # Decorate a per-class copy of ``submit``: ``ray.method`` annotates the
    # function object in place, and the inherited attribute is the function
    # shared with ``_MapWorker`` -- mutating it would flip grouped yields on
    # for every operator in the process, including ones created with the
    # backend disabled.
    base_submit = map_worker_cls.submit
    submit_copy = types.FunctionType(
        base_submit.__code__,
        base_submit.__globals__,
        base_submit.__name__,
        base_submit.__defaults__,
        base_submit.__closure__,
    )
    functools.update_wrapper(submit_copy, base_submit)
    # ``update_wrapper`` records the original under ``__wrapped__``, and Ray's
    # actor-class introspection follows it (``inspect.unwrap``) when it reads
    # a method's ``@ray.method`` options -- it would find the base ``submit``
    # with no grouped-yield annotation, and the worker's grouped tuples would
    # then arrive as single objects. This copy IS the method; nothing to unwrap.
    del submit_copy.__wrapped__  # pyrefly: ignore[missing-attribute]
    submit_copy.__kwdefaults__ = base_submit.__kwdefaults__
    map_worker_cls.submit = ray.method(
        _num_objects_per_yield=CORE_ACTOR_BACKPRESSURE_NUM_OBJECTS_PER_YIELD,
    )(submit_copy)
    data_context._use_grouped_streaming_generator_yields = True
    return map_worker_cls


def _redact_remote_args(ray_remote_args: Optional[Dict[str, Any]]) -> Any:
    """Copy of ``ray_remote_args`` safe to put in an error message: the
    ``runtime_env`` values that can hold credentials (``env_vars``) are masked.
    The original is left untouched, since Ray launches actors from it."""
    if not ray_remote_args or "runtime_env" not in ray_remote_args:
        return ray_remote_args
    redacted = dict(ray_remote_args)
    redacted["runtime_env"] = redact_runtime_env(redacted["runtime_env"])
    return redacted


@dataclass(frozen=True)
class SlotUsage:
    """An operator's serving task slots right now, for the bottleneck
    observer. A slot is one of an actor's ``max_concurrency`` task seats.

    Each field without a prefix covers all serving actors; its ``obp_``
    counterpart covers the output-backpressured subset. ``*_slots`` counts
    seats, ``busy_*`` counts the seats holding a task. At the sample, the
    seats split into three disjoint groups::

        slots = obp_slots + non_obp_busy_slots + idle_slots

    The bottleneck observer integrates each group over an interval; see
    ``sizer/bottleneck_observer.md``.
    """

    # IDLE or ACTIVE actors; DRAINING / RESTARTING ones are not serving.
    serving_actors: int
    # serving_actors x slots per actor.
    slots: int
    # Time integral of ``slots`` since the pool was created (see
    # ``_ExperimentalActorPool.slot_seconds``).
    slot_seconds: float
    # Seats holding a task right now.
    busy_slots: int
    # Time integral of ``busy_slots`` since the pool was created (see
    # ``_ExperimentalActorPool.busy_slot_seconds``).
    busy_slot_seconds: float
    # Of ``slots``, those on output-backpressured actors.
    obp_slots: int
    # Of ``busy_slots``, those on output-backpressured actors.
    obp_busy_slots: int

    @property
    def non_obp_busy_slots(self) -> int:
        """Seats holding a task on actors not output-backpressured."""
        return self.busy_slots - self.obp_busy_slots

    @property
    def idle_slots(self) -> int:
        """Seats free to start a task: on actors not output-backpressured,
        and not holding one."""
        return self.slots - self.obp_slots - self.non_obp_busy_slots


class ExperimentalActorPoolMapOperator(ActorPoolMapOperator):
    """Actor-only-backend ``ActorPoolMapOperator``. See the module docstring
    for the dispatch model, per-actor budgets, and the drain lifecycle."""

    # Cadence of the ``wait_for_min_actors`` poll loop, and how often it logs
    # progress while actors are still coming up.

    def __init__(self, *args, **kwargs):
        # Bind against the superclass signature so these copies match what it
        # receives, whether the args are passed by keyword or by position.
        user_args = (
            inspect.signature(ActorPoolMapOperator.__init__)
            .bind(self, *args, **kwargs)
            .arguments
        )
        self._user_set_ray_remote_args: Dict[str, Any] = dict(
            user_args.get("ray_remote_args") or {}
        )
        self._user_set_ray_remote_args_fn = (
            user_args.get("ray_remote_args_fn") is not None
        )
        # Placement groups the ``ray_remote_args_fn`` created, one per actor.
        self._fn_placement_groups: Dict[PlacementGroupIdStr, "PlacementGroup"] = {}

        super().__init__(*args, **kwargs)
        # Whether an actor placement failed since the last
        # ``get_and_reset_placement_failed_flag`` call.
        self._placement_failed = False
        self._input_queue_bytes_by_node: DefaultDict[NodeIdStr, int] = defaultdict(int)
        # Set when the first bundle is queued for dispatch (the same point
        # ``on_start`` runs). Until then the sizer starts no actors for this op.
        self._first_bundle_queued: bool = False
        # Pool draining-generation last reconciled into the output queue's
        # prioritized set. -1 forces the first sync. See _sync_draining_priorities.
        self._last_synced_draining_generation: int = -1
        # Ray task ids by task index, for ResourceBank attribution.
        self._task_ray_id: Dict[int, ray.TaskID] = {}
        # Actor-only metrics, injected by the streaming executor (see
        # ``set_actor_only_metrics``); the operator runs without them.
        self._actor_only_metrics: Optional[_ActorOnlyOpMetrics] = None
        self._metrics_op_tag: Optional[str] = None
        # Withheld reconstruction output (ref hex) -> the actor it is charged
        # to, for the withheld-deadlock check.
        self._withheld_producer: Dict[str, ActorId] = {}
        # Task index -> ids of the inputs its retry reuses, which its abort
        # leaves charged (see ``withhold_inputs_for_retry``).
        self._inputs_reused_on_abort: Dict[int, AbstractSet[str]] = {}
        # Deadlocked actors waiting for node peers to free output budget, by
        # when each first waited (see ``relieve_withheld_deadlock``).
        self._withheld_wait_started: Dict[ActorId, float] = {}
        # Parsed once on first use: constraints are fixed for the op's lifetime.
        self._placement_constraint: Optional[PlacementConstraint] = None

    def set_actor_only_metrics(self, metrics: _ActorOnlyOpMetrics, op_tag: str) -> None:
        self._actor_only_metrics = metrics
        self._metrics_op_tag = op_tag
        self.actor_pool.set_metrics(metrics, op_tag)

    @property
    def actor_pool(self) -> _ExperimentalActorPool:
        assert isinstance(self._actor_pool, _ExperimentalActorPool)
        return self._actor_pool

    @property
    def resource_bank(self) -> ResourceBankBase:
        assert (
            self._resource_bank is not None
        ), "The streaming executor provides the ResourceBank via start()"
        return self._resource_bank

    def validate_ray_remote_args(
        self, fn_resolved_args: Optional[Dict[str, Any]] = None
    ) -> None:
        """Reject ``ray_remote_args`` the sizer cannot reason about.

        Checks the user's ``ray_remote_args`` by default, or ``fn_resolved_args``
        if given (the per-actor args a ``ray_remote_args_fn`` resolved to).

        The sizer owns actor placement and models capacity in cpu/gpu/memory
        only. ``num_cpus`` / ``num_gpus`` / ``memory`` and non-placement knobs
        (``max_task_retries``, ``runtime_env``, ...) are fine. Everything else
        is rejected up front, when the ``OperatorSizer`` is built, rather than
        silently mis-placed:

        - a non-zero ``max_restarts``: a dead actor is replaced by the sizer and
          its work is redone by Ray Data lineage recovery, never by a Ray core
          restart;

        - a ``scheduling_strategy`` other than ``NodeAffinitySchedulingStrategy``
          (how local-scheme reads pin to the driver; honored as a node pin) or
          ``PlacementGroupSchedulingStrategy`` (honored by capping the pool at
          the PG's bundle capacity and letting Ray core place into it);
        - ``placement_group_capture_child_tasks``: Data's internal tasks must
          not be captured into the user's placement group;
        - custom ``resources``: the capacity model does not track them;
        - ``max_concurrency`` below 1: Ray accepts 0, but sizing divides by it.

        A ``ray_remote_args_fn`` is allowed only if it assigns a placement
        group and nothing else (the vLLM "ray" backend does exactly this): a fn
        that pins placement or changes the resource footprint would break
        capacity accounting. Calling the fn here would mint a real placement
        group, so ``_merge_ray_remote_args`` validates its output per actor.
        """
        if fn_resolved_args is None:
            args = self._user_set_ray_remote_args
        else:
            args = fn_resolved_args
            strategy = args.get("scheduling_strategy")
            if not isinstance(strategy, PlacementGroupSchedulingStrategy):
                self._raise_unsupported(
                    "a ray_remote_args_fn that does not assign a placement group "
                    f"(resolved scheduling_strategy={strategy!r}); only a fn that "
                    "assigns a PlacementGroupSchedulingStrategy is supported"
                )
            for key in ("num_cpus", "num_gpus", "memory", "resources"):
                if args.get(key) != self._ray_remote_args.get(key):
                    self._raise_unsupported(
                        f"a ray_remote_args_fn that overrides {key!r} "
                        f"({self._ray_remote_args.get(key)!r} -> {args.get(key)!r}); "
                        "the fn may only assign a placement group, not change the "
                        "actor's resource footprint"
                    )
        strategy = args.get("scheduling_strategy")
        allowed_strategies = (
            NodeAffinitySchedulingStrategy,
            PlacementGroupSchedulingStrategy,
        )
        if isinstance(strategy, str):
            # Only the user sets a string here: ``read_api`` doesn't stamp the
            # default on reads under this backend. The sizer owns placement, so
            # reject it rather than ignore it.
            self._raise_unsupported(
                f"scheduling_strategy={strategy!r}; this backend supports "
                f"only a label_selector, a placement group, and "
                f"num_cpus / num_gpus / memory"
            )
        elif strategy is not None and not isinstance(strategy, allowed_strategies):
            self._raise_unsupported(
                "a custom scheduling_strategy (the sizer owns actor placement)"
            )
        if args.get("max_restarts", 0) != 0:
            self._raise_unsupported(
                f"max_restarts={args['max_restarts']!r} (actors are never "
                "restarted by Ray core: a dead actor is replaced and its work is "
                "redone by Ray Data lineage recovery)"
            )
        if args.get("placement_group_capture_child_tasks"):
            self._raise_unsupported(
                "placement_group_capture_child_tasks (Data's internal tasks must "
                "not be captured into the user's placement group)"
            )
        if args.get("resources"):
            self._raise_unsupported(
                "custom resources (the capacity model only tracks cpu/gpu/memory)"
            )
        # The merged args: max_concurrency can also come from
        # ActorPoolStrategy(max_concurrent_calls_per_actor=...).
        max_concurrency = self._ray_remote_args.get("max_concurrency")
        if max_concurrency is not None and max_concurrency < 1:
            raise ValueError(
                f"max_concurrency must be >= 1, got {max_concurrency} "
                f"(operator {self.name})"
            )

    def get_and_reset_placement_failed_flag(self) -> bool:
        """Whether an actor placement failed since the last call: the
        placement was rejected, or the actor was lost while starting.

        Reading clears it, so each failure is acted on once. The executor
        is the only caller: it refreshes the allocation before its next sizing
        decision.
        """
        failed, self._placement_failed = self._placement_failed, False
        return failed

    @override
    def _on_actor_init_death(self, error: Exception) -> None:
        """Charge the init-death budget for constructor/runtime-env failures.

        Rejected placements and actors lost while starting don't charge the
        budget. Both request a fresh allocation before the sizer retries,
        since the actor's node may be gone. The pool has already rolled back
        the failed pending actor's resource claims in every case.
        """
        if isinstance(error, ActorUnschedulableError):
            self._placement_failed = True
            logger.debug(
                f"{self.name}: actor placement failed; refreshing the allocation.",
                exc_info=error,
            )
            return
        if isinstance(error, RayActorError) and not error.actor_init_failed:
            # The node's death is one cause, but the error doesn't say which:
            # Python's ActorDiedError drops the NODE_DIED reason. Refreshing
            # costs one skipped sizing step, so refresh on any cause.
            # TODO(Justin): Refresh only on node death once ActorDiedError
            # exposes the reason.
            self._placement_failed = True
            logger.debug(
                f"{self.name}: an actor was lost while starting; refreshing the "
                "allocation before the sizer replaces it.",
                exc_info=error,
            )
            return
        super()._on_actor_init_death(error)

    @override
    def extra_resource_usage(self) -> ExecutionResources:
        """Always zero: Ray core never recreates these actors for lineage
        reconstruction (``max_restarts=0``)."""
        return ExecutionResources.zero()

    @override
    def _create_actor_pool(
        self, compute_strategy: ActorPoolStrategy
    ) -> "AutoscalingActorPool":
        config = self._create_actor_pool_config(compute_strategy)
        return _NodeAwareExperimentalActorPool(
            # The base operator annotates the readiness ref with the
            # ``ray.types`` alias, the pool interface with ``ray.ObjectRef``;
            # the same class at runtime.
            # pyrefly: ignore[bad-argument-type]
            create_actor_fn=self._start_actor,
            config=config,
            map_worker_cls_name=self._map_worker_cls_name,
            target_block_size_fn=self._target_block_size,
        )

    def _target_block_size(self) -> Optional[int]:
        """The block size tasks cut at unless their actor's budget lowers it:
        the operator's override, else the DataContext's (None: unchopped)."""
        return (
            self.target_max_block_size_override
            or self.data_context.target_max_block_size
        )

    def awaiting_first_input(self) -> bool:
        """Whether no bundle has been queued for dispatch yet.

        The sizer starts no actors for an op until then: there is nothing for
        them to run, and an ``on_start`` callback (e.g. Iceberg's
        ``on_write_start``) runs on that first bundle and must run before the
        first actor is created, since the actor ships the MapTransformer with
        the state ``on_start`` sets.
        """
        return not self._first_bundle_queued

    @override
    def start(
        self,
        options: ExecutionOptions,
        block_ref_counter: BlockRefCounter,
        lineage_tracker: Optional["LineageTracker"] = None,
        resource_bank: Optional[ResourceBankBase] = None,
    ) -> None:
        assert (
            resource_bank is not None
        ), "The streaming executor provides the ResourceBank via start()"
        if (
            BUDGET_BASED_BLOCK_SIZING
            and lineage_tracker is not None
            and log_once("actor_only_budget_block_sizing_with_lineage")
        ):
            logger.warning(
                "RAY_DATA_ACTOR_ONLY_BUDGET_BASED_BLOCK_SIZING is set while "
                "lineage reconstruction is enabled. A reconstructed task may "
                "cut its rows into different blocks than the original task, "
                "which can duplicate or drop rows during recovery. Unset it "
                "to keep block sizes stable across re-runs."
            )
        self.actor_pool.set_resource_bank(resource_bank)
        super().start(
            options, block_ref_counter, lineage_tracker, resource_bank=resource_bank
        )

    @override
    def _scale_to_initial_size(self) -> None:
        """No-op: initial sizing is the sizer's decision, made with
        constraint-aware placement rather than untargeted creation."""
        pass

    @override
    def _create_map_worker_cls(self, map_worker_cls_name: str) -> type:
        # Grouped block+metadata yields, reserved atomically against the
        # actor-wide generator cap this backend bounds output with.
        return _configure_map_worker_for_core_backpressure(
            super()._create_map_worker_cls(map_worker_cls_name), self.data_context
        )

    @override
    def _apply_default_actor_task_remote_args(
        self,
        ray_actor_task_remote_args: Optional[Dict[str, Any]],
        data_context: DataContext,
    ) -> Dict[str, Any]:
        ray_actor_task_remote_args = dict(ray_actor_task_remote_args or {})
        if not self._generator_backpressure_disabled:
            # The actor-wide cap (``_actor_generator_backpressure_num_objects``
            # on the actor) owns generator backpressure; the per-task budget is
            # disabled (-1) so it does not compete with the actor-wide waiter.
            # Set before the base defaults so they leave it alone.
            ray_actor_task_remote_args.setdefault(
                "_generator_backpressure_num_objects", -1
            )
        return super()._apply_default_actor_task_remote_args(
            ray_actor_task_remote_args, data_context
        )

    @override
    def _merge_ray_remote_args(
        self, scheduling_strategy: SchedulingStrategyT = None
    ) -> Dict[str, Any]:
        remote_args = super()._merge_ray_remote_args()
        if self._user_set_ray_remote_args_fn:
            self.validate_ray_remote_args(fn_resolved_args=remote_args)
            # Validation guarantees a PlacementGroupSchedulingStrategy here.
            pg = remote_args["scheduling_strategy"].placement_group
            self._fn_placement_groups[pg.id.hex()] = pg
        if scheduling_strategy is not None:
            # Placement-resolved creation supersedes the op's default
            # scheduling_strategy (a string). Self-placed (PG /
            # ray_remote_args_fn) ops are created untargeted, so the strategy
            # is None for them -- this never silently overrides genuine user
            # placement intent.
            remote_args["scheduling_strategy"] = scheduling_strategy
        return remote_args

    @override
    def get_resource_requests(self) -> List[Dict[str, float]]:
        """Report the shape of every actor in the pool, plus one for each
        actor the pool lacks of its min size.

        The sizer creates an actor only where the dataset's slice has room,
        and the cluster autoscaler only sees the shapes this method reports.
        Without the min-size shapes, an op whose actors fit no node in the
        slice, like a GPU op on a cluster with no GPU node yet, would never
        get a node.

        An op that launches no more tasks reports only its actors. So does an
        op in a placement group: the sizer creates its actors without
        checking room in the slice, and Ray's autoscaler sees a pending
        placement group directly.
        """
        requests = super().get_resource_requests()
        if (
            self.will_launch_no_more_tasks()
            or self.placement_constraint().is_pg_managed
        ):
            return requests
        missing = self.actor_pool.min_size() - self.actor_pool.total_size()
        if missing > 0:
            shape = actor_resource_dict(self._ray_remote_args)
            requests.extend(dict(shape) for _ in range(missing))
        return requests

    def fn_placement_groups(self) -> List["PlacementGroup"]:
        """Placement groups this op's ``ray_remote_args_fn`` created so far,
        one per actor it started. Empty without a fn."""
        return list(self._fn_placement_groups.values())

    def _raise_unsupported(self, reason: str) -> NoReturn:
        """Reject an operator configuration this backend cannot honor. Shared by
        the ray_remote_args_fn check here and the placement-constraint checks
        layered on in later PRs."""
        raise NotImplementedError(
            f"The Ray Data actor-only backend does not support {self.name}: "
            f"it specifies {reason}. Set only num_cpus / num_gpus / memory in "
            f"ray_remote_args, or disable the actor-only backend "
            f"(RAY_DATA_ACTOR_ONLY_BACKEND=0). "
            f"(ray_remote_args={_redact_remote_args(self._user_set_ray_remote_args)}, "
            f"ray_remote_args_fn={self._user_set_ray_remote_args_fn})"
        )

    # --- sizer surface --------------------------------------------------------
    # The OperatorSizer sizes this operator through the methods below; the
    # operator never resizes itself (see ``_scale_to_initial_size``).

    def _sync_draining_priorities(self) -> None:
        """Sync the output queue's prioritized set with the pool's draining
        set, so a draining actor's already-queued blocks are served first and
        it reaches "fully drained" (and is released) sooner.

        Newly-draining actors are prioritized (their queued blocks jump the
        line); reclaimed/released actors are deprioritized. The sync is skipped
        entirely unless the pool's draining set changed since the last call.
        """
        queue = self._output_queue
        generation = self.actor_pool.draining_generation
        if (
            isinstance(queue, DrainingActorPriorityBundleQueue)
            and generation != self._last_synced_draining_generation
        ):
            self._last_synced_draining_generation = generation
            draining = self.actor_pool.draining_actor_ids()
            prioritized = queue.priority_actors()
            # Only newly-draining actors trigger the O(queue) prioritize scan;
            # reclaimed/gone actors are dropped in O(1).
            for actor_id in draining - prioritized:
                queue.prioritize_actor(actor_id)
            for actor_id in prioritized - draining:
                queue.deprioritize_actor(actor_id)

    def placement_constraint(self) -> PlacementConstraint:
        """This op's scheduling constraints as a label_selector (+ optional
        placement group). A ``NodeAffinitySchedulingStrategy`` pin becomes a
        ``ray.io/node-id`` selector entry, so every consumer sees one shape.

        A static placement group reaches us either as the legacy
        ``placement_group`` remote arg or inside a
        ``PlacementGroupSchedulingStrategy``; both normalize to the same
        fields here.
        """
        if self._placement_constraint is not None:
            return self._placement_constraint
        merged = merge_label_selector(
            self._ray_remote_args, self.data_context.execution_options.label_selector
        )
        selector = dict(merged.get("label_selector") or {})
        strategy = self._ray_remote_args.get("scheduling_strategy")
        if isinstance(strategy, NodeAffinitySchedulingStrategy):
            selector[_NODE_ID_LABEL_KEY] = strategy.node_id

        pg = self._user_set_ray_remote_args.get("placement_group")
        bundle_index = self._user_set_ray_remote_args.get(
            "placement_group_bundle_index"
        )
        pg_strategy = self._user_set_ray_remote_args.get("scheduling_strategy")
        if pg is None and isinstance(pg_strategy, PlacementGroupSchedulingStrategy):
            pg = pg_strategy.placement_group
            bundle_index = pg_strategy.placement_group_bundle_index

        self._placement_constraint = PlacementConstraint(
            label_selector=selector or None,
            placement_group=pg,
            placement_group_bundle_index=bundle_index,
            mints_pg_per_actor=self._user_set_ray_remote_args_fn,
        )
        return self._placement_constraint

    @override
    def _create_output_queue(self, preserve_order: bool) -> BaseBundleQueue:
        # Serve a draining actor's outputs first so it can be released sooner.
        # ``preserve_order`` is not honored: the executor's topology validation
        # (``topology_validation``) rejects it right after the operators start,
        # i.e. after this call, so asserting on it here would pre-empt that
        # error with an AssertionError.
        return DrainingActorPriorityBundleQueue()

    @override
    def _output_add_kwargs(self, task_index: int) -> Dict[str, Any]:
        # Tag the bundle with its producing actor so the queue can serve
        # draining actors' outputs first.
        return {"key": self._actor_id_for_task(task_index)}

    @override
    def _on_output_withheld(
        self, task_index: int, output: RefBundle, displaced: Optional[RefBundle]
    ) -> None:
        """Charge a withheld reconstruction output to its producing actor like
        any pulled output, and mark it withheld so the escape hatch can tell it
        apart from output a consumer can drain. A displaced copy is dropped
        unless another plan still withholds it."""
        ray_task_id = self._task_ray_id[task_index]
        actor_id = self._actor_id_for_task(task_index)
        for entry in output.blocks:
            self.resource_bank.on_new_output(
                op=self, ref=entry.ref, bm=entry.metadata, task_id=ray_task_id
            )
            self.resource_bank.on_output_withheld(ref=entry.ref)
            self._withheld_producer[_ref_hex(entry.ref)] = actor_id
        self.actor_pool.on_output_budget_changed(actor_id)
        if displaced is not None and displaced is not output:
            self._drop_withheld_outputs([[displaced]])

    @override
    def _on_withheld_outputs_dropped(self, refs: List["BlockRef"]) -> None:
        for ref in refs:
            self.resource_bank.on_block_consumed(input_ref=ref)
            self._withheld_producer.pop(_ref_hex(ref), None)

    @override
    def _on_withheld_outputs_released(self, refs: List["BlockRef"]) -> None:
        # Still charged (the queued child input holds them), just no longer
        # withheld: the child's consumption uncharges them later.
        for ref in refs:
            self.resource_bank.on_output_released(ref=ref)
            self._withheld_producer.pop(_ref_hex(ref), None)

    @override
    def _enqueue_reconstruction_output(
        self, bundle: RefBundle, task_index: Optional[int]
    ):
        # A plan whose input set is not complete yet may still withhold the
        # same block; it stays withheld until that plan releases it too.
        still_withheld = {
            _ref_hex(ref)
            for held in self._iter_reconstruction_outputs()
            for ref in held.block_refs
        }
        for entry in bundle.blocks:
            if _ref_hex(entry.ref) in still_withheld:
                continue
            self.resource_bank.on_output_released(ref=entry.ref)
            self._withheld_producer.pop(_ref_hex(entry.ref), None)
        if task_index is None:
            assert self._output_queue is not None
            self._output_queue.add(bundle)
            self._metrics.on_output_queued(bundle)
            return
        super()._enqueue_reconstruction_output(bundle, task_index)

    @override
    def clear_internal_output_queue(self) -> None:
        # Withheld outputs are dropped with the queue; stop charging them.
        for bundle in self._iter_reconstruction_outputs():
            for entry in bundle.blocks:
                self.resource_bank.on_block_consumed(input_ref=entry.ref)
        self._withheld_producer.clear()
        super().clear_internal_output_queue()

    def _actor_id_for_task(self, task_index: int) -> ActorId:
        """The actor running ``task_index``, from the ResourceBank's task ->
        actor binding. Valid while the task is live: outputs are enqueued before
        the task's completion is processed, so the binding is always present
        here."""
        actor_id = self.resource_bank.get_actor_id_from_task_id(
            op=self, task_id=self._task_ray_id[task_index]
        )
        assert actor_id is not None, f"task {task_index} has no actor in the bank"
        return actor_id

    def input_queue_bytes_by_node(self) -> Dict[NodeIdStr, int]:
        """Bytes queued for dispatch, by the node that produced them. Nodes
        drop out once their queued bytes reach zero."""
        return dict(self._input_queue_bytes_by_node)

    def actor_counts_by_node(self) -> Dict[NodeIdStr, "Counter[ActorStatus]"]:
        """Breakdown of actor counts per node, pendings included (at their
        target node). Part of the ResourceBank's ``ActorPoolOperator``
        protocol."""
        counts = {
            node_id: Counter(status_counts)
            for node_id, status_counts in (
                self.actor_pool.running_actor_status_counts_by_node().items()
            )
        }
        for (
            node_id,
            pending_ids,
        ) in self.actor_pool.pending_ids_by_target_node().items():
            counts.setdefault(node_id, Counter())[ActorStatus.PENDING] += len(
                pending_ids
            )
        return counts

    @override
    def _maybe_dispatch_next_bundle(self) -> None:
        # Pull-based input protocol: instead of self-dispatching a task when a
        # full bundle is ready (the base push model), enqueue the bundle onto the
        # operator's internal task-submission queue. The scheduling loop later
        # pulls work from this queue via can_submit_task() / launch_task().
        if self._block_ref_bundler.peek_next() is not None:
            self._add_to_inner_bundle_queue()

    @override
    def has_next(self) -> bool:
        # Skip the base ActorPoolMapOperator layer (its has_next dispatches
        # queued bundles as a side effect -- the push model); go straight to
        # the generic operator implementation.
        return super(ActorPoolMapOperator, self).has_next()

    @override
    def all_inputs_done(self):
        self._block_ref_bundler.finalize()

        # Drain any remaining bundles into the internal task-submission queue.
        while self._block_ref_bundler.has_next():
            self._add_to_inner_bundle_queue()

        assert (
            self._block_ref_bundler.estimate_size_bytes() == 0
        ), f"Bundler in {self} must be empty (got {self._block_ref_bundler.num_blocks()} blocks)"

        # Skip the base ActorPoolMapOperator/MapOperator layers (min-actors
        # warning + bundler drain-dispatch -- the push model) and go straight
        # to the generic operator finalization.
        super(MapOperator, self).all_inputs_done()

    @override
    def _apply_default_remote_args(
        self, ray_remote_args: Dict[str, Any], data_context: DataContext
    ) -> Dict[str, Any]:
        strategy = (ray_remote_args or {}).get("scheduling_strategy")
        user_set_strategy = (
            strategy is not None and strategy not in _IGNORED_SCHEDULING_STRATEGIES
        )
        ray_remote_args = super()._apply_default_remote_args(
            ray_remote_args, data_context
        )
        # Ray core never restarts these actors: a dead actor is released, the
        # sizer places a replacement, and Ray Data lineage recovery redoes its
        # work. Core still retries tasks on a live actor (``retry_exceptions``),
        # which the base only enables when restarts are on.
        ray_remote_args["max_restarts"] = 0
        ray_remote_args.setdefault("max_task_retries", -1)
        if not user_set_strategy:
            # Placement is resolved per actor at creation time (NodeAffinity,
            # or an untargeted placement honoring a label_selector); drop the
            # base default strategy string.
            ray_remote_args.pop("scheduling_strategy", None)
        if (
            not self._generator_backpressure_disabled
            and "_actor_generator_backpressure_num_objects" not in ray_remote_args
        ):
            # The actor-wide generator cap is what bounds output on this
            # backend, so the buffer that sizes it must be a real block count.
            buffer = data_context._max_num_blocks_in_streaming_gen_buffer
            assert buffer is not None and buffer > 0, (
                "_max_num_blocks_in_streaming_gen_buffer must be a positive block "
                f"count on the actor-only backend, got {buffer!r}"
            )
            # Object count: one grouped yield emits block + metadata.
            ray_remote_args["_actor_generator_backpressure_num_objects"] = (
                CORE_ACTOR_BACKPRESSURE_NUM_OBJECTS_PER_YIELD * buffer
            )
        return ray_remote_args

    @override
    def _create_actor_pool_config(
        self, compute_strategy: ActorPoolStrategy
    ) -> "AutoscalingActorConfig":
        max_actor_concurrency = self._ray_remote_args.get("max_concurrency", 1)

        # Input admission is a per-actor cap on tasks in flight: the user's
        # strategy or DataContext value, else a small multiple of the actor's
        # concurrency so every slot stays pipelined.
        max_tasks_in_flight_per_actor: int = (
            compute_strategy.max_tasks_in_flight_per_actor
            or self.data_context.max_tasks_in_flight_per_actor
            or max_actor_concurrency * PER_ACTOR_INPUT_BACKPRESSURE_LIMIT
        )

        max_num_output_bytes_per_actor: Optional[int] = (
            compute_strategy.max_num_output_bytes_per_actor
            or PER_ACTOR_OUTPUT_BYTES_BACKPRESSURE_LIMIT
        )

        max_num_outputs_per_actor: Optional[int] = (
            compute_strategy.max_num_outputs_per_actor
            or PER_ACTOR_OUTPUT_BACKPRESSURE_LIMIT
        )
        # The block cap is always resolved (strategy value, else the flag
        # default): this backend bounds per-actor outstanding blocks to cap the
        # number of object refs on the head node. The bytes cap may stay None,
        # which the pool resolves per actor from its node's object store.
        assert max_num_outputs_per_actor is not None

        # The pull budget subtracts the prebuffer reserve from this cap once a
        # task starts, so a cap at or below it leaves zero; keep one block.
        min_num_outputs_per_actor = (
            _prebuffer_blocks_from_object_cap(
                raw=self._ray_remote_args.get(
                    "_actor_generator_backpressure_num_objects"
                )
            )
            + 1
        )
        if max_num_outputs_per_actor < min_num_outputs_per_actor:
            if log_once(f"actor_only_output_count_limit_clamped_{id(self)}"):
                logger.warning(
                    f"{self.name}: raising the per-actor output-block cap from "
                    f"{max_num_outputs_per_actor} to {min_num_outputs_per_actor}, "
                    "one above the generator's prebuffer reserve, so actors can "
                    "pull outputs. For a smaller cap, lower "
                    "DataContext._max_num_blocks_in_streaming_gen_buffer."
                )
            max_num_outputs_per_actor = min_num_outputs_per_actor

        per_actor_resource_usage = ExecutionResources(
            cpu=self._ray_remote_args.get("num_cpus"),
            gpu=self._ray_remote_args.get("num_gpus"),
            memory=self._ray_remote_args.get("memory"),
        )

        logger.info(
            "Actor pool backpressure limits for %s: max_actor_concurrency=%s "
            "max_tasks_in_flight_per_actor=%s "
            "max_num_output_bytes_per_actor=%s max_num_outputs_per_actor=%s",
            self.name,
            max_actor_concurrency,
            max_tasks_in_flight_per_actor,
            max_num_output_bytes_per_actor,
            max_num_outputs_per_actor,
        )

        config = AutoscalingActorConfig(
            min_size=compute_strategy.min_size,
            max_size=compute_strategy.max_size,
            initial_size=compute_strategy.initial_size,
            max_tasks_in_flight_per_actor=max_tasks_in_flight_per_actor,
            max_num_output_bytes_per_actor=max_num_output_bytes_per_actor,
            max_num_outputs_per_actor=max_num_outputs_per_actor,
            max_actor_concurrency=max_actor_concurrency,
            per_actor_resource_usage=per_actor_resource_usage,
        )
        return config

    def _add_to_inner_bundle_queue(self):
        # The ref bundler combines one or more `RefBundle`s into a new
        # `RefBundle`. To update metrics appropriately, we need to deque
        # original input bundles.
        (
            bundled_input,
            input_refs,
        ) = self._block_ref_bundler.get_next_with_original()

        for input_ref in input_refs:
            self._metrics.on_input_dequeued(input_ref, input_index=0)
        # A lineage reconstruction task goes ahead of normal input: a plan
        # withholds the outputs it has rebuilt until its last task runs, and
        # the operators holding them can't free that budget until then.
        self._bundle_queue.add(
            bundled_input, priority=bundled_input.reconstruction_stamp is not None
        )
        for (
            node_id,
            num_bytes,
        ) in bundled_input.get_preferred_object_locations_from_metadata().items():
            self._input_queue_bytes_by_node[node_id] += num_bytes
        self._metrics.on_input_queued(bundled_input, input_index=0)
        # Notify first input for deferred initialization (e.g., Iceberg schema
        # evolution).
        self._notify_first_input(bundled_input)
        self._first_bundle_queued = True

    def has_queued_bundle(self) -> bool:
        """Whether a bundle is ready to dispatch (it may still wait on an
        actor)."""
        return self._bundle_queue.peek_next() is not None

    def _pick_next_actor(self) -> Tuple[ActorHandle, RefBundle] | None:
        bundle = self._bundle_queue.peek_next()
        if bundle is None:
            return None

        if self._actor_locality_enabled is None:
            actor_locality_enabled = True
        else:
            actor_locality_enabled = self._actor_locality_enabled

        next_actor = self.actor_pool.select_actors(
            bundle=bundle, actor_locality_enabled=actor_locality_enabled
        )
        if next_actor is None:
            return None

        return next_actor, bundle

    def can_submit_task(self) -> bool:
        """Whether a queued bundle can be dispatched right now.

        Contract with the scheduling loop: returns True only when a subsequent
        ``launch_task()`` is guaranteed to submit a task.
        """
        return self._pick_next_actor() is not None

    @override
    def _create_task_context(
        self, actor: ActorHandle, inputs: Optional[RefBundle] = None
    ) -> TaskContext:
        """Build TaskContext, optionally sizing blocks from the actor's budget.

        Budget-based sizing is off unless ``BUDGET_BASED_BLOCK_SIZING`` is
        set: lineage reconstruction matches re-run outputs to delivered ones by
        position, so a re-run must cut blocks exactly like the original task,
        and the actor's budget can differ between the two runs.

        It is also skipped when the map transformer sizes by row count or has
        block shaping disabled (e.g. StreamingRepartition) -- those transforms
        reject ``target_max_block_size`` overrides.
        """
        can_override_block_size = False
        if BUDGET_BASED_BLOCK_SIZING:
            # Ops that size by rows / disable shaping cannot accept a bytes
            # override.
            last_transform = self.get_map_transformer().get_transform_fns()[-1]
            block_opt = last_transform.output_block_size_option
            can_override_block_size = block_opt is None or (
                not block_opt.disable_block_shaping
                and block_opt.target_num_rows_per_block is None
            )

        if not can_override_block_size:
            target_max_block_size = self.target_max_block_size_override
        else:
            target_max_block_size = self._target_block_size()
            # None means the user disabled chopping -- leave blocks whole.
            if target_max_block_size is not None:
                output_limit = self.actor_pool.output_bytes_limit(
                    self.actor_pool.get_actor_logical_id(actor)
                )
                assert math.isfinite(output_limit) and output_limit > 0
                target_max_block_size = min(
                    int(output_limit * BLOCK_SIZE_TO_OUTPUT_BYTES_RATIO),
                    target_max_block_size,
                )

        return TaskContext(
            task_idx=self._context_task_idx(inputs),
            op_name=self.name,
            target_max_block_size_override=target_max_block_size,
            rerun_policy=self._actor_rerun_policy(),
        )

    @override
    def launch_task(self):
        """Dispatch one task from the internal queue to a selected actor.

        The scheduling loop only calls this after ``can_submit_task()``
        returned True, so actor selection cannot come up empty here.
        """
        actor_bundle = self._pick_next_actor()
        assert actor_bundle is not None, "launch_task requires can_submit_task()"
        actor, bundle = actor_bundle
        actor_node_id = self.actor_pool.get_actor_location(actor)
        actor_logical_id = self.actor_pool.get_actor_logical_id(actor)

        self.resource_bank.maybe_register_actor(
            op=self,
            actor_id=actor_logical_id,
            node_id=actor_node_id,
        )

        self._dequeue_bundle_for_dispatch(bundle)
        self.actor_pool.on_task_submitted(actor, input_bundle=bundle)
        # _submit_data_task below assigns this task index, then increments.
        task_index = self._next_data_task_idx

        ctx = self._create_task_context(actor, bundle)
        gen = self._submit_to_actor(actor, bundle, ctx)

        self._submit_data_task(
            gen=gen,
            inputs=bundle,
            task_output_ready_callback=functools.partial(
                self._on_task_output_ready,
                task_index,
                ctx,
                actor,
                actor_logical_id,
            ),
            task_done_callback=functools.partial(
                self._on_task_done, actor_to_return=actor
            ),
        )
        data_task = self._data_tasks[task_index]
        ray_task_id = data_task.get_task_id()
        self._task_ray_id[task_index] = ray_task_id
        self.resource_bank.on_task_submitted(
            actor_id=actor_logical_id,
            task_id=ray_task_id,
            input_bms=list(bundle.metadata),
        )

        self._record_locality_metrics(
            bundle,
            actor_node_id,
            bundle.get_preferred_object_locations_from_metadata(),
        )

    def _dequeue_bundle_for_dispatch(self, bundle: RefBundle) -> None:
        """Remove a bundle from the internal queue and its per-node byte
        accounting, recording the dequeue in metrics."""
        self._bundle_queue.remove(bundle)
        for (
            node_id,
            num_bytes,
        ) in bundle.get_preferred_object_locations_from_metadata().items():
            remaining = self._input_queue_bytes_by_node[node_id] - num_bytes
            assert remaining >= 0, f"queued bytes for node={node_id} underflow"
            if remaining == 0:
                del self._input_queue_bytes_by_node[node_id]
            else:
                self._input_queue_bytes_by_node[node_id] = remaining
        self._metrics.on_input_dequeued(bundle, input_index=0)

    def _submit_to_actor(self, actor: ActorHandle, bundle: RefBundle, ctx: TaskContext):
        """Submit the map task for ``bundle`` to ``actor``; returns the
        streaming generator."""
        input_blocks = [entry.ref for entry in bundle.blocks]
        actor_task_args = dict(self._ray_actor_task_remote_args)
        extra_labels = actor_task_args.pop("_labels", None) or {}
        return actor.submit.options(
            num_returns="streaming",
            _labels={self._OPERATOR_ID_LABEL_KEY: self.id, **extra_labels},
            **actor_task_args,
        ).remote(
            self._data_context_ref,
            ctx,
            *input_blocks,
            slices=bundle.slices,
            **self.get_map_task_kwargs(),
        )

    def _on_task_output_ready(
        self,
        task_index: int,
        ctx: TaskContext,
        actor: ActorHandle,
        actor_logical_id: ActorId,
        output: RefBundle,
    ) -> None:
        """Per-output bookkeeping: bank registration and overshoot detection."""
        ray_task_id = self._task_ray_id.get(task_index)
        target_block_size = ctx.target_max_block_size_override
        output_bytes_limit = self.actor_pool.output_bytes_limit(
            actor_id=actor_logical_id
        )
        for entry in output.blocks:
            size_bytes = entry.metadata.size_bytes or 0
            if (
                target_block_size is not None
                and target_block_size > 0
                and size_bytes > 1.5 * target_block_size
            ):
                self._warn_block_size_overshoot(actor, size_bytes, target_block_size)
            self.resource_bank.on_new_output(
                op=self,
                ref=entry.ref,
                bm=entry.metadata,
                task_id=ray_task_id,
            )
            actor_live = self.resource_bank.live_object_store(actor_id=actor_logical_id)
            total_output_bytes = (
                actor_live.num_pulled_output_bytes
                + actor_live.num_prebuffered_output_bytes
            )
            if (
                math.isfinite(output_bytes_limit)
                and output_bytes_limit > 0
                and total_output_bytes > 1.5 * output_bytes_limit
            ):
                self._warn_output_limit_overshoot(
                    actor, total_output_bytes, output_bytes_limit
                )
        # The pulled output used up some of the actor's budget, which may make
        # it output-backpressured.
        self.actor_pool.on_output_budget_changed(actor_logical_id)

    def _warn_block_size_overshoot(
        self, actor: ActorHandle, size_bytes: int, target: int
    ) -> None:
        if (metrics := self._actor_only_metrics) is not None:
            assert self._metrics_op_tag is not None
            metrics.record_block_size_overshoot(self._metrics_op_tag)
        if log_once(f"actor_only_block_size_overshoot_{self.id}"):
            logger.warning(
                f"{self.name}: actor={actor} produced an "
                f"output of {memory_string(size_bytes)}, which is "
                f"more than 150% of its target block size "
                f"{memory_string(target)}. This warning "
                "is logged once per operator; see the "
                "data_actor_only_operator_output_overshoots metric "
                "for the full count."
            )

    def _warn_output_limit_overshoot(
        self, actor: ActorHandle, total_bytes: int, limit: float
    ) -> None:
        if (metrics := self._actor_only_metrics) is not None:
            assert self._metrics_op_tag is not None
            metrics.record_output_limit_overshoot(self._metrics_op_tag)
        if log_once(f"actor_only_output_bytes_overshoot_{self.id}"):
            logger.warning(
                f"{self.name}: actor={actor} has "
                f"{memory_string(total_bytes)} of outstanding "
                f"output, which is more than 150% of its output-bytes "
                f"limit {memory_string(limit)}. This "
                "warning is logged once per operator; see the "
                "data_actor_only_operator_output_overshoots metric "
                "for the full count."
            )

    def _on_task_done(
        self,
        inputs: RefBundle,
        task_index: int,
        exception: Optional[Exception],
        actor_to_return: ActorHandle,
    ) -> None:
        """Reverse the in-flight accounting a finished task held, and release
        the actor right away if the task failed because it died, so nothing
        else is dispatched to it before the next state refresh.

        The bank and pool calls are tolerant of an already-released actor (a
        forced shutdown, or an earlier failed task on the same dead actor,
        releases it before its other in-flight tasks finish).

        A dead actor is released before its in-flight count is reversed, so a
        draining actor that dies on its last task records the drain as
        interrupted, not completed."""
        ray_task_id = self._task_ray_id.pop(task_index)

        self.resource_bank.on_task_completed(op=self, task_id=ray_task_id)
        if isinstance(exception, LineageReconstructionError):
            # Reconstruction couldn't start and aborted the task with this
            # wrapper; the actor's death is the wrapped error.
            exception = exception.lost_error
        if isinstance(exception, RayActorError) and not isinstance(
            exception, ActorUnavailableError
        ):
            self.actor_pool.release_dead_actor(actor_to_return)
        self.actor_pool.on_task_completed(actor_to_return, input_bundle=inputs)
        # A task aborted for a retry that reuses some of its inputs leaves
        # them charged: the producer withholds them, or the queued retry
        # holds them.
        reused = self._inputs_reused_on_abort.pop(task_index, None)
        for entry in inputs.blocks:
            if not reused or _ref_hex(entry.ref) not in reused:
                self.resource_bank.on_block_consumed(input_ref=entry.ref)

    # --- Retrying a failed task on its surviving inputs ---
    #
    # When a task of this operator fails, lineage reconstruction asks this
    # operator, the consumer, for the inputs the task's retry may reuse, and
    # the producer which of them it can. The lineage tracker rebuilds only the
    # others, and the producer withholds the reused ones like re-produced
    # outputs, released with the rebuilt ones. The executor makes each call:
    #
    #   consumer.input_reuse_candidates
    #     '-> LineageTracker.ordered_parent_block_dependencies_if_reuse_allowed
    #                                               (one plan only?)
    #   producer.claim_reusable_inputs              (produced here, alive, and
    #                                                charged or adopted by an
    #                                                actor? adopts orphans)
    #   LineageTracker.register_task_failed(reused_inputs)
    #                                               (skips their parents)
    #   consumer.withhold_inputs_for_retry
    #     '-> producer.withhold_reused_inputs       (released at once, or
    #                                                with the last rebuilt one)

    def input_reuse_candidates(
        self, task_index: int
    ) -> Dict[ParentBlockOutput, RefBundle]:
        """The inputs of failed task ``task_index`` that its retry may reuse if
        they are still alive, in input order. Call before the task is aborted
        and its failure is registered with the lineage tracker.

        Args:
            task_index: The failed task.

        Returns:
            Each input, keyed by its parent block dependency, as a one-block
            bundle: the unit the producer withholds, as for a re-produced
            output. Empty unless the lineage tracker allows reuse. Which ones
            are still alive is for the producer to check (see
            ``claim_reusable_inputs``).
        """
        lineage_tracker = self._lineage_tracker
        assert lineage_tracker is not None
        data_task = self._data_tasks[task_index]
        # Only a lineage-tracked task is reconstructed.
        assert data_task.lineage_task_id is not None
        ordered_parent_block_dependencies = (
            lineage_tracker.ordered_parent_block_dependencies_if_reuse_allowed(
                data_task.lineage_task_id, data_task.reconstruction_plan_ids
            )
        )
        task_input = self._metrics.running_task_inputs(task_index)
        if (
            # None: reuse isn't allowed. Empty: a seed task, whose inputs come
            # from the source rather than from a task, so none can be reused.
            not ordered_parent_block_dependencies
            or task_input is None
        ):
            return {}
        # Every input block of a non-seed task has a producer task: lineage
        # reconstruction never splits a block across tasks.
        assert len(task_input.blocks) == len(ordered_parent_block_dependencies), (
            data_task.lineage_task_id,
            len(task_input.blocks),
            ordered_parent_block_dependencies,
        )
        slices = cast(Tuple[Optional[BlockSlice], ...], task_input.slices)
        return {
            parent_block_dependency: RefBundle(
                blocks=(entry,),
                owns_blocks=task_input.owns_blocks,
                schema=task_input.schema,
                slices=(block_slice,),
            )
            for parent_block_dependency, entry, block_slice in zip(
                ordered_parent_block_dependencies, task_input.blocks, slices
            )
        }

    def withhold_inputs_for_retry(
        self,
        task_index: int,
        reconstruction_plan_id: ReconstructionPlanId,
        reused_inputs: Dict[ParentBlockOutput, RefBundle],
    ) -> bool:
        """Hand failed task ``task_index``'s reused inputs to the producer,
        which withholds them for the task's retry. Call right before the task
        is aborted: the abort leaves them charged.

        Args:
            task_index: The failed task.
            reconstruction_plan_id: The plan that retries the task.
            reused_inputs: The inputs its retry reuses, from the producer's
                ``claim_reusable_inputs``.

        Returns:
            Whether the retry's input set is complete, so its retry is queued.
        """
        lineage_tracker = self._lineage_tracker
        assert lineage_tracker is not None
        lineage_task_id = self._data_tasks[task_index].lineage_task_id
        assert lineage_task_id is not None
        # Every input of the task, in its first attempt's order. The failure
        # registered all of them as owed to the plan.
        ordered_parent_block_dependencies = lineage_tracker.get_pending_children(
            next(iter(reused_inputs)).parent_lineage_task_id, reconstruction_plan_id
        )[lineage_task_id]
        self._inputs_reused_on_abort[task_index] = frozenset(
            _ref_hex(bundle.blocks[0].ref) for bundle in reused_inputs.values()
        )
        # A map operator has one input operator.
        (producer,) = self.input_dependencies
        assert isinstance(producer, ExperimentalActorPoolMapOperator)
        return producer.withhold_reused_inputs(
            reconstruction_plan_id,
            lineage_task_id,
            ordered_parent_block_dependencies,
            reused_inputs,
        )

    def claim_reusable_inputs(
        self,
        candidates: Dict[ParentBlockOutput, RefBundle],
        error: Exception,
    ) -> Dict[ParentBlockOutput, RefBundle]:
        """Pick which of a downstream task's reuse candidates its retry can
        reuse, in input order, after the task failed with ``error``, and keep
        each one charged to an actor of this operator.

        An input is reused if this operator produced it, it is alive (see
        ``alive_input_indices``), and an actor of this operator stays charged
        for it until the retry takes it, so its bytes stay accounted for (see
        ``_actors_to_charge``). Nothing is reused unless this operator produced
        every candidate. A reused input the bank still charges stays charged
        to its actor. An orphan is adopted here by the actor picked for it, so
        ``withhold_reused_inputs`` finds every reused input charged.

        If lineage reconstruction then can't start, the failed task's abort
        reports every input consumed, which releases the adopted ones too.

        Args:
            candidates: The failed task's ``input_reuse_candidates``.
            error: The task's error.

        Returns:
            The reusable candidates.
        """
        if not all(
            self.owns_data_task(parent_block_dependency.parent_lineage_task_id)
            for parent_block_dependency in candidates
        ):
            return {}
        ordered_parent_block_dependencies = list(candidates)
        entries = [
            candidates[parent_block_dependency].blocks[0]
            for parent_block_dependency in ordered_parent_block_dependencies
        ]
        alive = alive_input_indices(entries, error)
        if not alive:
            return {}
        # A consumer that took a same-node input reported it consumed, which
        # the bank applies later. Apply it now, so an input it stops charging
        # is seen as the orphan it is, not as charged to its producer.
        self.resource_bank.drain_consumed_blocks()
        actors = self._actors_to_charge([entries[index] for index in alive])
        claimed: Dict[ParentBlockOutput, RefBundle] = {}
        adopters: Set[ActorId] = set()
        for index, actor_id in zip(alive, actors):
            if actor_id is None:
                continue
            entry = entries[index]
            if self.resource_bank.producer_actor_id(ref=entry.ref) is None:
                self.resource_bank.adopt_orphan_block(
                    ref=entry.ref, bm=entry.metadata, actor_id=actor_id
                )
                adopters.add(actor_id)
            parent_block_dependency = ordered_parent_block_dependencies[index]
            claimed[parent_block_dependency] = candidates[parent_block_dependency]
        for actor_id in adopters:
            self.actor_pool.on_output_budget_changed(actor_id)
        return claimed

    def _actors_to_charge(self, entries: List[BlockEntry]) -> List[Optional[ActorId]]:
        """For each live block, the actor of this operator that stays charged
        for it until a downstream task's retry takes it, or None:

        - the actor the bank still charges for it, if alive (a cross-node
          input stays charged to its producer until the task is done), or
        - for an orphan (a same-node input stops being charged when the task
          takes it), the serving actor on its node with the most output
          budget left, which adopts it.

        An adopted block counts against the actor's output budget until the
        retry takes it, so an actor adopts only while it can still pull one
        more block afterwards. Earlier orphans count against the budget of the
        actor that adopts them. No budget is granted for adoption.
        """
        assigned_bytes: Counter = Counter()
        assigned_blocks: Counter = Counter()
        actors: List[Optional[ActorId]] = []
        for entry in entries:
            charged_to = self.resource_bank.producer_actor_id(ref=entry.ref)
            if charged_to is not None:
                actors.append(
                    charged_to if self.actor_pool.has_actor(charged_to) else None
                )
                continue
            node_id = entry.metadata.node_id
            size_bytes = entry.metadata.size_bytes or 0
            bytes_left: Dict[ActorId, float] = {}
            for actor_id in (
                self.actor_pool.serving_actor_ids_on_node(node_id) if node_id else []
            ):
                if not self.resource_bank.can_charge_actor(actor_id=actor_id):
                    continue
                budget = self.actor_pool.output_pull_budget(actor_id)
                remaining_bytes = (
                    budget.bytes_to_read - assigned_bytes[actor_id] - size_bytes
                )
                remaining_blocks = budget.blocks_to_read - assigned_blocks[actor_id] - 1
                if remaining_bytes > 0 and remaining_blocks > 0:
                    bytes_left[actor_id] = remaining_bytes
            adopter = (
                max(bytes_left, key=lambda actor_id: bytes_left[actor_id])
                if bytes_left
                else None
            )
            if adopter is not None:
                assigned_bytes[adopter] += size_bytes
                assigned_blocks[adopter] += 1
            actors.append(adopter)
        return actors

    def withhold_reused_inputs(
        self,
        reconstruction_plan_id: ReconstructionPlanId,
        child_task_id: LineageTaskId,
        child_ordered_parent_block_dependencies: List[ParentBlockOutput],
        reused_inputs: Dict[ParentBlockOutput, RefBundle],
    ) -> bool:
        """Withhold a failed child task's reused inputs for its retry under
        ``reconstruction_plan_id``, as if this operator had re-produced them,
        and release the child's input set if that completes it.

        ``claim_reusable_inputs`` left each block charged to an actor of this
        operator. Each block is marked withheld and attributed to that actor,
        like an output withheld while a re-run streams, so the
        withheld-deadlock check sees it. The block was counted when it was
        made, so there is no new output sample.

        Args:
            reconstruction_plan_id: The plan that retries the child.
            child_task_id: The lineage task ID of the failed child task.
            child_ordered_parent_block_dependencies: Every input of the child,
                in its first attempt's order.
            reused_inputs: The inputs its retry reuses, from
                ``claim_reusable_inputs``, each as a one-block bundle.

        Returns:
            Whether the child's input set was released: at once if every input
            is reused, otherwise the last rebuilt input releases it.
        """
        actors: Set[ActorId] = set()
        for parent_block_dependency, bundle in reused_inputs.items():
            (entry,) = bundle.blocks
            actor_id = self.resource_bank.producer_actor_id(ref=entry.ref)
            assert actor_id is not None, (parent_block_dependency, entry.ref)
            actors.add(actor_id)
            self.resource_bank.on_output_withheld(ref=entry.ref)
            self._withheld_producer[_ref_hex(entry.ref)] = actor_id
            displaced = self._store_withheld_output(
                reconstruction_plan_id, parent_block_dependency, bundle
            )
            assert displaced is None, parent_block_dependency
        for actor_id in actors:
            self.actor_pool.on_output_budget_changed(actor_id)

        return self._release_child_if_ready(
            child_task_id,
            child_ordered_parent_block_dependencies,
            [reconstruction_plan_id],
            parent_task_index=None,
        )

    def max_output_bytes_for_actor(self, actor_id: ActorId) -> float:
        """The (soft) maximum number of bytes that we can pull for this actor.
        Actors can handle multiple tasks, so we apply the limit at a per-actor
        level. It's a soft maximum because we cannot be precise in how many
        bytes an actor can produce."""
        return self.actor_pool.output_bytes_limit(actor_id=actor_id)

    def max_outputs_for_actor(self, actor_id: ActorId) -> float:
        """The (hard) maximum number of outputs that we can pull for this actor.
        Actors can handle multiple tasks, so we apply the limit at a per-actor
        level. It's a hard maximum because ray core provides a way to pull by #
        of blocks."""
        return self.actor_pool.output_count_limit(actor_id=actor_id)

    @override
    def refresh_state(self):
        """Updates internal state. The pool refresh releases dead actors and
        tears down fully-drained ones (and, on a node-aware pool, starts
        draining actors on draining nodes); priorities are synced afterwards
        so the output queue serves the draining set as of this refresh."""
        result = super().refresh_state()
        self._sync_draining_priorities()
        return result

    def relieve_backpressure_deadlock(self) -> bool:
        """In the scenario that
            - the upstream operator cannot produce more outputs (output
              backpressured), and
            - the downstream operator cannot launch a task due to some
              requirement (like batch_size),
        we increase the output limit for an actor whose node has the most
        free object store, by one block. The bytes come from that node's free
        store (reserved) or, if it has none, from other actors on the node
        (see ``grant_output_headroom``). Returns whether anything was granted.
        """

        # Prefer nodes that currently host in-flight work: upgrading an idle
        # node's caps does not relieve the backpressured producer.
        pool_nodes = self.actor_pool.active_nodes()
        if not pool_nodes:
            return False

        best_node = max(
            pool_nodes,
            key=lambda node_id: self.resource_bank.free_object_store_bytes(
                node_id=node_id
            ),
        )
        delta_bytes = max(
            _MIN_BACKPRESSURE_DEADLOCK_GRANT_BYTES,
            int(
                math.ceil(
                    self.resource_bank.bytes_per_output_estimate(
                        op=self, node_id=best_node
                    )
                )
            ),
        )
        granted = self.actor_pool.grant_backpressure_deadlock_headroom(
            node_id=best_node,
            delta_bytes=delta_bytes,
            delta_outputs=1,
        )
        if granted and (metrics := self._actor_only_metrics) is not None:
            assert self._metrics_op_tag is not None
            metrics.record_backpressure_deadlock_grant(self._metrics_op_tag)
        return granted

    def _is_stuck_on_withheld(self, actor_id: ActorId) -> bool:
        """Whether ``actor_id``'s pull budget is exhausted and stays so after
        all its drainable outputs are consumed: what is left (withheld plus
        prebuffered) fills its whole cap."""
        budget = self.actor_pool.output_pull_budget(actor_id)
        if budget.bytes_to_read > 0 and budget.blocks_to_read > 0:
            return False
        live = self.resource_bank.live_object_store(actor_id=actor_id)
        if live.num_withheld_output_blocks == 0:
            return False
        return (
            self.max_output_bytes_for_actor(actor_id=actor_id)
            - live.num_withheld_output_bytes
            - live.num_prebuffered_output_bytes
            <= 0
            or self.max_outputs_for_actor(actor_id=actor_id)
            - live.num_withheld_output_blocks
            - live.num_prebuffered_output_blocks
            <= 0
        )

    def withheld_deadlock(self) -> WithheldDeadlock:
        """The actors deadlocked on withheld reconstruction outputs, and
        whom to unblock (see ``find_withheld_deadlock``)."""
        if not any(self._reconstruction_outputs.values()):
            return WithheldDeadlock()
        withheld_plans: DefaultDict[ActorId, Set[ReconstructionPlanId]] = defaultdict(
            set
        )
        for plan_id, held in self._reconstruction_outputs.items():
            for bundle in held.values():
                for entry in bundle.blocks:
                    # Every withheld block has a producer: recorded in
                    # ``_on_output_withheld`` when the block is withheld, and
                    # dropped when the block is released.
                    producer = self._withheld_producer[_ref_hex(entry.ref)]
                    withheld_plans[producer].add(plan_id)

        tasks_in_flight: Counter = Counter()
        running_by_plan: DefaultDict[ReconstructionPlanId, Set[ActorId]] = defaultdict(
            set
        )
        running_lineage_ids: DefaultDict[
            ReconstructionPlanId, Set[LineageTaskId]
        ] = defaultdict(set)
        for task_index, task in self._data_tasks.items():
            actor_id = self.resource_bank.get_actor_id_from_task_id(
                op=self, task_id=self._task_ray_id.get(task_index)
            )
            if actor_id is None:
                continue
            tasks_in_flight[actor_id] += 1
            for plan_id in task.reconstruction_plan_ids:
                running_by_plan[plan_id].add(actor_id)
                if task.lineage_task_id is not None:
                    running_lineage_ids[plan_id].add(task.lineage_task_id)

        actors = [
            ActorWaits(
                actor_id=actor_id,
                stuck=self._is_stuck_on_withheld(actor_id),
                withheld_plans=frozenset(withheld_plans.get(actor_id, ())),
                num_tasks_in_flight=tasks_in_flight[actor_id],
            )
            for actor_id in self.actor_pool.running_actor_ids()
        ]
        plans = [
            PlanWaits(
                plan_id=plan_id,
                running_actor_ids=frozenset(running_by_plan.get(plan_id, ())),
                has_unstarted_tasks=bool(
                    self._missing_parent_tasks(plan_id, held)
                    - running_lineage_ids.get(plan_id, set())
                ),
            )
            for plan_id, held in self._reconstruction_outputs.items()
            if held
        ]
        return find_withheld_deadlock(
            actors,
            plans,
            has_free_task_slot=self.actor_pool.select_actors() is not None,
        )

    def _missing_parent_tasks(
        self, plan_id: ReconstructionPlanId, held: Dict[ParentBlockOutput, RefBundle]
    ) -> Set[LineageTaskId]:
        """Lineage ids of this operator's tasks whose outputs ``plan_id``'s
        pending children still need."""
        lineage_tracker = self._lineage_tracker
        if lineage_tracker is None:
            return set()
        missing: Set[LineageTaskId] = set()
        for parent_id in {slot.parent_lineage_task_id for slot in held}:
            children = lineage_tracker.get_pending_children(parent_id, plan_id)
            for slots in children.values():
                missing.update(
                    slot.parent_lineage_task_id for slot in slots if slot not in held
                )
        return missing

    def _withheld_bytes_by_producer(
        self, plan_ids: AbstractSet[str]
    ) -> Dict[ActorId, int]:
        """Bytes each actor holds withheld for ``plan_ids``. A block withheld
        under several of them counts once."""
        seen: Set[str] = set()
        bytes_by_producer: DefaultDict[ActorId, int] = defaultdict(int)
        for plan_id in plan_ids:
            for bundle in self._reconstruction_outputs.get(plan_id, {}).values():
                for entry in bundle.blocks:
                    key = _ref_hex(entry.ref)
                    producer = self._withheld_producer.get(key)
                    if producer is None or key in seen:
                        continue
                    seen.add(key)
                    bytes_by_producer[producer] += entry.metadata.size_bytes or 0
        return dict(bytes_by_producer)

    def _release_stale_withheld_grants(self) -> None:
        """Give back withheld-deadlock grants whose actor no longer holds
        withheld outputs."""
        for actor_id in self.actor_pool.running_actor_ids():
            if not self.actor_pool.holds_headroom(
                actor_id, HeadroomReason.WITHHELD_DEADLOCK
            ):
                continue
            live = self.resource_bank.live_object_store(actor_id=actor_id)
            if live.num_withheld_output_blocks == 0:
                self.actor_pool.release_output_headroom(
                    actor_id, reason_filter=HeadroomReason.WITHHELD_DEADLOCK
                )

    def _grant_withheld_headroom(
        self,
        actor_id: ActorId,
        *,
        funding: HeadroomFunding,
        deadlock: WithheldDeadlock,
        pinned_bytes_by_peer: Dict[ActorId, int],
    ) -> int:
        """Ask the pool for room for one more block past what ``actor_id``
        can't drain. Returns the bytes granted."""
        node_id = self.actor_pool.actor_node(actor_id)
        assert node_id is not None
        live = self.resource_bank.live_object_store(actor_id=actor_id)
        stuck_bytes = (
            live.num_withheld_output_bytes
            + live.num_prebuffered_output_bytes
            - self.max_output_bytes_for_actor(actor_id=actor_id)
        )
        stuck_blocks = (
            live.num_withheld_output_blocks
            + live.num_prebuffered_output_blocks
            - self.max_outputs_for_actor(actor_id=actor_id)
        )
        return self.actor_pool.grant_output_headroom(
            actor_id,
            reason=HeadroomReason.WITHHELD_DEADLOCK,
            num_bytes=int(
                math.ceil(
                    max(0.0, stuck_bytes)
                    + self.resource_bank.bytes_per_output_estimate(
                        op=self, node_id=node_id
                    )
                )
            ),
            num_outputs=max(0.0, stuck_blocks) + 1,
            funding=funding,
            stuck_peer_ids=deadlock.deadlocked,
            pinned_bytes_by_peer=pinned_bytes_by_peer,
        )

    def relieve_withheld_deadlock(self) -> bool:
        """Give back withheld-output grants whose actor no longer holds
        withheld outputs, then, if actors are deadlocked on withheld outputs,
        give one target room for one more block past what it can't drain.

        Two rounds, one grant per pass. First, any target whose grant fits
        within the node's budget (free store plus peers' unused budget): a
        cheap grant can complete a plan and unpin a peer's bytes for the next
        pass, so it goes before anyone oversubscribes. Otherwise, in rank order, a target is granted
        unbacked bytes only once its node peers can't free the rest by
        draining, or it has waited ``WITHHELD_DEADLOCK_WAIT_MAX_S`` for them
        to. Returns whether anything was granted.
        """
        self._release_stale_withheld_grants()
        deadlock = self.withheld_deadlock()
        # A wait clock runs only while its actor stays deadlocked.
        for actor_id in list(self._withheld_wait_started):
            if actor_id not in deadlock.deadlocked:
                del self._withheld_wait_started[actor_id]
        if not deadlock.targets:
            return False
        pinned_bytes_by_peer = self._withheld_bytes_by_producer(deadlock.stalled_plans)
        now = time.perf_counter()
        metrics = self._actor_only_metrics
        for within_node_budget in (True, False):
            for actor_id in deadlock.targets:
                waited_s = 0.0
                if within_node_budget:
                    funding = HeadroomFunding.WITHIN_NODE_BUDGET
                else:
                    started = self._withheld_wait_started.setdefault(actor_id, now)
                    waited_s = now - started
                    funding = (
                        HeadroomFunding.IMMEDIATE
                        if waited_s >= WITHHELD_DEADLOCK_WAIT_MAX_S
                        else HeadroomFunding.WAIT_FOR_PEERS
                    )
                granted = self._grant_withheld_headroom(
                    actor_id,
                    funding=funding,
                    deadlock=deadlock,
                    pinned_bytes_by_peer=pinned_bytes_by_peer,
                )
                if granted <= 0:
                    if (
                        funding is HeadroomFunding.WAIT_FOR_PEERS
                        and metrics is not None
                    ):
                        assert self._metrics_op_tag is not None
                        metrics.record_withheld_deadlock_wait(self._metrics_op_tag)
                    continue
                self._withheld_wait_started.pop(actor_id, None)
                if metrics is not None:
                    assert self._metrics_op_tag is not None
                    metrics.record_withheld_deadlock_grant(self._metrics_op_tag)
                logger.info(
                    "%s: %d actor(s) deadlocked on withheld reconstruction "
                    "outputs; granted actor %s %s (%s%s).",
                    self.name,
                    len(deadlock.deadlocked),
                    actor_id,
                    memory_string(granted),
                    funding.value,
                    f" after waiting {waited_s:.0f}s for its node peers"
                    if funding is HeadroomFunding.IMMEDIATE
                    else "",
                )
                # One grant per pass; the next pass re-checks.
                return True
        return False

    def task_pull_request(self, task_idx: int) -> TaskPullRequest:
        """Return how many bytes to pull from streaming generators."""
        ray_task_id = self._task_ray_id.get(task_idx)
        actor_id = self.resource_bank.get_actor_id_from_task_id(
            op=self, task_id=ray_task_id
        )
        assert actor_id is not None
        # NOTE: the bytes_to_read are a soft upper bound, because we can't
        # read the exact bytes from a streaming generator.
        return self.actor_pool.output_pull_budget(actor_id)

    def remaining_pull_bytes(self) -> float:
        """Bytes still pullable across this op's actors: the sum of their
        remaining per-actor pull budgets."""
        return sum(
            self.actor_pool.output_pull_budget(actor_id).bytes_to_read
            for actor_id in self.actor_pool.running_actor_ids()
        )

    @override
    def backpressure_progress_str(self) -> str:
        """Report the share of actors actually blocked on output.

        The base class reports output backpressure as the policy name that
        tripped, which is a boolean: it says a pull budget somewhere is
        exhausted, not how much of the pool that costs. For an actor pool the
        actionable quantity is what fraction of serving actors had a ready
        output they could not pull, so that replaces the ``outputs(...)`` tag
        here.

        This is the raw per-iteration observation, so expect it to move between
        progress-bar refreshes.
        """
        parts = []
        blocked = self.actor_pool.num_output_backpressured_actors()
        if blocked > 0:
            parts.append(f"blocked={blocked}/{self.actor_pool.total_size()}")
        if not parts:
            return ""
        return f"[{', '.join(parts)}]"

    def all_active_actors_output_backpressured(self) -> bool:
        """Whether every actor with tasks in flight has used up its output pull
        budget, so none of the op's running tasks can hand off output until
        some is consumed. This triggers the output-deadlock escape hatch.

        ``_ExperimentalActorPool.is_output_backpressured`` answers for one
        actor, idle or not; this answers for the op's in-flight work.
        """
        if not self._data_tasks:
            return False
        pool = self.actor_pool
        # Count ACTIVE actors (tasks in flight, DRAINING ones included), not
        # all serving actors: this is the deadlock hatch's trigger, which asks
        # whether every task in flight is blocked on output budget. All tasks on
        # an actor share its budget, so that is every active actor being
        # output-backpressured. At the pipeline tail a couple of blocked actors
        # sit beside idle ones with no input; counting the idle ones would
        # disable the hatch at exactly the state it exists for.
        active = pool.num_active_actors()
        return active > 0 and pool.num_output_backpressured_active_actors() == active

    def slot_usage(self) -> SlotUsage:
        """Serving task slots, split for the bottleneck observer, from one
        scan. Busy time and capacity come from the pool's event-driven
        integrals, so tasks shorter than a sizer tick and actors that join or
        leave mid-tick still count; output backpressure is sampled here, since
        it changes on output pulls the pool does not see.

        Output backpressure here leaves out outputs that lineage
        reconstruction withholds: they wait for the plan's other tasks, not
        for this op's consumers, so holding the op's size doesn't free them.
        Task dispatch still counts them.
        """
        conc = self.actor_pool.slots_per_actor()
        serving = busy = obp_actors = obp_busy = 0
        for states in self.actor_pool.alive_actor_states_by_node().values():
            for actor_id, state in states.items():
                if state.status not in (ActorStatus.IDLE, ActorStatus.ACTIVE):
                    continue
                serving += 1
                held = min(conc, state.num_tasks_in_flight)
                busy += held
                if self.actor_pool.is_output_backpressured(
                    actor_id, count_withheld=False
                ):
                    obp_actors += 1
                    obp_busy += held
        return SlotUsage(
            serving_actors=serving,
            slots=serving * conc,
            slot_seconds=self.actor_pool.slot_seconds(),
            busy_slots=busy,
            busy_slot_seconds=self.actor_pool.busy_slot_seconds(),
            obp_slots=obp_actors * conc,
            obp_busy_slots=obp_busy,
        )

    def has_enough_budget_for_prebuffered_outputs(self) -> bool:
        """With low object store, the operator may not have enough budget
        for prebuffered outputs. Returns True if at least one actor with tasks
        in flight has more budget than its prebuffered outputs; False if every
        working actor is stalled on them.

        Only working actors count: an idle actor (say, one the sizer just
        added) has a full budget and no prebuffered outputs, but its spare
        budget relieves nothing -- the stalled outputs sit on the actors that
        hold the tasks.
        """
        working = False
        for states in self.actor_pool.alive_actor_states_by_node().values():
            for actor_id, state in states.items():
                if state.num_tasks_in_flight == 0:
                    continue
                working = True
                actor_object_store = self.resource_bank.live_object_store(
                    actor_id=actor_id
                )
                limit = TaskPullRequest(
                    bytes_to_read=self.max_output_bytes_for_actor(actor_id=actor_id),
                    blocks_to_read=self.max_outputs_for_actor(actor_id=actor_id),
                )
                usage = TaskPullRequest(
                    bytes_to_read=actor_object_store.num_prebuffered_output_bytes,
                    blocks_to_read=actor_object_store.num_prebuffered_output_blocks,
                )
                if limit.all_fields_gt(usage):
                    return True
        # Nothing is working, so nothing is stalled.
        return not working


def next_actor_pool_ops(
    op: PhysicalOperator,
) -> Tuple[ExperimentalActorPoolMapOperator, ...]:
    """The nearest downstream actor-pool ops, looking through ops without an
    actor pool: for ``read -> limit -> write``, write is next for read."""
    found: List[ExperimentalActorPoolMapOperator] = []
    for downstream in op.output_dependencies:
        if isinstance(downstream, ExperimentalActorPoolMapOperator):
            found.append(downstream)
        else:
            found.extend(next_actor_pool_ops(downstream))
    return tuple(dict.fromkeys(found))


def prev_actor_pool_ops(
    op: PhysicalOperator,
) -> Tuple[ExperimentalActorPoolMapOperator, ...]:
    """The nearest upstream actor-pool ops, looking through ops without an
    actor pool: for ``read -> limit -> map``, read is previous for map."""
    found: List[ExperimentalActorPoolMapOperator] = []
    for upstream in op.input_dependencies:
        if isinstance(upstream, ExperimentalActorPoolMapOperator):
            found.append(upstream)
        else:
            found.extend(prev_actor_pool_ops(upstream))
    return tuple(dict.fromkeys(found))
