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
from dataclasses import replace
from typing import (
    TYPE_CHECKING,
    AbstractSet,
    Any,
    DefaultDict,
    Dict,
    FrozenSet,
    Iterable,
    List,
    NoReturn,
    Optional,
    Set,
    Tuple,
)

from typing_extensions import override

import ray
from ray import ObjectRef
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
from ray.data._internal.execution.interfaces.common import ActorId, ActorStatus
from ray.data._internal.execution.interfaces.physical_operator import TaskPullRequest
from ray.data._internal.execution.operators.actor_pool_map_operator import (
    ActorPoolMapOperator,
)
from ray.data._internal.execution.operators.lineage_reconstruction_mixin import (
    LineageReconstructionMixin,
)
from ray.data._internal.execution.operators.map_operator import MapOperator
from ray.data._internal.execution.resource_bank import (
    DEFAULT_BYTES_PER_OUTPUT,
    ResourceBankBase,
    _prebuffer_blocks_from_object_cap,
)
from ray.data._internal.execution.util import memory_string, merge_label_selector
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
from ray.exceptions import ActorUnavailableError, GetTimeoutError, RayActorError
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
    from ray.data._internal.experimental.execution.task_input_reuse import KeptInput
    from ray.types import ObjectRef as BlockRef

logger = logging.getLogger(__name__)

# How stale the write-through (blocked, running) output-backpressure snapshot
# may get before the progress-bar path recomputes it itself (i.e. when no
# regular caller -- the executor or sizer -- is keeping it fresh).
_OUTPUT_BACKPRESSURE_CACHE_TTL_S = 1.0

# Floor on how much ``relieve_backpressure_deadlock`` raises an actor's output-bytes cap
# per call, so a tiny mean block size still makes progress.
_MIN_BACKPRESSURE_DEADLOCK_GRANT_BYTES = MiB

# Wait budget for a pool's initial actors when ``wait_for_min_actors_s`` is unset:
#   budget = min(BASE + PER_ACTOR * num_actors, MAX)
# aborting early once no actor has started for STALL seconds. A single fixed
# deadline fits pool sizes badly (5 min is generous for 2 actors, too tight for
# 100 actors spread over several autoscaled nodes), so the budget scales with
# the pool and progress -- not wall clock -- decides whether to keep waiting.
# Deliberately not tunable: RAY_DATA_DEFAULT_WAIT_FOR_MIN_ACTORS_S is the one
# override and replaces all of this with one explicit deadline.
WAIT_FOR_MIN_ACTORS_BASE_S = 300
WAIT_FOR_MIN_ACTORS_PER_ACTOR_S = 15
WAIT_FOR_MIN_ACTORS_MAX_S = 1800
WAIT_FOR_MIN_ACTORS_STALL_S = 300

# Scheduling strategies Ray Data sets on its own behalf, not placement the user
# asked for: ``DataContext.scheduling_strategy`` defaults to "SPREAD" (and is
# deprecated in the new actor-only backend -- Data manages scheduling
# internally), and ``read_api`` stamps it on every distributed read. They are
# hints rather than pins, so ``_apply_default_remote_args`` drops them and the
# sizer places actors itself.
_IGNORED_SCHEDULING_STRATEGIES = frozenset({"DEFAULT", "SPREAD"})

# The node-id label Ray core stamps on every node; a label_selector on it is a
# node pin.
# pyrefly: ignore[missing-attribute]  # Cython module attribute.
_NODE_ID_LABEL_KEY: str = ray._raylet.RAY_NODE_ID_KEY


def _ref_hex(ref: BlockRef) -> str:
    # pyrefly: ignore[missing-attribute]  # ``ray.types`` alias lacks ``hex``.
    return ref.hex()


def wait_for_min_actors_budget_s(num_actors: int) -> float:
    """Overall wait budget for ``num_actors`` initial actors to come up.

    Grows linearly with the pool's minimum size (a bigger minimum may need
    several nodes autoscaled in) and saturates at ``WAIT_FOR_MIN_ACTORS_MAX_S``:
    1 actor -> ~5min, 20 -> 10min, 100 -> 30min (capped). This is only the
    ceiling; the wait normally ends far sooner, and a stalled pool fails after
    ``WAIT_FOR_MIN_ACTORS_STALL_S`` without waiting out the budget.
    """
    assert num_actors >= 0, f"num_actors must be non-negative, got {num_actors}"
    budget = WAIT_FOR_MIN_ACTORS_BASE_S + WAIT_FOR_MIN_ACTORS_PER_ACTOR_S * num_actors
    return float(min(budget, WAIT_FOR_MIN_ACTORS_MAX_S))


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


class ExperimentalActorPoolMapOperator(ActorPoolMapOperator):
    """Actor-only-backend ``ActorPoolMapOperator``. See the module docstring
    for the dispatch model, per-actor budgets, and the drain lifecycle."""

    # Cadence of the ``wait_for_min_actors`` poll loop, and how often it logs
    # progress while actors are still coming up.
    MIN_ACTORS_POLL_INTERVAL_S: float = 1.0
    MIN_ACTORS_LOG_INTERVAL_S: float = 30.0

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

        super().__init__(*args, **kwargs)
        self._input_queue_bytes_by_node: DefaultDict[NodeIdStr, int] = defaultdict(int)
        # Pool draining-generation last reconciled into the output queue's
        # prioritized set. -1 forces the first sync. See _sync_draining_priorities.
        self._last_synced_draining_generation: int = -1
        # Ray task ids by task index, for ResourceBank attribution.
        self._task_ray_id: Dict[int, ray.TaskID] = {}
        # Ref hexes of the inputs a task aborted for reconstruction leaves
        # charged in the bank for its re-run, by task index (see
        # ``commit_kept_inputs``). Set right before the abort, read by it.
        self._kept_input_refs: Dict[int, Set[str]] = {}
        # Actor-only metrics, injected by the streaming executor (see
        # ``set_actor_only_metrics``); the operator runs without them.
        self._actor_only_metrics: Optional[_ActorOnlyOpMetrics] = None
        self._metrics_op_tag: Optional[str] = None
        # Write-through snapshot of ``output_backpressured_actors()`` for the
        # progress-bar path (see ``cached_output_backpressured_actors``).
        self._output_backpressured_actors_cache: Tuple[int, int] = (0, 0)
        self._output_backpressured_actors_cache_ts: float = float("-inf")
        # Withheld reconstruction output (ref hex) -> the actor it is charged
        # to, for the withheld-deadlock check.
        self._withheld_producer: Dict[str, ActorId] = {}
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
            # ``read_datasource`` (read_api.py) stamps
            # DataContext.scheduling_strategy ("SPREAD") on its read op, so a
            # string here is the user's unless this is a read.
            # Either way it never reaches an actor: _apply_default_remote_args
            # drops it and the sizer places instead.
            if not self.is_read_op:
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

    @override
    def _on_actor_init_death(self, error: Exception) -> None:
        """Charge ``max_consecutive_actor_init_deaths`` for every startup
        failure except a lost process or node. A broken UDF (``__init__``
        raised) or a bad ``runtime_env`` (``RuntimeEnvSetupError``) fails every
        replacement, so it must exhaust the budget and fail the dataset. A
        process or node loss while starting (OOM, preemption, chaos) is not the
        user's fault; the pool already dropped the pending actor and the sizer
        re-places it.
        """
        if isinstance(error, RayActorError) and not error.actor_init_failed:
            logger.debug(
                f"{self.name}: an actor was lost while starting; the sizer "
                "replaces it.",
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
    def wait_for_min_actors(self) -> None:
        """Block until the pool's initial actors are up.

        Always on for this backend. An explicit ``wait_for_min_actors_s`` (> 0)
        is a hard deadline; otherwise the deadline scales with the number of
        actors waited on (see ``wait_for_min_actors_budget_s``) and the wait
        aborts as soon as actor startup stalls, so a wedged pool fails fast no
        matter how large its budget is.
        """
        refs = self._actor_pool.get_pending_actor_refs()
        if not refs:
            return
        configured = self.data_context.wait_for_min_actors_s
        if configured > 0:
            timeout, stall_timeout = float(configured), None
            stall_note = ""
        else:
            timeout = wait_for_min_actors_budget_s(len(refs))
            stall_timeout = float(WAIT_FOR_MIN_ACTORS_STALL_S)
            stall_note = f", aborting early if no actor starts for {stall_timeout:.0f}s"
        logger.info(
            f"{self._name}: waiting for {len(refs)} minimum actors to start "
            f"before execution begins (up to {timeout:.0f}s{stall_note})."
        )
        self._wait_for_pending_actors(refs, timeout, stall_timeout)

    def _wait_for_pending_actors(
        self,
        refs: List[ObjectRef],
        timeout_s: float,
        stall_timeout_s: Optional[float],
    ) -> None:
        """Wait for ``refs`` to resolve, tracking startup progress.

        Args:
            refs: Pending actor readiness refs.
            timeout_s: Overall budget for the whole set.
            stall_timeout_s: If set, also fail when no ref resolves within this
                many seconds of the last one that did.
        """
        total = len(refs)
        pending = list(refs)
        start_t = time.perf_counter()
        last_progress_t = start_t
        last_log_t = start_t

        while pending:
            now = time.perf_counter()
            budget = start_t + timeout_s - now
            stalled = stall_timeout_s is not None and (
                now - last_progress_t >= stall_timeout_s
            )
            if budget <= 0 or stalled:
                self._raise_min_actors_timeout(
                    num_started=total - len(pending),
                    total=total,
                    elapsed_s=now - start_t,
                    stalled_for_s=(now - last_progress_t) if stalled else None,
                )

            # Poll at most every MIN_ACTORS_POLL_INTERVAL_S; the stall check
            # above runs on every iteration, so no tighter bound is needed.
            ready, pending = ray.wait(
                pending,
                num_returns=len(pending),
                timeout=min(budget, self.MIN_ACTORS_POLL_INTERVAL_S),
            )
            if ready:
                # Surfaces actor construction failures (e.g. a raising
                # __init__) immediately instead of at first task submission.
                ray.get(ready)
                last_progress_t = time.perf_counter()

            now = time.perf_counter()
            if pending and now - last_log_t >= self.MIN_ACTORS_LOG_INTERVAL_S:
                last_log_t = now
                logger.info(
                    f"{self._name}: {total - len(pending)}/{total} minimum "
                    f"actors started after {now - start_t:.0f}s."
                )

    def _raise_min_actors_timeout(
        self,
        *,
        num_started: int,
        total: int,
        elapsed_s: float,
        stalled_for_s: Optional[float],
    ) -> NoReturn:
        if stalled_for_s is not None:
            cause = (
                f"no additional actor started in the last {stalled_for_s:.0f}s "
                f"({num_started}/{total} up after {elapsed_s:.0f}s)"
            )
        else:
            cause = (
                f"only {num_started}/{total} actors started within the "
                f"{elapsed_s:.0f}s budget"
            )
        message = (
            f"{self._name}: timed out waiting for the operator's minimum "
            f"actors to start -- {cause}. This usually means the cluster "
            "cannot fit every operator's minimum actors at once -- tune the "
            "DAG's per-operator minimum concurrency so all minimums fit, or "
            "increase RAY_DATA_DEFAULT_WAIT_FOR_MIN_ACTORS_S if your "
            "infrastructure needs longer to provision nodes."
        )
        logger.error(message)
        raise GetTimeoutError(message)

    @override
    def _merge_ray_remote_args(
        self, scheduling_strategy: SchedulingStrategyT = None
    ) -> Dict[str, Any]:
        remote_args = super()._merge_ray_remote_args()
        if self._user_set_ray_remote_args_fn:
            self.validate_ray_remote_args(fn_resolved_args=remote_args)
        if scheduling_strategy is not None:
            # Placement-resolved creation supersedes the op's default
            # scheduling_strategy (a string). Self-placed (PG /
            # ray_remote_args_fn) ops are created untargeted, so the strategy
            # is None for them -- this never silently overrides genuine user
            # placement intent.
            remote_args["scheduling_strategy"] = scheduling_strategy
        return remote_args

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
    def _enqueue_reconstruction_output(self, bundle: RefBundle, task_index: int):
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
        kept = self._kept_input_refs.pop(task_index, ())
        still_needed = self._input_refs_still_needed()
        for entry in inputs.blocks:
            ref_key = _ref_hex(entry.ref)
            if ref_key in kept:
                # Reused by the task's reconstruction, which releases it.
                continue
            if ref_key in still_needed:
                # Another reader still needs it, and releases it when done.
                continue
            self.resource_bank.on_block_consumed(input_ref=entry.ref)

    def _input_refs_still_needed(self) -> Set[str]:
        """Ref hexes of input blocks that something besides a finished task
        still needs: a plan that still withholds them in a producer, or the
        input of a queued reconstruction task of this operator.

        Plans that become ready at different times can release the same
        blocks, so a re-run can share inputs with a re-run of the same task
        that is still queued or still owed. Its finished task must not stop
        their charge while those wait. This covers blocks the producer is
        charged for until the task finishes (cross-node inputs); a same-node
        input's charge ends when the task starts.
        """
        needed: Set[str] = set()
        for queued in self._queued_input_block_ids.values():
            needed.update(queued)
        for producer in self.input_dependencies:
            if isinstance(producer, LineageReconstructionMixin):
                needed.update(
                    _ref_hex(ref)
                    for held in producer._iter_reconstruction_outputs()
                    for ref in held.block_refs
                )
        return needed

    def running_task_input(self, task_index: int) -> Optional[RefBundle]:
        """The input of running task ``task_index``, or None if it isn't
        running."""
        return self._metrics.running_task_inputs(task_index)

    def claim_inputs_to_keep(
        self,
        task_index: int,
        alive: List[KeptInput],
        producer_op: "ExperimentalActorPoolMapOperator",
    ) -> List[KeptInput]:
        """Of the failed task ``task_index``'s inputs that are still ``alive``,
        the ones some actor is charged for until the re-run takes them; the
        rest are rebuilt. Changes no state: if the reconstruction goes ahead,
        the caller passes the result to ``commit_kept_inputs``.

        - Cross-node input: the bank still charges it to an actor, and does
          until the consumer task is done. It is kept while that actor is in
          its pool (draining or not), so the actor stays until it is consumed.
        - Same-node input: the bank stopped charging it when the task took it.
          It is kept if an actor on its node adopts it
          (``ResourceBank.adopt_block``): an actor of the producer operator,
          else one of this operator's with output budget to spare. The failed
          task's own actor never adopts: it may be the one that died.
        """
        failed_actor = self._actor_id_for_task(task_index)
        producer_pool = producer_op.actor_pool
        kept: List[KeptInput] = []
        rejected: Counter = Counter()
        # What this call already charged to each actor of this operator: the
        # bank doesn't see it until the kept inputs are committed.
        claimed_bytes: Counter = Counter()
        claimed_blocks: Counter = Counter()
        for candidate in alive:
            (entry,) = candidate.bundle.blocks
            charged_to = self.resource_bank.producer_actor_id(ref=entry.ref)
            if charged_to is not None:
                # The producer, or the actor that adopted it for an earlier
                # re-run of this task.
                if not producer_pool.has_actor(
                    charged_to
                ) and not self.actor_pool.has_actor(charged_to):
                    rejected["cross-node, charged actor gone"] += 1
                    continue
                kept.append(candidate)
                continue
            node_id = entry.metadata.node_id
            if node_id is None:
                rejected["no node to charge it on"] += 1
                continue
            adopter = next(
                (
                    actor_id
                    for actor_id in producer_pool.running_actor_ids_on_node(node_id)
                    if self.resource_bank.can_charge_actor(actor_id=actor_id)
                ),
                None,
            )
            adopter_op = producer_op
            if adopter is None:
                size_bytes = entry.metadata.size_bytes or 0
                adopter = self._own_actor_with_room_for(
                    node_id, size_bytes, failed_actor, claimed_bytes, claimed_blocks
                )
                adopter_op = self
                if adopter is not None:
                    claimed_bytes[adopter] += size_bytes
                    claimed_blocks[adopter] += 1
            if adopter is None:
                rejected["same-node, no actor to charge"] += 1
                continue
            kept.append(replace(candidate, adopter=adopter, adopter_op=adopter_op))
        if rejected:
            logger.debug(
                "[lineage-reconstruction] Task %d of %s keeps %d of %d live "
                "input(s); rebuilds the rest (%s).",
                task_index,
                self.name,
                len(kept),
                len(alive),
                ", ".join(f"{n} {reason}" for reason, n in sorted(rejected.items())),
            )
        return kept

    def _own_actor_with_room_for(
        self,
        node_id: NodeIdStr,
        size_bytes: int,
        excluded: ActorId,
        claimed_bytes: Counter,
        claimed_blocks: Counter,
    ) -> Optional[ActorId]:
        """An actor of this operator on ``node_id``, other than ``excluded``,
        that can be charged for one more block of ``size_bytes``, on top of
        what it was already handed (``claimed_bytes``, ``claimed_blocks``), and
        still pull output.

        An adopted block counts against the actor's output budget until the
        re-run takes it, and nothing downstream drains it. So the actor must
        keep budget to spare, or its own tasks couldn't emit.
        """
        for actor_id in self.actor_pool.running_actor_ids_on_node(node_id):
            if actor_id == excluded or not self.resource_bank.can_charge_actor(
                actor_id=actor_id
            ):
                continue
            budget = self._actor_pull_budget(actor_id)
            if (
                budget.bytes_to_read - claimed_bytes[actor_id] > size_bytes
                and budget.blocks_to_read - claimed_blocks[actor_id] > 1
            ):
                return actor_id
        return None

    def commit_kept_inputs(self, task_index: int, kept: List[KeptInput]) -> None:
        """Keep ``kept`` charged when the task ``task_index`` is aborted.
        Called right before the abort."""
        kept_refs: Set[str] = set()
        for kept_input in kept:
            (entry,) = kept_input.bundle.blocks
            if kept_input.adopter is not None:
                assert kept_input.adopter_op is not None, kept_input
                self.resource_bank.adopt_block(
                    op=kept_input.adopter_op,
                    ref=entry.ref,
                    bm=entry.metadata,
                    actor_id=kept_input.adopter,
                )
            kept_refs.add(_ref_hex(entry.ref))
        self._kept_input_refs[task_index] = kept_refs

    def queued_rerun_block_ids(self, lineage_task_id: LineageTaskId) -> FrozenSet[str]:
        """The blocks in the input of the queued reconstruction task of
        ``lineage_task_id``, or none if no such task is queued."""
        return self._queued_input_block_ids.get(lineage_task_id, frozenset())

    def stamp_rerun_input(
        self,
        lineage_task_id: LineageTaskId,
        reconstruction_plan_ids: AbstractSet[ReconstructionPlanId],
        task_input: RefBundle,
    ) -> RefBundle:
        """Stamp a failed task's own input to re-run the task for
        ``reconstruction_plan_ids``, like a seed's. Its blocks are recorded as
        queued, like an input a producer releases."""
        stamped = self.stamp_seed_reconstruction_task(
            lineage_task_id, reconstruction_plan_ids, task_input
        )
        self._queued_input_block_ids[lineage_task_id] = frozenset(
            _ref_hex(ref) for ref in task_input.block_refs
        )
        return stamped

    def withholds_any(
        self,
        reconstruction_plan_id: ReconstructionPlanId,
        slots: Iterable[ParentBlockOutput],
    ) -> bool:
        """Whether this operator withholds a block for any of ``slots`` under
        ``reconstruction_plan_id``."""
        held = self._reconstruction_outputs.get(reconstruction_plan_id, {})
        return any(slot in held for slot in slots)

    def withhold_kept_inputs(
        self, reconstruction_plan_id: ReconstructionPlanId, kept: List[KeptInput]
    ) -> None:
        """Withhold a failed task's kept inputs for ``reconstruction_plan_id``
        as if this operator had re-produced them. The plan still owes them to
        the task, so they are released to it with the rebuilt ones."""
        held = self._reconstruction_outputs.setdefault(reconstruction_plan_id, {})
        for kept_input in kept:
            slot = kept_input.dependency
            assert self.owns_data_task(slot.parent_lineage_task_id), slot
            assert slot not in held, slot
            held[slot] = kept_input.bundle
            (entry,) = kept_input.bundle.blocks
            actor_id = self.resource_bank.producer_actor_id(ref=entry.ref)
            assert actor_id is not None, _ref_hex(entry.ref)
            # A block charged to an actor of the consumer operator stays an
            # ordinary output of that actor: this operator's deadlock check
            # only reasons about its own actors.
            if self.actor_pool.has_actor(actor_id):
                self.resource_bank.on_output_withheld(ref=entry.ref)
                self._withheld_producer[_ref_hex(entry.ref)] = actor_id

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
        info = self.get_actor_info()
        if info.pending > 0:
            self.actor_pool.release_backpressure_deadlock_headroom()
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
            int(math.ceil(self._mean_output_bytes(best_node))),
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

    def _mean_output_bytes(self, node_id: NodeIdStr) -> float:
        """Expected size of one output block on ``node_id``. Block size is
        derived per node (a CPU share of that node's object store): the node's
        observed mean output first, then the pool's per-node estimate."""
        return (
            self.resource_bank.cumulative_object_store(
                op=self, node_id=node_id
            ).output_bytes.mean
            or self.actor_pool.estimate_bytes_per_output(node_id=node_id)
            or DEFAULT_BYTES_PER_OUTPUT
        )

    def _is_stuck_on_withheld(self, actor_id: ActorId) -> bool:
        """Whether ``actor_id``'s pull budget is exhausted and stays so after
        all its drainable outputs are consumed: what is left (withheld plus
        prebuffered) fills its whole cap."""
        budget = self._actor_pull_budget(actor_id)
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
                    # A withheld block's producer is recorded when the block
                    # is withheld and dropped when it is released. A kept
                    # input charged to the consumer operator has none here.
                    producer = self._withheld_producer.get(_ref_hex(entry.ref))
                    if producer is not None:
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
                math.ceil(max(0.0, stuck_bytes) + self._mean_output_bytes(node_id))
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
        return self._actor_pull_budget(actor_id)

    def remaining_pull_bytes(self) -> float:
        """Bytes still pullable across this op's actors: the sum of their
        remaining per-actor pull budgets."""
        return sum(
            self._actor_pull_budget(actor_id).bytes_to_read
            for actor_id in self.actor_pool.running_actor_ids()
        )

    def _actor_pull_budget(
        self, actor_id: ActorId, *, count_withheld: bool = True
    ) -> TaskPullRequest:
        """Remaining per-actor pull budget: limit minus pulled and prebuffered
        outputs, clamped at zero. All tasks on an actor share it.

        Outputs withheld by lineage reconstruction count as pulled. With
        ``count_withheld=False`` they are left out: the budget the actor would
        have once its plans release them."""
        actor_object_store = self.resource_bank.live_object_store(actor_id=actor_id)
        pulled_bytes = actor_object_store.num_pulled_output_bytes
        pulled_blocks = actor_object_store.num_pulled_output_blocks
        if not count_withheld:
            # Withheld outputs are part of the pulled counts; take them out.
            # Clamp at zero so a negative difference can't inflate the budget.
            pulled_bytes = max(
                0, pulled_bytes - actor_object_store.num_withheld_output_bytes
            )
            pulled_blocks = max(
                0, pulled_blocks - actor_object_store.num_withheld_output_blocks
            )
        max_output_bytes_per_actor = self.max_output_bytes_for_actor(actor_id=actor_id)
        max_bytes_to_read = max(
            0.0,
            max_output_bytes_per_actor
            - pulled_bytes
            - actor_object_store.num_prebuffered_output_bytes,
        )

        max_outputs_per_actor = self.max_outputs_for_actor(actor_id=actor_id)
        # NOTE: This can go below 0 when the user specified a max_output_per_actor
        # less than _generator_backpressure_num_objects
        max_blocks_to_read = max(
            0.0,
            max_outputs_per_actor
            - pulled_blocks
            - actor_object_store.num_prebuffered_output_blocks,
        )
        return TaskPullRequest(
            bytes_to_read=max_bytes_to_read,
            blocks_to_read=max_blocks_to_read,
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
        blocked, _ = self.cached_output_backpressured_actors()
        if blocked > 0:
            parts.append(f"blocked={blocked}/{self.actor_pool.total_size()}")
        if not parts:
            return ""
        return f"[{', '.join(parts)}]"

    def is_output_backpressured(self) -> bool:
        """Output backpressured means that the actor has the means
        to physically produce more outputs, but because Ray Data wants to avoid
        spilling, we intentionally do not pull outputs from the actor's
        streaming generators."""
        info = self.get_actor_info()
        if info.running == 0 or info.pending > 0:
            return False
        if not self._data_tasks:
            return False
        # TASK denomination, deliberately: this is the deadlock hatch's trigger,
        # which asks "is every ACTIVE task blocked on output budget?". At the
        # pipeline tail that is a couple of blocked tasks on a mostly-idle
        # pool; the actor-denominated pair reads blocked < running there and
        # would disable the hatch at exactly the state it exists for.
        blocked, active = self.output_backpressured_fraction()
        return blocked == active

    def output_backpressured_fraction(self) -> Tuple[int, int]:
        """(blocked, active) data-task counts for output backpressure.

        A task is blocked when any field of its pull budget is exhausted
        (bytes or block count). ``is_output_backpressured`` is the
        blocked == active special case; the fraction serves as an
        operator-level output-queue-full signal.
        """
        zeros = TaskPullRequest.zero()
        blocked = 0
        active = 0
        for task in self._data_tasks.values():
            actor_id = self.resource_bank.get_actor_id_from_task_id(
                op=self, task_id=task.get_task_id()
            )
            if actor_id is None or not self.actor_pool.has_actor(actor_id):
                # Skip tasks whose actor has been released (killed / died): the
                # ref is a lingering orphan that task processing will reap and
                # it carries no meaningful backpressure signal.
                continue
            active += 1
            spec = self.task_pull_request(task_idx=task.task_index())
            if not spec.all_fields_gt(zeros):
                blocked += 1
        return blocked, active

    def productive_task_slots(self) -> int:
        """Tasks that are running and able to emit, summed over serving actors.

        Only ACTIVE actors count: IDLE ones have nothing in flight, and
        DRAINING / RESTARTING ones are not serving. Each contributes its
        in-flight tasks capped at its concurrency: tasks already sent to the
        actor but queued behind those are waiting, not working. An
        output-backpressured actor contributes nothing: its running tasks
        can't emit their outputs, and the tasks queued behind them can't start
        or move to another actor.
        """
        zeros = TaskPullRequest.zero()
        conc = max(1, self.actor_pool.max_actor_concurrency())
        slots = 0
        for states in self.actor_pool.alive_actor_states_by_node().values():
            for actor_id, state in states.items():
                if state.status != ActorStatus.ACTIVE:
                    continue
                if not self._actor_pull_budget(actor_id).all_fields_gt(zeros):
                    continue
                slots += min(state.num_tasks_in_flight, conc)
        return slots

    def output_backpressured_actors(
        self, *, count_withheld: bool = True
    ) -> Tuple[int, int]:
        """(blocked, running) ACTOR counts for output backpressure.

        An actor is blocked when its remaining pull budget is exhausted in any
        field. Unlike ``output_backpressured_fraction`` the denominator is the
        whole running pool, so idle actors count as unblocked capacity rather
        than vanishing from the ratio. An idle actor with an exhausted budget
        (consumed by prebuffered / still-unconsumed outputs) counts as blocked:
        dispatching to it produces blocks it cannot emit.

        Both counts cover the same population, the serving (IDLE / ACTIVE)
        actors, so ``blocked == running`` means every serving actor is stuck.
        Draining and restarting actors are excluded from both: they take no
        new work, and a stuck drain shows up in the drain metrics instead.

        With ``count_withheld=False`` an actor blocked only by outputs that
        lineage reconstruction withholds counts as unblocked (see
        ``_actor_pull_budget``). Its consumers aren't what holds it back:
        the outputs wait for the plan's other tasks.

        The scan is O(actors) with ResourceBank lookups, so every call also
        write-throughs its result for the progress-bar path (see
        ``cached_output_backpressured_actors``): callers that need exact
        values (idle detection, the sizer) call this method and thereby keep
        the cache fresh.
        """
        info = self.get_actor_info()
        zeros = TaskPullRequest.zero()
        blocked = 0
        blocked_not_by_withheld = 0
        for states in self.actor_pool.alive_actor_states_by_node().values():
            for actor_id, state in states.items():
                if state.status not in (ActorStatus.IDLE, ActorStatus.ACTIVE):
                    continue
                if self._actor_pull_budget(actor_id).all_fields_gt(zeros):
                    continue
                blocked += 1
                if not count_withheld and not self._actor_pull_budget(
                    actor_id, count_withheld=False
                ).all_fields_gt(zeros):
                    blocked_not_by_withheld += 1
        # The cache keeps the default view, which the progress bar and metrics
        # read.
        self._output_backpressured_actors_cache = (blocked, info.running)
        self._output_backpressured_actors_cache_ts = time.monotonic()
        if count_withheld:
            return blocked, info.running
        return blocked_not_by_withheld, info.running

    def cached_output_backpressured_actors(self) -> Tuple[int, int]:
        """The last write-through result of ``output_backpressured_actors``,
        recomputed only when stale (no regular caller has refreshed it within
        the TTL). The progress bar reads this several times per refresh and
        must never pay for the full scan itself."""
        # TODO(sampan): Replace the scan + TTL cache with incremental tracking.
        age = time.monotonic() - self._output_backpressured_actors_cache_ts
        if age > _OUTPUT_BACKPRESSURE_CACHE_TTL_S:
            return self.output_backpressured_actors()
        return self._output_backpressured_actors_cache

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
