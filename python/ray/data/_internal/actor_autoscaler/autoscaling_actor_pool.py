import math
import sys
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from typing import Dict, List, Optional

from ray import ObjectRef
from ray.actor import ActorHandle
from ray.data._internal.execution.interfaces.common import LogicalActorId, NodeIdStr
from ray.data._internal.execution.interfaces.execution_options import ExecutionResources
from ray.data._internal.execution.interfaces.ref_bundle import RefBundle
from ray.util.annotations import DeveloperAPI


@dataclass(frozen=True)
class ActorPoolScalingRequest:

    delta: int
    force: bool = field(default=False)
    reason: Optional[str] = field(default=None)

    @classmethod
    def no_op(cls, *, reason: Optional[str] = None) -> "ActorPoolScalingRequest":
        return ActorPoolScalingRequest(delta=0, reason=reason)

    @classmethod
    def upscale(cls, *, delta: int, reason: Optional[str] = None):
        assert delta > 0
        return ActorPoolScalingRequest(delta=delta, reason=reason)

    @classmethod
    def downscale(
        cls, *, delta: int, force: bool = False, reason: Optional[str] = None
    ):
        assert delta < 0, "For scale down delta is expected to be negative!"
        return ActorPoolScalingRequest(delta=delta, force=force, reason=reason)


@dataclass(frozen=True)
class AutoscalingActorConfig:
    """per_actor_resource_usage: The resource usage per actor.
    min_size: The minimum number of running actors to be maintained
        in the pool. Note, that this constraint could be violated when
        no new work is available for scheduling in the actor pool (ie
        when operator completes execution).
    max_size: The maximum number of running actors to be maintained
        in the pool. Typed ``float`` only so ``float("inf")`` can mean
        unbounded (what ``ActorPoolStrategy`` passes when ``max_size`` is
        unset); finite values are whole numbers.
    initial_size: The initial number of actors to start with.
    max_actor_concurrency: The maximum number of concurrent tasks a
        single actor can execute (derived from `ray_remote_args`
        passed to the operator).
    max_tasks_in_flight_per_actor: The maximum number of tasks that can
        be submitted to a single actor at any given time.
    max_num_output_bytes_per_actor: Per-actor cap on outstanding output
        bytes, used by the actor-only backend's output backpressure.
    max_num_outputs_per_actor: Per-actor cap on outstanding output
        blocks, used by the actor-only backend's output backpressure.
    """

    min_size: int
    max_size: float
    initial_size: int
    max_tasks_in_flight_per_actor: int
    max_actor_concurrency: int
    per_actor_resource_usage: ExecutionResources
    max_num_output_bytes_per_actor: Optional[int] = None
    max_num_outputs_per_actor: Optional[int] = None

    def __post_init__(self):
        assert self.min_size >= 1
        assert self.max_size >= self.min_size
        assert self.initial_size <= self.max_size
        assert self.initial_size >= self.min_size
        assert self.max_tasks_in_flight_per_actor >= 1


@dataclass(frozen=True)
class ActorPoolInfo:
    """Breakdown of the state of the actors used by the ``PhysicalOperator``"""

    running: int
    pending: int
    restarting: int
    draining: int = 0
    active: int = 0
    idle: int = 0
    pool_utilization: float = 0.0
    tasks_in_flight: int = 0
    # Serving actors whose object store budget is used up (see
    # ``num_output_backpressured_actors``); 0 for pools that do not track it.
    output_backpressured: int = 0

    def __str__(self):
        return (
            f"running={self.running}, restarting={self.restarting}, "
            f"pending={self.pending}, active={self.active}, idle={self.idle}, "
            f"draining={self.draining}, "
            f"util={self.pool_utilization:.3f}, tasks_in_flight={self.tasks_in_flight}"
        )


@DeveloperAPI
class AutoscalingActorPool(ABC):
    """Abstract interface of an autoscaling actor pool.

    A `PhysicalOperator` can manage one or more `AutoscalingActorPool`s.
    `Autoscaler` is responsible for deciding autoscaling of these actor
    pools.
    """

    _LOGICAL_ACTOR_ID_LABEL_KEY = "__ray_data_logical_actor_id"
    _DEFAULT_POOL_UTILIZATION = 0

    def __init__(self, config: AutoscalingActorConfig):
        self._config = config

    @abstractmethod
    def num_running_actors(self) -> int:
        """Number of running actors: serving actors plus draining actors."""
        ...

    def num_serving_actors(self) -> int:
        """Number of running actors that take new tasks (idle or active).

        Leaves out draining actors.
        """
        return self.num_running_actors() - self.num_draining_actors()

    @abstractmethod
    def num_restarting_actors(self) -> int:
        """Number of restarting actors"""
        ...

    @abstractmethod
    def num_draining_actors(self) -> int:
        """Number of actors draining prior to release.

        These actors still hold their resources but accept no new tasks, so
        they count towards ``num_running_actors`` and ``total_size`` but not
        ``num_serving_actors`` or ``committed_size``.
        """
        ...

    @abstractmethod
    def num_active_actors(self) -> int:
        """Number of actors with at least one active task."""
        ...

    @abstractmethod
    def num_pending_actors(self) -> int:
        """Number of actors pending creation."""
        ...

    @abstractmethod
    def num_tasks_in_flight(self) -> int:
        """Number of current in-flight tasks (ie total nubmer of tasks that have been
        submitted to the actor pool)."""
        ...

    def can_schedule_task(
        self, bundle: Optional[RefBundle], actor_locality_enabled: bool
    ) -> bool:
        """Returns `True` iff the actor pool has an available actor that can run a task."""
        return (
            self.select_actors(
                bundle=bundle, actor_locality_enabled=actor_locality_enabled
            )
            is not None
        )

    @abstractmethod
    def scale(self, req: ActorPoolScalingRequest) -> Optional[int]:
        """Applies autoscaling action, returning the number of actors added
        (positive) or removed (negative), or ``None`` if nothing was applied."""
        ...

    @abstractmethod
    def refresh_actor_state(self):
        """Refreshes the actor pool state (for, example, running, restarting, pending)"""
        ...

    @abstractmethod
    def on_task_submitted(self, actor: ActorHandle, input_bundle: RefBundle):
        """Callback when an actor is picked for running a task"""
        ...

    @abstractmethod
    def on_task_completed(self, actor: ActorHandle, input_bundle: RefBundle):
        """Called when a task completes. Returns the provided actor to the pool."""
        ...

    @abstractmethod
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

        Args:
            bundle: The bundle to find an actor for. If ``None``, returns any
                available actor with spare capacity.
            actor_locality_enabled: Whether to consider locality when selecting
                an actor.

        Returns:
            An actor handle if an actor with capacity is available, otherwise
            ``None``.
        """
        ...

    @abstractmethod
    def get_pending_actor_refs(self) -> List[ObjectRef]:
        """Return the list of object refs for actors that are pending creation."""
        ...

    @abstractmethod
    def pending_to_running(self, ready_ref: ObjectRef) -> Optional[ActorHandle]:
        """Mark the actor corresponding to the provided ready future as running.

        Args:
            ready_ref: The ready future for the actor to mark as running.

        Returns:
            The actor handle if the actor is still alive, otherwise ``None``.
        """
        ...

    @abstractmethod
    def get_actor_location(self, actor: ActorHandle) -> NodeIdStr:
        """Get the node_id of the actor"""
        ...

    @abstractmethod
    def shutdown(self, force: bool = False):
        """Kills all actors, including running/active actors.

        This is called once the operator is shutting down.
        """
        ...

    @abstractmethod
    def get_logical_ids(self) -> List[LogicalActorId]:
        """Get the logical IDs for pending and running actors in the actor pool.

        We can't use Ray Core actor IDs because we need to identify actors by labels,
        but labels must be set before creation, and actor IDs aren't available until
        after.
        """
        ...

    @abstractmethod
    def current_logical_usage(self) -> ExecutionResources:
        # Both pending and running actors count towards our current resource usage.
        ...

    @abstractmethod
    def pending_logical_usage(self) -> ExecutionResources:
        # Both pending and restarting actors count towards pending processor usage.
        ...

    @abstractmethod
    def get_actor_logical_id(self, actor: ActorHandle) -> LogicalActorId:
        ...

    def get_logical_id_label_key(self) -> str:
        """Get the label key for the logical actor ID.

        Actors launched by this pool should have this label.
        """
        return self._LOGICAL_ACTOR_ID_LABEL_KEY

    def get_actor_info(self) -> ActorPoolInfo:
        """Returns current snapshot of actors' being used in the pool"""
        pool_util = self.get_pool_util()
        # Handle infinite utilization case (no actors)
        if pool_util == float("inf"):
            pool_util = self._DEFAULT_POOL_UTILIZATION

        return ActorPoolInfo(
            # ``ActorPoolInfo`` splits actors into disjoint buckets, and
            # ``draining`` has its own, so ``running`` here leaves draining
            # actors out.
            running=self.num_serving_actors() - self.num_restarting_actors(),
            pending=self.num_pending_actors(),
            restarting=self.num_restarting_actors(),
            draining=self.num_draining_actors(),
            active=self.num_active_actors(),
            idle=self.num_idle_actors(),
            pool_utilization=pool_util,
            tasks_in_flight=self.num_tasks_in_flight(),
            output_backpressured=self.num_output_backpressured_actors(),
        )

    def num_alive_actors(self) -> int:
        """Alive actors are all the running actors in ALIVE state."""
        return self.num_running_actors() - self.num_restarting_actors()

    def num_idle_actors(self) -> int:
        """Return the number of idle actors in the pool."""
        return self.num_running_actors() - self.num_active_actors()

    def per_actor_resource_usage(self) -> ExecutionResources:
        """Per actor resource usage."""
        return self._config.per_actor_resource_usage

    def get_resource_requests(self) -> List[Dict[str, float]]:
        """Return exact resource requests for actors in this pool.

        Default is an empty list -- a pool that does not track exact requests
        reports nothing and its operators fall back to the logical bundle.
        Pools that know the shape of each actor override this.
        """
        return []

    def num_output_backpressured_actors(self) -> int:
        """Serving actors whose object store budget is used up. 0 unless the pool
        tracks per-actor object store budgets."""
        return 0

    def max_actor_concurrency(self) -> int:
        """Returns max number of tasks single actor could run concurrently."""
        return self._config.max_actor_concurrency

    def max_tasks_in_flight_per_actor(self) -> int:
        """Max number of in-flight tasks per actor."""
        return self._config.max_tasks_in_flight_per_actor

    def initial_size(self) -> int:
        return self._config.initial_size

    def total_size(self) -> int:
        """Total actors this pool holds resources for.

        Includes draining actors: they keep their CPU/GPU/memory (and their
        placement-group bundle) reserved until they are actually dead, so
        anything reasoning about *resource footprint* -- cluster capacity,
        placement, PG accounting -- must count them.

        Sizing decisions want :meth:`committed_size` instead.
        """
        return self.num_pending_actors() + self.num_running_actors()

    def committed_size(self) -> int:
        """Actors committed to serving work: serving actors plus pending ones.

        Pending actors count because they will serve once they start. Draining
        actors don't count because they never take another task.
        Sizing decisions want this number: ``scale()`` only adds to or removes
        from this set, so clamping a delta against ``total_size`` would let
        draining actors crowd out serving ones.
        """
        return self.num_pending_actors() + self.num_serving_actors()

    def min_size(self) -> int:
        """Min size of the actor pool."""
        return self._config.min_size

    def max_size(self) -> float:
        """Max size of the actor pool (``inf`` when unbounded)."""
        return self._config.max_size

    def bounded_max_size(self) -> int:
        """``max_size`` as an int; an unbounded pool (``inf``) reads as
        ``sys.maxsize`` so cap arithmetic stays integral."""
        max_size = self.max_size()
        return int(max_size) if math.isfinite(max_size) else sys.maxsize

    def get_pool_util(self) -> float:
        """Calculate the utilization of the given actor pool."""

        # If there are no serving actors, we set the utilization to indicate that the pool should be scaled up immediately.
        # NOTE: This is deliberately `committed_size`: a pool whose actors are all
        #       draining has no capacity to run the work it is holding, and must
        #       read as saturated so it gets replenished.
        if self.committed_size() == 0:
            return float("inf")
        else:
            # We compute utilization as a ratio of
            #  - Number of submitted tasks over
            #  - Max number of tasks that Actor Pool could currently run
            #
            # This value could exceed 100%, since by default actors are allowed
            # to queue tasks (to pipeline task execution by overlapping block
            # fetching with the execution of the previous task)
            return self.num_tasks_in_flight() / (
                self.max_actor_concurrency() * self.committed_size()
            )
