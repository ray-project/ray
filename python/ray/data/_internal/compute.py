import logging
from typing import TYPE_CHECKING, Any, Callable, Iterable, Optional, TypeVar, Union

from ray.data._internal.execution.interfaces import TaskContext
from ray.data.block import Block, UserDefinedFunction
from ray.util.annotations import DeveloperAPI, PublicAPI

if TYPE_CHECKING:
    from ray.data.context import DataContext

logger = logging.getLogger(__name__)

T = TypeVar("T")
U = TypeVar("U")


# Block transform function applied by task and actor pools.
BlockTransform = Union[
    # TODO(Clark): Once Ray only supports Python 3.8+, use protocol to constrain block
    # transform type.
    # Callable[[Block, ...], Iterable[Block]]
    # Callable[[Block, UserDefinedFunction, ...], Iterable[Block]],
    Callable[[Iterable[Block], TaskContext], Iterable[Block]],
    Callable[[Iterable[Block], TaskContext, UserDefinedFunction], Iterable[Block]],
    Callable[..., Iterable[Block]],
]


@DeveloperAPI
class ComputeStrategy:
    pass


@PublicAPI
class TaskPoolStrategy(ComputeStrategy):
    """Specify the task-based compute strategy for a Dataset transform.

    TaskPoolStrategy executes dataset transformations using Ray tasks that are
    scheduled through a pool. Provide ``size`` to cap the number of concurrent
    tasks; leave it unset to allow Ray Data to scale the task count
    automatically.
    """

    def __init__(
        self,
        size: Optional[int] = None,
    ):
        """Construct TaskPoolStrategy for a Dataset transform.

        Args:
            size: Specify the maximum size of the task pool.
        """

        if size is not None and size < 1:
            raise ValueError("`size` must be >= 1", size)
        self.size = size

    def __eq__(self, other: Any) -> bool:
        return (isinstance(other, TaskPoolStrategy) and self.size == other.size) or (
            other == "tasks" and self.size is None
        )

    def __repr__(self) -> str:
        return f"TaskPoolStrategy(size={self.size})"


@PublicAPI
class ActorPoolStrategy(ComputeStrategy):
    """Specify the actor-based compute strategy for a Dataset transform.

    ActorPoolStrategy specifies that an autoscaling pool of actors should be used
    for a given Dataset transform. This is useful for stateful setup of callable
    classes.

    For a fixed-sized pool of size ``n``, use ``ActorPoolStrategy(size=n)``.

    To autoscale from ``m`` to ``n`` actors, use
    ``ActorPoolStrategy(min_size=m, max_size=n)``.

    To autoscale from ``m`` to ``n`` actors, with an initial size of ``initial``, use
    ``ActorPoolStrategy(min_size=m, max_size=n, initial_size=initial)``.

    To increase opportunities for pipelining task dependency prefetching with
    computation and avoiding actor startup delays, set max_tasks_in_flight_per_actor
    to 2 or greater; to try to decrease the delay due to queueing of tasks on the worker
    actors, set max_tasks_in_flight_per_actor to 1.

    The `enable_true_multi_threading` argument primarily exists to prevent GPU OOM issues with multi-threaded actors.
    The life cycle of an actor task involves 3 main steps:

        1. Batching Inputs
        2. Running actor UDF
        3. Batching Outputs

    The `enable_true_multi_threading` flag affects step 2. If set to `True`, then the UDF can be run concurrently.
    By default, it is set to `False`, so at most 1 actor UDF is running at a time per actor. The `max_concurrent_calls_per_actor`
    argument affects steps 1 and 3. Below is a matrix summary:

    - [`enable_true_multi_threading=False or True`, `max_concurrent_calls_per_actor=1`] = 1 actor task running per actor. So at most 1
        of steps 1, 2, or 3 is running at any point in time.
    - [`enable_true_multi_threading=False`, `max_concurrent_calls_per_actor>1`] = multiple tasks running per actor
      (respecting GIL) but UDF runs 1 at a time. This is useful for doing CPU and GPU work,
      where you want to use a large batch size but want to hide the overhead of *batching*
      the inputs. In this case, CPU *batching* is done concurrently, while GPU *inference*
      is done 1 at a time. Concretely, steps 1 and 3 can have multiple threads, while step 2 is done serially.
    - [`enable_true_multi_threading=True`, `max_concurrent_calls_per_actor>1`] = multiple tasks running per actor.
      Unlike bullet #3 ^, the UDF runs concurrently (respecting GIL). No restrictions on steps 1, 2, or 3

    NOTE: `enable_true_multi_threading` does not apply to async actors
    """

    def __init__(
        self,
        *,
        size: Optional[int] = None,
        min_size: Optional[int] = None,
        max_size: Optional[int] = None,
        initial_size: Optional[int] = None,
        max_tasks_in_flight_per_actor: Optional[int] = None,
        max_concurrent_calls_per_actor: Optional[int] = None,
        max_num_output_bytes_per_actor: Optional[int] = None,
        max_num_outputs_per_actor: Optional[int] = None,
        enable_true_multi_threading: Optional[bool] = None,
    ):
        """Construct ActorPoolStrategy for a Dataset transform.

        Args:
            size: Specify a fixed size actor pool of this size. It is an error to
                specify both `size` and `min_size` or `max_size`.
            min_size: The minimum size of the actor pool.
            max_size: The maximum size of the actor pool.
            initial_size: The initial number of actors to start with. If not specified,
                defaults to min_size. Must be between min_size and max_size.
            max_tasks_in_flight_per_actor: The maximum number of tasks to concurrently
                send to a single actor worker. Increasing this will increase
                opportunities for pipelining task dependency prefetching with
                computation and avoiding actor startup delays, but will also increase
                queueing delay.
            max_concurrent_calls_per_actor: The maximum number of calls that can run
                concurrently on each actor worker.
            max_num_output_bytes_per_actor: Per-actor cap on outstanding output
                bytes, used by the actor-only backend's output backpressure.
                When the actor-only backend moves an operator's inputs, it also
                counts the input bytes the actor's tasks hold.
            max_num_outputs_per_actor: Per-actor cap on outstanding output
                blocks, used by the actor-only backend's output backpressure.
                It is raised to one above the streaming generator's buffer
                (``DataContext._max_num_blocks_in_streaming_gen_buffer``, 2 by
                default), so a cap of 1 or 2 takes effect as 3.
            enable_true_multi_threading: If enable_true_multi_threading=False, no more
                than 1 UDF runs per actor. Otherwise, respects the `max_concurrent_calls_per_actor` argument.
                By default, this flag is `None`, which gets translated to `False`.
                For more details, see the `ActorPoolStrategy` class docstring.
        """
        if size is not None:
            if size < 1:
                raise ValueError("size must be >= 1", size)
            if max_size is not None or min_size is not None or initial_size is not None:
                raise ValueError(
                    "min_size, max_size, and initial_size cannot be set at the same time as `size`"
                )
            min_size = size
            max_size = size
            initial_size = size
        if min_size is not None and min_size < 1:
            raise ValueError("min_size must be >= 1", min_size)
        if max_size is not None:
            if min_size is None:
                min_size = 1  # Legacy default.
            if min_size > max_size:
                raise ValueError("min_size must be <= max_size", min_size, max_size)
        if (
            max_tasks_in_flight_per_actor is not None
            and max_tasks_in_flight_per_actor < 1
        ):
            raise ValueError(
                "max_tasks_in_flight_per_actor must be >= 1, got: ",
                max_tasks_in_flight_per_actor,
            )
        if (
            max_concurrent_calls_per_actor is not None
            and max_concurrent_calls_per_actor < 1
        ):
            raise ValueError(
                "max_concurrent_calls_per_actor must be >= 1, got: ",
                max_concurrent_calls_per_actor,
            )

        self.min_size = min_size or 1
        self.max_size = max_size or float("inf")

        # Validate and set initial_size
        if initial_size is not None:
            if initial_size < self.min_size:
                raise ValueError(
                    f"initial_size ({initial_size}) must be >= min_size ({self.min_size})"
                )
            if self.max_size != float("inf") and initial_size > self.max_size:
                raise ValueError(
                    f"initial_size ({initial_size}) must be <= max_size ({self.max_size})"
                )

        self.initial_size = initial_size or self.min_size
        self.max_tasks_in_flight_per_actor = max_tasks_in_flight_per_actor
        self.max_concurrent_calls_per_actor = max_concurrent_calls_per_actor
        self.num_workers = 0
        self.ready_to_total_workers_ratio = 0.8
        self._enable_true_multi_threading = enable_true_multi_threading
        self.max_num_output_bytes_per_actor = max_num_output_bytes_per_actor
        self.max_num_outputs_per_actor = max_num_outputs_per_actor

    @property
    def enable_true_multi_threading(self) -> bool:
        """Whether the actor UDF can run concurrently within one actor.

        See the class docstring for how this interacts with
        ``max_concurrent_calls_per_actor``.
        """
        # backwards compatibility from serialization: instances pickled
        # before this became a property carry the value under the public
        # name instead.
        return bool(
            self.__dict__.get(
                "_enable_true_multi_threading",
                self.__dict__.get("enable_true_multi_threading"),
            )
        )

    def __eq__(self, other: Any) -> bool:
        # intentionally compare resolved enable_true_multi_threading values
        # because the two strategy classes are effectively the same.
        return isinstance(other, ActorPoolStrategy) and (
            self.min_size == other.min_size
            and self.max_size == other.max_size
            and self.initial_size == other.initial_size
            and self.enable_true_multi_threading == other.enable_true_multi_threading
            and self.max_tasks_in_flight_per_actor
            == other.max_tasks_in_flight_per_actor
            and self.max_num_output_bytes_per_actor
            == other.max_num_output_bytes_per_actor
            and self.max_num_outputs_per_actor == other.max_num_outputs_per_actor
            and self.max_concurrent_calls_per_actor
            == other.max_concurrent_calls_per_actor
            and self.max_num_output_bytes_per_actor
            == other.max_num_output_bytes_per_actor
            and self.max_num_outputs_per_actor == other.max_num_outputs_per_actor
        )

    def __repr__(self) -> str:
        return (
            f"ActorPoolStrategy("
            f"min_size={self.min_size}, "
            f"max_size={self.max_size}, "
            f"initial_size={self.initial_size}, "
            f"max_tasks_in_flight_per_actor={self.max_tasks_in_flight_per_actor}, "
            f"max_num_output_bytes_per_actor={self.max_num_output_bytes_per_actor}, "
            f"max_num_outputs_per_actor={self.max_num_outputs_per_actor}, "
            f"max_concurrent_calls_per_actor={self.max_concurrent_calls_per_actor}, "
            f"max_num_output_bytes_per_actor={self.max_num_output_bytes_per_actor}, "
            f"max_num_outputs_per_actor={self.max_num_outputs_per_actor}, "
            f"num_workers={self.num_workers}, "
            f"enable_true_multi_threading={self.enable_true_multi_threading}, "
            f"ready_to_total_workers_ratio={self.ready_to_total_workers_ratio})"
        )


def get_compute(compute_spec: Union[str, ComputeStrategy]) -> ComputeStrategy:
    if not isinstance(compute_spec, (TaskPoolStrategy, ActorPoolStrategy)):
        raise ValueError(
            "In Ray 2.5, the compute spec must be either "
            f"TaskPoolStrategy or ActorPoolStrategy, was: {compute_spec}."
        )
    elif not compute_spec or compute_spec == "tasks":
        return TaskPoolStrategy()
    elif compute_spec == "actors":
        return ActorPoolStrategy()
    elif isinstance(compute_spec, ComputeStrategy):
        return compute_spec
    else:
        raise ValueError("compute must be one of [`tasks`, `actors`, ComputeStrategy]")


@DeveloperAPI
def maybe_promote_compute_strategy(
    compute_strategy: ComputeStrategy,
    data_context: "DataContext",
) -> ComputeStrategy:
    """Promote a ``TaskPoolStrategy`` to an ``ActorPoolStrategy`` for the
    actor-only backend.

    When the actor-only backend (``RAY_DATA_ACTOR_ONLY_BACKEND``) is enabled,
    transparently promote any ``TaskPoolStrategy`` to an equivalent
    ``ActorPoolStrategy`` so all map ops execute on the actor backend.
    Fixed-size task pools map to fixed-size actor pools; unsized task pools map
    to a default autoscaling actor pool.

    This is self-gated so callers (e.g. ``MapOperator.create``) stay
    backend-agnostic: it is a no-op unless the actor-only backend is enabled.
    """
    from ray.data._internal.execution.execution_flags import actor_only_backend_enabled

    if actor_only_backend_enabled(data_context) and isinstance(
        compute_strategy, TaskPoolStrategy
    ):
        return ActorPoolStrategy(size=compute_strategy.size)
    return compute_strategy
