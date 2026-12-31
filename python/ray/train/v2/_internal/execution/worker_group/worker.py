import logging
import os
import queue
import socket
import sys
import threading
import time
from dataclasses import dataclass, replace
from functools import cached_property, wraps
from typing import (
    TYPE_CHECKING,
    Callable,
    Dict,
    List,
    Optional,
    Sequence,
    TypeVar,
    Union,
)

import ray
import ray._private.ray_constants as ray_constants
from .thread_runner import ThreadRunner
from ray.actor import ActorHandle
from ray.data._internal.iterator.push_split_iterator import (
    PushSplitReceiverMixin,
)
from ray.train import Checkpoint
from ray.train.health._internal.probe_utils import OnDemandPolls, ScheduledProbe
from ray.train.health.probe import ProbeResult, WorkerProbe
from ray.train.v2._internal.constants import (
    DEFAULT_ENABLE_WORKER_LOGGING,
    ENABLE_WORKER_STRUCTURED_LOGGING_ENV_VAR,
)
from ray.train.v2._internal.execution.callback import (
    TrainContextCallback,
    WorkerCallback,
)
from ray.train.v2._internal.execution.context import (
    DistributedContext,
    ExecutionContext,
    TrainContext,
    TrainRunContext,
    get_train_context,
    set_train_context,
)
from ray.train.v2._internal.execution.preemption import (
    PreemptionContext,
    PreemptionInfo,
)
from ray.train.v2._internal.execution.storage import StorageContext
from ray.train.v2._internal.execution.train_fn_utils import (
    DistributedTrainFnUtils,
    set_train_fn_utils,
)
from ray.train.v2._internal.execution.training_report import _TrainingReport
from ray.train.v2._internal.execution.worker_group.poll import WorkerStatus
from ray.train.v2._internal.logging.logging import LoggingManager
from ray.train.v2._internal.logging.patch_print import patch_print_function
from ray.train.v2._internal.util import ObjectRefWrapper
from ray.types import ObjectRef

if TYPE_CHECKING:
    from ray.train.v2._internal.data_integration.interfaces import DatasetShardProvider

T = TypeVar("T")

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class ActorMetadata:
    hostname: str
    node_id: str
    node_ip: str
    pid: int
    accelerator_ids: Dict[str, List[Union[int, str]]]

    @property
    def gpu_ids(self) -> List[Union[int, str]]:
        return self.accelerator_ids.get("GPU", [])

    @cached_property
    def _repr(self) -> str:
        indent = "  "
        repr_lines = [
            "ActorMetadata(",
            f"{indent}hostname={repr(self.hostname)},",
            f"{indent}node_id={repr(self.node_id)},",
            f"{indent}node_ip={repr(self.node_ip)},",
            f"{indent}pid={repr(self.pid)},",
        ]
        non_empty_accelerator_ids = {k: v for k, v in self.accelerator_ids.items() if v}
        if non_empty_accelerator_ids:
            repr_lines.append(f"{indent}accelerator_ids={non_empty_accelerator_ids},")

        repr_lines.append(")")
        return "\n".join(repr_lines)

    def __repr__(self) -> str:
        return self._repr


@dataclass
class Worker:
    actor: ActorHandle
    metadata: ActorMetadata
    resources: Dict[str, float]
    distributed_context: Optional[DistributedContext] = None
    log_file_path: Optional[str] = None
    placement_group_bundle_index: Optional[int] = None

    @cached_property
    def _repr(self) -> str:
        indent = "  "
        metadata_repr = repr(self.metadata).replace("\n", f"\n{indent}")
        context_repr = repr(self.distributed_context).replace("\n", f"\n{indent}")

        repr_lines = [
            "Worker(",
            f"{indent}actor={repr(self.actor)},",
            f"{indent}metadata={metadata_repr},",
            f"{indent}distributed_context={context_repr},",
            f"{indent}log_file_path={repr(self.log_file_path)},",
            ")",
        ]
        return "\n".join(repr_lines)

    def __repr__(self) -> str:
        return self._repr

    def execute_async(self, fn: Callable[..., T], *fn_args, **fn_kwargs) -> ObjectRef:
        """Execute ``func`` on worker.

        Args:
            fn: The function to execute on the worker.
            *fn_args: Positional arguments to forward to ``fn``.
            **fn_kwargs: Keyword arguments to forward to ``fn``.

        Returns:
            (ObjectRef) An ObjectRef representing the output of func.

        """
        return self.actor.execute.options(name=f"execute.{fn.__name__}").remote(
            fn, *fn_args, **fn_kwargs
        )


class RayTrainWorker(PushSplitReceiverMixin):
    def __init__(self):
        self._callbacks: List[WorkerCallback] = []
        self._pending_report: Optional[_TrainingReport] = None
        self._pending_report_seq: int = 0

    def execute(self, fn: Callable[..., T], *fn_args, **fn_kwargs) -> T:
        return fn(*fn_args, **fn_kwargs)

    def run_train_fn(self, train_fn_ref: ObjectRefWrapper[Callable[[], None]]):
        """Run the training function in a separate thread.

        This function should return immediately, freeing up the main actor thread
        to perform other tasks such as polling the status.
        """
        try:
            train_fn = train_fn_ref.get()
        except Exception as e:
            logger.error(f"Error deserializing the training function: {e}")
            raise

        @wraps(train_fn)
        def train_fn_with_final_checkpoint_flush():
            result = train_fn()
            get_train_context().checkpoint_upload_threadpool.shutdown()

            if "torch" in sys.modules:
                from ray.air._internal.torch_utils import contains_tensor

                if contains_tensor(result):
                    raise ValueError(
                        "Returning objects containing Torch tensors from the "
                        "training function is not supported as it will throw an "
                        "exception on deserialization. You can either convert "
                        "the tensors to Python objects (ex: `.numpy()`, "
                        "`.item()`, etc.) or save tensors as part of the "
                        "checkpoint files instead."
                    )

            return result

        # Create and start the training thread.
        logger.debug(
            f"Rank {get_train_context().get_world_rank()}: Launching training function."
        )
        get_train_context().execution_context.training_thread_runner.run(
            train_fn_with_final_checkpoint_flush
        )

    def get_metadata(self) -> ActorMetadata:
        return ActorMetadata(
            hostname=socket.gethostname(),
            node_id=ray.get_runtime_context().get_node_id(),
            node_ip=ray.util.get_node_ip_address(),
            pid=os.getpid(),
            accelerator_ids=ray.get_runtime_context().get_accelerator_ids(),
        )

    def mark_preempt(self, info: PreemptionInfo) -> None:
        """Store an incoming preemption signal for the UDF to read.

        Called by the PreemptionWatcher on every worker when a preemption
        affecting the worker group is detected.
        """
        train_context = get_train_context()
        rank = train_context.get_world_rank()
        train_context.preemption_context.preemption_info = info
        logger.info(
            "Rank %d received preemption signal "
            "(this_worker_preempted=%s, preempted_ranks=%s, deadline_ms=%s).",
            rank,
            rank in info.preempted_ranks,
            info.preempted_ranks,
            info.deadline_ms,
        )

    def poll_status(self, ack_report_seq: Optional[int] = None) -> WorkerStatus:
        train_context = get_train_context()
        execution_context = train_context.execution_context

        if ack_report_seq is None:
            if self._pending_report is not None:
                training_report = self._pending_report
                self._pending_report = None
                training_report_seq = self._pending_report_seq
            else:
                try:
                    training_report = execution_context.result_queue.get_nowait()
                    execution_context.result_queue.task_done()
                    self._pending_report_seq += 1
                    training_report_seq = self._pending_report_seq
                except queue.Empty:
                    training_report = None
                    training_report_seq = None
        else:
            # Keep the last popped report until the controller acknowledges its
            # sequence number so a lost poll reply does not drop it.
            if (
                self._pending_report is not None
                and ack_report_seq >= self._pending_report_seq
            ):
                self._pending_report = None

            if self._pending_report is None:
                try:
                    self._pending_report = execution_context.result_queue.get_nowait()
                    execution_context.result_queue.task_done()
                    self._pending_report_seq += 1
                except queue.Empty:
                    pass

            training_report = self._pending_report
            training_report_seq = (
                self._pending_report_seq if training_report is not None else None
            )

        error = execution_context.training_thread_runner.get_error()

        # TODO: The running state should not be conflated with queue flushing.
        # Running should only be true if the user code is still running.
        # This relies on `worker_group_status.finished` returning False
        # until all training results have been flushed.
        running = execution_context.training_thread_runner.is_running() or (
            training_report is not None
        )

        return_value = (
            execution_context.training_thread_runner.get_return_value()
            if not running
            else None
        )

        with train_context.health_lock:
            probe_results = dict(train_context.probe_results)
            health_report = train_context.health_report

        return WorkerStatus(
            running=running,
            error=error,
            training_report=training_report,
            return_value=return_value,
            preemption_info=train_context.preemption_context.preemption_info,
            probe_results=probe_results,
            health_report=health_report,
            training_report_seq=training_report_seq,
        )

    def _sample_probe(self, scheduled_probe: ScheduledProbe) -> None:
        """Poll the probe every ``poll_interval_s``, from the start of one poll
        to the start of the next, until the worker exits.

        Args:
            scheduled_probe: The probe and its interval.
        """
        probe = scheduled_probe.probe
        train_context = get_train_context()
        while True:
            started = time.monotonic()
            result = poll_probe(probe)
            # Each probe's thread writes here while poll_status() copies the dict.
            with train_context.health_lock:
                train_context.probe_results[probe.probe_name()] = result
            elapsed_s = time.monotonic() - started
            time.sleep(max(0.0, scheduled_probe.poll_interval_s - elapsed_s))

    def clear_result_queue(self) -> bool:
        """Drain the result queue, discarding any pending training reports.

        Returns:
            True if the queue had at least one result, False if it was empty.
        """
        execution_context = get_train_context().execution_context
        had_result = self._pending_report is not None
        self._pending_report = None
        while True:
            try:
                execution_context.result_queue.get_nowait()
                execution_context.result_queue.task_done()
                had_result = True
            except queue.Empty:
                break
        return had_result

    def shutdown(self):
        """Shutdown the worker.

        This method is not doing the real shutdown, but it is used by the worker
        group to signal the worker to stop running the training function.
        Any shutdown worker callbacks can hook on this method to implement the
        corresponding shutdown logic. Note that the shutdown logic needs to be
        thread-safe if it is running in a separate thread.
        """
        for callback in self._callbacks:
            callback.before_worker_shutdown()

    def init_train_context(
        self,
        train_run_context: TrainRunContext,
        distributed_context: DistributedContext,
        synchronization_actor: ActorHandle,
        storage_context: StorageContext,
        worker_callbacks: List[Union[WorkerCallback, TrainContextCallback]],
        controller_actor: ActorHandle,
        dataset_shard_provider: Optional["DatasetShardProvider"] = None,
        checkpoint: Optional[Checkpoint] = None,
        has_validation_fn: Optional[bool] = None,
        current_report_index: int = 0,
        worker_probes: Sequence[ScheduledProbe] = (),
    ):
        self._callbacks = [c for c in worker_callbacks if isinstance(c, WorkerCallback)]
        self._pending_report = None
        self._pending_report_seq = 0
        context_callbacks_to_propagate = [
            c for c in worker_callbacks if isinstance(c, TrainContextCallback)
        ]
        context = TrainContext(
            train_run_context=train_run_context,
            distributed_context=distributed_context,
            execution_context=ExecutionContext(
                synchronization_actor=synchronization_actor,
                # Make the queue size 1 to avoid building up too
                # many unprocessed results.
                result_queue=queue.Queue(maxsize=1),
                training_thread_runner=ThreadRunner(),
                train_context_callbacks=context_callbacks_to_propagate,
            ),
            storage_context=storage_context,
            preemption_context=PreemptionContext(),
            controller_actor=controller_actor,
            checkpoint=checkpoint,
            dataset_shard_provider=dataset_shard_provider,
            has_validation_fn=has_validation_fn,
            current_report_index=current_report_index,
        )
        # Configure the train and root logger for the worker processes.
        if ray_constants.env_bool(
            ENABLE_WORKER_STRUCTURED_LOGGING_ENV_VAR, DEFAULT_ENABLE_WORKER_LOGGING
        ):
            LoggingManager.configure_worker_logger(context)
        patch_print_function()
        # Set the train context global variable for the worker.
        set_train_context(context)

        # user facing train fn utils
        set_train_fn_utils(DistributedTrainFnUtils())

        for scheduled_probe in worker_probes:
            name = scheduled_probe.probe.probe_name()
            threading.Thread(
                target=self._sample_probe,
                args=(scheduled_probe,),
                name=f"WorkerProbe-{name}-{scheduled_probe.poll_interval_s:g}s",
                daemon=True,
            ).start()

        for callback in self._callbacks:
            callback.after_init_train_context()


def poll_probe(probe: WorkerProbe) -> ProbeResult:
    """Poll a probe. A result without a ``timestamp_s`` is stamped with the time
    the probe returned, and a poll that raises or does not return a
    ``ProbeResult`` returns a result with the ``error``."""
    try:
        result = probe.poll()
        if not isinstance(result, ProbeResult):
            raise TypeError(
                f"{probe.probe_name()}.poll() returned {type(result).__name__}, "
                "not a ProbeResult."
            )
    except Exception as e:
        return ProbeResult(timestamp_s=time.time(), error=e)
    if result.timestamp_s is None:
        result = replace(result, timestamp_s=time.time())
    return result


def start_on_demand_probes(probes: List[WorkerProbe], timeout_s: float) -> None:
    """Start polling probes once on this worker, each in a thread of its own,
    and return. Get their results with ``get_on_demand_probe_results()``.

    Args:
        probes: The probes to poll.
        timeout_s: How long the probes have to return.
    """
    get_train_context().on_demand_polls = OnDemandPolls(probes, poll_probe, timeout_s)


def get_on_demand_probe_results() -> Optional[Dict[str, ProbeResult]]:
    """Get the results of the probes that ``start_on_demand_probes()`` polls.

    Returns:
        ``{probe name: ProbeResult}``, with a ``TimeoutError`` result for each
        probe still running after the ``timeout_s`` they were started with.
        ``None`` while a probe is still running within it.

    Raises:
        RuntimeError: If no on-demand probes were started on this worker.
    """
    polls = get_train_context().on_demand_polls
    if polls is None:
        raise RuntimeError("No on-demand probes were started on this worker.")
    return polls.results()
