from typing import (
    TYPE_CHECKING,
    Any,
    Callable,
    Dict,
    List,
    Literal,
    Optional,
    Union,
    get_args,
)

from ray._common.usage.usage_lib import TagKey, record_extra_usage_tag
from ray.train.v2._internal.constants import TRAIN_ANNOTATION_RAY_TRAIN_ANNOTATE
from ray.train.v2._internal.data_integration.interfaces import DatasetShardMetadata
from ray.train.v2._internal.execution.context import get_train_context
from ray.train.v2._internal.execution.train_fn_utils import get_train_fn_utils
from ray.train.v2._internal.util import requires_train_worker
from ray.train.v2.api.context import TrainContext
from ray.train.v2.api.report_config import (
    CheckpointConsistencyMode,
    CheckpointUploadMode,
)
from ray.train.v2.api.validation_config import ValidationTaskConfig
from ray.util.annotations import DeveloperAPI, PublicAPI

if TYPE_CHECKING:
    from ray.data import DataIterator
    from ray.train import Checkpoint
    from ray.train.v2.api.preemption import PreemptionInfo
    from ray.train.v2.api.reported_checkpoint import ReportedCheckpoint

AnnotationSeverity = Literal["info", "warning", "error"]
_ANNOTATION_SEVERITIES = get_args(AnnotationSeverity)


@PublicAPI(stability="stable")
@requires_train_worker(raise_in_tune_session=True)
def report(
    metrics: Dict[str, Any],
    checkpoint: Optional["Checkpoint"] = None,
    checkpoint_dir_name: Optional[str] = None,
    checkpoint_upload_mode: CheckpointUploadMode = CheckpointUploadMode.SYNC,
    delete_local_checkpoint_after_upload: Optional[bool] = None,
    checkpoint_upload_fn: Optional[Callable[["Checkpoint", str], "Checkpoint"]] = None,
    validation: Union[bool, ValidationTaskConfig] = False,
) -> None:
    """Save a checkpoint of the training state so that training can recover from failures.

    The checkpoint is :ref:`persisted to storage <persistent-storage-guide>`.
    If workers fail and Ray Train restarts them, the training function can load
    the latest reported checkpoint with :func:`ray.train.get_checkpoint` and
    resume from it. See the :ref:`fault tolerance guide <train-fault-tolerance>`.

    Ray Train attaches the ``metrics`` to the checkpoint, uses them to decide
    which checkpoints to keep, and returns them in :class:`~ray.train.Result`.
    See :class:`~ray.train.CheckpointConfig`. Ray Train doesn't persist metrics
    reported without a checkpoint, so they don't appear in
    :class:`~ray.train.Result`. ``Result.latest_checkpoint_metrics`` holds the
    metrics of the latest checkpoint, not the metrics of the last call. To track metrics
    over the course of training, log them from the workers to an experiment
    tracking tool instead. See :ref:`train-experiment-tracking-native`.

    If this is called in multiple distributed training workers:

    - Only the metrics reported by the rank 0 worker will be attached to the checkpoint.
    - A checkpoint will be registered as long as one or more workers reports
      checkpoint that is not None.
      See the :ref:`checkpointing guide <train-dl-saving-checkpoints>`.
    - Checkpoints from multiple workers will be merged into one directory
      in persistent storage.
      See :ref:`the distributed checkpointing guide <train-distributed-checkpointing>`.


    .. warning::

        All workers must call `ray.train.report` the same number of times
        so that Ray Train can properly synchronize the training state across
        workers. This method acts as a barrier across all workers, so be sure
        that every worker reaches this method.

    Examples:
        >>> import tempfile  # doctest: +SKIP_EXAMPLE
        >>> import ray.train
        >>> from ray.train.torch import TorchTrainer
        >>> def train_func(config):
        ...     start_epoch = 0
        ...
        ...     # Resume from the latest reported checkpoint after a failure.
        ...     checkpoint = ray.train.get_checkpoint()
        ...     if checkpoint:
        ...         with checkpoint.as_directory() as checkpoint_dir:
        ...             # Load the model and optimizer state...
        ...             # start_epoch = ... + 1
        ...             pass
        ...
        ...     for epoch in range(start_epoch, config.get("num_epochs", 10)):
        ...         # Do training...
        ...
        ...         metrics = {"loss": ...}
        ...
        ...         with tempfile.TemporaryDirectory() as temp_checkpoint_dir:
        ...            # Save the checkpoint...
        ...            # torch.save(...)
        ...
        ...             checkpoint = ray.train.Checkpoint.from_directory(temp_checkpoint_dir)
        ...
        ...             # Example: Only the rank 0 worker uploads the checkpoint.
        ...             if ray.train.get_context().get_world_rank() == 0:
        ...                 ray.train.report(metrics, checkpoint=checkpoint)
        ...             else:
        ...                 ray.train.report(metrics, checkpoint=None)
        >>> trainer = TorchTrainer(
        ...     train_func, scaling_config=ray.train.ScalingConfig(num_workers=2)
        ... )

    Args:
        metrics: The metrics to attach to the checkpoint, such as the
            validation loss. Ray Train uses them to rank checkpoints.
        checkpoint: The checkpoint to persist. Workers that don't hold any
            checkpoint data, such as non-zero ranks in data-parallel training,
            pass ``None``.
        checkpoint_dir_name: Custom name for the checkpoint directory.
            If not provided, a unique directory name will be automatically generated.
            If provided, it must be unique across all checkpoints per worker to avoid
            naming collisions. Consider including identifiers such as the epoch or batch
            index in the name.
        checkpoint_upload_mode: The manner in which we want to upload the checkpoint.
            Defaults to uploading the checkpoint synchronously.
            This works when no checkpoint is provided but is not useful in that case.
        delete_local_checkpoint_after_upload: Whether to delete the checkpoint after it is uploaded.
        checkpoint_upload_fn: A user defined function that will be called with the
            checkpoint to upload it. If not provided, defaults to using the `pyarrow.fs.copy_files`
            utility for copying to the destination `storage_path`.
        validation: [Alpha] If True, triggers validation with default kwargs from validation_config.
            If a ValidationTaskConfig, validation is run using fn_kwargs merged with validation_config
            defaults, with fn_kwargs taking precedence on conflicts, and with its timeout_s,
            if set, replacing the default timeout. If False, no validation.
    """
    if validation and not checkpoint:
        raise ValueError("Validation requires a checkpoint to be provided.")

    if delete_local_checkpoint_after_upload is None:
        delete_local_checkpoint_after_upload = (
            checkpoint_upload_mode.default_delete_local_checkpoint_after_upload()
        )

    if checkpoint:
        record_extra_usage_tag(
            TagKey.TRAIN_CHECKPOINT_MODE, checkpoint_upload_mode.value
        )
        if validation:
            record_extra_usage_tag(TagKey.TRAIN_ASYNCHRONOUS_VALIDATION, "1")

    get_train_fn_utils().report(
        metrics=metrics,
        checkpoint=checkpoint,
        checkpoint_dir_name=checkpoint_dir_name,
        checkpoint_upload_mode=checkpoint_upload_mode,
        delete_local_checkpoint_after_upload=delete_local_checkpoint_after_upload,
        checkpoint_upload_fn=checkpoint_upload_fn,
        validation=validation,
    )


@PublicAPI(stability="stable")
@requires_train_worker(raise_in_tune_session=True)
def get_context() -> TrainContext:
    """Get or create a singleton training context.

    The context is only available within a function passed to Ray Train.

    See the :class:`~ray.train.TrainContext` API reference to see available methods.

    Returns:
        The :class:`~ray.train.TrainContext` for the current worker.
    """
    return get_train_fn_utils().get_context()


@PublicAPI(stability="alpha")
@requires_train_worker(raise_in_tune_session=True)
def get_preemption_info() -> Optional["PreemptionInfo"]:
    """Return the imminent preemption info for the current worker, or ``None``.

    Returns ``None`` until a node hosting one of the workers is being preempted
    (e.g. a spot instance reclaim). The recommended reaction is to save a
    just-in-time checkpoint and keep training: when the node is actually
    preempted, Ray Train restarts the run and resumes it from the latest
    checkpoint, retrying against ``FailureConfig.max_preemption_failures``.
    A run that returns cleanly always finishes, whether or not a preemption
    is in progress.

    .. warning::

        All workers must call `ray.train.get_preemption_info` the same number of
        times so that Ray Train can agree on a single value across all workers.
        This method acts as a barrier across all workers, so be sure that every
        worker reaches this method.

    Examples:
        >>> import ray.train  # doctest: +SKIP_EXAMPLE
        >>> def train_func(config):
        ...     saved_on_preemption = False
        ...     for step in range(config["total_steps"]):
        ...         # ... normal training step (with your usual periodic
        ...         # checkpointing) ...
        ...
        ...         preemption_info = ray.train.get_preemption_info()
        ...         if preemption_info is not None and not saved_on_preemption:
        ...             ray.train.report(metrics, checkpoint=checkpoint)
        ...             saved_on_preemption = True

    Returns:
        A :class:`~ray.train.PreemptionInfo` with the affected node ids / world
        ranks and the reclaim deadline, or ``None`` if no preemption has been
        detected.
    """
    return get_train_fn_utils().get_preemption_info()


@PublicAPI(stability="stable")
@requires_train_worker(raise_in_tune_session=True)
def get_checkpoint() -> Optional["Checkpoint"]:
    """Access the latest reported checkpoint to resume from if one exists.

    See :ref:`the checkpoint loading guide <train-dl-loading-checkpoints>` for more details.

    Examples:
        >>> import tempfile  # doctest: +SKIP_EXAMPLE
        >>> import ray.train
        >>> from ray.train.torch import TorchTrainer
        >>> def train_func(config):
        ...     start_epoch = 0
        ...     checkpoint = ray.train.get_checkpoint()
        ...     if checkpoint:
        ...         with checkpoint.as_directory() as checkpoint_dir:
        ...             # Load back training state
        ...             ...
        ...
        ...     for epoch in range(start_epoch, config.get("num_epochs", 10)):
        ...         # Do training...
        ...
        ...         metrics = {"loss": ...}
        ...
        ...         with tempfile.TemporaryDirectory() as temp_checkpoint_dir:
        ...            # Save the checkpoint...
        ...
        ...             checkpoint = ray.train.Checkpoint.from_directory(temp_checkpoint_dir)
        ...             ray.train.report(metrics, checkpoint=checkpoint)
        >>> trainer = TorchTrainer(
        ...     train_func, scaling_config=ray.train.ScalingConfig(num_workers=2)
        ... )

    Returns:
        Checkpoint object if the session is currently being resumed.
            Otherwise, return None.
    """
    return get_train_fn_utils().get_checkpoint()


@PublicAPI(stability="alpha")
@requires_train_worker()
def get_all_reported_checkpoints(
    consistency_mode: CheckpointConsistencyMode = CheckpointConsistencyMode.VALIDATED,
    timeout_s: Optional[float] = None,
) -> List["ReportedCheckpoint"]:
    """Get all the reported checkpoints so far.

    Blocks until Ray Train has finished processing every in-flight `ray.train.report` call.

    Examples:
        >>> import tempfile
        >>> import ray.train
        >>> from ray.train.torch import TorchTrainer
        >>> def train_func(config):
        ...     start_epoch = 0
        ...
        ...     for epoch in range(start_epoch, config.get("num_epochs", 2)):
        ...         # Do training...
        ...
        ...         metrics = {"loss": 0.1}
        ...
        ...         with tempfile.TemporaryDirectory() as temp_checkpoint_dir:
        ...            # Save the checkpoint...
        ...
        ...             checkpoint = ray.train.Checkpoint.from_directory(temp_checkpoint_dir)
        ...             ray.train.report(metrics, checkpoint=checkpoint)
        ...
        ...     reported_checkpoints = ray.train.get_all_reported_checkpoints()
        ...     # Report artifacts/metrics to experiment tracking framework...
        >>> trainer = TorchTrainer(
        ...     train_func, scaling_config=ray.train.ScalingConfig(num_workers=2)
        ... )
        >>> print("[ignore]"); trainer.fit()  # doctest: +ELLIPSIS
        [ignore]...

    Args:
        consistency_mode: Read semantics for checkpoint retrieval during an ongoing run.
            Defaults to CheckpointConsistencyMode.VALIDATED.
            See :class:`~ray.train.CheckpointConsistencyMode` for more details.
        timeout_s: Timeout in seconds to collecting checkpoint and validation information.
            Defaults to None to wait indefinitely.

    Returns:
        List of ReportedCheckpoint objects that represent the checkpoints and
        corresponding metrics reported by the workers.
    """
    return get_train_fn_utils().get_all_reported_checkpoints(
        consistency_mode=consistency_mode, timeout_s=timeout_s
    )


@PublicAPI(stability="stable")
@requires_train_worker()
def get_dataset_shard(
    dataset_name: Optional[str] = None,
    state_dict: Optional[Dict[str, Any]] = None,
) -> Optional["DataIterator"]:
    """Returns the :class:`ray.data.DataIterator` shard for this worker.

    Call :meth:`~ray.data.DataIterator.iter_torch_batches` or
    :meth:`~ray.data.DataIterator.to_tf` on this shard to convert it to the
    appropriate framework-specific data type.

    By default, Ray Train splits datasets with a push-based streaming split, which
    sends blocks directly to this train worker. Iterate over the shard of a split
    dataset inside this train worker. Passing the shard to a Ray task or to another
    actor and iterating over it there raises an error. If you need that pattern, set
    the ``RAY_TRAIN_USE_PUSH_BASED_STREAMING_SPLIT=0`` environment variable to use the
    pull-based :meth:`Dataset.streaming_split <ray.data.Dataset.streaming_split>`.

    Examples:
        >>> import ray.train
        >>> from ray.train.torch import TorchTrainer
        >>> def train_fn_per_worker(config):
        ...     ...
        ...     for epoch in range(2):
        ...         # Trainer will automatically handle sharding.
        ...         data_shard = ray.train.get_dataset_shard("train")
        ...         for batch in data_shard.iter_torch_batches():
        ...             ...
        >>> train_dataset = ray.data.read_csv("s3://anonymous@ray-example-data/iris.csv")
        >>> trainer = TorchTrainer(
        ...     train_fn_per_worker,
        ...     scaling_config=ray.train.ScalingConfig(num_workers=2),
        ...     datasets={"train": train_dataset}
        ... )
        >>> print("[ignore]"); trainer.fit()  # doctest: +ELLIPSIS
        [ignore]...

    Args:
        dataset_name: If a Dictionary of Datasets was passed to ``Trainer``, then
            specifies which dataset shard to return.
        state_dict: [Experimental] Optional state dict to restore the dataset iterator.
            This requires data iterator checkpointing to be enabled via
            ``ray.train.DataConfig(dataset_checkpoint_configs=...)``, and the state
            dict must be one that was saved with ``DataIterator.state_dict()``.

    Returns:
        The ``DataIterator`` shard to use for this worker.
        If no dataset is passed into Trainer, then return None.
    """
    train_fn_utils = get_train_fn_utils()
    return train_fn_utils.get_dataset_shard(
        DatasetShardMetadata(
            dataset_name=dataset_name,
            world_rank=train_fn_utils.get_context().get_world_rank(),
            state_dict=state_dict,
        )
    )


@DeveloperAPI
@requires_train_worker(raise_in_tune_session=True)
def annotate(
    message: str,
    severity: AnnotationSeverity = "info",
    rank_zero_only: bool = True,
    **fields: Any,
) -> None:
    """Emit a custom annotation that Grafana can visualize.

    Use this to mark a moment of interest on the same timeline as your training
    metrics, such as an evaluation completing, a learning-rate change, or a
    phase transition. Annotations are off by default, so this does nothing
    unless the cluster operator sets ``RAY_ANNOTATIONS_ENABLED=1`` and ships
    the annotation log lines to Loki. See
    :ref:`Overlay event annotations on the dashboards
    <grafana-dashboard-annotations>`.

    You control what the dashboard tooltip shows. Grafana shows the ``message``
    as the annotation text, and shows any ``**fields`` together as a single JSON
    tag. All custom annotations share one dashboard layer, because Ray emits
    them under a fixed internal event name, and ``severity`` colors them.

    Example:

        >>> import ray.train  # doctest: +SKIP
        >>> def train_func(config):  # doctest: +SKIP
        ...    for epoch in range(config["num_epochs"]):
        ...        # Do training...
        ...        ray.train.annotate(
        ...            message=f"Finished epoch {epoch}",
        ...            epoch=epoch,
        ...            loss=loss,
        ...        )

    Args:
        message: Human-readable description of the event. Grafana shows it as
            the annotation text and tooltip. Ray emits it as the ``message``
            field.
        severity: One of ``"info"``, ``"warning"`` or ``"error"``. Defaults to
            ``"info"``. It selects which of the Train dashboard's custom
            annotation layers the event shows under, and so its color.
        rank_zero_only: If ``True``, the default, only the rank 0 worker emits
            the annotation, producing a single point on the dashboard. If
            ``False``, every worker emits its own annotation and carries
            ``ray_train_worker_world_rank`` for LogQL to distinguish ranks.
        **fields: Arbitrary additional key-value pairs to include in the emitted
            JSON payload, such as ``epoch=3`` or ``loss=0.1``. Ray serializes
            them together into a single JSON string under the ``custom_fields``
            key, so the dashboard annotation displays them as one JSON tag.
            Because ``custom_fields`` parses as a single string label, LogQL
            can't filter on individual keys within it. Filter on ``severity``,
            or on the run and rank tags, instead.
    """
    # Raised on every rank, whether or not annotations are enabled: an invalid
    # severity matches none of the dashboard layers, so it would never show.
    if severity not in _ANNOTATION_SEVERITIES:
        raise ValueError(
            f"Invalid annotation severity {severity!r}. Expected one of "
            f"{', '.join(repr(s) for s in _ANNOTATION_SEVERITIES)}."
        )

    try:
        train_context = get_train_context()
    except Exception:
        # No worker train context (called outside a Train worker), not an
        # annotation failure
        return

    if rank_zero_only and train_context.get_world_rank() != 0:
        return

    train_context.annotation_emitter.emit(
        event=TRAIN_ANNOTATION_RAY_TRAIN_ANNOTATE,
        message=message,
        severity=severity,
        # Serialized into a single field rather than one per key, so that the
        # dashboard can show them as one tag without knowing their names.
        **({"custom_fields": fields} if fields else {}),
    )
