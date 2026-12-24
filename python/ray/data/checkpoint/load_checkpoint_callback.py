import logging
from dataclasses import dataclass
from typing import Optional

from ray.data._internal.execution.execution_callback import (
    ExecutionCallback,
)
from ray.data._internal.execution.streaming_executor import StreamingExecutor
from ray.data.checkpoint import CheckpointConfig
from ray.data.checkpoint.generated_id import GeneratedIdCheckpoint
from ray.data.datasource.path_util import _unwrap_protocol

logger = logging.getLogger(__name__)


@dataclass
class CheckpointRestoreStats:
    """Stats about the checkpoint loaded by one dataset execution.

    Loading fills in whether a checkpoint with committed rows was restored,
    how many IDs and bytes it held, and how long the load took. Generated-ID
    loading also records the done read units and partly committed row groups.
    """

    restored: bool = False
    num_committed_ids: Optional[int] = None
    committed_size_bytes: Optional[int] = None
    load_duration_s: Optional[float] = None
    # ``generated_id_column`` only.
    num_done_read_units: Optional[int] = None
    num_partial_row_groups: Optional[int] = None


class LoadCheckpointCallback(ExecutionCallback):
    """ExecutionCallback that handles checkpoints. This Callback is responsible for
    deleting the checkpoint directory when these conditions are met:
    1. `delete_checkpoint_on_success` is True.
    2. The job finishes successfully.

    For ``generated_id_column`` configs it also loads the checkpoint when
    execution starts; the planned ``ListFiles`` / ``ReadFiles`` operators
    read it through :meth:`load_checkpoint`.
    """

    def __init__(
        self,
        config: CheckpointConfig,
        *,
        delete_on_execution_success: bool = True,
        checkpoint_restore_stats: Optional[CheckpointRestoreStats] = None,
    ):
        assert config is not None
        self._config = config
        self._delete_on_execution_success = delete_on_execution_success
        self._generated_id_checkpoint: Optional[GeneratedIdCheckpoint] = None
        self.checkpoint_restore_stats = checkpoint_restore_stats or (
            CheckpointRestoreStats()
        )

    @property
    def config(self) -> CheckpointConfig:
        return self._config

    def before_execution_starts(self, executor: StreamingExecutor):
        assert self._config is executor._data_context.checkpoint_config
        # A run that doesn't restore (e.g. a later epoch) plans no operator
        # that reads the checkpoint, so don't load it.
        if self._config.has_generated_id_column and self._config._should_restore:
            # Lazy import: ``checkpoint_filter`` imports ``ray.data.context``.
            from ray.data.checkpoint.checkpoint_filter import (
                GeneratedIdColumnCheckpointManager,
            )

            # Pending checkpoints were already cleaned up while planning.
            manager = GeneratedIdColumnCheckpointManager(
                self._config, executor._data_context
            )
            checkpoint = manager.load_generated_id_checkpoint()
            self._generated_id_checkpoint = checkpoint
            checkpoint_restore_stats = self.checkpoint_restore_stats
            checkpoint_restore_stats.num_done_read_units = len(
                checkpoint.done_unit_ids
            )
            checkpoint_restore_stats.num_partial_row_groups = (
                checkpoint.partial_masks.num_rows
            )
            checkpoint_restore_stats.restored = (
                checkpoint_restore_stats.num_done_read_units
                + checkpoint_restore_stats.num_partial_row_groups
                > 0
            )
            checkpoint_restore_stats.num_committed_ids = manager.num_checkpointed_ids
            checkpoint_restore_stats.committed_size_bytes = (
                manager.checkpoint_committed_size_bytes
            )
            load_duration_s = manager.checkpoint_load_duration_s
            if load_duration_s is not None:
                checkpoint_restore_stats.load_duration_s = (
                    checkpoint_restore_stats.load_duration_s or 0.0
                ) + load_duration_s

    def load_checkpoint(self) -> GeneratedIdCheckpoint:
        """Return the generated-ID checkpoint loaded when execution started."""
        assert self._generated_id_checkpoint is not None, (
            "The generated-ID checkpoint is loaded when execution starts; "
            "only generated_id_column configs load one."
        )
        return self._generated_id_checkpoint

    def _delete_checkpoint(self):
        checkpoint_path_unwrapped = _unwrap_protocol(self._config.checkpoint_path)
        filesystem = self._config.filesystem
        filesystem.delete_dir(checkpoint_path_unwrapped)

    def after_execution_succeeds(self, executor: StreamingExecutor):
        assert self._config is executor._data_context.checkpoint_config

        # Disable checkpoint restoration for subsequent executions
        # of the same dataset (e.g., later epochs).
        self._config._should_restore = False

        # Delete checkpoint data.
        try:
            if (
                self._delete_on_execution_success
                and self._config.delete_checkpoint_on_success
            ):
                self._delete_checkpoint()
        except Exception:
            logger.warning("Failed to delete checkpoint data.", exc_info=True)

    def after_execution_fails(self, executor: StreamingExecutor, error: Exception):
        assert self._config is executor._data_context.checkpoint_config
