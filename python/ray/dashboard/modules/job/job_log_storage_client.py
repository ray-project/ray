import os
from concurrent.futures import ThreadPoolExecutor
from typing import AsyncIterator, List, Optional, Tuple

import ray
from ray._common.utils import get_or_create_event_loop
from ray.dashboard.modules.job.common import JOB_LOGS_PATH_TEMPLATE
from ray.dashboard.modules.job.utils import fast_tail_last_n_lines, file_tail_iterator


class JobLogStorageClient:
    """Disk storage for stdout / stderr of driver script logs."""

    # Number of last N lines to put in job message upon failure.
    NUM_LOG_LINES_ON_ERROR = 10
    # Maximum number of characters to print out of the logs to avoid
    # HUGE log outputs that bring down the api server
    MAX_LOG_SIZE = 20000

    def __init__(self, executor: Optional[ThreadPoolExecutor] = None):
        # Optional shared executor used to offload blocking file IO off the
        # event loop. When None, IO runs inline (used by tests and callers
        # that don't share an event loop with other modules).
        self._executor = executor

    def _read_all_sync(self, path: str) -> str:
        try:
            with open(path, "r") as f:
                return f.read()
        except FileNotFoundError:
            return ""

    async def get_logs(self, job_id: str) -> str:
        path = self.get_log_file_path(job_id)
        if self._executor is None:
            return self._read_all_sync(path)
        return await get_or_create_event_loop().run_in_executor(
            self._executor, self._read_all_sync, path
        )

    def tail_logs(self, job_id: str) -> AsyncIterator[List[str]]:
        return file_tail_iterator(self.get_log_file_path(job_id))

    async def get_last_n_log_lines(
        self, job_id: str, num_log_lines: int = NUM_LOG_LINES_ON_ERROR
    ) -> str:
        """Returns the last MAX_LOG_SIZE (20000) characters in the last ``num_log_lines`` lines.

        Args:
            job_id: The id of the job whose logs we want to return
            num_log_lines: The number of lines to return.

        Returns:
            Up to ``MAX_LOG_SIZE`` characters drawn from the last
            ``num_log_lines`` lines of the job's log file.
        """
        path = self.get_log_file_path(job_id)
        if self._executor is None:
            return fast_tail_last_n_lines(
                path=path,
                num_lines=num_log_lines,
                max_chars=self.MAX_LOG_SIZE,
            )
        return await get_or_create_event_loop().run_in_executor(
            self._executor,
            fast_tail_last_n_lines,
            path,
            num_log_lines,
            self.MAX_LOG_SIZE,
        )

    def get_log_file_path(self, job_id: str) -> Tuple[str, str]:
        """Get the file path to the logs of a given job.

        For example, ``/tmp/ray/session_date/logs/job-driver-{job_id}.log``.
        """
        return os.path.join(
            ray._private.worker._global_node.get_logs_dir_path(),
            JOB_LOGS_PATH_TEMPLATE.format(submission_id=job_id),
        )
