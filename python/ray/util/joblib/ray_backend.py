import gc
import inspect
import logging
from typing import Any, Dict, Optional, Tuple

from joblib import Parallel
from joblib._parallel_backends import MultiprocessingBackend
from joblib.pool import MemmappingPool

import ray
from ray._common.usage import usage_lib
from ray.util.multiprocessing.pool import Pool, _validate_pool_size

logger = logging.getLogger(__name__)


class RayBackend(MultiprocessingBackend):
    """Run Joblib batches on a Ray multiprocessing pool.

    The pool has a fixed size by default. Set ``min_size``, ``max_size``, or
    ``idle_timeout_s`` to adjust capacity with demand. With ``n_jobs=-1``, an
    explicit ``max_size`` sets the concurrency limit even if the cluster starts
    with no worker CPUs. Joblib runs sequentially with ``n_jobs=1`` or
    ``n_jobs=-1, max_size=1``. For ``n_jobs>1, max_size=1``, Joblib uses
    a dispatch width of two to keep execution on a single remote actor.
    """

    def __init__(
        self,
        nesting_level: Optional[int] = None,
        inner_max_num_threads: Optional[int] = None,
        ray_remote_args: Optional[Dict[str, Any]] = None,
        min_size: Optional[int] = None,
        max_size: Optional[int] = None,
        idle_timeout_s: Optional[float] = None,
        **kwargs,
    ) -> None:
        """Set defaults for pools created by this backend.

        Args:
            nesting_level: Joblib's nesting depth for this backend.
            inner_max_num_threads: Thread limit passed to Joblib's base backend.
            ray_remote_args: Ray actor options, including per-actor resources.
                Each actor requests zero CPUs by default.
            min_size: Minimum actor count to retain when idle.
            max_size: Maximum actor count, capped by a positive ``n_jobs``.
            idle_timeout_s: Seconds an idle actor above ``min_size`` can stay alive.
            **kwargs: Backend options forwarded to ``configure()``, including
                ``initializer``, ``initargs``, and ``maxtasksperchild``.
        """
        usage_lib.record_library_usage("util.joblib")

        self.ray_remote_args = ray_remote_args
        # Joblib passes Pool-specific backend parameters through ``kwargs``.
        # Consume this one before MultiprocessingBackend forwards the rest.
        self.maxtasksperchild = kwargs.pop("maxtasksperchild", None)
        self.min_size = min_size
        self.max_size = max_size
        self.idle_timeout_s = idle_timeout_s
        super().__init__(
            nesting_level=nesting_level,
            inner_max_num_threads=inner_max_num_threads,
        )
        # Joblib 1.5+ stores these arguments on ParallelBackendBase, while
        # older supported versions forward them to object.__init__ and fail.
        # Own them here so Pool arguments have the same behavior across both.
        self.backend_kwargs = dict(kwargs)

    # ray_remote_args is used both in __init__ and configure to allow for it to be
    # set in both `parallel_backend` and `Parallel` respectively

    def configure(
        self,
        n_jobs: int = 1,
        parallel: Optional[Parallel] = None,
        prefer: Optional[str] = None,
        require: Optional[str] = None,
        ray_remote_args: Optional[Dict[str, Any]] = None,
        **memmappingpool_args,
    ) -> int:
        """Construct a Ray Pool without mutating Joblib's global pool classes."""
        memmappingpool_args = {**self.backend_kwargs, **memmappingpool_args}
        min_size = memmappingpool_args.pop("min_size", self.min_size)
        _validate_pool_size("min_size", min_size, 0)
        max_size = memmappingpool_args.pop("max_size", self.max_size)
        idle_timeout_s = memmappingpool_args.pop("idle_timeout_s", self.idle_timeout_s)
        if self.maxtasksperchild is not None:
            memmappingpool_args.setdefault("maxtasksperchild", self.maxtasksperchild)

        if n_jobs == -1 and max_size is None and not ray.is_initialized():
            import os

            if "RAY_ADDRESS" in os.environ:
                logger.info(
                    "Connecting to ray cluster at address='%s'",
                    os.environ["RAY_ADDRESS"],
                )
            else:
                logger.info("Starting local ray cluster")
            ray.init()

        processes, eff_n_jobs = self._job_counts(n_jobs, max_size)
        if eff_n_jobs == 1:
            return super().configure(
                1, parallel, prefer, require, **memmappingpool_args
            )

        if any(value is not None for value in (min_size, max_size, idle_timeout_s)):
            max_size = processes if max_size is None else min(max_size, processes)
            memmappingpool_args["max_size"] = max_size
            if min_size is not None:
                memmappingpool_args["min_size"] = min(min_size, max_size)
            if idle_timeout_s is not None:
                memmappingpool_args["idle_timeout_s"] = idle_timeout_s

        pool_args = _configure_pool_args(memmappingpool_args)
        gc.collect()
        self._pool = Pool(
            processes,
            ray_remote_args=(
                ray_remote_args if ray_remote_args is not None else self.ray_remote_args
            ),
            **pool_args,
        )
        self.parallel = parallel
        return eff_n_jobs

    def _job_counts(self, n_jobs: int, max_size: Optional[int]) -> Tuple[int, int]:
        """Return the local Ray CPU default and Joblib's dispatch width."""
        _validate_pool_size("max_size", max_size, 1)
        if n_jobs == -1:
            if max_size is not None:
                n_jobs = max_size
            elif ray.is_initialized():
                n_jobs = max(int(ray.cluster_resources().get("CPU", 1)), 1)
        processes = super().effective_n_jobs(n_jobs)
        # Joblib 1.5 runs on the driver when told 1. A single remote actor
        # still needs parallel dispatch, even if it requests multiple CPUs.
        width = processes if max_size is None else min(processes, max(2, max_size))
        return processes, width

    def effective_n_jobs(self, n_jobs: int) -> int:
        limit = self._pool._pool_size if self._pool is not None else self.max_size
        return self._job_counts(n_jobs, limit)[1]

    def start_call(self) -> None:
        """Reuse argument snapshots only within one Parallel call."""
        pool = self._pool
        if pool is not None:
            pool._clear_joblib_cache()


_RAY_POOL_PARAMETERS = inspect.signature(Pool.__init__).parameters
_JOBLIB_MEMMAPPING_PARAMETERS = inspect.signature(MemmappingPool.__init__).parameters


def _configure_pool_args(configure_args: Dict[str, Any]) -> Dict[str, Any]:
    """Select Ray Pool options using the installed Joblib/Ray signatures."""
    pool_args = {}
    for key, value in configure_args.items():
        if key == "context":
            continue
        if key == "processes":
            raise TypeError("RayBackend uses n_jobs to set processes")
        if key in _RAY_POOL_PARAMETERS and key != "self":
            pool_args[key] = value
        elif key not in _JOBLIB_MEMMAPPING_PARAMETERS:
            raise TypeError(f"RayBackend got an unexpected Pool argument: {key}")
    return pool_args
