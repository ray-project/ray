import contextlib
import copy
import enum
import importlib
import logging
import os
import threading
import warnings
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, Dict, List, Optional, Type, Union

from ray._common.utils import env_bool, env_float, env_integer, env_tuple
from ray._private.worker import global_worker
from ray.data._internal.logging import update_dataset_logger_for_worker
from ray.data.checkpoint import CheckpointBackend, CheckpointConfig
from ray.util.annotations import DeveloperAPI, RayDeprecationWarning
from ray.util.scheduling_strategies import SchedulingStrategyT

if TYPE_CHECKING:
    from ray.data._internal.execution.execution_callback import ExecutionCallback
    from ray.data._internal.execution.interfaces import ExecutionOptions
    from ray.data._internal.issue_detection.issue_detector_configuration import (
        IssueDetectorsConfiguration,
    )
    from ray.data._internal.tensor_extensions.arrow import FixedShapeTensorFormat

logger = logging.getLogger(__name__)

# The context singleton on this process.
_default_context: "Optional[DataContext]" = None
_context_lock = threading.Lock()


# Deprecated value of ``ShuffleStrategy.SHUFFLE_V2``, still accepted when
# constructing the enum from a string (i.e. by
# ``RAY_DATA_DEFAULT_SHUFFLE_STRATEGY`` or when assigning
# ``DataContext.shuffle_strategy``).
_DEPRECATED_SHUFFLE_V2_VALUE = "hash_shuffle_v2"


@DeveloperAPI(stability="alpha")
class ShuffleStrategy(str, enum.Enum):
    """Shuffle strategy determines shuffling algorithm employed by operations
    like aggregate, repartition, etc. ``HASH_SHUFFLE`` and the two
    ``SORT_SHUFFLE_*`` strategies are deprecated and removed in Ray 2.64."""

    # TODO(youcheng): remove these three deprecated members in Ray 2.64.
    SORT_SHUFFLE_PULL_BASED = "sort_shuffle_pull_based"
    SORT_SHUFFLE_PUSH_BASED = "sort_shuffle_push_based"
    HASH_SHUFFLE = "hash_shuffle"
    SHUFFLE_V2 = "shuffle_v2"
    GPU_SHUFFLE = "gpu_shuffle"

    # Deprecated alias of ``SHUFFLE_V2`` (this strategy is no longer specific
    # to hash-partitioning). Enum members sharing a value are aliases of each
    # other, hence this resolves to ``SHUFFLE_V2`` itself and is excluded from
    # iteration over the strategies.
    HASH_SHUFFLE_V2 = "shuffle_v2"

    @classmethod
    def _missing_(cls, value):
        if value == _DEPRECATED_SHUFFLE_V2_VALUE:
            warnings.warn(
                f"`{_DEPRECATED_SHUFFLE_V2_VALUE}` shuffle strategy is deprecated, "
                f"please use `{cls.SHUFFLE_V2.value}` instead.",
                DeprecationWarning,
                stacklevel=2,
            )

            return cls.SHUFFLE_V2

        return None


# TODO(youcheng): remove the deprecated strategies and everything warning with
# this version in Ray 2.64.
SHUFFLE_V1_REMOVAL_VERSION = "2.64"

# A tuple, not a set, so that a plain string value matches through `str.__eq__`.
_DEPRECATED_SHUFFLE_STRATEGIES = (
    ShuffleStrategy.HASH_SHUFFLE,
    ShuffleStrategy.SORT_SHUFFLE_PULL_BASED,
    ShuffleStrategy.SORT_SHUFFLE_PUSH_BASED,
)


def _shuffle_v1_deprecation_message(subject: str) -> str:
    return (
        f"{subject} is deprecated and will be removed in Ray "
        f"{SHUFFLE_V1_REMOVAL_VERSION}, after which `ShuffleStrategy.SHUFFLE_V2` "
        "(the default, disk-based shuffle) is the only CPU shuffle strategy. "
        "Remove the `DataContext.shuffle_strategy` and "
        "`RAY_DATA_DEFAULT_SHUFFLE_STRATEGY` overrides to switch now."
    )


# We chose 128MiB for default: With streaming execution and num_cpus many concurrent
# tasks, the memory footprint will be about 2 * num_cpus * target_max_block_size ~= RAM
# * DEFAULT_OBJECT_STORE_MEMORY_LIMIT_FRACTION * 0.3 (default object store memory
# fraction set by Ray core), assuming typical memory:core ratio of 4:1.
DEFAULT_TARGET_MAX_BLOCK_SIZE = 128 * 1024 * 1024

# We set a higher target block size because we have to materialize
# all input blocks anyway, so there is no performance advantage to having
# smaller blocks. Setting a larger block size allows avoiding overhead from an
# excessive number of partitions.
# We choose 1GiB as 4x less than the typical memory:core ratio (4:1).
DEFAULT_SHUFFLE_TARGET_MAX_BLOCK_SIZE = 1024 * 1024 * 1024

# We will attempt to slice blocks whose size exceeds this factor *
# target_max_block_size. We will warn the user if slicing fails and we produce
# blocks larger than this threshold.
MAX_SAFE_BLOCK_SIZE_FACTOR = 1.5

DEFAULT_TARGET_MIN_BLOCK_SIZE = 1 * 1024 * 1024

# This default appears to work well with most file sizes on remote storage systems,
# which is very sensitive to the buffer size.
DEFAULT_STREAMING_READ_BUFFER_SIZE = 32 * 1024 * 1024

DEFAULT_ENABLE_PANDAS_BLOCK = True

DEFAULT_PANDAS_BLOCK_IGNORE_METADATA = env_bool(
    "RAY_DATA_PANDAS_BLOCK_IGNORE_METADATA", False
)

DEFAULT_ENABLE_ARROW_BACKED_PANDAS_CONVERSION = env_bool(
    "RAY_DATA_ENABLE_ARROW_BACKED_PANDAS_CONVERSION", True
)

DEFAULT_BATCH_TO_BLOCK_ARROW_FORMAT = env_bool(
    "RAY_DATA_DEFAULT_BATCH_TO_BLOCK_ARROW_FORMAT", True
)

DEFAULT_ENABLE_AGGREGATION_BASED_PREPROCESSORS = env_bool(
    "RAY_DATA_ENABLE_AGGREGATION_BASED_PREPROCESSORS", True
)

DEFAULT_READ_OP_MIN_NUM_BLOCKS = 200

DEFAULT_USE_DATASOURCE_V2 = env_bool("RAY_DATA_USE_DATASOURCE_V2", True)

DEFAULT_SMALL_SHUFFLE_CHUNK_SIZE = 64 * 1024 * 1024

DEFAULT_ACTOR_PREFETCHER_ENABLED = False

DEFAULT_USE_PUSH_BASED_SHUFFLE = bool(
    os.environ.get("RAY_DATA_PUSH_BASED_SHUFFLE", None)
)

DEFAULT_SHUFFLE_STRATEGY = os.environ.get(
    "RAY_DATA_DEFAULT_SHUFFLE_STRATEGY", ShuffleStrategy.SHUFFLE_V2
)

DEFAULT_MAX_HASH_SHUFFLE_AGGREGATORS = env_integer(
    "RAY_DATA_MAX_HASH_SHUFFLE_AGGREGATORS", 128
)


def _deduce_default_shuffle_compression() -> str:
    legacy_codec = os.environ.get("RAY_DATA_HASH_SHUFFLE_COMPRESSION")
    if legacy_codec is not None:
        logger.warning(
            "RAY_DATA_HASH_SHUFFLE_COMPRESSION is deprecated, please use "
            "RAY_DATA_SHUFFLE_COMPRESSION instead"
        )

    return os.environ.get("RAY_DATA_SHUFFLE_COMPRESSION", legacy_codec or "lz4")


DEFAULT_SHUFFLE_COMPRESSION = _deduce_default_shuffle_compression()

# Release that drops the object-store transport of ``SHUFFLE_V2``, three
# minor releases after the deprecation shipped (Ray 2.61).
OBJECT_STORE_SHUFFLE_REMOVAL_VERSION = "2.64"

_OBJECT_STORE_SHUFFLE_DEPRECATION_MESSAGE = (
    "Shuffling through the object store under `ShuffleStrategy.SHUFFLE_V2` "
    "(`DataContext.use_disk_based_hash_shuffle = False` or "
    "`RAY_DATA_ENABLE_DISK_SHUFFLE=0`) is deprecated and will be removed in "
    f"Ray {OBJECT_STORE_SHUFFLE_REMOVAL_VERSION}, after which shuffle v2 always "
    "uses the disk-based shuffle."
)

# Deprecated: use ``object_store_shuffle_deprecation_message()`` instead.
# Kept so existing importers still see the previous static string. That
# string always says to remove the override; the function omits that sentence
# when ``pyarrow.flight`` cannot be imported.
OBJECT_STORE_SHUFFLE_DEPRECATION_MESSAGE = (
    _OBJECT_STORE_SHUFFLE_DEPRECATION_MESSAGE + " Remove the override to switch now."
)

# ``None`` until the first ``pyarrow.flight`` import attempt.
_pyarrow_flight_available: Optional[bool] = None
_pyarrow_flight_import_error: Optional[ImportError] = None

DISK_SHUFFLE_REQUIRES_FLIGHT_MESSAGE = (
    "Disk-based shuffle requires pyarrow.flight, and this pyarrow installation "
    "cannot import it. conda-forge's `pyarrow` does not ship libarrow-flight; "
    "install `pyarrow-all` or `libarrow-flight`. Until that library is "
    "installed, and until the object-store shuffle is removed in Ray "
    f"{OBJECT_STORE_SHUFFLE_REMOVAL_VERSION}, set `RAY_DATA_ENABLE_DISK_SHUFFLE=0` "
    "or `DataContext.use_disk_based_hash_shuffle = False` to shuffle through "
    "the object store. Without Flight, groupby, sort, random_shuffle, and join "
    "otherwise fail in the reduce task after the map stage has already run."
)


def pyarrow_flight_available() -> bool:
    """Whether ``import pyarrow.flight`` succeeds in this process.

    conda-forge's ``pyarrow`` ships the Flight extension module without
    ``libarrow_flight``, so the import fails there. pip wheels include it.
    The result is cached: the planner and the object-store deprecation both
    consult it, and the import is not free when Flight is present.
    """
    global _pyarrow_flight_available, _pyarrow_flight_import_error
    if _pyarrow_flight_available is None:
        try:
            importlib.import_module("pyarrow.flight")
            error = None
            available = True
        except ImportError as exc:
            error = exc
            available = False
        # Publish the error before the flag. A reader that observes
        # ``available is False`` then also observes ``error``.
        _pyarrow_flight_import_error = error
        _pyarrow_flight_available = available
    return _pyarrow_flight_available


def require_pyarrow_flight() -> None:
    """Raise if a disk shuffle is about to be planned and Flight cannot import.

    Checked while planning, before any shuffle task is submitted.
    """
    if pyarrow_flight_available():
        return
    raise ImportError(DISK_SHUFFLE_REQUIRES_FLIGHT_MESSAGE) from (
        _pyarrow_flight_import_error
    )


def object_store_shuffle_deprecation_message() -> str:
    """Deprecation text for the object-store shuffle v2 path.

    When Flight cannot be imported, omit "Remove the override to switch now":
    dropping the override selects the disk shuffle, which cannot run.
    """
    if pyarrow_flight_available():
        return (
            _OBJECT_STORE_SHUFFLE_DEPRECATION_MESSAGE
            + " Remove the override to switch now."
        )
    return (
        _OBJECT_STORE_SHUFFLE_DEPRECATION_MESSAGE
        + " This pyarrow installation cannot import `pyarrow.flight`, which "
        "the disk shuffle needs. Install `pyarrow-all` or `libarrow-flight` "
        "before removing the override."
    )


DEFAULT_HASH_SHUFFLE_REDUCE_BATCH_SIZE = env_integer(
    "RAY_DATA_HASH_SHUFFLE_REDUCE_BATCH_SIZE", 16
)

DEFAULT_HASH_SHUFFLE_REDUCE_GET_TIMEOUT_S = env_float(
    "RAY_DATA_HASH_SHUFFLE_REDUCE_GET_TIMEOUT_S", 1800.0
)

DEFAULT_SHUFFLE_INPUT_BATCH_BYTES = env_integer(
    "RAY_DATA_SHUFFLE_INPUT_BATCH_BYTES", 1024 * 1024 * 1024
)

# DataContext fields that only the object-store shuffle v2 path reads.
_OBJECT_STORE_SHUFFLE_KNOBS = frozenset(
    {
        "hash_shuffle_reduce_batch_size",
        "hash_shuffle_reduce_get_timeout_s",
        "shuffle_input_batch_bytes",
    }
)


def _deduce_default_enable_disk_shuffle() -> bool:
    legacy = env_bool("RAY_DATA_ENABLE_EXTERNAL_SHUFFLE", True)
    if "RAY_DATA_ENABLE_EXTERNAL_SHUFFLE" in os.environ:
        logger.warning(
            "RAY_DATA_ENABLE_EXTERNAL_SHUFFLE is deprecated, please use "
            "RAY_DATA_ENABLE_DISK_SHUFFLE instead"
        )

    # No log here: every worker imports this module too. The ``DataContext``
    # built from this default warns once on the driver instead.
    return env_bool("RAY_DATA_ENABLE_DISK_SHUFFLE", legacy)


DEFAULT_ENABLE_DISK_SHUFFLE = _deduce_default_enable_disk_shuffle()

DEFAULT_ENABLE_AGGREGATE_SHUFFLE_ELIMINATION = env_bool(
    "RAY_DATA_ENABLE_AGGREGATE_SHUFFLE_ELIMINATION", True
)

DEFAULT_PARTIAL_AGGREGATION_MODE = os.environ.get(
    "RAY_DATA_PARTIAL_AGGREGATION_MODE", "estimate"
)

DEFAULT_ADAPTIVE_PARTIAL_AGGREGATION_SAMPLE_ROWS = env_integer(
    "RAY_DATA_ADAPTIVE_PARTIAL_AGGREGATION_SAMPLE_ROWS", 100_000
)

DEFAULT_ADAPTIVE_PARTIAL_AGGREGATION_UNIQUE_RATIO_THRESHOLD = env_float(
    "RAY_DATA_ADAPTIVE_PARTIAL_AGGREGATION_UNIQUE_RATIO_THRESHOLD", 0.8
)

DEFAULT_ENABLE_TOP_N_REWRITE = env_bool("RAY_DATA_ENABLE_TOP_N_REWRITE", True)

DEFAULT_TOP_N_REWRITE_MAX_LIMIT = env_integer(
    "RAY_DATA_TOP_N_REWRITE_MAX_LIMIT", 10_000
)

DEFAULT_SCHEDULING_STRATEGY = "SPREAD"

# This default enables locality-based scheduling in Ray for tasks where arg data
# transfer is a bottleneck.
DEFAULT_SCHEDULING_STRATEGY_LARGE_ARGS = "DEFAULT"

DEFAULT_LARGE_ARGS_THRESHOLD = 50 * 1024 * 1024

DEFAULT_USE_POLARS = False

DEFAULT_USE_POLARS_SORT = False

DEFAULT_DECODING_SIZE_ESTIMATION_ENABLED = True

DEFAULT_MIN_PARALLELISM = env_integer("RAY_DATA_DEFAULT_MIN_PARALLELISM", 200)

DEFAULT_ENABLE_TENSOR_EXTENSION_CASTING = env_bool(
    "RAY_DATA_ENABLE_TENSOR_EXTENSION_CASTING",
    True,
)

# NOTE: V1 tensor type format only supports tensors of no more than 2Gb in
#       total cumulative size (due to it internally utilizing int32 offsets)
#
#       V2 in turn relies on int64 offsets, therefore having a limit of ~9Eb (exabytes)
# DEPRECATED: use_arrow_tensor_v2 is deprecated and no longer used.
# arrow_fixed_shape_tensor_format defaults to V2.
DEFAULT_USE_ARROW_TENSOR_V2 = env_bool("RAY_DATA_USE_ARROW_TENSOR_V2", True)

DEFAULT_AUTO_LOG_STATS = False

DEFAULT_VERBOSE_STATS_LOG = False

DEFAULT_ACCURATE_MAP_PHASE_TIMING = False

DEFAULT_PER_STAGE_MAP_TIMING = False

DEFAULT_TRACE_ALLOCATIONS = bool(int(os.environ.get("RAY_DATA_TRACE_ALLOCATIONS", "0")))

DEFAULT_LOG_INTERNAL_STACK_TRACE = env_bool(
    "RAY_DATA_LOG_INTERNAL_STACK_TRACE",
    # Back-compat: fall back to the old env var name if the new one is unset.
    env_bool("RAY_DATA_LOG_INTERNAL_STACK_TRACE_TO_STDOUT", False),
)

DEFAULT_RAY_DATA_RAISE_ORIGINAL_MAP_EXCEPTION = env_bool(
    "RAY_DATA_RAISE_ORIGINAL_MAP_EXCEPTION", False
)

DEFAULT_EXECUTION_NO_PROGRESS_TIMEOUT_S = env_float(
    "RAY_DATA_EXECUTION_NO_PROGRESS_TIMEOUT_S", 30 * 60
)

DEFAULT_USE_RAY_TQDM = bool(int(os.environ.get("RAY_TQDM", "1")))

# Globally enable or disable all progress bars.
# If this is False, both the global and operator-level progress bars are disabled.
DEFAULT_ENABLE_PROGRESS_BARS = not bool(
    env_integer("RAY_DATA_DISABLE_PROGRESS_BARS", 0)
)
DEFAULT_ENABLE_PROGRESS_BAR_NAME_TRUNCATION = env_bool(
    "RAY_DATA_ENABLE_PROGRESS_BAR_NAME_TRUNCATION", True
)

# Globally enable or disable experimental rich progress bars. This is a new
# interface to replace the old tqdm progress bar implementation.
DEFAULT_ENABLE_RICH_PROGRESS_BARS = bool(
    env_integer("RAY_DATA_ENABLE_RICH_PROGRESS_BARS", 0)
)

DEFAULT_ENFORCE_SCHEMAS = env_bool("RAY_DATA_ENFORCE_SCHEMAS", False)

DEFAULT_ENABLE_GET_OBJECT_LOCATIONS_FOR_METRICS = False


# `write_file_retry_on_errors` is deprecated in favor of `retried_io_errors`. You
# shouldn't need to modify `DEFAULT_WRITE_FILE_RETRY_ON_ERRORS`.
DEFAULT_WRITE_FILE_RETRY_ON_ERRORS = (
    "AWS Error INTERNAL_FAILURE",
    "AWS Error NETWORK_CONNECTION",
    "AWS Error SLOW_DOWN",
    "AWS Error UNKNOWN (HTTP status 503)",
)

DEFAULT_RETRIED_IO_ERRORS = env_tuple(
    "RAY_DATA_RETRIED_IO_ERRORS",
    (
        "AWS Error INTERNAL_FAILURE",
        "AWS Error NETWORK_CONNECTION",
        "AWS Error SLOW_DOWN",
        "AWS Error UNKNOWN (HTTP status 429)",
        "AWS Error UNKNOWN (HTTP status 503)",
        "AWS Error SERVICE_UNAVAILABLE",
        # PyArrow's S3FileSystem surfaces a transient credential-lookup failure
        # (e.g. an empty IMDS response under load) as ACCESS_DENIED on the
        # bucket-existence check that `create_dir` runs before a write, e.g.
        # "AWS Error ACCESS_DENIED during HeadBucket operation" (DATA-3602).
        # Deliberately not the bare "AWS Error ACCESS_DENIED": a genuine per-object
        # denial (HeadObject) on a read must still fail fast so the credentials hint
        # in `_handle_read_os_error` is shown promptly instead of after ~3 minutes
        # of retries.
        "AWS Error ACCESS_DENIED during HeadBucket operation",
    ),
)

# Maximum total attempts (first try + retries) for the shared Ray Data IO retry
# wrappers (filesystem operations, stream reads, per-file writes).
DEFAULT_IO_RETRY_MAX_ATTEMPTS = env_integer("RAY_DATA_IO_RETRY_MAX_ATTEMPTS", 10)

DEFAULT_ICEBERG_WRITE_FILE_MAX_ATTEMPTS = env_integer(
    "RAY_DATA_ICEBERG_WRITE_FILE_MAX_ATTEMPTS", 10
)
DEFAULT_ICEBERG_WRITE_FILE_RETRY_MAX_BACKOFF_S = env_integer(
    "RAY_DATA_ICEBERG_WRITE_FILE_RETRY_MAX_BACKOFF_S", 32
)

DEFAULT_ICEBERG_CATALOG_MAX_ATTEMPTS = env_integer(
    "RAY_DATA_ICEBERG_CATALOG_MAX_ATTEMPTS", 5
)
DEFAULT_ICEBERG_CATALOG_RETRY_MAX_BACKOFF_S = env_integer(
    "RAY_DATA_ICEBERG_CATALOG_RETRY_MAX_BACKOFF_S", 16
)
DEFAULT_ICEBERG_CATALOG_RETRIED_ERRORS = (
    "429",
    "503",
    "502",
    "500",
    "Too Many Requests",
    "Service Unavailable",
    "Internal Server Error",
    "Connection reset",
    "Connection refused",
    "Connection timed out",
    "Read timed out",
    "UNAVAILABLE",
    "DEADLINE_EXCEEDED",
)

DEFAULT_DELTA_COMMIT_MAX_ATTEMPTS = env_integer("RAY_DATA_DELTA_COMMIT_MAX_ATTEMPTS", 5)
DEFAULT_DELTA_COMMIT_RETRY_MAX_BACKOFF_S = env_integer(
    "RAY_DATA_DELTA_COMMIT_RETRY_MAX_BACKOFF_S", 16
)
# Reuses the same transient-error substring set already proven for Iceberg's
# catalog operations -- both are HTTP/RPC calls to a metadata service, so the
# same class of transient failures (rate limiting, connection resets) applies.
DEFAULT_DELTA_COMMIT_RETRIED_ERRORS = DEFAULT_ICEBERG_CATALOG_RETRIED_ERRORS

DEFAULT_LANCE_READ_FRAGMENTS_ERRORS_TO_RETRY = ("LanceError(IO)",)
DEFAULT_LANCE_READ_FRAGMENTS_MAX_ATTEMPTS = env_integer(
    "RAY_DATA_LANCE_READ_FRAGMENTS_MAX_ATTEMPTS", 10
)
DEFAULT_LANCE_READ_FRAGMENTS_RETRY_MAX_BACKOFF_S = env_integer(
    "RAY_DATA_LANCE_READ_FRAGMENTS_RETRY_MAX_BACKOFF_S", 32
)
DEFAULT_LANCE_WRITE_FRAGMENTS_ERRORS_TO_RETRY = ("LanceError(IO)",)
DEFAULT_LANCE_WRITE_FRAGMENTS_MAX_ATTEMPTS = env_integer(
    "RAY_DATA_LANCE_WRITE_FRAGMENTS_MAX_ATTEMPTS", 10
)
DEFAULT_LANCE_WRITE_FRAGMENTS_RETRY_MAX_BACKOFF_S = env_integer(
    "RAY_DATA_LANCE_WRITE_FRAGMENTS_RETRY_MAX_BACKOFF_S", 32
)

DEFAULT_WARN_ON_DRIVER_MEMORY_USAGE_BYTES = 2 * 1024 * 1024 * 1024

DEFAULT_ACTOR_TASK_RETRY_ON_ERRORS = False

DEFAULT_ACTOR_INIT_RETRY_ON_ERRORS = False

DEFAULT_ACTOR_INIT_MAX_RETRIES = 3

DEFAULT_MAX_CONSECUTIVE_ACTOR_INIT_DEATHS = env_integer(
    "RAY_DATA_MAX_CONSECUTIVE_ACTOR_INIT_DEATHS", 0
)

DEFAULT_RETRIED_MAP_ERRORS: Union[bool, List[str]] = False

DEFAULT_MAX_MAP_RETRIES = 0

DEFAULT_ENABLE_OP_RESOURCE_RESERVATION = env_bool(
    "RAY_DATA_ENABLE_OP_RESOURCE_RESERVATION", True
)

DEFAULT_OP_RESOURCE_RESERVATION_RATIO = float(
    os.environ.get("RAY_DATA_OP_RESERVATION_RATIO", "0.5")
)

DEFAULT_OUTPUT_BACKPRESSURE_GUARD_RELEASE_INTERVAL_S = env_float(
    "RAY_DATA_OUTPUT_BACKPRESSURE_GUARD_RELEASE_INTERVAL_S", None
)

DEFAULT_OBJECT_STORE_RESERVATION_OVERSHOOT_RATIO = env_float(
    "RAY_DATA_OBJECT_STORE_RESERVATION_OVERSHOOT_RATIO", None
)

DEFAULT_OBJECT_STORE_MEMORY_PRESSURE_FRACTION = env_float(
    "RAY_DATA_OBJECT_STORE_MEMORY_PRESSURE_FRACTION", None
)

DEFAULT_MAX_ERRORED_BLOCKS = 0

# Use this to prefix important warning messages for the user.
WARN_PREFIX = "⚠️ "

# Use this to prefix important success messages for the user.
OK_PREFIX = "✔️ "

# The default batch size for batch transformations before it was changed to `None`.
LEGACY_DEFAULT_BATCH_SIZE = 1024

# Default value of the max number of blocks that can be buffered at the
# streaming generator of each `DataOpTask`.
# Note, if this value is too large, we'll need to allocate more memory
# buffer for the pending task outputs, which may lead to bad performance
# as we may not have enough memory buffer for the operator outputs.
# If the value is too small, the task may be frequently blocked due to
# streaming generator backpressure.
DEFAULT_MAX_NUM_BLOCKS_IN_STREAMING_GEN_BUFFER = 2

# Default value for whether or not to try to create directories for write
# calls if the URI is an S3 URI.
DEFAULT_S3_TRY_CREATE_DIR = False

DEFAULT_WAIT_FOR_MIN_ACTORS_S = env_integer(
    "RAY_DATA_DEFAULT_WAIT_FOR_MIN_ACTORS_S", 300
)


DEFAULT_ACTOR_MAX_TASKS_IN_FLIGHT_TO_MAX_CONCURRENCY_FACTOR = env_integer(
    "RAY_DATA_ACTOR_DEFAULT_MAX_TASKS_IN_FLIGHT_TO_MAX_CONCURRENCY_FACTOR", 2
)

# Enable per node metrics reporting for Ray Data, disabled by default.
DEFAULT_ENABLE_PER_NODE_METRICS = bool(
    int(os.environ.get("RAY_DATA_PER_NODE_METRICS", "0"))
)

# Retain the stats summary of each finished execution so it can be read back with
# `ray.data.list_stats_summaries()`, disabled by default.
DEFAULT_ENABLE_STATS_SUMMARY_COLLECTION = env_bool(
    "RAY_DATA_ENABLE_STATS_SUMMARY_COLLECTION", False
)

DEFAULT_USE_LEGACY_DATASET_IDS = env_bool("RAY_DATA_USE_LEGACY_DATASET_IDS", False)

DEFAULT_ISOLATE_READ_WORKERS = env_bool("RAY_DATA_ISOLATE_READ_WORKERS", False)

DEFAULT_DEFAULT_MAP_LOGICAL_MEMORY_ENABLED = env_bool(
    "RAY_DATA_DEFAULT_MAP_LOGICAL_MEMORY_ENABLED", False
)

DEFAULT_READ_TASK_MEMORY_ESTIMATE_ENABLED = env_bool(
    "RAY_DATA_READ_TASK_MEMORY_ESTIMATE_ENABLED", True
)

DEFAULT_MIN_HASH_SHUFFLE_AGGREGATOR_WAIT_TIME_IN_S = env_integer(
    "RAY_DATA_MIN_HASH_SHUFFLE_AGGREGATOR_WAIT_TIME_IN_S", 300
)

DEFAULT_HASH_SHUFFLE_AGGREGATOR_HEALTH_WARNING_INTERVAL_S = env_integer(
    "RAY_DATA_HASH_SHUFFLE_AGGREGATOR_HEALTH_WARNING_INTERVAL_S", 30
)

for _name in (
    "RAY_DATA_MAX_HASH_SHUFFLE_AGGREGATORS",
    "RAY_DATA_MIN_HASH_SHUFFLE_AGGREGATOR_WAIT_TIME_IN_S",
    "RAY_DATA_HASH_SHUFFLE_AGGREGATOR_HEALTH_WARNING_INTERVAL_S",
):
    if _name in os.environ:
        logger.warning(
            f"{_name} only affects the deprecated `ShuffleStrategy.HASH_SHUFFLE` "
            f"and will be removed with it in Ray {SHUFFLE_V1_REMOVAL_VERSION}."
        )

# DataContext fields only the deprecated shuffle strategies read.
_SHUFFLE_V1_KNOBS = frozenset(
    {
        "pipeline_push_based_shuffle_reduce_tasks",
        "max_hash_shuffle_aggregators",
        "min_hash_shuffle_aggregator_wait_time_in_s",
        "hash_shuffle_aggregator_health_warning_interval_s",
        "max_hash_shuffle_finalization_batch_size",
        "hash_shuffle_operator_actor_num_cpus_override",
        "hash_aggregate_operator_actor_num_cpus_override",
    }
)

# Environment variable for custom execution callbacks
EXECUTION_CALLBACKS_ENV_VAR = "RAY_DATA_EXECUTION_CALLBACKS"


DEFAULT_ACTOR_POOL_UTIL_UPSCALING_THRESHOLD: float = env_float(
    "RAY_DATA_DEFAULT_ACTOR_POOL_UTIL_UPSCALING_THRESHOLD",
    1.75,
)

DEFAULT_ACTOR_POOL_UTIL_DOWNSCALING_THRESHOLD: float = env_float(
    "RAY_DATA_DEFAULT_ACTOR_POOL_UTIL_DOWNSCALING_THRESHOLD",
    0.5,
)

DEFAULT_ACTOR_POOL_MAX_UPSCALING_DELTA: Optional[int] = env_integer(
    "RAY_DATA_DEFAULT_ACTOR_POOL_MAX_UPSCALING_DELTA",
    None,
)


# Disable dynamic output queue size backpressure by default.
DEFAULT_ENABLE_DYNAMIC_OUTPUT_QUEUE_SIZE_BACKPRESSURE: bool = env_bool(
    "RAY_DATA_ENABLE_DYNAMIC_OUTPUT_QUEUE_SIZE_BACKPRESSURE", False
)


# Charge lineage reconstruction tasks to the operator that owns them when
# reporting resource usage. Enabled by default; set to 0 to fall back to
# counting only the tasks Ray Data itself submitted.
DEFAULT_ENABLE_LINEAGE_RECONSTRUCTION_RESOURCE_ACCOUNTING: bool = env_bool(
    "RAY_DATA_ENABLE_LINEAGE_RECONSTRUCTION_RESOURCE_ACCOUNTING", True
)

# Reconstruct a task that runs out of memory at most this many times in a row, so
# that a task that always runs out of memory can't loop forever. 0 turns this off.
# Applies only to the actor-only backend.
DEFAULT_LINEAGE_RECONSTRUCTION_MAX_CONSECUTIVE_OOM_RETRIES: int = env_integer(
    "RAY_DATA_LINEAGE_RECONSTRUCTION_MAX_CONSECUTIVE_OOM_RETRIES", 2
)


DEFAULT_DOWNSTREAM_CAPACITY_BACKPRESSURE_RATIO: float = env_float(
    "RAY_DATA_DOWNSTREAM_CAPACITY_BACKPRESSURE_RATIO", 2.0
)


@DeveloperAPI
@dataclass
class IcebergConfig:
    """Configuration for Iceberg datasource operations.

    Args:
        write_file_max_attempts: Maximum number of retry attempts when writing
            Iceberg data files to storage. Defaults to 10.
        write_file_retry_max_backoff_s: Maximum backoff time in seconds between
            Iceberg write retry attempts. Uses exponential backoff with jitter.
            Defaults to 32.
        catalog_max_attempts: Maximum number of retry attempts for Iceberg
            catalog operations (load catalog, load table, commit transactions).
            Defaults to 5.
        catalog_retry_max_backoff_s: Maximum backoff time in seconds between
            Iceberg catalog retry attempts. Defaults to 16.
        catalog_retried_errors: A list of substrings of error messages that
            should trigger a retry for Iceberg catalog operations. Includes common
            HTTP error codes and connection errors.
        read_file_tasks_sequentially: Whether each Ray read task processes files
            one at a time. Defaults to ``True`` to limit memory use. Set to
            ``False`` for higher throughput when a task has many small files and
            their combined input comfortably fits in memory.
    """

    write_file_max_attempts: int = DEFAULT_ICEBERG_WRITE_FILE_MAX_ATTEMPTS
    write_file_retry_max_backoff_s: int = DEFAULT_ICEBERG_WRITE_FILE_RETRY_MAX_BACKOFF_S
    catalog_max_attempts: int = DEFAULT_ICEBERG_CATALOG_MAX_ATTEMPTS
    catalog_retry_max_backoff_s: int = DEFAULT_ICEBERG_CATALOG_RETRY_MAX_BACKOFF_S
    catalog_retried_errors: List[str] = field(
        default_factory=lambda: list(DEFAULT_ICEBERG_CATALOG_RETRIED_ERRORS)
    )
    read_file_tasks_sequentially: bool = True


@DeveloperAPI
@dataclass
class DeltaConfig:
    """Configuration for the ``write_delta`` prototype's commit/retry behavior.

    Args:
        commit_max_attempts: Maximum number of retry attempts for the driver's
            Delta commit operations (existence check, create table, write
            transaction). Defaults to 5.
        commit_retry_max_backoff_s: Maximum backoff time in seconds between
            commit retry attempts. Uses exponential backoff with jitter.
            Defaults to 16.
        commit_retried_errors: A list of substrings of error messages that
            should trigger a retry of a commit operation, in addition to
            authentication errors (which are always retried when
            ``credential_refresh_enabled`` is set).
        credential_refresh_enabled: Whether an authentication error (expired
            or invalid cloud/catalog credentials) triggers a credential
            refresh before the next retry attempt, on both the driver and
            workers. Defaults to ``True``.
    """

    commit_max_attempts: int = DEFAULT_DELTA_COMMIT_MAX_ATTEMPTS
    commit_retry_max_backoff_s: int = DEFAULT_DELTA_COMMIT_RETRY_MAX_BACKOFF_S
    commit_retried_errors: List[str] = field(
        default_factory=lambda: list(DEFAULT_DELTA_COMMIT_RETRIED_ERRORS)
    )
    credential_refresh_enabled: bool = True


@DeveloperAPI
@dataclass
class LanceConfig:
    """Configuration for Lance datasource and datasink operations.

    Args:
        read_fragments_errors_to_retry: A list of substrings of error messages that
            should trigger a retry for Lance read operations.
        read_fragments_max_attempts: Maximum number of retry attempts for Lance
            read operations.
        read_fragments_retry_max_backoff_s: Maximum backoff time in seconds between
            Lance read retries.
        write_fragments_errors_to_retry: A list of substrings of error messages that
            should trigger a retry for Lance write operations.
        write_fragments_max_attempts: Maximum number of retry attempts for Lance
            write operations.
        write_fragments_retry_max_backoff_s: Maximum backoff time in seconds between
            Lance write retries.
    """

    read_fragments_errors_to_retry: List[str] = field(
        default_factory=lambda: list(DEFAULT_LANCE_READ_FRAGMENTS_ERRORS_TO_RETRY)
    )
    read_fragments_max_attempts: int = DEFAULT_LANCE_READ_FRAGMENTS_MAX_ATTEMPTS
    read_fragments_retry_max_backoff_s: int = (
        DEFAULT_LANCE_READ_FRAGMENTS_RETRY_MAX_BACKOFF_S
    )
    write_fragments_errors_to_retry: List[str] = field(
        default_factory=lambda: list(DEFAULT_LANCE_WRITE_FRAGMENTS_ERRORS_TO_RETRY)
    )
    write_fragments_max_attempts: int = DEFAULT_LANCE_WRITE_FRAGMENTS_MAX_ATTEMPTS
    write_fragments_retry_max_backoff_s: int = (
        DEFAULT_LANCE_WRITE_FRAGMENTS_RETRY_MAX_BACKOFF_S
    )


@DeveloperAPI
@dataclass
class AutoscalingConfig:
    """Configuration for autoscaling of Ray Data.

    Args:
        actor_pool_util_upscaling_threshold: Actor Pool utilization threshold for upscaling.
            Once Actor Pool exceeds this utilization threshold it will start adding new actors.
            Actor Pool utilization is defined as ratio of number of submitted tasks to the
            number of available concurrency-slots to run them in the current set of actors.
            This utilization value could exceed 100%, when the number of submitted tasks
            exceed available concurrency-slots to run them in the current set of actors.
            This is possible when `max_tasks_in_flight_per_actor`
            (defaults to 2 x of `max_concurrency`) > Actor's `max_concurrency`
            and allows to overlap task execution with the fetching of the blocks
            for the next task providing for ability to negotiate a trade-off
            between autoscaling speed and resource efficiency (i.e.,
            making tasks wait instead of immediately triggering execution).
        actor_pool_util_downscaling_threshold: Actor Pool utilization threshold for downscaling.
        actor_pool_max_upscaling_delta: Maximum number of actors to scale up in a single scaling decision.
            This limits how many actors can be added at once to prevent resource contention
            and scheduling pressure. Defaults to ``None``, leaving the delta bounded only by
            the operator's resource budget and the pool's ``max_size``.
    """

    actor_pool_util_upscaling_threshold: float = (
        DEFAULT_ACTOR_POOL_UTIL_UPSCALING_THRESHOLD
    )

    # Actor Pool utilization threshold for downscaling
    actor_pool_util_downscaling_threshold: float = (
        DEFAULT_ACTOR_POOL_UTIL_DOWNSCALING_THRESHOLD
    )

    # Maximum number of actors to scale up in a single scaling decision
    actor_pool_max_upscaling_delta: Optional[
        int
    ] = DEFAULT_ACTOR_POOL_MAX_UPSCALING_DELTA


def _execution_options_factory() -> "ExecutionOptions":
    # Lazily import to avoid circular dependencies.
    from ray.data._internal.execution.interfaces import ExecutionOptions

    return ExecutionOptions()


def _deduce_default_shuffle_algorithm() -> ShuffleStrategy:
    if DEFAULT_USE_PUSH_BASED_SHUFFLE:
        logger.warning(
            _shuffle_v1_deprecation_message(
                "RAY_DATA_PUSH_BASED_SHUFFLE (`ShuffleStrategy.SORT_SHUFFLE_PUSH_BASED`)"
            )
        )

        return ShuffleStrategy.SORT_SHUFFLE_PUSH_BASED
    else:
        try:
            # NOTE: This also resolves deprecated aliases (like `hash_shuffle_v2`)
            #       to their current strategy
            strategy = ShuffleStrategy(DEFAULT_SHUFFLE_STRATEGY)
        except ValueError:
            vs = [s.value for s in ShuffleStrategy]

            raise ValueError(
                f"RAY_DATA_DEFAULT_SHUFFLE_STRATEGY has to be one of the "
                f"[{','.join(vs)}] (got {DEFAULT_SHUFFLE_STRATEGY})"
            ) from None

        if strategy in _DEPRECATED_SHUFFLE_STRATEGIES:
            logger.warning(
                _shuffle_v1_deprecation_message(
                    f"RAY_DATA_DEFAULT_SHUFFLE_STRATEGY={strategy.value} "
                    f"(`ShuffleStrategy.{strategy.name}`)"
                )
            )

        return strategy


def _default_fixed_shape_tensor_format():
    """Factory function to avoid circular import."""
    from ray.data._internal.tensor_extensions.arrow import FixedShapeTensorFormat

    return FixedShapeTensorFormat.V2


def _resolve_enable_ray_data_reconstruction() -> Optional[bool]:
    """Read this job's core-level lineage reconstruction setting.

    Reads ``disable_job_level_lineage_reconstruction`` off the core worker to
    determine whether Ray Data's application-level fault tolerance mechanism
    should be enabled.
    """
    if not global_worker.connected:
        return None

    try:
        return bool(
            global_worker.core_worker.get_disable_job_level_lineage_reconstruction()
        )
    except Exception:
        logger.warning(
            "Couldn't read `disable_job_level_lineage_reconstruction` from the "
            "core worker. Ray Data may be running without fault tolerance "
            "mechanism. Is the job level lineage reconstruction config correctly "
            "propagated to the core worker?",
            exc_info=True,
        )
        return False


def _issue_detectors_config_factory() -> "IssueDetectorsConfiguration":
    # Lazily import to avoid circular dependencies.
    from ray.data._internal.issue_detection.issue_detector_configuration import (
        IssueDetectorsConfiguration,
    )

    return IssueDetectorsConfiguration()


@DeveloperAPI
@dataclass
class DataContext:
    """Global settings for Ray Data.

    Configure this class to enable advanced features and tune performance.

    .. warning::
        Apply changes before creating a :class:`~ray.data.Dataset`. Changes made after
        won't take effect.

    .. note::
        This object is automatically propagated to workers. Access it from the driver
        and remote workers with :meth:`DataContext.get_current()`.

    Examples:
        >>> from ray.data import DataContext
        >>> DataContext.get_current().enable_progress_bars = False

    Args:
        target_max_block_size: The max target block size in bytes for reads and
            transformations. If `None`, this means the block size is infinite.
        target_min_block_size: Ray Data avoids creating blocks smaller than this
            size in bytes on read. This takes precedence over
            ``read_op_min_num_blocks``.
        unknown_file_size_estimate_bytes: Estimated decoded bytes per file when
            a V2 round-robin reader has no size estimate. Set a positive number
            of bytes to override the datasource default. ``None`` uses that default
            (64 MiB unless the datasource specifies its own).
        streaming_read_buffer_size: Buffer size when doing streaming reads from local or
            remote storage.
        enable_pandas_block: Whether pandas block format is enabled.
        actor_prefetcher_enabled: Whether to use actor based block prefetcher.
        autoscaling_config: Autoscaling configuration.
        use_push_based_shuffle: Deprecated: selects
            ``ShuffleStrategy.SORT_SHUFFLE_PUSH_BASED``, removed in Ray 2.64.
        pipeline_push_based_shuffle_reduce_tasks: Whether the push-based shuffle
            starts reduce tasks while merge tasks still run. Deprecated:
            ``SORT_SHUFFLE_PUSH_BASED`` only, removed in Ray 2.64.
        scheduling_strategy: Deprecated. Ray Data manages scheduling internally.
        scheduling_strategy_large_args: Deprecated. Ray Data manages scheduling
            internally.
        large_args_threshold: Deprecated. Ray Data manages scheduling internally.
        use_polars: Whether to use Polars for tabular dataset sorts, groupbys, and
            aggregations.
        decoding_size_estimation: Whether to estimate in-memory decoding data size for
            data source.
        min_parallelism: This setting is deprecated. Use ``read_op_min_num_blocks``
            instead.
        read_op_min_num_blocks: Minimum number of read output blocks for a dataset.
        use_datasource_v2: When True, ``ray.data.read_parquet()``,
            ``ray.data.read_orc()``, ``ray.data.read_mcap()``, ``ray.data.read_csv()``,
            ``ray.data.read_text()``, ``ray.data.read_json()``,
            ``ray.data.read_audio()``, ``ray.data.read_webdataset()``,
            ``ray.data.read_delta()`` and ``ray.data.read_iceberg()`` route through
            the DataSourceV2 pipeline.
            Defaults to True; override with ``RAY_DATA_USE_DATASOURCE_V2``
            (``0`` for V1, ``1`` for V2).
        small_shuffle_chunk_size: Target size in bytes, as estimated once decoded
            to Arrow, of the row-group runs that
            ``FileShuffleConfig(small_chunks_shuffle=True)`` shuffles.
            Contiguous row groups are coalesced up to this size; a single row group
            larger than it is shuffled on its own.
        enable_tensor_extension_casting: Whether to automatically cast NumPy ndarray
            columns in Pandas DataFrames to tensor extension columns.
        arrow_fixed_shape_tensor_format: The tensor format to use for fixed-shape tensors.
            Options are FixedShapeTensorFormat.V1, FixedShapeTensorFormat.V2, and FixedShapeTensorFormat.ARROW_NATIVE.
            Default is V2. NOTE: For ARROW_NATIVE, only numbers (integers, floats) are currently supported.
        use_arrow_tensor_v2: [Deprecated] This setting is no longer used.
            Use ``arrow_fixed_shape_tensor_format`` instead.
        enable_fallback_to_arrow_object_ext_type: Enables fallback to serialize column
            values not suppported by Arrow natively (like user-defined custom Python
            classes for ex, etc) using `ArrowPythonObjectType` (simply serializing
            these as bytes)
        enable_auto_log_stats: Whether to automatically log stats after execution. If
            disabled, you can still manually print stats with ``Dataset.stats()``.
        verbose_stats_logs: Whether stats logs should be verbose. This includes fields
            such as `extra_metrics` in the stats output, which are excluded by default.
        accurate_map_phase_timing: Whether to break "Block transform time" down
            into input prep, function body, and output block build for row-based
            transforms such as :meth:`~ray.data.Dataset.map` and
            :meth:`~ray.data.Dataset.filter`. Those
            run once per row, and measuring each phase separately costs enough per row
            to slow the transform down, so by default Ray Data reports only their
            total. Batch-based transforms such as
            :meth:`~ray.data.Dataset.map_batches` are always broken down, since one
            measurement there covers a whole batch. Enable this when you need the
            breakdown for a row-based transform and can afford the overhead.
        per_stage_map_timing: Whether to also split "Block transform time" per
            fused stage, so you can tell which of several fused functions the
            time went to. Ray Data fuses adjacent operators, so one operator's
            figure can cover several of your functions, and the phase breakdown
            says what kind of work was slow rather than which function. This
            puts one extra number per stage on every output block's metadata,
            so it is off by default. Each stage's figure covers its own input
            prep, body and output block build. It is independent of
            ``accurate_map_phase_timing``: a row-based transform can have the
            per-stage split without the per-phase one.
        trace_allocations: Whether to trace allocations / eager free. This adds
            significant performance overheads and should only be used for debugging.
        execution_options: The
            :class:`~ray.data._internal.execution.interfaces.execution_options.ExecutionOptions`
            to use.
        use_ray_tqdm: Whether to enable distributed tqdm.
        enable_progress_bars: Whether to enable progress bars.
        enable_operator_progress_bars: Whether to enable progress bars for individual
            operators during execution.
        enable_progress_bar_name_truncation: If True, the name of the progress bar
            (often the operator name) will be truncated if it exceeds
            `ProgressBar.MAX_NAME_LENGTH`. Otherwise, the full operator name is shown.
        enable_rich_progress_bars: Whether to use the new rich progress bars instead
            of the tqdm TUI.
        enable_get_object_locations_for_metrics: Whether to enable
            ``get_object_locations`` for metrics. This is useful for tracking whether
            the object input of a task is local (cache hit) or not local (cache miss)
            to the node that task is running on.
        write_file_retry_on_errors: A list of substrings of error messages that should
            trigger a retry when writing files. This is useful for handling transient
            errors when writing to remote storage systems.
        warn_on_driver_memory_usage_bytes: If driver memory exceeds this threshold,
            Ray Data warns you. For now, this only applies to shuffle ops because most
            other ops are unlikely to use as much driver memory.
        actor_task_retry_on_errors: The application-level errors that actor task should
            retry. This follows same format as :ref:`retry_exceptions <task-retries>` in
            Ray Core. Default to `False` to not retry on any errors. Set to `True` to
            retry all errors, or set to a list of errors to retry.
        actor_init_retry_on_errors: Whether to retry when the UDF constructor
            raises during actor initialization. The retry happens in-process,
            inside the same (still-alive) actor; contrast with
            ``max_consecutive_actor_init_deaths``, which handles actors that
            die during initialization. Default to `False` to not retry on any
            errors. Set to `True` to retry all errors.
        actor_init_max_retries: Maximum number of consecutive in-process UDF
            constructor retries per actor (see ``actor_init_retry_on_errors``).
            The counter resets when an actor successfully initializes. Default
            is 3. Set to -1 for infinite retries.
        max_consecutive_actor_init_deaths: Per-operator number of consecutive
            actor deaths during initialization to tolerate by replacing the
            dead actor with a fresh one (an actor dies when its process
            crashes, e.g. OOM or segfault, or when any in-actor
            ``actor_init_retry_on_errors`` retries are exhausted; Ray Core
            doesn't restart actors whose creation task failed). The counter
            resets whenever an actor of the operator initializes successfully,
            so sporadic deaths in a progressing pipeline are tolerated while a
            systemically broken UDF exhausts the budget. Default is 0, which
            fails the job on the first death. Set to -1 for unlimited. When
            the budget is exceeded, the last actor error is re-raised. Note:
            an operator start gated by ``wait_for_min_actors_s`` still fails
            fast on the first error.
        retried_map_errors: Controls which user exceptions are retried in map
            tasks. ``False`` (default) disables retries. ``True`` retries any user
            exception. A list of patterns retries only when the exception message
            matches one of them (checked as substring first, then as regex).
            Bounded by ``max_map_retries``.
        max_map_retries: Maximum number of retry attempts per map task for user
            exceptions. Default is 0 (no retries). Retries also require
            ``retried_map_errors`` to be ``True`` or a non-empty pattern list.
        op_resource_reservation_enabled: Whether to enable resource reservation for
            operators to prevent resource contention.
        op_resource_reservation_ratio: The ratio of the total resources to reserve for
            each operator.
        object_store_reservation_overshoot_ratio: An operator loses its share of the
            shared object-store memory pool once its object-store usage exceeds this
            multiple of its total reservation. The headroom above 1x absorbs the
            ordinary fluctuation of an operator's own output buffer under steady
            load. Only object-store memory is withheld: the operator keeps its full
            CPU/GPU share so it can still drain what it already holds. Has no effect
            unless ``object_store_memory_pressure_fraction`` is also set. Defaults to
            None, which disables the overshoot throttle.
        object_store_memory_pressure_fraction: Once this execution's object-store
            usage exceeds this fraction of its memory limit, an idle operator with
            queued input may run one task despite an exhausted object-store budget
            for task outputs. This keeps the pipeline moving without releasing more
            upstream output. Only one such task runs at a time per operator, since
            the allowance requires the operator to have no task in flight; CPU/GPU
            limits are always enforced. Leaving this unset disables the allowance
            entirely, which keeps object-store backpressure strict on the default
            path. Set together with ``object_store_reservation_overshoot_ratio`` it
            additionally enables the overshoot throttle. Defaults to None.
        execution_no_progress_timeout_s: Maximum time in seconds that an execution may
            go without any operator producing or consuming an output before it fails
            with `ExecutionTimeoutError`. Doesn't apply to Datasets with an
            all-to-all operation.
            Raise this if your workload can wait a long time for cluster capacity.
            Set to -1 to disable.
        output_backpressure_guard_release_interval_s: Per-operator minimum interval
            in seconds between successive ``OutputBackpressureGuard`` releases. The
            guard exists as a liveness escape hatch: when the resource allocator
            clamps an op's output budget to 0, it flips the budget to 1 byte so the
            executor emits one more block. On workloads with very large blocks this
            per-iteration release can outpace downstream drain, so object store usage
            grows even under "backpressure". A positive interval throttles releases
            per op; only releases that actually yield output start the interval.
            Defaults to None (no throttling, legacy behavior).
        max_errored_blocks: Max number of blocks that are allowed to have errors,
            unlimited if negative. This option allows application-level exceptions in
            block processing tasks. These exceptions may be caused by UDFs (e.g., due to
            corrupted data samples) or IO errors. A failed map task keeps the rows it
            produced before the error and drops the rest of its input. While the
            task can still be rerun (``retried_map_errors``, or Ray's ``max_retries``
            with ``retry_exceptions``), a failed attempt emits no rows, so the rerun
            produces each row once. This option can be useful to prevent a
            long-running job from failing due to a small number of bad blocks.
        log_internal_stack_trace: Whether to write the full Ray Data/Ray Core
            internal code stack frames to the Ray Data log file when logging a
            user-code error. These internal frames are always omitted from
            stdout; by default they're also omitted from the log file. Set this
            to True to include them in the log file. Off by default.
        raise_original_map_exception: Whether to raise the original exception
            encountered in map UDF instead of wrapping it in a `UserCodeException`.
        print_on_execution_start: If ``True``, print execution information when
            execution starts.
        s3_try_create_dir: If ``True``, try to create directories on S3 when a write
            call is made with a S3 URI.
        wait_for_min_actors_s: How long to wait for an actor pool's minimum
            actors to start before raising a timeout, in seconds. Default is
            300. Set to 0 or less to never time out. Under the actor-only
            backend, the wait starts when the operator gets its first input,
            and a warning is logged every minute while it lasts.
        max_tasks_in_flight_per_actor: Max number of tasks that could be submitted
            for execution to individual actor at the same time. Note that only up to
            `max_concurrency` number of these tasks will be executing concurrently
            while remaining ones will be waiting in the Actor's queue. Buffering
            tasks in the queue allows us to overlap pulling of the blocks (which are
            tasks arguments) with the execution of the prior tasks maximizing
            individual Actor's utilization
        retried_io_errors: A list of patterns to match against error messages that should
            trigger a retry when reading or writing files. Each pattern is first checked
            as a substring, then as a regex. This is useful for handling
            transient errors when reading from remote storage systems. The default
            can be replaced by ``RAY_DATA_RETRIED_IO_ERRORS``, a JSON array of
            strings read at module import. An empty array clears this list;
            connector-specific retry patterns may still apply.
        io_retry_max_attempts: Maximum number of total attempts (the first try plus
            retries) for Ray Data's shared IO retry wrappers and Parquet reads.
            Defaults to the ``RAY_DATA_IO_RETRY_MAX_ATTEMPTS`` environment variable,
            or 10 if unset. Must be at least 1. Set this before creating a Dataset;
            existing filesystem wrappers retain their configured retry budget.
            Explicit retry counts and independent datasource or datasink retry
            settings take precedence over this value.
        lance_config: Configuration for Lance datasource and datasink operations
            including retry settings for read and write operations. See
            :class:`LanceConfig` for details.
        iceberg_config: Configuration for Iceberg datasource operations including
            retry settings for file writes and catalog operations. See
            :class:`IcebergConfig` for details.
        delta_config: Configuration for the ``write_delta`` prototype's
            commit/retry behavior, including credential-refresh-on-auth-error.
            See :class:`DeltaConfig` for details.
        default_hash_shuffle_parallelism: Default parallelism level for hash-based
            shuffle operations if the number of partitions is unspecifed.
        shuffle_compression: Codec used to compress shuffle intermediate
            shards: "none", "lz4", or "zstd" (default "lz4"). Deprecated
            alias: ``hash_shuffle_compression``.
        hash_shuffle_reduce_batch_size: Number of shard object references each
            hash-shuffle reduce task dereferences per ``ray.get()`` call.
            Deprecated: only the object-store ``SHUFFLE_V2`` path reads it, and
            it is removed with that path in Ray 2.64. The disk-based shuffle
            fetches shards over Arrow Flight and ignores it.
        hash_shuffle_reduce_get_timeout_s: Timeout in seconds, for the
            ``ray.get()`` each hash-shuffle reduce task to fetch a batch of
            its input shards. A non-positive value (``<= 0``) disables the
            timeout, fetching each batch in a single blocking call.
            Deprecated: only the object-store ``SHUFFLE_V2`` path reads it, and
            it is removed with that path in Ray 2.64.
        shuffle_input_batch_bytes: Target batch size in bytes for coalescing
            shuffle input blocks before partitioning. Deprecated: applies to the
            object-store ``SHUFFLE_V2`` shuffle strategy only and is removed
            with it in Ray 2.64; the disk-based hash shuffle runs one map task
            per input bundle since a file per mapper already bounds the
            number of shards, and other shuffle strategies ignore it. Input
            blocks are buffered per node and processed as a batch once this
            size is reached; remaining buffered blocks are flushed when input
            is exhausted. Lower values increase shuffle parallelism (useful
            for CPU-intensive shuffles) at the cost of more, smaller intermediate
            shard objects. Set to ``0`` to disable batching, processing each
            input bundle individually. Defaults to 1GiB.
        use_disk_based_hash_shuffle: Whether ``random_shuffle()``, ``sort()``,
            ``repartition()`` with keys or shuffle, aggregations, and joins under
            the ``SHUFFLE_V2`` strategy use the disk-based (file-transport)
            shuffle instead of the object store. Defaults to the ``RAY_DATA_ENABLE_DISK_SHUFFLE``
            environment variable (``True`` when unset). Deprecated: shuffling
            through the object store (``False``, or
            ``RAY_DATA_ENABLE_DISK_SHUFFLE=0``) is removed in Ray 2.64, after
            which shuffle v2 always uses the disk-based shuffle and this flag
            goes away. Deprecated
            aliases: ``use_external_hash_shuffle`` and the
            ``RAY_DATA_ENABLE_EXTERNAL_SHUFFLE`` environment variable.
        enable_aggregate_shuffle_elimination: Whether a group-by skips its shuffle
            when its input is already hash-partitioned on its keys under the
            ``SHUFFLE_V2`` strategy, e.g. right after a join on those keys.
            Defaults to the ``RAY_DATA_ENABLE_AGGREGATE_SHUFFLE_ELIMINATION``
            environment variable (``True`` when unset).
        partial_aggregation_mode: Whether the map tasks of a ``SHUFFLE_V2``
            group-by pre-aggregate their input. ``"estimate"`` (default) makes
            each map task skip partial aggregation when its group keys are
            nearly unique, shipping column-pruned rows to the reducers
            instead. ``"always"`` pre-aggregates in every map task, which
            turns adaptive skipping off, and ``"never"`` skips it in every map
            task. Defaults to the ``RAY_DATA_PARTIAL_AGGREGATION_MODE``
            environment variable.
        adaptive_partial_aggregation_sample_rows: Number of rows a map task
            samples, spread across its whole input, to estimate how many
            distinct keys the input has. Tasks with fewer input rows always
            aggregate.
        adaptive_partial_aggregation_unique_ratio_threshold: A map task skips
            partial aggregation when its estimated distinct keys divided by
            its input rows is above this ratio.
        enable_top_n_rewrite: Whether ``sort(...).limit(k)`` runs as a Top-N
            (local candidate selection plus one global merge) instead of a full
            sort under the ``SHUFFLE_V2`` strategy. Defaults to the
            ``RAY_DATA_ENABLE_TOP_N_REWRITE`` environment variable (``True``
            when unset).
        top_n_rewrite_max_limit: Largest ``k`` that the Top-N rewrite applies to;
            a larger limit keeps the full sort. Defaults to the
            ``RAY_DATA_TOP_N_REWRITE_MAX_LIMIT`` environment variable (10000
            when unset).
        max_hash_shuffle_aggregators: Maximum number of aggregating actors that can be
            provisioned for hash-shuffle aggregations. Deprecated:
            ``HASH_SHUFFLE`` only, removed in Ray 2.64.
        min_hash_shuffle_aggregator_wait_time_in_s: Minimum time to wait for hash
            shuffle aggregators to become available, in seconds. Deprecated:
            ``HASH_SHUFFLE`` only, removed in Ray 2.64.
        hash_shuffle_aggregator_health_warning_interval_s: Interval for health warning
            checks on hash shuffle aggregators, in seconds. Deprecated:
            ``HASH_SHUFFLE`` only, removed in Ray 2.64.
        max_hash_shuffle_finalization_batch_size: Maximum batch size for concurrent
            hash-shuffle finalization tasks. If `None`, defaults to
            `max_hash_shuffle_aggregators`. Deprecated: ``HASH_SHUFFLE`` only,
            removed in Ray 2.64.
        join_operator_actor_num_cpus_override: Deprecated and ignored.
        hash_shuffle_operator_actor_num_cpus_override: Override CPU allocation
            for hash shuffle aggregator actors. Deprecated: ``HASH_SHUFFLE``
            only, removed in Ray 2.64.
        hash_aggregate_operator_actor_num_cpus_override: Override CPU allocation
            for hash aggregate aggregator actors. Deprecated: ``HASH_SHUFFLE``
            only, removed in Ray 2.64.
        use_polars_sort: Whether to use Polars for tabular dataset sorting operations.
        use_legacy_dataset_ids: Whether to use legacy counter-based Dataset IDs.
        enable_per_node_metrics: Enable per node metrics reporting for Ray Data,
            disabled by default.
        enable_stats_summary_collection: Retain the stats summary of each finished
            execution so it can be read back with `ray.data.list_stats_summaries()`,
            disabled by default.
        override_object_store_memory_limit_fraction: Override the fraction of object
            store memory limit. If `None`, uses Ray's default.
        memory_usage_poll_interval_s: The interval to poll the USS of map tasks. If `None`,
            map tasks won't record memory stats.
        dataset_logger_id: Optional logger ID for dataset operations. If `None`, uses
            default logging configuration.
        issue_detectors_config: Configuration for issue detection and monitoring during
            dataset operations.
        downstream_capacity_backpressure_ratio: Ratio for downstream capacity
            backpressure control. A higher ratio causes backpressure to kick-in
            later. If `None`, this backpressure policy is disabled.
        enable_dynamic_output_queue_size_backpressure: Whether to cap the concurrency
            of an operator based on its and downstream operators' queue size.
        enable_lineage_reconstruction_resource_accounting: Whether to count the
            tasks Ray Core runs to reconstruct lost objects toward an operator's
            reported resource usage. When disabled, those tasks occupy resources
            that backpressure doesn't know about.
        lineage_reconstruction_max_consecutive_oom_retries: How many times in a
            row Ray Data reconstructs a task that runs out of memory before the
            task fails. Any other outcome of the task resets the count. Set to 0
            to fail the task the first time. Applies only to the actor-only
            backend with Ray Data lineage reconstruction. Default is 2.
        enforce_schemas: Whether to enforce schema consistency across dataset operations.
        pandas_block_ignore_metadata: Whether to ignore pandas metadata when converting
            between Arrow and pandas formats for better type inference.
        enable_arrow_backed_pandas_conversion: Whether ``BlockAccessor.to_pandas``
            maps standard Arrow types to pandas Arrow-backed dtypes
            (``pd.ArrowDtype``). When ``False``, standard Arrow types convert to
            numpy dtypes (the pre-2.56 behavior). Set to ``False`` if pandas UDFs
            assign multi-dimensional arrays into columns or rely on numpy-only
            operations (e.g. ``%``) that Arrow-backed columns do not implement.
        batch_to_block_arrow_format: Whether to convert Pandas batches to Arrow blocks by default when calling `BlockAccessor.batch_to_block`.
        enable_aggregation_based_preprocessors: Whether fitting a preprocessor
            ``Chain`` defers each member's statistics computation and batches
            independent members' aggregations into a single dataset scan at the
            first ``transform()`` (computed over the dataset that was passed to
            ``fit()``). When enabled, ``Chain.fit()`` returns without computing
            member statistics; they materialize at the first ``transform()``,
            ``transform_batch()``, or serialization. Defaults to ``True``.
        gpu_shuffle_num_actors: Number of GPU actors (ranks) for GPU shuffle. Defaults
            to total GPUs available in the cluster.
        gpu_shuffle_rmm_pool_size: RMM GPU memory pool size for each rank. ``"auto"``
            uses 90% of free device memory; ``None`` uses an expandable pool.
        gpu_shuffle_spill_memory_limit: Device-to-host spill threshold per rank.
            ``"auto"`` uses 80% of ``gpu_shuffle_rmm_pool_size``; ``None`` disables
            spilling.
        gpu_shuffle_setup_timeout_s: Maximum time in seconds to wait for UCXX
            communicator setup (actor creation + root/worker init) before raising
            a ``TimeoutError``. Defaults to 120 seconds.
        isolate_read_workers: If ``True``, other operators' tasks don't get scheduled on
            the same worker processes as the read operators'. This prevents large
            PyArrow memory allocation during reads from inflating the resident memory of
            workers that are later reused by downstream operators. Enabling this flag
            can reduce OOMs but also cause performance regressions. Defaults to
            ``False``.
        default_map_logical_memory_enabled: If ``True``, the system sets logical
            ``memory`` for map tasks and actors even if you haven't specified a value;
            otherwise, the system launches map tasks and actors with no logical
            ``memory``. Enabling this flag can avoid OOMs when you specify ``memory``
            for some APIs but not others. Defaults to ``False``.
        read_task_memory_estimate_enabled: If ``True``, a DataSource V2 read task
            whose input carries a memory estimate, such as a Parquet read's
            estimated decode peak, requests it as its logical ``memory``, unless
            you specified ``memory`` for the read. Defaults to ``True``.
        enable_ray_data_reconstruction: Whether Ray Data reconstructs lost objects
            itself rather than relying on Ray Core lineage reconstruction.
            This parameter should only be set using the job config. Explicitly setting
            data reconstruction for context will not propagate the configuration to the
            ray cluster.
    """

    # `None` means the block size is infinite.
    target_max_block_size: Optional[int] = DEFAULT_TARGET_MAX_BLOCK_SIZE
    target_min_block_size: int = DEFAULT_TARGET_MIN_BLOCK_SIZE
    streaming_read_buffer_size: int = DEFAULT_STREAMING_READ_BUFFER_SIZE
    enable_pandas_block: bool = DEFAULT_ENABLE_PANDAS_BLOCK
    actor_prefetcher_enabled: bool = DEFAULT_ACTOR_PREFETCHER_ENABLED

    autoscaling_config: AutoscalingConfig = field(default_factory=AutoscalingConfig)

    ################################################################
    # Sort-based shuffling configuration
    ################################################################

    use_push_based_shuffle: bool = DEFAULT_USE_PUSH_BASED_SHUFFLE

    _shuffle_strategy: ShuffleStrategy = _deduce_default_shuffle_algorithm()

    pipeline_push_based_shuffle_reduce_tasks: bool = True

    ################################################################
    # Hash-based shuffling configuration
    ################################################################

    # Default hash-shuffle parallelism level (will be used when not
    # provided explicitly)
    default_hash_shuffle_parallelism: int = DEFAULT_MIN_PARALLELISM

    # Codec for shuffle intermediate shards ("none", "lz4", or "zstd").
    shuffle_compression: str = DEFAULT_SHUFFLE_COMPRESSION

    # Shard refs each reduce task dereferences per ray.get() call.
    # Deprecated: object-store shuffle v2 only, removed with it (Ray 2.64).
    hash_shuffle_reduce_batch_size: int = DEFAULT_HASH_SHUFFLE_REDUCE_BATCH_SIZE

    # Timeout (seconds) for each reduce-task shard ray.get(); a stalled fetch is
    # logged and fails with GetTimeoutError. <= 0 disables.
    # Deprecated: object-store shuffle v2 only, removed with it (Ray 2.64).
    hash_shuffle_reduce_get_timeout_s: float = DEFAULT_HASH_SHUFFLE_REDUCE_GET_TIMEOUT_S

    # Target batch size (bytes) for coalescing shuffle input blocks before
    # partitioning; blocks are buffered per node until this size is reached.
    # 0 disables batching.
    # Deprecated: object-store shuffle v2 only, removed with it (Ray 2.64).
    shuffle_input_batch_bytes: int = DEFAULT_SHUFFLE_INPUT_BATCH_BYTES

    # Max number of aggregators (actors) that could be provisioned
    # to perform aggregations on partitions produced during hash-shuffling
    #
    # When unset defaults to the smaller of
    #   - Total # of CPUs available in the cluster (at least 1)
    #   - DEFAULT_MAX_HASH_SHUFFLE_AGGREGATORS (128 by default)
    max_hash_shuffle_aggregators: Optional[int] = None

    min_hash_shuffle_aggregator_wait_time_in_s: int = (
        DEFAULT_MIN_HASH_SHUFFLE_AGGREGATOR_WAIT_TIME_IN_S
    )

    hash_shuffle_aggregator_health_warning_interval_s: int = (
        DEFAULT_HASH_SHUFFLE_AGGREGATOR_HEALTH_WARNING_INTERVAL_S
    )

    # Max number of *concurrent* hash-shuffle finalization tasks running
    # at the same time. This config is helpful to control concurrency of
    # finalization tasks to prevent single aggregator running multiple tasks
    # concurrently (for ex, to prevent it failing w/ OOM)
    #
    # When unset defaults to `DataContext.max_hash_shuffle_aggregators`
    max_hash_shuffle_finalization_batch_size: Optional[int] = None

    # (Advanced) Following configuration allows to override `num_cpus` allocation for the
    # Join/Aggregate/Shuffle workers (utilizing hash-shuffle)
    join_operator_actor_num_cpus_override: float = None
    hash_shuffle_operator_actor_num_cpus_override: float = None
    hash_aggregate_operator_actor_num_cpus_override: float = None

    # Whether to use the on-disk (file-transport) path for SHUFFLE_V2
    # shuffle operations (random shuffle, sort, keyed repartition, aggregations,
    # joins).
    # When False, use the object-store path. Deprecated: the object-store path
    # and this flag are removed in Ray 2.64 (OBJECT_STORE_SHUFFLE_REMOVAL_VERSION).
    use_disk_based_hash_shuffle: bool = DEFAULT_ENABLE_DISK_SHUFFLE

    # Whether EliminateAggregateShuffle may skip a group-by's shuffle when its
    # input is already hash-partitioned on its keys (SHUFFLE_V2 only).
    enable_aggregate_shuffle_elimination: bool = (
        DEFAULT_ENABLE_AGGREGATE_SHUFFLE_ELIMINATION
    )
    # Whether TopNRewriteRule turns sort().limit(k) into a Top-N (SHUFFLE_V2
    # only), and the largest k it applies to.
    enable_top_n_rewrite: bool = DEFAULT_ENABLE_TOP_N_REWRITE
    top_n_rewrite_max_limit: int = DEFAULT_TOP_N_REWRITE_MAX_LIMIT

    # Whether SHUFFLE_V2 group-by map tasks pre-aggregate (see the Args
    # docstring).
    partial_aggregation_mode: str = DEFAULT_PARTIAL_AGGREGATION_MODE
    adaptive_partial_aggregation_sample_rows: int = (
        DEFAULT_ADAPTIVE_PARTIAL_AGGREGATION_SAMPLE_ROWS
    )
    adaptive_partial_aggregation_unique_ratio_threshold: float = (
        DEFAULT_ADAPTIVE_PARTIAL_AGGREGATION_UNIQUE_RATIO_THRESHOLD
    )

    ################################################################
    # GPU Shuffle configuration
    ################################################################

    # Number of GPU actors (ranks). Defaults to total GPUs in the cluster.
    gpu_shuffle_num_actors: Optional[int] = None

    # RMM GPU memory pool size for each rank.
    # "auto" = 90% of free device memory; None = expandable pool (no fixed size).
    gpu_shuffle_rmm_pool_size: Union[int, str, None] = None

    # Device→host spill threshold for each rank.
    # "auto" = 80% of rmm_pool_size; None = spilling disabled.
    gpu_shuffle_spill_memory_limit: Union[int, str, None] = "auto"

    # Maximum seconds to wait for UCXX communicator setup before raising
    # TimeoutError.
    gpu_shuffle_setup_timeout_s: float = 120.0

    scheduling_strategy: SchedulingStrategyT = DEFAULT_SCHEDULING_STRATEGY
    scheduling_strategy_large_args: SchedulingStrategyT = (
        DEFAULT_SCHEDULING_STRATEGY_LARGE_ARGS
    )
    large_args_threshold: int = DEFAULT_LARGE_ARGS_THRESHOLD
    use_polars: bool = DEFAULT_USE_POLARS
    use_polars_sort: bool = DEFAULT_USE_POLARS_SORT
    use_legacy_dataset_ids: bool = DEFAULT_USE_LEGACY_DATASET_IDS
    decoding_size_estimation: bool = DEFAULT_DECODING_SIZE_ESTIMATION_ENABLED
    min_parallelism: int = DEFAULT_MIN_PARALLELISM
    read_op_min_num_blocks: int = DEFAULT_READ_OP_MIN_NUM_BLOCKS
    use_datasource_v2: bool = DEFAULT_USE_DATASOURCE_V2
    small_shuffle_chunk_size: int = DEFAULT_SMALL_SHUFFLE_CHUNK_SIZE
    enable_tensor_extension_casting: bool = DEFAULT_ENABLE_TENSOR_EXTENSION_CASTING
    arrow_fixed_shape_tensor_format: "FixedShapeTensorFormat" = field(
        default_factory=_default_fixed_shape_tensor_format
    )
    use_arrow_tensor_v2: bool = DEFAULT_USE_ARROW_TENSOR_V2
    enable_fallback_to_arrow_object_ext_type: Optional[bool] = None
    enable_auto_log_stats: bool = DEFAULT_AUTO_LOG_STATS
    verbose_stats_logs: bool = DEFAULT_VERBOSE_STATS_LOG
    accurate_map_phase_timing: bool = DEFAULT_ACCURATE_MAP_PHASE_TIMING
    per_stage_map_timing: bool = DEFAULT_PER_STAGE_MAP_TIMING
    trace_allocations: bool = DEFAULT_TRACE_ALLOCATIONS
    execution_options: "ExecutionOptions" = field(
        default_factory=_execution_options_factory
    )
    use_ray_tqdm: bool = DEFAULT_USE_RAY_TQDM
    enable_progress_bars: bool = DEFAULT_ENABLE_PROGRESS_BARS
    # By default, enable the progress bar for operator-level progress.
    enable_operator_progress_bars: bool = True
    enable_progress_bar_name_truncation: bool = (
        DEFAULT_ENABLE_PROGRESS_BAR_NAME_TRUNCATION
    )
    enable_rich_progress_bars: bool = DEFAULT_ENABLE_RICH_PROGRESS_BARS
    enable_get_object_locations_for_metrics: bool = (
        DEFAULT_ENABLE_GET_OBJECT_LOCATIONS_FOR_METRICS
    )
    write_file_retry_on_errors: List[str] = DEFAULT_WRITE_FILE_RETRY_ON_ERRORS
    warn_on_driver_memory_usage_bytes: int = DEFAULT_WARN_ON_DRIVER_MEMORY_USAGE_BYTES
    actor_task_retry_on_errors: Union[
        bool, List[BaseException]
    ] = DEFAULT_ACTOR_TASK_RETRY_ON_ERRORS
    actor_init_retry_on_errors: bool = DEFAULT_ACTOR_INIT_RETRY_ON_ERRORS
    actor_init_max_retries: int = DEFAULT_ACTOR_INIT_MAX_RETRIES
    max_consecutive_actor_init_deaths: int = DEFAULT_MAX_CONSECUTIVE_ACTOR_INIT_DEATHS
    retried_map_errors: Union[bool, List[str]] = DEFAULT_RETRIED_MAP_ERRORS
    max_map_retries: int = DEFAULT_MAX_MAP_RETRIES
    op_resource_reservation_enabled: bool = DEFAULT_ENABLE_OP_RESOURCE_RESERVATION
    op_resource_reservation_ratio: float = DEFAULT_OP_RESOURCE_RESERVATION_RATIO
    output_backpressure_guard_release_interval_s: Optional[
        float
    ] = DEFAULT_OUTPUT_BACKPRESSURE_GUARD_RELEASE_INTERVAL_S
    max_errored_blocks: int = DEFAULT_MAX_ERRORED_BLOCKS
    execution_no_progress_timeout_s: float = DEFAULT_EXECUTION_NO_PROGRESS_TIMEOUT_S
    log_internal_stack_trace: bool = DEFAULT_LOG_INTERNAL_STACK_TRACE
    raise_original_map_exception: bool = DEFAULT_RAY_DATA_RAISE_ORIGINAL_MAP_EXCEPTION
    print_on_execution_start: bool = True
    s3_try_create_dir: bool = DEFAULT_S3_TRY_CREATE_DIR
    # Timeout threshold (in seconds) for how long it should take for actors in the
    # Actor Pool to start up. Exceeding this threshold will lead to execution being
    # terminated with exception due to inability to secure min required capacity.
    #
    # Setting non-positive value here (ie <= 0) disables this functionality
    # (defaults to -1).
    wait_for_min_actors_s: int = DEFAULT_WAIT_FOR_MIN_ACTORS_S
    # This setting serves as a global override
    max_tasks_in_flight_per_actor: Optional[int] = None
    retried_io_errors: List[str] = field(
        default_factory=lambda: list(DEFAULT_RETRIED_IO_ERRORS)
    )
    io_retry_max_attempts: int = DEFAULT_IO_RETRY_MAX_ATTEMPTS
    lance_config: LanceConfig = field(default_factory=LanceConfig)
    iceberg_config: IcebergConfig = field(default_factory=IcebergConfig)
    delta_config: DeltaConfig = field(default_factory=DeltaConfig)
    enable_per_node_metrics: bool = DEFAULT_ENABLE_PER_NODE_METRICS
    enable_stats_summary_collection: bool = DEFAULT_ENABLE_STATS_SUMMARY_COLLECTION
    override_object_store_memory_limit_fraction: float = None
    memory_usage_poll_interval_s: Optional[float] = 1
    dataset_logger_id: Optional[str] = None

    issue_detectors_config: "IssueDetectorsConfiguration" = field(
        default_factory=_issue_detectors_config_factory
    )

    isolate_read_workers: bool = DEFAULT_ISOLATE_READ_WORKERS

    downstream_capacity_backpressure_ratio: Optional[
        float
    ] = DEFAULT_DOWNSTREAM_CAPACITY_BACKPRESSURE_RATIO

    enable_dynamic_output_queue_size_backpressure: bool = (
        DEFAULT_ENABLE_DYNAMIC_OUTPUT_QUEUE_SIZE_BACKPRESSURE
    )

    enable_lineage_reconstruction_resource_accounting: bool = (
        DEFAULT_ENABLE_LINEAGE_RECONSTRUCTION_RESOURCE_ACCOUNTING
    )
    lineage_reconstruction_max_consecutive_oom_retries: int = (
        DEFAULT_LINEAGE_RECONSTRUCTION_MAX_CONSECUTIVE_OOM_RETRIES
    )

    enforce_schemas: bool = DEFAULT_ENFORCE_SCHEMAS

    pandas_block_ignore_metadata: bool = DEFAULT_PANDAS_BLOCK_IGNORE_METADATA

    enable_arrow_backed_pandas_conversion: bool = (
        DEFAULT_ENABLE_ARROW_BACKED_PANDAS_CONVERSION
    )

    batch_to_block_arrow_format: bool = DEFAULT_BATCH_TO_BLOCK_ARROW_FORMAT

    enable_aggregation_based_preprocessors: bool = (
        DEFAULT_ENABLE_AGGREGATION_BASED_PREPROCESSORS
    )

    _checkpoint_config: Optional[CheckpointConfig] = None

    # Per-dataset override of ``RAY_DATA_ACTOR_ONLY_BACKEND``; ``None`` defers to
    # the env var. Scoped to one dataset so concurrent executors are unaffected.
    _actor_only_backend_override: Optional[bool] = None

    custom_execution_callback_classes: List[Type["ExecutionCallback"]] = field(
        default_factory=list
    )

    default_map_logical_memory_enabled: bool = (
        DEFAULT_DEFAULT_MAP_LOGICAL_MEMORY_ENABLED
    )

    read_task_memory_estimate_enabled: bool = DEFAULT_READ_TASK_MEMORY_ESTIMATE_ENABLED

    _enable_ray_data_reconstruction: Optional[bool] = None

    object_store_reservation_overshoot_ratio: Optional[
        float
    ] = DEFAULT_OBJECT_STORE_RESERVATION_OVERSHOOT_RATIO
    object_store_memory_pressure_fraction: Optional[
        float
    ] = DEFAULT_OBJECT_STORE_MEMORY_PRESSURE_FRACTION
    unknown_file_size_estimate_bytes: Optional[float] = None

    def __post_init__(self):
        if self.io_retry_max_attempts < 1:
            raise ValueError(
                "`io_retry_max_attempts` must be at least 1, got "
                f"{self.io_retry_max_attempts}."
            )
        # The additonal ray remote args that should be added to
        # the task-pool-based data tasks.
        self._task_pool_data_task_remote_args: Dict[str, Any] = {}
        # The extra key-value style configs.
        # These configs are managed by individual components or plugins via
        # `set_config`, `get_config` and `remove_config`.
        # The reason why we use a dict instead of individual fields is to decouple
        # the DataContext from the plugin implementations, as well as to avoid
        # circular dependencies.
        self._kv_configs: Dict[str, Any] = {}

        # Sync hash shuffle aggregator fields to its detector config
        self.issue_detectors_config.hash_shuffle_detector_config.detection_time_interval_s = (
            self.hash_shuffle_aggregator_health_warning_interval_s
        )
        self.issue_detectors_config.hash_shuffle_detector_config.min_wait_time_s = (
            self.min_hash_shuffle_aggregator_wait_time_in_s
        )

        self._max_num_blocks_in_streaming_gen_buffer = (
            DEFAULT_MAX_NUM_BLOCKS_IN_STREAMING_GEN_BUFFER
        )

        # When True, map actor tasks yield block + metadata as one grouped
        # streaming-generator tuple (``_num_objects_per_yield=2``). Set by the
        # actor pool operator on the driver and propagated to workers via the
        # serialized DataContext ref.
        self._use_grouped_streaming_generator_yields = False

        # Unique id of the current execution of the data pipeline.
        # This value increments only upon re-execution of the exact same pipeline.
        self._execution_idx = 0

    def __setattr__(self, name: str, value: Any) -> None:
        if name == "scheduling_strategy" and (
            name in self.__dict__ or value != DEFAULT_SCHEDULING_STRATEGY
        ):
            warnings.warn(
                "`DataContext.scheduling_strategy` is deprecated and will be removed "
                "after January 2027. Ray Data manages scheduling internally.",
                RayDeprecationWarning,
                stacklevel=2,
            )

        elif name == "scheduling_strategy_large_args" and (
            name in self.__dict__ or value != DEFAULT_SCHEDULING_STRATEGY_LARGE_ARGS
        ):
            warnings.warn(
                "`DataContext.scheduling_strategy_large_args` is deprecated and will "
                "be removed after January 2027. Ray Data manages scheduling "
                "internally.",
                RayDeprecationWarning,
                stacklevel=2,
            )

        elif name == "large_args_threshold" and (
            name in self.__dict__ or value != DEFAULT_LARGE_ARGS_THRESHOLD
        ):
            warnings.warn(
                "`DataContext.large_args_threshold` is deprecated and will be removed "
                "after January 2027. Ray Data manages scheduling internally.",
                RayDeprecationWarning,
                stacklevel=2,
            )

        elif (
            name == "write_file_retry_on_errors"
            and value != DEFAULT_WRITE_FILE_RETRY_ON_ERRORS
        ):
            warnings.warn(
                "`write_file_retry_on_errors` is deprecated! Configure "
                "`retried_io_errors` instead.",
                DeprecationWarning,
            )

        elif name == "retried_io_errors" and tuple(value) != DEFAULT_RETRIED_IO_ERRORS:
            warnings.warn(
                "`retried_io_errors` using substring matching will be deprecated in December 2026. "
                "Please ensure that you use valid regex patterns for `retried_io_errors`",
                DeprecationWarning,
            )

        elif name == "shuffle_strategy" and value in _DEPRECATED_SHUFFLE_STRATEGIES:
            warnings.warn(
                _shuffle_v1_deprecation_message(
                    f"`ShuffleStrategy.{ShuffleStrategy(value).name}`"
                ),
                RayDeprecationWarning,
                stacklevel=2,
            )

        elif name == "use_push_based_shuffle":
            warnings.warn(
                _shuffle_v1_deprecation_message("`use_push_based_shuffle`"),
                DeprecationWarning,
            )

        elif name == "use_disk_based_hash_shuffle" and (
            name in self.__dict__ or not value
        ):
            warnings.warn(
                "`DataContext.use_disk_based_hash_shuffle` is deprecated. "
                + object_store_shuffle_deprecation_message(),
                RayDeprecationWarning,
                stacklevel=2,
            )

        elif name in _OBJECT_STORE_SHUFFLE_KNOBS and name in self.__dict__:
            warnings.warn(
                f"`DataContext.{name}` only affects the deprecated object-store "
                "shuffle v2 path and will be removed with it in Ray "
                f"{OBJECT_STORE_SHUFFLE_REMOVAL_VERSION}. The disk-based shuffle, "
                "the default, ignores it.",
                RayDeprecationWarning,
                stacklevel=2,
            )

        elif name in _SHUFFLE_V1_KNOBS and (
            name in self.__dict__ or value != self.__dataclass_fields__[name].default
        ):
            warnings.warn(
                f"`DataContext.{name}` only affects the deprecated `HASH_SHUFFLE` "
                f"and `SORT_SHUFFLE_*` strategies and will be removed with them in "
                f"Ray {SHUFFLE_V1_REMOVAL_VERSION}; `SHUFFLE_V2` ignores it.",
                RayDeprecationWarning,
                stacklevel=2,
            )

        elif name == "target_shuffle_max_block_size":
            warnings.warn(
                "`target_shuffle_max_block_size` is deprecated! Configure `target_max_block_size` instead."
            )

            self.target_max_block_size = value

        elif name == "use_polars":
            warnings.warn(
                "`use_polars` is deprecated, please configure "
                "`use_polars_sort`  instead.",
                DeprecationWarning,
            )
            self.use_polars_sort = value

        elif name == "use_arrow_tensor_v2":
            warnings.warn(
                "`use_arrow_tensor_v2` is deprecated. "
                "Configure `arrow_fixed_shape_tensor_format` instead. ",
                DeprecationWarning,
            )
            from ray.data._internal.tensor_extensions.arrow import (
                FixedShapeTensorFormat,
            )

            if isinstance(value, bool) and value:
                self.arrow_fixed_shape_tensor_format = FixedShapeTensorFormat.V2
            else:
                self.arrow_fixed_shape_tensor_format = FixedShapeTensorFormat.V1

        elif name == "log_internal_stack_trace_to_stdout":
            warnings.warn(
                "`log_internal_stack_trace_to_stdout` is deprecated and will be "
                "removed in January 2027. Configure `log_internal_stack_trace` "
                "instead. Note the behavior has also changed: internal Ray Data / "
                "Ray Core stack frames are now always omitted from stdout, and "
                "`log_internal_stack_trace` instead controls whether they are "
                "written to the Ray Data log file.",
                DeprecationWarning,
            )
            self.log_internal_stack_trace = value
        elif name == "join_operator_actor_num_cpus_override" and value is not None:
            warnings.warn(
                "`join_operator_actor_num_cpus_override` is deprecated and ignored, "
                "joins now run on the hash-shuffle v2 path, whose reduce tasks are "
                "not actor-based.",
                DeprecationWarning,
            )

        super().__setattr__(name, value)

    @staticmethod
    def get_current() -> "DataContext":
        """Get or create the current DataContext.

        When a Dataset is created, the current DataContext will be sealed.
        Changes to `DataContext.get_current()` will not impact existing Datasets.

        Examples:
            >>> import ray
            >>> context = ray.data.DataContext.get_current()
            >>> context.target_max_block_size = 100 * 1024 ** 2
            >>> ds1 = ray.data.range(1)
            >>> context.target_max_block_size = 1 * 1024 ** 2
            >>> ds2 = ray.data.range(1)
            >>> # ds1's target_max_block_size will be 100MB
            >>> _ = ds1.take_all()
            >>> # ds2's target_max_block_size will be 1MB
            >>> _ = ds2.take_all()

        Developer notes: Avoid using `DataContext.get_current()` in data
        internal components, use the DataContext object captured in the
        Dataset and pass it around as arguments.

        Returns:
            The current :class:`DataContext` instance.
        """

        global _default_context

        with _context_lock:
            if _default_context is None:
                _default_context = DataContext()

            return _default_context

    @staticmethod
    @contextlib.contextmanager
    def current(context: "DataContext"):
        prev: Optional[DataContext] = DataContext._set_current(context)
        try:
            yield
        finally:
            DataContext._set_current(prev)

    @staticmethod
    def _set_current(context: Optional["DataContext"]) -> Optional["DataContext"]:
        """Set the current context in a remote worker.

        This is used internally by Dataset to propagate the driver context to
        remote workers used for parallelization.
        """
        global _default_context
        if context and (
            not _default_context
            or _default_context.dataset_logger_id != context.dataset_logger_id
        ):
            update_dataset_logger_for_worker(context.dataset_logger_id)

        prev = _default_context
        # Update current context
        _default_context = context

        return prev

    @property
    def shuffle_strategy(self) -> ShuffleStrategy:
        if self.use_push_based_shuffle:
            logger.warning(_shuffle_v1_deprecation_message("`use_push_based_shuffle`"))

            return ShuffleStrategy.SORT_SHUFFLE_PUSH_BASED

        return self._shuffle_strategy

    @shuffle_strategy.setter
    def shuffle_strategy(self, value: Union[ShuffleStrategy, str]) -> None:
        # NOTE: Coercing to the enum resolves deprecated aliases (like
        #       `hash_shuffle_v2`) to their current strategy
        self._shuffle_strategy = ShuffleStrategy(value)

    # Deprecated alias of `shuffle_compression`
    @property
    def hash_shuffle_compression(self) -> str:
        self._warn_hash_shuffle_compression_deprecated(stacklevel=3)

        return self.shuffle_compression

    @hash_shuffle_compression.setter
    def hash_shuffle_compression(self, value: str) -> None:
        # NOTE: One frame deeper than the getter -- assignment routes through
        #       `DataContext.__setattr__`
        self._warn_hash_shuffle_compression_deprecated(stacklevel=4)

        self.shuffle_compression = value

    @staticmethod
    def _warn_hash_shuffle_compression_deprecated(*, stacklevel: int) -> None:
        # NOTE: `stacklevel` has to resolve to the caller, otherwise Python's
        #       default filters drop the warning as library-internal
        warnings.warn(
            "`hash_shuffle_compression` is deprecated, please configure "
            "`shuffle_compression` instead.",
            DeprecationWarning,
            stacklevel=stacklevel,
        )

    # Deprecated alias of `use_disk_based_hash_shuffle`
    @property
    def use_external_hash_shuffle(self) -> bool:
        self._warn_use_external_hash_shuffle_deprecated(stacklevel=3)

        return self.use_disk_based_hash_shuffle

    @use_external_hash_shuffle.setter
    def use_external_hash_shuffle(self, value: bool) -> None:
        # NOTE: One frame deeper than the getter -- assignment routes through
        #       `DataContext.__setattr__`
        self._warn_use_external_hash_shuffle_deprecated(stacklevel=4)

        self.use_disk_based_hash_shuffle = value

    @staticmethod
    def _warn_use_external_hash_shuffle_deprecated(*, stacklevel: int) -> None:
        # NOTE: `stacklevel` has to resolve to the caller, otherwise Python's
        #       default filters drop the warning as library-internal
        warnings.warn(
            "`use_external_hash_shuffle` is deprecated, please configure "
            "`use_disk_based_hash_shuffle` instead.",
            DeprecationWarning,
            stacklevel=stacklevel,
        )

    @property
    def execution_callback_classes(self) -> List[Type["ExecutionCallback"]]:
        """Get the complete registry of execution callback classes.

        This property gathers all callback classes that should be instantiated
        by the execution planner. It includes:
        1. Built-in default callbacks (e.g., ExecutionIdxUpdateCallback, IssueDetectionExecutionCallback).
        2. Custom callbacks registered via the RAY_DATA_EXECUTION_CALLBACKS environment variable.
        3. Custom callbacks programmatically added to `custom_execution_callback_classes`.

        Note: `LoadCheckpointCallback` and `UsageCallback` are NOT included here
        because they require constructor arguments (a `CheckpointConfig` and a
        `LogicalPlan`, respectively). They are added directly by the execution
        planner.

        Returns:
            A list of ExecutionCallback class types (not instances).
        """
        from ray.data._internal.execution.callbacks.execution_idx_update_callback import (
            ExecutionIdxUpdateCallback,
        )
        from ray.data._internal.execution.callbacks.insert_issue_detectors import (
            IssueDetectionExecutionCallback,
        )
        from ray.data._internal.execution.callbacks.resource_allocator_prometheus_callback import (
            ResourceAllocatorPrometheusCallback,
        )
        from ray.data._internal.execution.execution_callback import ExecutionCallback

        classes = [
            ExecutionIdxUpdateCallback,
            IssueDetectionExecutionCallback,
            ResourceAllocatorPrometheusCallback,
        ]

        # Parse environment variable for custom callbacks
        env_callbacks = os.environ.get(EXECUTION_CALLBACKS_ENV_VAR, "")

        if env_callbacks:
            for callback_path in env_callbacks.split(","):
                callback_path = callback_path.strip()
                if not callback_path:
                    continue
                try:
                    module_path, class_name = callback_path.rsplit(".", 1)
                    module = importlib.import_module(module_path)
                    callback_cls = getattr(module, class_name)
                except (ImportError, AttributeError, ValueError) as e:
                    raise ValueError(
                        f"Failed to import callback from '{callback_path}': {e}"
                    )

                if not isinstance(callback_cls, type) or not issubclass(
                    callback_cls, ExecutionCallback
                ):
                    raise ValueError(
                        f"Invalid callback class '{callback_path}' specified in "
                        f"{EXECUTION_CALLBACKS_ENV_VAR}. Expected a subclass of "
                        f"ExecutionCallback, but got {callback_cls}."
                    )

                classes.append(callback_cls)

        # User custom classes
        classes.extend(self.custom_execution_callback_classes)

        return classes

    def get_config(self, key: str, default: Any = None) -> Any:
        """Get the value for a key-value style config.

        Args:
            key: The key of the config.
            default: The default value to return if the key is not found.

        Returns:
            The value for the key, or the default value if the key is not found.
        """
        return self._kv_configs.get(key, default)

    def set_config(self, key: str, value: Any) -> None:
        """Set the value for a key-value style config.

        Args:
            key: The key of the config.
            value: The value of the config.
        """
        if key == "debug_limit_shuffle_execution_to_num_blocks":
            warnings.warn(
                f"The `{key}` config only limits the deprecated sort-based shuffle "
                f"(`ShuffleStrategy.SORT_SHUFFLE_*`) and will be removed with it in "
                f"Ray {SHUFFLE_V1_REMOVAL_VERSION}; `SHUFFLE_V2` ignores it.",
                RayDeprecationWarning,
                stacklevel=2,
            )
        self._kv_configs[key] = value

    def remove_config(self, key: str) -> None:
        """Remove a key-value style config.

        Args:
            key: The key of the config.
        """
        self._kv_configs.pop(key, None)

    def copy(self) -> "DataContext":
        """Create a copy of the current DataContext."""
        return copy.deepcopy(self)

    def set_dataset_logger_id(self, dataset_id: str) -> None:
        """Set the current dataset logger id.

        This is used internally to propagate the current dataset logger id to remote
        workers.
        """
        self.dataset_logger_id = dataset_id

    @property
    def checkpoint_config(self) -> Optional[CheckpointConfig]:
        """Get the checkpoint configuration."""
        return self._checkpoint_config

    @checkpoint_config.setter
    def checkpoint_config(
        self, value: Optional[Union[CheckpointConfig, Dict[str, Any]]]
    ) -> None:
        """Set the checkpoint configuration."""
        if value is None:
            self._checkpoint_config = None
        elif isinstance(value, dict):
            if "override_backend" in value:
                if not isinstance(value["override_backend"], str):
                    raise TypeError(
                        "Expected 'override_backend' to be a string,"
                        f" but got {type(value['override_backend'])}."
                    )
                value["override_backend"] = CheckpointBackend[value["override_backend"]]
            self._checkpoint_config = CheckpointConfig(**value)
        elif isinstance(value, CheckpointConfig):
            self._checkpoint_config = value
        else:
            raise TypeError(
                "checkpoint_config must be a CheckpointConfig instance, a dict, or None."
            )

    @property
    def enable_ray_data_reconstruction(self) -> bool:
        """Whether Ray Data reconstructs lost objects itself."""
        resolved = _resolve_enable_ray_data_reconstruction()
        if self._enable_ray_data_reconstruction is not None:
            if (
                resolved is not None
                and resolved != self._enable_ray_data_reconstruction
            ):
                raise ValueError(
                    "The enable_ray_data_reconstruction value does not match "
                    "the disable_job_level_lineage_reconstruction value in the "
                    "cluster. When job level lineage reconstruction is disabled, "
                    "data reconstruction must be enabled. When job level lineage "
                    "reconstruction is enabled, data reconstruction must be "
                    "disabled as core is configured to handle reconstruction in "
                    "that configuration."
                )
            return self._enable_ray_data_reconstruction

        return False if resolved is None else resolved


# Backwards compatibility alias.
DatasetContext = DataContext
