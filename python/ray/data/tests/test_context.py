import sys
import warnings

import pytest

import ray
from ray.data.context import (
    ShuffleStrategy,
    _deduce_default_enable_disk_shuffle,
    _deduce_default_shuffle_compression,
)
from ray.job_config import JobConfig
from ray.util.annotations import RayDeprecationWarning

_RECONSTRUCTION_OVERRIDE_ERROR = (
    "enable_ray_data_reconstruction value does not match the "
    "disable_job_level_lineage_reconstruction value in the cluster"
)


def test_write_file_retry_on_errors_emits_deprecation_warning(caplog):
    ctx = ray.data.DataContext.get_current()
    with pytest.warns(DeprecationWarning):
        ctx.write_file_retry_on_errors = []


def _default_context_attr_in_subprocess(attr, env_name, env_value):
    import os
    import subprocess
    import sys

    env = os.environ.copy()
    env.pop(env_name, None)
    if env_value is not None:
        env[env_name] = env_value
    output = subprocess.check_output(
        [
            sys.executable,
            "-c",
            "from ray.data import DataContext; " f"print(repr(DataContext().{attr}))",
        ],
        env=env,
        text=True,
    )
    return eval(output.strip())


@pytest.mark.parametrize("env_value, expected", [(None, 10), ("7", 7)])
def test_io_retry_max_attempts_default(env_value, expected):
    assert (
        _default_context_attr_in_subprocess(
            "io_retry_max_attempts", "RAY_DATA_IO_RETRY_MAX_ATTEMPTS", env_value
        )
        == expected
    )
    with pytest.raises(ValueError, match="io_retry_max_attempts"):
        ray.data.DataContext(io_retry_max_attempts=0)


@pytest.mark.parametrize(
    "env_value, expected",
    [
        (None, list(ray.data.context.DEFAULT_RETRIED_IO_ERRORS)),
        ('["read-error"]', ["read-error"]),
        ("[]", []),
    ],
)
def test_retried_io_errors_default(env_value, expected):
    assert (
        _default_context_attr_in_subprocess(
            "retried_io_errors", "RAY_DATA_RETRIED_IO_ERRORS", env_value
        )
        == expected
    )


@pytest.mark.parametrize(
    "errors, expected_calls", [(["transient"], 3), (["unrelated"], 1)]
)
def test_parquet_v2_io_retry_uses_context(monkeypatch, errors, expected_calls):
    from ray._common import retry as retry_module
    from ray.data._internal.datasource_v2.formats.parquet.parquet_file_chunking_utils import (
        _with_io_retry,
    )

    monkeypatch.setattr(retry_module.time, "sleep", lambda _: None)
    ctx = ray.data.DataContext.get_current()
    monkeypatch.setattr(ctx, "io_retry_max_attempts", 3)
    monkeypatch.setattr(ctx, "retried_io_errors", errors)
    calls = []

    def fail():
        calls.append(1)
        raise ValueError("transient")

    with pytest.raises(ValueError, match="transient"):
        _with_io_retry(fail, "test op")

    assert len(calls) == expected_calls


@pytest.mark.parametrize("explicit_attempts, expected_attempts", [(None, 3), (2, 2)])
def test_retrying_filesystem_uses_context_attempts(
    monkeypatch, explicit_attempts, expected_attempts
):
    from pyarrow.fs import LocalFileSystem

    from ray._common import retry as retry_module
    from ray.data._internal.util import RetryingPyFileSystem

    monkeypatch.setattr(retry_module.time, "sleep", lambda _: None)
    ctx = ray.data.DataContext.get_current()
    monkeypatch.setattr(ctx, "io_retry_max_attempts", 3)
    calls = []

    def fail():
        calls.append(1)
        raise ValueError("transient")

    fs = RetryingPyFileSystem.wrap(
        LocalFileSystem(), ["transient"], max_attempts=explicit_attempts
    )
    with pytest.raises(ValueError, match="transient"):
        fs.handler._retry_operation(fail, "test op")

    assert len(calls) == expected_attempts


@pytest.mark.parametrize(
    ("attr", "value"),
    [
        ("scheduling_strategy", "DEFAULT"),
        ("scheduling_strategy_large_args", "SPREAD"),
        ("large_args_threshold", 1),
    ],
)
def test_scheduling_config_emits_deprecation_warning(attr, value):
    ctx = ray.data.DataContext()
    with pytest.warns(RayDeprecationWarning, match=rf"DataContext\.{attr}"):
        setattr(ctx, attr, value)


def test_data_context_current_context_manager():
    import copy

    from ray.data.context import DataContext

    original = DataContext.get_current()
    ctx1 = copy.deepcopy(original)
    ctx1.set_config("level", "1")

    ctx2 = copy.deepcopy(original)
    ctx2.set_config("level", "2")

    with pytest.raises(ValueError):
        with DataContext.current(ctx1):
            assert DataContext.get_current() is ctx1
            # Nested context manager
            with DataContext.current(ctx2):
                assert DataContext.get_current().get_config("level") == "2"

            assert DataContext.get_current().get_config("level") == "1"

            # Test that raising will reset context too
            raise ValueError("boom")

    assert DataContext.get_current() is original


def test_use_disk_based_hash_shuffle_deprecation(monkeypatch):
    with warnings.catch_warnings():
        warnings.simplefilter("error", RayDeprecationWarning)
        ctx = ray.data.DataContext()
    assert ctx.use_disk_based_hash_shuffle is True

    with pytest.warns(RayDeprecationWarning, match="object store"):
        ctx.use_disk_based_hash_shuffle = False
    assert ctx.use_disk_based_hash_shuffle is False

    with pytest.warns(RayDeprecationWarning, match="use_disk_based_hash_shuffle"):
        ctx.use_disk_based_hash_shuffle = True

    with pytest.warns(RayDeprecationWarning, match="object store"):
        ctx = ray.data.DataContext(use_disk_based_hash_shuffle=False)
    assert ctx.use_disk_based_hash_shuffle is False

    monkeypatch.setenv("RAY_DATA_ENABLE_DISK_SHUFFLE", "0")
    assert _deduce_default_enable_disk_shuffle() is False


def test_hash_shuffle_v2_strategy_alias():
    """`hash_shuffle_v2` remains a deprecated alias of `shuffle_v2`."""

    assert ShuffleStrategy.SHUFFLE_V2.value == "shuffle_v2"
    assert ShuffleStrategy.__members__["HASH_SHUFFLE_V2"] is ShuffleStrategy.SHUFFLE_V2
    assert "hash_shuffle_v2" not in [s.value for s in ShuffleStrategy]

    # Deprecated value resolves to the current strategy
    with pytest.warns(DeprecationWarning, match="hash_shuffle_v2"):
        assert ShuffleStrategy("hash_shuffle_v2") is ShuffleStrategy.SHUFFLE_V2

    with pytest.raises(ValueError):
        ShuffleStrategy("not_a_shuffle_strategy")


def test_hash_shuffle_compression_alias(monkeypatch):
    """`hash_shuffle_compression` remains a deprecated alias of
    `shuffle_compression`."""

    ctx = ray.data.DataContext()

    with pytest.warns(DeprecationWarning, match="hash_shuffle_compression") as record:
        ctx.hash_shuffle_compression = "lz4"
    assert ctx.shuffle_compression == "lz4"
    # Warning has to be blamed on the caller, otherwise Python's default
    # filters drop it (`pytest.warns` alone passes at any `stacklevel`)
    assert record[0].filename == __file__

    ctx.shuffle_compression = "zstd"
    with pytest.warns(DeprecationWarning, match="hash_shuffle_compression") as record:
        assert ctx.hash_shuffle_compression == "zstd"
    assert record[0].filename == __file__

    # Deprecated env var is still honored, but the current one wins
    monkeypatch.setenv("RAY_DATA_HASH_SHUFFLE_COMPRESSION", "lz4")
    assert _deduce_default_shuffle_compression() == "lz4"
    monkeypatch.setenv("RAY_DATA_SHUFFLE_COMPRESSION", "none")
    assert _deduce_default_shuffle_compression() == "none"


def test_use_external_hash_shuffle_alias(monkeypatch):
    """`use_external_hash_shuffle` remains a deprecated alias of
    `use_disk_based_hash_shuffle`."""

    ctx = ray.data.DataContext()

    with pytest.warns(DeprecationWarning, match="use_external_hash_shuffle") as record:
        ctx.use_external_hash_shuffle = True
    assert ctx.use_disk_based_hash_shuffle is True
    # Warning has to be blamed on the caller, otherwise Python's default
    # filters drop it (`pytest.warns` alone passes at any `stacklevel`)
    assert record[0].filename == __file__

    ctx.use_disk_based_hash_shuffle = False
    with pytest.warns(DeprecationWarning, match="use_external_hash_shuffle") as record:
        assert ctx.use_external_hash_shuffle is False
    assert record[0].filename == __file__

    # Disk shuffle is on unless an env var turns it off. The deprecated env
    # var is still honored, but the current one wins.
    monkeypatch.delenv("RAY_DATA_ENABLE_EXTERNAL_SHUFFLE", raising=False)
    monkeypatch.delenv("RAY_DATA_ENABLE_DISK_SHUFFLE", raising=False)
    assert _deduce_default_enable_disk_shuffle() is True
    monkeypatch.setenv("RAY_DATA_ENABLE_EXTERNAL_SHUFFLE", "0")
    assert _deduce_default_enable_disk_shuffle() is False
    monkeypatch.setenv("RAY_DATA_ENABLE_EXTERNAL_SHUFFLE", "1")
    assert _deduce_default_enable_disk_shuffle() is True
    monkeypatch.setenv("RAY_DATA_ENABLE_DISK_SHUFFLE", "0")
    assert _deduce_default_enable_disk_shuffle() is False


def test_object_store_shuffle_deprecation_mentions_flight_when_missing(monkeypatch):
    """Missing Flight must not tell the user to turn the disk shuffle back on."""
    from ray.data.context import (
        OBJECT_STORE_SHUFFLE_DEPRECATION_MESSAGE,
        object_store_shuffle_deprecation_message,
    )

    monkeypatch.setattr("ray.data.context.pyarrow_flight_available", lambda: False)
    message = object_store_shuffle_deprecation_message()
    assert "pyarrow-all" in message
    assert "Remove the override" not in message

    with pytest.warns(RayDeprecationWarning, match="pyarrow-all") as recorded:
        ctx = ray.data.DataContext(use_disk_based_hash_shuffle=False)
    assert ctx.use_disk_based_hash_shuffle is False
    assert "Remove the override" not in str(recorded[0].message)

    monkeypatch.setattr("ray.data.context.pyarrow_flight_available", lambda: True)
    message = object_store_shuffle_deprecation_message()
    assert "Remove the override to switch now." in message
    assert message == OBJECT_STORE_SHUFFLE_DEPRECATION_MESSAGE


def test_disk_shuffle_plan_requires_flight(monkeypatch):
    """The planner raises before building a shuffle task when Flight is missing."""
    from ray.data._internal.planner.plan_all_to_all_op import _plan_disk_shuffle_writer

    monkeypatch.setattr("ray.data.context.pyarrow_flight_available", lambda: False)
    with pytest.raises(ImportError, match="RAY_DATA_ENABLE_DISK_SHUFFLE=0") as caught:
        _plan_disk_shuffle_writer(
            None,
            None,
            make_write_fn=lambda *_args: None,
            map_cpus=0,
            name="DiskHashShuffleMap",
            on_start=None,
        )
    message = str(caught.value)
    assert "pyarrow-all" in message
    assert "libarrow-flight" in message


def test_groupby_without_flight_fails_on_the_driver(
    ray_start_regular_shared, restore_data_context, monkeypatch
):
    """groupby fails while planning, not as a reduce-task ImportError."""
    monkeypatch.setattr("ray.data.context.pyarrow_flight_available", lambda: False)
    dataset = ray.data.range(16).map(lambda row: {"k": row["id"] % 4})
    with pytest.raises(ImportError, match="pyarrow-all") as caught:
        dataset.groupby("k").count().take_all()
    assert "RAY_DATA_ENABLE_DISK_SHUFFLE=0" in str(caught.value)
    assert type(caught.value) is ImportError


def test_groupby_without_flight_still_runs_on_object_store(
    ray_start_regular_shared, restore_data_context, monkeypatch
):
    """The temporary override still completes a groupby when Flight is missing."""
    monkeypatch.setattr("ray.data.context.pyarrow_flight_available", lambda: False)
    with pytest.warns(RayDeprecationWarning, match="pyarrow-all"):
        restore_data_context.use_disk_based_hash_shuffle = False
    rows = (
        ray.data.range(16)
        .map(lambda row: {"k": row["id"] % 4})
        .groupby("k")
        .count()
        .take_all()
    )
    assert sum(row["count()"] for row in rows) == 16


def test_enable_ray_data_reconstruction_defaults_false():
    """Resolution falls back to `False` without a connection and by default."""
    from ray.data.context import DataContext

    ray.shutdown()
    assert DataContext().enable_ray_data_reconstruction is False
    # A bare `ray.init()` starts a job with this default.
    assert JobConfig()._disable_job_level_lineage_reconstruction is False


@pytest.mark.parametrize("job_setting", [False, True])
def test_enable_ray_data_reconstruction_follows_job_config(
    shutdown_only, job_setting: bool
):
    """The setting is read from the core worker's job config, and an override
    that disagrees with it is rejected on read, also on a Dataset's sealed copy.
    """
    from ray.data.context import DataContext

    ray.init(
        num_cpus=1,
        job_config=JobConfig(_disable_job_level_lineage_reconstruction=job_setting),
    )
    original = DataContext.get_current()
    try:
        assert ray.data.range(1).context.enable_ray_data_reconstruction is job_setting

        conflicting = DataContext(_enable_ray_data_reconstruction=not job_setting)
        with pytest.raises(ValueError, match=_RECONSTRUCTION_OVERRIDE_ERROR):
            _ = conflicting.enable_ray_data_reconstruction

        DataContext._set_current(conflicting)
        with pytest.raises(ValueError, match=_RECONSTRUCTION_OVERRIDE_ERROR):
            _ = ray.data.range(1).context.enable_ray_data_reconstruction
    finally:
        DataContext._set_current(original)


if __name__ == "__main__":
    import sys

    sys.exit(pytest.main(["-v", __file__]))
