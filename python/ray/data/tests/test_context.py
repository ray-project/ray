import logging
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


def test_use_disk_based_hash_shuffle_deprecation(caplog, monkeypatch, propagate_logs):
    """Turning the object-store shuffle v2 path on is deprecated: every
    explicit assignment of the flag warns, and so does the environment
    variable; the untouched default stays silent."""

    with warnings.catch_warnings():
        warnings.simplefilter("error", RayDeprecationWarning)
        ctx = ray.data.DataContext()
    assert ctx.use_disk_based_hash_shuffle is True

    with pytest.warns(RayDeprecationWarning, match="object store") as record:
        ctx.use_disk_based_hash_shuffle = False
    assert ctx.use_disk_based_hash_shuffle is False
    assert record[0].filename == __file__

    # Setting it back warns too: the flag itself goes away with the path.
    with pytest.warns(RayDeprecationWarning, match="use_disk_based_hash_shuffle"):
        ctx.use_disk_based_hash_shuffle = True

    monkeypatch.setenv("RAY_DATA_ENABLE_DISK_SHUFFLE", "0")
    with caplog.at_level(logging.WARNING, logger="ray.data"):
        assert _deduce_default_enable_disk_shuffle() is False
    assert "deprecated" in caplog.text and "object store" in caplog.text


@pytest.mark.parametrize(
    "attr, value",
    [
        ("shuffle_input_batch_bytes", 0),
        ("hash_shuffle_reduce_batch_size", 4),
        ("hash_shuffle_reduce_get_timeout_s", 1.0),
    ],
)
def test_object_store_shuffle_knobs_emit_deprecation_warning(attr, value):
    """The knobs only the object-store shuffle v2 path reads warn when set;
    constructing a context with their defaults does not."""

    with warnings.catch_warnings():
        warnings.simplefilter("error", RayDeprecationWarning)
        ctx = ray.data.DataContext()

    with pytest.warns(RayDeprecationWarning, match=rf"DataContext\.{attr}") as record:
        setattr(ctx, attr, value)
    assert getattr(ctx, attr) == value
    assert record[0].filename == __file__


def test_hash_shuffle_v2_strategy_alias():
    """`hash_shuffle_v2` remains a deprecated alias of `shuffle_v2`."""

    assert ShuffleStrategy.SHUFFLE_V2.value == "shuffle_v2"
    assert ShuffleStrategy.HASH_SHUFFLE_V2 is ShuffleStrategy.SHUFFLE_V2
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
