"""CPU-only unit tests for NIXL backend selection.

These tests cover the backend-selection logic in
``ray.experimental.rdt.nixl_tensor_transport`` without requiring a GPU, NIXL, or
EFA hardware. They exercise the hardware-to-backend mapping (host vs. container
EFA layouts and non-EFA RDMA) and the libfabric version warning.
"""

import sys
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

from ray.experimental.rdt import nixl_tensor_transport as ntt
from ray.experimental.rdt.nixl_tensor_transport import (
    NixlTensorTransport,
    _is_efa_available,
    _libfabric_has_async_cuda_ipc_copy,
    _libfabric_version,
    _nixl_transport_available_in_process,
    _warn_if_libfabric_completes_reads_early,
)


@pytest.fixture(autouse=True)
def _clear_caches(monkeypatch):
    # _is_efa_available is lru_cached; clear it so each test sees fresh globs.
    _is_efa_available.cache_clear()
    _warn_if_libfabric_completes_reads_early.cache_clear()
    yield
    _is_efa_available.cache_clear()
    _warn_if_libfabric_completes_reads_early.cache_clear()


def _patch_globs(monkeypatch, present):
    """Make glob.glob return a match only for patterns in ``present``.

    The returned path is derived from the pattern (its trailing ``*`` replaced)
    so that, e.g., ``/sys/class/infiniband/*`` yields a path under
    ``/sys/class/infiniband/`` that ``_patch_ib_driver`` can recognize.
    """

    def fake_glob(pattern):
        return [pattern.replace("*", "dev0")] if pattern in present else []

    monkeypatch.setattr(ntt.glob, "glob", fake_glob)


def _patch_ib_driver(monkeypatch, driver):
    """Make every /sys/class/infiniband device resolve to ``driver``."""
    real_realpath = ntt.os.path.realpath

    def fake_realpath(path):
        if path.startswith("/sys/class/infiniband/"):
            return f"/sys/bus/pci/drivers/{driver}"
        return real_realpath(path)

    monkeypatch.setattr(ntt.os.path, "realpath", fake_realpath)


@pytest.mark.parametrize(
    "globs,ib_driver,expected",
    [
        # Host: EFA exposes an efa* netdev.
        ({"/sys/class/net/efa*"}, None, "LIBFABRIC"),
        # Container: netdev is namespaced away, but the EFA device plugin mounts
        # verbs devices bound to the efa kernel driver.
        ({"/sys/class/infiniband/*"}, "efa", "LIBFABRIC"),
        # Ordinary InfiniBand/RoCE exposes verbs devices too, but under a
        # different driver, so it must not be treated as EFA.
        ({"/sys/class/infiniband/*"}, "mlx5_core", "UCX"),
        # No RDMA hardware at all.
        (set(), None, "UCX"),
    ],
)
def test_select_backend_from_hardware(monkeypatch, globs, ib_driver, expected):
    _patch_globs(monkeypatch, globs)
    if ib_driver is not None:
        _patch_ib_driver(monkeypatch, ib_driver)
    assert NixlTensorTransport().select_backend() == expected


@pytest.mark.parametrize(
    "exc",
    [
        ImportError("nixl is not installed"),
        RuntimeError("LIBFABRIC probe failed"),
    ],
)
def test_nixl_transport_available_in_process_returns_false_on_init_failure(
    monkeypatch, exc
):
    def fail_init(self):
        raise exc

    monkeypatch.setattr(NixlTensorTransport, "get_nixl_agent", fail_init)
    assert _nixl_transport_available_in_process() is False


def test_actor_is_asked_for_nixl_until_it_has_it(monkeypatch):
    monkeypatch.setattr(ntt.ray, "get", lambda ref: ref)

    def make_actor(actor_id, *answers):
        ask = MagicMock(side_effect=answers)
        ray_call = SimpleNamespace(options=lambda **_: SimpleNamespace(remote=ask))
        return SimpleNamespace(_actor_id=actor_id, __ray_call__=ray_call), ask

    transport = NixlTensorTransport()
    actor1, ask1 = make_actor("actor1", False, True, True, True)
    actor2, ask2 = make_actor("actor2", True)

    # "No" is asked again, since NIXL can become available. "Yes" is remembered.
    answers = [transport.actor_has_tensor_transport(actor1) for _ in range(4)]
    assert answers == [False, True, True, True]
    assert ask1.call_count == 2

    # The answer is per actor.
    assert transport.actor_has_tensor_transport(actor2)
    assert ask2.call_count == 1


@pytest.mark.parametrize(
    "version,expected",
    [
        # AWS builds before the change.
        ("2.1.0amzn3.0", False),
        ("2.4.0amzn5.0", False),
        ("1.22.0amzn4.0", False),
        # First AWS build with the change, and later AWS builds.
        ("2.6.0amzn1.0", True),
        ("2.7.0amzn4.0", True),
        ("2.10.0amzn1.0", True),
        ("3.0.0amzn1.0", True),
        # Upstream has the change from 2.7.0; upstream 2.6.x does not have it.
        ("2.6.0", False),
        ("2.6.1", False),
        ("2.7.0", True),
        ("2.7.0rc1", True),
        ("3.1.2", True),
        ("not a version", False),
    ],
)
def test_libfabric_has_async_cuda_ipc_copy(version, expected):
    assert _libfabric_has_async_cuda_ipc_copy(version) is expected


class _FakeFiTostr:
    """Stands in for ``libfabric.so.1``'s ``fi_tostr``."""

    def __init__(self, result):
        self._result = result
        self.restype = None
        self.argtypes = None

    def __call__(self, data, datatype):
        assert datatype == ntt._FI_TYPE_VERSION
        return self._result


def _patch_libfabric(monkeypatch, fi_tostr_result):
    class FakeLib:
        fi_tostr = _FakeFiTostr(fi_tostr_result)

    def fake_cdll(name):
        assert name == "libfabric.so.1"
        return FakeLib()

    monkeypatch.setattr(ntt.ctypes, "CDLL", fake_cdll)


@pytest.mark.parametrize(
    "raw,expected",
    [
        (b"2.1.0amzn3.0", "2.1.0amzn3.0"),
        (b"2.7.0amzn4.0\n", "2.7.0amzn4.0"),
        (b"unknown", None),
        (b"", None),
        (None, None),
    ],
)
def test_libfabric_version_reads_fi_tostr(monkeypatch, raw, expected):
    _patch_libfabric(monkeypatch, raw)
    assert _libfabric_version() == expected


def test_libfabric_version_is_none_without_the_library(monkeypatch):
    def fail_cdll(name):
        raise OSError("libfabric.so.1: cannot open shared object file")

    monkeypatch.setattr(ntt.ctypes, "CDLL", fail_cdll)
    assert _libfabric_version() is None


@pytest.mark.parametrize(
    "version,shm_transfer,expect_warning",
    [
        ("2.1.0amzn3.0", None, True),
        ("2.1.0amzn3.0", "1", True),
        # The workaround is set.
        ("2.1.0amzn3.0", "0", False),
        # Fixed versions.
        ("2.6.0amzn1.0", None, False),
        ("2.7.0amzn4.0", None, False),
        # The version cannot be read.
        (None, None, False),
    ],
)
def test_warn_if_libfabric_completes_reads_early(
    monkeypatch, version, shm_transfer, expect_warning
):
    monkeypatch.setattr(ntt, "_libfabric_version", lambda: version)
    if shm_transfer is None:
        monkeypatch.delenv("FI_EFA_ENABLE_SHM_TRANSFER", raising=False)
    else:
        monkeypatch.setenv("FI_EFA_ENABLE_SHM_TRANSFER", shm_transfer)
    mock_warning = MagicMock()
    monkeypatch.setattr(ntt.logger, "warning", mock_warning)

    _warn_if_libfabric_completes_reads_early()
    # A second call in the same process does not log again.
    _warn_if_libfabric_completes_reads_early()

    assert mock_warning.call_count == (1 if expect_warning else 0)
    if expect_warning:
        message, *args = mock_warning.call_args.args
        assert "FI_EFA_ENABLE_SHM_TRANSFER=0" in message
        assert args == [version]


@pytest.mark.parametrize(
    "backend,expect_check",
    [("LIBFABRIC", True), ("UCX", False)],
)
def test_init_nixl_agent_checks_libfabric_only_for_libfabric(
    monkeypatch, backend, expect_check
):
    calls = []
    monkeypatch.setattr(
        ntt, "_warn_if_libfabric_completes_reads_early", lambda: calls.append(1)
    )
    monkeypatch.setattr(NixlTensorTransport, "select_backend", lambda self: backend)
    monkeypatch.setattr(
        NixlTensorTransport, "_make_nixl_agent", lambda self, backend: object()
    )
    NixlTensorTransport()._init_nixl_agent()
    assert len(calls) == (1 if expect_check else 0)


if __name__ == "__main__":
    sys.exit(pytest.main(["-sv", __file__]))
