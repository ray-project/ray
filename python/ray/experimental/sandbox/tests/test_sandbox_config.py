import re
import sys

import pytest

from ray.experimental.sandbox.config import (
    GVisorSandboxConfig,
    SandboxConfig,
    normalize_cidr_allowlist,
    parse_memory_bytes,
)


def test_default_sandbox_config():
    config = SandboxConfig(image="python:3.10-slim")
    assert config.image == "python:3.10-slim"
    assert config.cpu == 0.0
    assert config.memory == 0
    assert config.workdir is None
    assert config.ttl_seconds is None
    assert config.rootless is True
    assert config.network == "none"
    assert config.shell == "/bin/bash"
    # The option is gone: every sandbox has a writable root filesystem.
    assert not hasattr(config, "readonly")
    assert config._ignore_cgroups is False

    # SandboxConfig requires image
    with pytest.raises(TypeError):
        SandboxConfig()

    with pytest.raises(ValueError):
        SandboxConfig(image="")

    with pytest.raises(ValueError):
        SandboxConfig(image=None)


@pytest.mark.parametrize("workdir", ["sub", "./sub", "../sub"])
def test_workdir_must_be_absolute(workdir):
    """runsc refuses a relative cwd, but only when the container starts,
    after the image pull."""
    with pytest.raises(ValueError, match="workdir must be an absolute path"):
        SandboxConfig(image="busybox:latest", workdir=workdir)


def test_gvisor_sandbox_config():
    config = GVisorSandboxConfig(
        image="ubuntu:22.04",
        cpu=2.0,
        memory="4Gi",
        env={"TEST_VAR": "value"},
        _ignore_cgroups=True,
    )
    assert config.image == "ubuntu:22.04"
    assert config.cpu == 2.0
    assert config.memory == "4Gi"
    assert config.env == {"TEST_VAR": "value"}
    assert config._ignore_cgroups is True


def test_capabilities_config():
    config = SandboxConfig(image="python:3.10-slim")
    assert config.capabilities is None

    config = SandboxConfig(
        image="python:3.10-slim", capabilities=["CAP_CHOWN", "CAP_SETUID"]
    )
    assert config.capabilities == ["CAP_CHOWN", "CAP_SETUID"]


@pytest.mark.parametrize(
    "mounts",
    [
        {"data": "/srv/inbox"},
        {"/data": "srv/inbox"},
        {"data": "srv/inbox"},
        {"/data": "/srv/inbox", "/other": ""},
    ],
)
def test_mounts_require_absolute_paths(mounts: dict[str, str]) -> None:
    with pytest.raises(ValueError, match="mounts must map absolute paths"):
        SandboxConfig(image="busybox:latest", mounts=mounts)


@pytest.mark.parametrize("value", [-1001, 1001, True, False, 0.0, "0"])
def test_invalid_oom_score_adj_rejected(value):
    with pytest.raises(ValueError, match="oom_score_adj"):
        SandboxConfig(image="busybox:latest", oom_score_adj=value)


@pytest.mark.parametrize("value", [None, -1000, 0, 1000])
def test_oom_score_adj_with_mounts_and_gpus(value: int | None) -> None:
    config = SandboxConfig(
        image="busybox:latest",
        mounts={"/data": "/srv/inbox"},
        gpu_ids=[0],
        oom_score_adj=value,
    )
    assert config.oom_score_adj == value
    assert config.mounts == {"/data": "/srv/inbox"}
    assert config.gpu_ids == ["0"]


def test_invalid_network_mode_rejected():
    with pytest.raises(ValueError, match="network mode"):
        SandboxConfig(image="python:3.10-slim", network="bridge")

    for mode in ("none", "public", "host"):
        assert SandboxConfig(image="python:3.10-slim", network=mode).network == mode
    # "sandbox" additionally requires rootless=False (see the test below).
    config = SandboxConfig(image="python:3.10-slim", network="sandbox", rootless=False)
    assert config.network == "sandbox"


def test_dns_only_valid_with_host_side_networking():
    for mode in ("public", "host"):
        config = SandboxConfig(image="python:3.10-slim", network=mode, dns=["10.0.0.2"])
        assert config.dns == ["10.0.0.2"]

    with pytest.raises(ValueError, match="dns"):
        SandboxConfig(image="python:3.10-slim", dns=["8.8.8.8"])

    with pytest.raises(ValueError, match="dns"):
        SandboxConfig(
            image="python:3.10-slim",
            network="sandbox",
            rootless=False,
            dns=["8.8.8.8"],
        )


def test_cidr_allowlist_only_with_public_network_and_normalized():
    config = SandboxConfig(
        image="python:3.10-slim",
        network="public",
        cidr_allowlist=["10.0.1.5/24", "2001:db8::1"],
    )
    # Host bits are cleared; bare addresses become single-host networks.
    assert config.cidr_allowlist == ["10.0.1.0/24", "2001:db8::1/128"]
    empty = SandboxConfig(image="python:3.10-slim", network="public", cidr_allowlist=[])
    assert empty.cidr_allowlist == []
    assert (
        SandboxConfig(image="python:3.10-slim", network="public").cidr_allowlist is None
    )

    for mode, rootless in (("none", True), ("host", True), ("sandbox", False)):
        with pytest.raises(ValueError, match="cidr_allowlist"):
            SandboxConfig(
                image="python:3.10-slim",
                network=mode,
                rootless=rootless,
                cidr_allowlist=["10.0.0.0/8"],
            )


@pytest.mark.parametrize(
    "entry", ["example.com", "", "10.0.0.0/33", "10.0.0.256", "not a cidr"]
)
def test_cidr_allowlist_rejects_non_ip_entries(entry):
    """Entries feed an nftables ruleset, so anything but an IP literal is
    refused up front, naming the entry."""
    with pytest.raises(ValueError, match=re.escape(repr(entry))):
        SandboxConfig(
            image="python:3.10-slim", network="public", cidr_allowlist=[entry]
        )


def test_normalize_cidr_allowlist():
    assert normalize_cidr_allowlist(["0.0.0.0/0", "::/0"]) == ["0.0.0.0/0", "::/0"]
    assert normalize_cidr_allowlist([" 52.0.0.1 "]) == ["52.0.0.1/32"]
    assert normalize_cidr_allowlist(()) == []
    # A bare string is a mistake, not a one-entry list.
    with pytest.raises(ValueError, match="list"):
        normalize_cidr_allowlist("10.0.0.0/8")


def test_normalize_cidr_allowlist_ports_and_internet():
    assert normalize_cidr_allowlist(
        [
            "10.0.0.5:8000",
            "10.0.1.7/24:8000-8010",
            "[2001:db8::1]:443",
            "[2001:db8::/32]",
            " Internet ",
            "internet:443",
            "10.0.0.5:22-22",
        ]
    ) == [
        "10.0.0.5/32:8000",
        "10.0.1.0/24:8000-8010",
        "[2001:db8::1/128]:443",
        "2001:db8::/32",
        "internet",
        "internet:443",
        "10.0.0.5/32:22",
    ]


@pytest.mark.parametrize(
    "entry, message",
    [
        ("10.0.0.5:0", "port"),
        ("10.0.0.5:65536", "port"),
        ("10.0.0.5:9000-8000", "port"),
        ("10.0.0.5:", "port"),
        ("internet:https", "port"),
        ("[2001:db8::1:443", "unclosed"),
        ("[2001:db8::1]443", "after ']'"),
        ("example.com:443", "not an IP address"),
    ],
)
def test_cidr_allowlist_rejects_bad_ports_and_destinations(entry, message):
    with pytest.raises(ValueError, match=message) as err:
        normalize_cidr_allowlist([entry])
    assert repr(entry) in str(err.value)


def test_sandbox_network_requires_rootful():
    with pytest.raises(ValueError, match="rootless"):
        SandboxConfig(image="python:3.10-slim", network="sandbox")

    config = SandboxConfig(image="python:3.10-slim", network="sandbox", rootless=False)
    assert config.network == "sandbox"


def test_disk_config():
    # Every sandbox has an overlay to cap, with or without a workdir.
    config = SandboxConfig(image="python:3.10-slim", disk="10Gi")
    assert config.disk == "10Gi"
    config = SandboxConfig(image="python:3.10-slim", workdir="/workspace", disk="1Gi")
    assert config.disk == "1Gi"
    assert SandboxConfig(image="python:3.10-slim").disk == 0
    with pytest.raises(ValueError, match="non-negative"):
        SandboxConfig(image="python:3.10-slim", disk=-1)
    with pytest.raises(ValueError):
        SandboxConfig(image="python:3.10-slim", disk="lots")


def test_gpu_ids_config():
    config = SandboxConfig(image="python:3.10-slim")
    assert config.gpu_ids is None

    config = SandboxConfig(image="python:3.10-slim", gpu_ids=["0", "1"])
    assert config.gpu_ids == ["0", "1"]

    # ray.get_gpu_ids() returns integer indices unless CUDA_VISIBLE_DEVICES was
    # set when the worker started.
    config = SandboxConfig(image="python:3.10-slim", gpu_ids=[0, 1])
    assert config.gpu_ids == ["0", "1"]


@pytest.mark.parametrize(
    "gpu_ids",
    [
        [],
        "0",
        ["0", ""],
        [-1],
        [True],
        [1.0],
        [None],
        ["0", "0"],
        [0, "0"],
    ],
)
def test_invalid_gpu_ids_rejected(gpu_ids):
    with pytest.raises(ValueError, match="gpu_ids"):
        SandboxConfig(image="python:3.10-slim", gpu_ids=gpu_ids)


def test_parse_memory_bytes():
    assert parse_memory_bytes("1Gi") == 1073741824
    assert parse_memory_bytes("1GiB") == 1073741824
    assert parse_memory_bytes("512Mi") == 536870912
    assert parse_memory_bytes("100Ki") == 102400
    assert parse_memory_bytes("2GB") == 2000000000
    assert parse_memory_bytes("500MB") == 500000000
    assert parse_memory_bytes(1024) == 1024
    assert parse_memory_bytes(None) is None
    assert parse_memory_bytes("") is None

    with pytest.raises(ValueError):
        parse_memory_bytes("invalid_format")


def test_default_public_dns_reads_the_node_override(monkeypatch):
    from ray.experimental.sandbox.config import DEFAULT_PUBLIC_DNS, default_public_dns

    monkeypatch.delenv("RAY_SANDBOX_DEFAULT_DNS", raising=False)
    assert default_public_dns() == DEFAULT_PUBLIC_DNS
    monkeypatch.setenv("RAY_SANDBOX_DEFAULT_DNS", "  ")
    assert default_public_dns() == DEFAULT_PUBLIC_DNS
    monkeypatch.setenv("RAY_SANDBOX_DEFAULT_DNS", "10.0.0.2, 10.0.0.3")
    assert default_public_dns() == ("10.0.0.2", "10.0.0.3")
    # A typo, or an IPv6 resolver that a public sandbox can't reach, fails
    # every public create rather than leaving DNS broken.
    # So does the node's own resolver stub: a sandbox has no route to the
    # node's loopback.
    for entry in ("dns.internal", "fd00::53", "127.0.0.53", "0.0.0.0"):
        monkeypatch.setenv("RAY_SANDBOX_DEFAULT_DNS", f"10.0.0.2,{entry}")
        with pytest.raises(ValueError, match=entry):
            default_public_dns()


def test_worker_selector_validation():
    src = {"domain": "dom-001", "pool": "c3"}
    cfg = SandboxConfig(image="python:3.10-slim", worker_selector=src)
    assert cfg.worker_selector == {"domain": "dom-001", "pool": "c3"}
    # Post-init mutation of the caller's dict must not affect cfg.
    src["domain"] = "mutated"
    assert cfg.worker_selector == {"domain": "dom-001", "pool": "c3"}
    assert SandboxConfig(image="python:3.10-slim").worker_selector is None
    assert (
        SandboxConfig(image="python:3.10-slim", worker_selector={}).worker_selector
        == {}
    )

    for bad_type in ("domain=dom-001", ["a"], {"k": 123}, {1: "v"}):
        with pytest.raises(TypeError, match="worker_selector"):
            SandboxConfig(image="python:3.10-slim", worker_selector=bad_type)

    for bad_val in ({"": "v"}, {"   ": "v"}):
        with pytest.raises(ValueError, match="worker_selector"):
            SandboxConfig(image="python:3.10-slim", worker_selector=bad_val)


if __name__ == "__main__":
    sys.exit(pytest.main(["-v", __file__]))
