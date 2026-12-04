"""Optional sandbox features, which each backend declares support for.

A backend lists the features it implements in
``BaseSandboxBackend.supported_features``. A config that needs one it lacks
is refused when the config is built, before any image pull, and a method for
one it lacks raises ``NotImplementedError``, so a sandbox never silently runs
without something it asked for. A new runtime feature that not every backend
implements adds a member here.
"""

import enum
from typing import FrozenSet

from ray.experimental.sandbox.config import SandboxConfig, parse_memory_bytes


class SandboxFeature(enum.Enum):
    """A capability that not every sandbox backend provides."""

    NETWORK_PUBLIC = "network='public'"
    NETWORK_HOST = "network='host'"
    NETWORK_SANDBOX = "network='sandbox'"
    EGRESS_ALLOWLIST = "an egress allowlist (cidr_allowlist, set_egress_allowlist)"
    GPU = "GPUs (gpu_ids)"
    HOST_MOUNTS = "host mounts (mounts)"
    DISK_LIMIT = "a disk size cap (disk)"
    OCI_SPEC_TRANSFORM = "_oci_spec_transform_fn"
    ROOTFUL = "rootless=False"
    PAUSE = "pause and resume"
    CHECKPOINT = "checkpoint and restore"
    COMMIT = "commit"


ALL_FEATURES: FrozenSet[SandboxFeature] = frozenset(SandboxFeature)


def config_features(config: SandboxConfig) -> FrozenSet[SandboxFeature]:
    """The optional features that creating a sandbox from ``config`` needs."""
    needed = set()
    network = {
        "public": SandboxFeature.NETWORK_PUBLIC,
        "host": SandboxFeature.NETWORK_HOST,
        "sandbox": SandboxFeature.NETWORK_SANDBOX,
    }.get(config.network)
    if network is not None:
        needed.add(network)
    if config.cidr_allowlist is not None:
        needed.add(SandboxFeature.EGRESS_ALLOWLIST)
    if config.gpu_ids:
        needed.add(SandboxFeature.GPU)
    if config.mounts:
        needed.add(SandboxFeature.HOST_MOUNTS)
    if (parse_memory_bytes(config.disk) or 0) > 0:
        needed.add(SandboxFeature.DISK_LIMIT)
    if config._oci_spec_transform_fn is not None:
        needed.add(SandboxFeature.OCI_SPEC_TRANSFORM)
    if not config.rootless:
        needed.add(SandboxFeature.ROOTFUL)
    return frozenset(needed)


def unsupported_message(backend: str, feature: SandboxFeature, why: str = "") -> str:
    """The error message for a backend that lacks ``feature``."""
    message = f"backend={backend!r} doesn't support {feature.value}"
    return f"{message}: {why}" if why else f"{message}."
