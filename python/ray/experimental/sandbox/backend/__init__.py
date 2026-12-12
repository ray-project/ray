from ray.experimental.sandbox.backend.base import (
    BaseSandboxBackend,
    ExecResult,
    SandboxStatus,
)
from ray.experimental.sandbox.backend.features import SandboxFeature
from ray.experimental.sandbox.backend.gvisor import GVisorSandboxBackend

__all__ = [
    "BaseSandboxBackend",
    "CloudHypervisorSandboxBackend",
    "SandboxFeature",
    "GVisorSandboxBackend",
    "ExecResult",
    "SandboxStatus",
]


def __getattr__(name: str):
    # Imported on first use, as the backend registry imports it, so a
    # process that never runs a VM doesn't load its agent's protobufs.
    if name == "CloudHypervisorSandboxBackend":
        from ray.experimental.sandbox.backend.cloud_hypervisor import (
            CloudHypervisorSandboxBackend,
        )

        return CloudHypervisorSandboxBackend
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
