"""Cloud Hypervisor sandbox backend: each sandbox is a Cloud Hypervisor microVM.

The VM sandbox itself is ``backend.vm.backend.VmSandboxBackend``'s: how it's
built, limited, networked, checkpointed and reclaimed. This backend runs it
on Cloud Hypervisor, through its driver (``backend.vm.cloud_hypervisor_vmm``),
with Kata Containers 4.4's guest kernel and image, and kata-agent driven over
ttRPC and hybrid vsock.

Refused when the config is built: network="host", which a VM can't share;
``disk``, since the root filesystem's writes land in a directory on the node
with no size cap; and GPUs, which this backend doesn't support yet.
"""

from ray.experimental.sandbox.backend.features import SandboxFeature
from ray.experimental.sandbox.backend.vm.backend import VmSandboxBackend
from ray.experimental.sandbox.backend.vm.cloud_hypervisor_vmm import (
    CloudHypervisorVmm,
)


class CloudHypervisorSandboxBackend(VmSandboxBackend):
    """Runs each sandbox as a Cloud Hypervisor microVM with its own kernel."""

    name = "cloud-hypervisor"
    # What SandboxRuntime.restore matches a checkpoint's manifest against.
    checkpoint_format = "cloud-hypervisor"
    vmm = CloudHypervisorVmm()
    supported_features = frozenset(
        {
            SandboxFeature.NETWORK_PUBLIC,
            SandboxFeature.EGRESS_ALLOWLIST,
            SandboxFeature.NETWORK_SANDBOX,
            SandboxFeature.HOST_MOUNTS,
            SandboxFeature.OCI_SPEC_TRANSFORM,
            SandboxFeature.PAUSE,
            SandboxFeature.CHECKPOINT,
            SandboxFeature.COMMIT,
            # A VM never needs host root, so rootless=False changes nothing.
            SandboxFeature.ROOTFUL,
        }
    )
