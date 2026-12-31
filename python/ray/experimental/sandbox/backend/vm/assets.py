"""The host binaries and guest images a VM sandbox boots from.

They are node prerequisites, like runsc for a gVisor sandbox. The source is a
Kata Containers 4.4 release, which installs the hypervisors Kata supports, a
guest kernel, and a guest image and initrd whose init is kata-agent,
version-matched, under /opt/kata; ``RAY_SANDBOX_KATA_DIR`` points elsewhere,
and each file can be overridden on its own. Only the hypervisor's binary
differs between VM backends (``Vmm.binary``).
"""

import os
import shutil
from dataclasses import dataclass
from typing import Optional

from ray.experimental.sandbox.exceptions import SandboxCreationError

KATA_DIR_ENV = "RAY_SANDBOX_KATA_DIR"
DEFAULT_KATA_DIR = "/opt/kata"
KERNEL_ENV = "RAY_SANDBOX_VM_KERNEL"
IMAGE_ENV = "RAY_SANDBOX_VM_IMAGE"
INITRD_ENV = "RAY_SANDBOX_VM_INITRD"
VIRTIOFSD_ENV = "RAY_SANDBOX_VIRTIOFSD"

KVM_DEVICE = "/dev/kvm"


@dataclass(frozen=True)
class VmAssets:
    """Where a node's VM binaries and guest images are.

    The guest boots from ``image``, Kata's read-only EROFS guest disk, when
    the node has one, otherwise from ``initrd``; kata-agent is its init
    either way. The image boots faster and keeps
    its files in the host's page cache, shared by every VM, where an initrd
    is unpacked into each VM's own memory.
    """

    # The hypervisor's binary.
    vmm: str
    kernel: str
    image: Optional[str] = None
    initrd: Optional[str] = None
    # Serves the sandbox's root filesystem, merged on the host, to the guest.
    virtiofsd: Optional[str] = None


def find_assets(backend: str, binary: str, binary_env: str) -> VmAssets:
    """Locate this node's hypervisor, guest kernel, kata-agent guest image or
    initrd, and virtiofsd.

    Args:
        backend: The backend that needs them, for errors.
        binary: The hypervisor's binary (``Vmm.binary``).
        binary_env: The environment variable that names its path instead
            (``Vmm.binary_env``).

    Returns:
        Their paths.

    Raises:
        SandboxCreationError: If any of them is missing.
    """
    kata_dir = os.environ.get(KATA_DIR_ENV) or DEFAULT_KATA_DIR
    images = os.path.join(kata_dir, "share", "kata-containers")
    vmm = os.environ.get(binary_env)
    if not vmm:
        bundled = os.path.join(kata_dir, "bin", binary)
        vmm = bundled if os.path.isfile(bundled) else shutil.which(binary)
    kernel = os.environ.get(KERNEL_ENV) or os.path.join(images, "vmlinux.container")
    image = os.environ.get(IMAGE_ENV)
    initrd = os.environ.get(INITRD_ENV)
    if not image and not initrd:
        image = os.path.join(images, "kata-containers.img")
        initrd = os.path.join(images, "kata-containers-initrd.img")
    image = image if image and os.path.isfile(image) else None
    initrd = initrd if initrd and os.path.isfile(initrd) else None
    virtiofsd = os.environ.get(VIRTIOFSD_ENV)
    if not virtiofsd:
        bundled = os.path.join(kata_dir, "libexec", "virtiofsd")
        virtiofsd = bundled if os.path.isfile(bundled) else shutil.which("virtiofsd")
    missing = []
    if not vmm or not os.access(vmm, os.X_OK):
        missing.append(f"the {binary} binary ({binary_env})")
    if not os.path.isfile(kernel):
        missing.append(f"the guest kernel {kernel} ({KERNEL_ENV})")
    if image is None and initrd is None:
        missing.append(
            f"a kata-agent guest image ({IMAGE_ENV}) or initrd ({INITRD_ENV})"
        )
    if not virtiofsd or not os.access(virtiofsd, os.X_OK):
        missing.append(f"the virtiofsd binary ({VIRTIOFSD_ENV})")
    if missing:
        raise SandboxCreationError(
            f"backend={backend!r} boots each sandbox as a microVM, but "
            f"this node lacks {', '.join(missing)}. Install a Kata Containers "
            f"4.4 release under {DEFAULT_KATA_DIR}, or set {KATA_DIR_ENV} to "
            "where one is installed."
        )
    return VmAssets(
        vmm=vmm,
        kernel=kernel,
        image=image,
        initrd=initrd,
        virtiofsd=virtiofsd,
    )


def check_kvm(backend: str) -> None:
    """Fail unless this process can create VMs through /dev/kvm.

    Args:
        backend: The backend that needs it, for errors.

    Raises:
        SandboxCreationError: If /dev/kvm is missing or not readable and
            writable by this process.
    """
    if not os.path.exists(KVM_DEVICE):
        raise SandboxCreationError(
            f"backend={backend!r} needs hardware virtualization, but "
            f"{KVM_DEVICE} doesn't exist on this node. Run on a host with KVM "
            "(bare metal, or a VM with nested virtualization enabled)."
        )
    if not os.access(KVM_DEVICE, os.R_OK | os.W_OK):
        raise SandboxCreationError(
            f"backend={backend!r} needs read and write access to "
            f"{KVM_DEVICE}, which this process (uid {os.geteuid()}) lacks. "
            "Add the user to the device's group (usually kvm), or grant "
            f"access with `setfacl -m u:<user>:rw {KVM_DEVICE}`."
        )
