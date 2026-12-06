"""The host binaries and guest images a Cloud Hypervisor sandbox boots from.

They are node prerequisites, like runsc for a gVisor sandbox. The documented
source is a Kata Containers release, which installs Cloud Hypervisor, a guest
kernel and an initrd whose init is kata-agent, version-matched, under
/opt/kata; ``RAY_SANDBOX_KATA_DIR`` points elsewhere, and each file can be
overridden on its own.
"""

import os
import shutil
from dataclasses import dataclass
from typing import Optional

from ray.experimental.sandbox.exceptions import SandboxCreationError

KATA_DIR_ENV = "RAY_SANDBOX_KATA_DIR"
DEFAULT_KATA_DIR = "/opt/kata"
CLOUD_HYPERVISOR_ENV = "RAY_SANDBOX_CLOUD_HYPERVISOR"
KERNEL_ENV = "RAY_SANDBOX_VM_KERNEL"
IMAGE_ENV = "RAY_SANDBOX_VM_IMAGE"
INITRD_ENV = "RAY_SANDBOX_VM_INITRD"
VIRTIOFSD_ENV = "RAY_SANDBOX_VIRTIOFSD"

KVM_DEVICE = "/dev/kvm"


@dataclass(frozen=True)
class VmAssets:
    """Where a node's VM binaries and guest images are.

    The guest boots from ``image``, Kata's read-only EROFS guest disk, whose
    systemd starts kata-agent, when the node has one; otherwise from
    ``initrd``, whose init is kata-agent. The image boots faster and keeps
    its files in the host's page cache, shared by every VM, where an initrd
    is unpacked into each VM's own memory.
    """

    cloud_hypervisor: str
    kernel: str
    image: Optional[str] = None
    initrd: Optional[str] = None
    # Serves the sandbox's root filesystem, merged on the host, to the guest.
    virtiofsd: Optional[str] = None


def find_assets() -> VmAssets:
    """Locate this node's Cloud Hypervisor, guest kernel and kata-agent initrd.

    Returns:
        Their paths.

    Raises:
        SandboxCreationError: If any of them is missing.
    """
    kata_dir = os.environ.get(KATA_DIR_ENV) or DEFAULT_KATA_DIR
    images = os.path.join(kata_dir, "share", "kata-containers")
    chv = os.environ.get(CLOUD_HYPERVISOR_ENV)
    if not chv:
        bundled = os.path.join(kata_dir, "bin", "cloud-hypervisor")
        chv = bundled if os.path.isfile(bundled) else shutil.which("cloud-hypervisor")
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
    if not chv or not os.access(chv, os.X_OK):
        missing.append(f"the cloud-hypervisor binary ({CLOUD_HYPERVISOR_ENV})")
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
            "backend='cloud-hypervisor' boots each sandbox as a microVM, but "
            f"this node lacks {', '.join(missing)}. Install a Kata Containers "
            f"release under {DEFAULT_KATA_DIR}, or set {KATA_DIR_ENV} to where "
            "one is installed."
        )
    return VmAssets(
        cloud_hypervisor=chv,
        kernel=kernel,
        image=image,
        initrd=initrd,
        virtiofsd=virtiofsd,
    )


def check_kvm() -> None:
    """Fail unless this process can create VMs through /dev/kvm.

    Raises:
        SandboxCreationError: If /dev/kvm is missing or not readable and
            writable by this process.
    """
    if not os.path.exists(KVM_DEVICE):
        raise SandboxCreationError(
            "backend='cloud-hypervisor' needs hardware virtualization, but "
            f"{KVM_DEVICE} doesn't exist on this node. Run on a host with KVM "
            "(bare metal, or a VM with nested virtualization enabled)."
        )
    if not os.access(KVM_DEVICE, os.R_OK | os.W_OK):
        raise SandboxCreationError(
            f"backend='cloud-hypervisor' needs read and write access to "
            f"{KVM_DEVICE}, which this process (uid {os.geteuid()}) lacks. "
            "Add the user to the device's group (usually kvm), or grant "
            f"access with `setfacl -m u:<user>:rw {KVM_DEVICE}`."
        )
