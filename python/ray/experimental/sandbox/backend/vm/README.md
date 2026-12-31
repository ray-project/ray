# VM sandbox backends

A VM sandbox runs as a microVM under KVM, with Kata Containers' guest kernel
and image, and kata-agent as the guest's init. Everything that's the same
whatever the hypervisor lives in `VmSandboxBackend`. Each hypervisor plugs in
through a driver.

## What's here

| Module | What it does |
| --- | --- |
| `backend.py` | `VmSandboxBackend`: bundles, owner files, cgroups and CPU pins, boot, exec and files, pause, commit, checkpoint and restore, reclaim. |
| `vmm.py` | The hypervisor driver interface: `Vmm`, its per-VM `VmmControl`, and the `VmPaths` and `VmSpec` it's given. |
| `cloud_hypervisor_vmm.py`, `chv_api.py`, `snapshot.py` | Cloud Hypervisor's driver, its REST API client, and its snapshot format. |
| `agent.py`, `kata_agent.py`, `ttrpc.py`, `_proto/` | The guest agent interface (`GuestAgent`), and kata-agent's client over ttRPC. |
| `transport.py`, `vsock.py` | How the host reaches the guest's agent: `AgentTransport`, and hybrid vsock. |
| `rootfs.py`, `virtiofs.py`, `readonly_seal.py` | How the sandbox's files reach the guest: `RootfsLayout`, and the virtio-fs share. |
| `launch.py`, `network.py`, `system_container.py`, `assets.py` | The launch process, `network="public"`, the kill-and-sync container, and the node's Kata install. |

The backend never calls a hypervisor directly. It goes through:
- `self.vmm` (a `Vmm`) for the hypervisor;
- `self.agent_class` (a `GuestAgent`) for everything inside the guest;
- `self.rootfs_class` (a `RootfsLayout`) for the sandbox's files.

`tests/test_vm_backend.py` drives a sandbox through its whole life on fakes of all three, without KVM.

## Adding a hypervisor

1. **Write a `Vmm` for it.** `vmm.py` documents each method's contract, and `cloud_hypervisor_vmm.py` is an example. A driver keeps no state; each call gets the sandbox's `VmPaths`.
2. **Subclass `VmSandboxBackend`.** Set:
   - `name` and `checkpoint_format`;
   - `vmm`, an instance of the driver;
   - `supported_features`, the `SandboxFeature`s it implements.

   Set `rootfs_class` or `agent_class` only if the defaults (`VirtioFsRootfs`, `KataAgentClient`) don't fit.
3. **Register it.** Add it to `registry.BUILTIN_BACKENDS`. Add its node label to `registry.BACKEND_NODE_LABELS`; operators set that label on the nodes that can run it, and `sandbox.create()` and `sandbox.restore()` schedule onto them. Document both in `doc/source/core/sandboxes.md`.
4. **Test it.** Add it to `conftest.SANDBOX_BACKENDS` and `conftest.sandbox_backend_unavailable`, so every parity suite (`test_sandbox_*.py`) runs on it. `tests/_backends.py` already handles any `VmSandboxBackend`.

Every VM backend's bundles share `/tmp/ray/sandbox/vm`. The owner file records the backend, so a reclaim pass by any VM backend, or by the gVisor backend, finishes a dead owner's sandbox, and CPU pins are counted across all of them.

## What other hypervisors need beyond a driver

### Firecracker, for minimal VMs
- **Root filesystem:** Firecracker has no virtio-fs, so it needs a `RootfsLayout` on block devices. That means the image's EROFS file as a read-only disk and a writable disk, merged by an overlay in the guest, and `GuestStorage` entries with the `blk` driver.
- **Consequences of that layout:**
  - host `mounts` can't be shared live;
  - commit and checkpoint read the writable layer from its disk image;
  - `disk` caps come from the disk's size.
- **Agent transport:** its vsock is hybrid vsock, so `HybridVsockTransport` already fits.
- **Control and snapshots:** its own REST API and snapshot format, in its driver.
- **Production:** its jailer.

### QEMU, for GPUs with CDI
- **Control:** QMP, in its driver.
- **Agent transport:** an `AF_VSOCK` transport. Each VM needs a context ID that's unique on the host, so the driver needs an allocator.
- **GPUs:**
  - VFIO passthrough of the GPU's PCI device, bound to `vfio-pci` on the host;
  - a guest kernel and image with GPU drivers (Kata ships `vmlinux-nvidia-gpu.container`);
  - kata-agent's `devices` field in `CreateContainerRequest`, which `_proto/` doesn't vendor yet, while `kata_agent.spec_to_proto` refuses `linux.devices`.
- **Checkpoints:** a passthrough GPU can't be snapshotted, so a GPU sandbox refuses checkpoints.

Cloud Hypervisor supports VFIO passthrough too, so GPUs don't strictly need QEMU.
