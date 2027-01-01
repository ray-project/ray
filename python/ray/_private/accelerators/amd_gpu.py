import logging
import os
from typing import List, Optional, Tuple

from ray._private.accelerators.accelerator import AcceleratorManager
from ray._private.ray_constants import env_bool

logger = logging.getLogger(__name__)

HIP_VISIBLE_DEVICES_ENV_VAR = "HIP_VISIBLE_DEVICES"
NOSET_HIP_VISIBLE_DEVICES_ENV_VAR = "RAY_EXPERIMENTAL_NOSET_HIP_VISIBLE_DEVICES"

amd_product_dict = {
    "0x66a1": "AMD-Instinct-MI50",
    "0x738c": "AMD-Instinct-MI100",
    "0x7408": "AMD-Instinct-MI250X",
    "0x740c": "AMD-Instinct-MI250X-MI250",
    "0x740f": "AMD-Instinct-MI210",
    "0x74a0": "AMD-Instinct-MI300A",
    "0x74a1": "AMD-Instinct-MI300X-OAM",
    "0x74a2": "AMD-Instinct-MI308X-OAM",
    "0x74a9": "AMD-Instinct-MI300X-HF",
    "0x74a5": "AMD-Instinct-MI325X-OAM",
    "0x75a0": "AMD-Instinct-MI350X-OAM",
    "0x75a3": "AMD-Instinct-MI355X-OAM",
    "0x6798": "AMD-Radeon-R9-200-HD-7900",
    "0x6799": "AMD-Radeon-HD-7900",
    "0x679A": "AMD-Radeon-HD-7900",
    "0x679B": "AMD-Radeon-HD-7900",
}


# amdsmi_vram_type_t values for memory that only discrete GPUs have.
# Integrated GPUs carve their frame buffer out of system DDR, so their
# vram_type is a DDR value (or unknown), never HBM or GDDR. Compare the
# raw int: some amdsmi Python bindings lack an AmdSmiVramType member for
# values the library reports (e.g. DDR5 = 13), so building the enum can
# raise ValueError on the integrated device itself.
# HBM=1, HBM2=2, HBM2E=3, HBM3=4, HBM3E=5, HBM4=6, GDDR1..GDDR7=17..23.
DISCRETE_VRAM_TYPES = frozenset({1, 2, 3, 4, 5, 6, 17, 18, 19, 20, 21, 22, 23})


class AMDGPUAcceleratorManager(AcceleratorManager):
    """AMD GPU accelerators."""

    @staticmethod
    def get_resource_name() -> str:
        return "GPU"

    @staticmethod
    def get_visible_accelerator_ids_env_var() -> str:
        if (
            HIP_VISIBLE_DEVICES_ENV_VAR not in os.environ
            and "ROCR_VISIBLE_DEVICES" in os.environ
        ):
            raise RuntimeError(
                f"Please use {HIP_VISIBLE_DEVICES_ENV_VAR} instead of ROCR_VISIBLE_DEVICES"
            )

        return HIP_VISIBLE_DEVICES_ENV_VAR

    @staticmethod
    def get_current_process_visible_accelerator_ids() -> Optional[List[str]]:
        amd_visible_devices = os.environ.get(
            AMDGPUAcceleratorManager.get_visible_accelerator_ids_env_var(), None
        )

        if amd_visible_devices is None:
            return None

        if amd_visible_devices == "":
            return []

        if amd_visible_devices == "NoDevFiles":
            return []

        return list(amd_visible_devices.split(","))

    @staticmethod
    def get_current_node_num_accelerators() -> int:
        devices = AMDGPUAcceleratorManager._get_amd_devices()
        if not devices:
            return 0

        discrete = [d for d in devices if d[1] in DISCRETE_VRAM_TYPES]
        if discrete and len(discrete) < len(devices):
            # A discrete GPU is present, so the remaining devices are
            # integrated GPUs sharing system memory. Do not count them as
            # GPU resources, or num_gpus tasks can land on the iGPU.
            # When no discrete GPU is detected (APU-only node such as
            # MI300A or Strix Halo, or vram_type is unavailable), every
            # device keeps counting, as before.
            logger.info(
                "Excluding %d integrated AMD GPU(s) from the GPU resource "
                "count because %d discrete AMD GPU(s) are present. Set "
                "HIP_VISIBLE_DEVICES explicitly to override device "
                "selection.",
                len(devices) - len(discrete),
                len(discrete),
            )
            return len(discrete)

        return len(devices)

    @staticmethod
    def get_current_node_accelerator_type() -> Optional[str]:
        try:
            devices = AMDGPUAcceleratorManager._get_amd_devices()
            if not devices:
                return None
            # Prefer a discrete GPU: device_ids[0] can be the integrated
            # GPU on boards that enumerate it first.
            for device_id, vram_type in devices:
                if vram_type in DISCRETE_VRAM_TYPES:
                    return AMDGPUAcceleratorManager._gpu_name_to_accelerator_type(
                        device_id
                    )
            return AMDGPUAcceleratorManager._gpu_name_to_accelerator_type(devices[0][0])
        except Exception:
            return None

    @staticmethod
    def _gpu_name_to_accelerator_type(name):
        if name is None:
            return None
        try:
            match = amd_product_dict[name]
            return match
        except Exception:
            return None

    @staticmethod
    def validate_resource_request_quantity(
        quantity: float,
    ) -> Tuple[bool, Optional[str]]:
        return (True, None)

    @staticmethod
    def set_current_process_visible_accelerator_ids(
        visible_amd_devices: List[str],
    ) -> None:
        if env_bool(NOSET_HIP_VISIBLE_DEVICES_ENV_VAR, False):
            return

        os.environ[
            AMDGPUAcceleratorManager.get_visible_accelerator_ids_env_var()
        ] = ",".join([str(i) for i in visible_amd_devices])

    @staticmethod
    def _get_amd_devices() -> Optional[List[Tuple[str, int]]]:
        """Get (device_id, vram_type) for each AMD GPU on the node.

        Example:
            On a node with 2x MI210 GPUs
            return: [('0x740f', 3), ('0x740f', 3)]
        vram_type is the raw amdsmi_vram_type_t int, or -1 when it cannot
        be read. Returns None when the devices cannot be enumerated.
        """
        import ray._private.thirdparty.pyamdsmi as pyamdsmi

        devices = []
        try:
            pyamdsmi.smi_initialize()
            num_devices = pyamdsmi.smi_get_device_count()
            for i in range(num_devices):
                did = pyamdsmi.smi_get_device_id(i)
                if did >= 0:
                    devices.append((hex(did), pyamdsmi.smi_get_device_vram_type(i)))
        except Exception:
            return None
        finally:
            try:
                pyamdsmi.smi_shutdown()
            except Exception:
                pass

        return devices

    @staticmethod
    def _get_amd_device_ids() -> Optional[List[str]]:
        """Get the list of GPU device IDs, e.g. ['0x740f', '0x740f']."""
        devices = AMDGPUAcceleratorManager._get_amd_devices()
        if devices is None:
            return None
        return [device_id for device_id, _ in devices]
