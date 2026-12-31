import glob
import logging
import os
from typing import List, Optional, Tuple

from ray._private.accelerators.accelerator import AcceleratorManager
from ray._private.ray_constants import env_bool

logger = logging.getLogger(__name__)

DCU_VISIBLE_DEVICES_ENV_VAR = "DCU_VISIBLE_DEVICES"
# DTK exposes DCUs to HIP and to PyTorch as CUDA-like devices, and
# HIP_VISIBLE_DEVICES is the variable that narrows the device view of the
# runtime, so Ray keeps it in sync with DCU_VISIBLE_DEVICES.
HIP_VISIBLE_DEVICES_ENV_VAR = "HIP_VISIBLE_DEVICES"
NOSET_DCU_VISIBLE_DEVICES_ENV_VAR = "RAY_EXPERIMENTAL_NOSET_DCU_VISIBLE_DEVICES"

# The DCU driver is a fork of the ROCm KFD driver, so each DCU shows up as a
# KFD node. Nodes are filtered by PCI vendor id so that AMD GPUs on the same
# host are not counted as DCUs.
KFD_NODE_PROPERTIES_PATTERN = "/sys/class/kfd/kfd/nodes/*/properties"
HYGON_VENDOR_IDS = {"0x1d22", "0x1d94"}


class HygonDCUAcceleratorManager(AcceleratorManager):
    """Hygon DCU accelerators (DTK software stack)."""

    @staticmethod
    def get_resource_name() -> str:
        return "DCU"

    @staticmethod
    def get_visible_accelerator_ids_env_var() -> str:
        return DCU_VISIBLE_DEVICES_ENV_VAR

    @staticmethod
    def get_current_process_visible_accelerator_ids() -> Optional[List[str]]:
        for env_var in (
            DCU_VISIBLE_DEVICES_ENV_VAR,
            HIP_VISIBLE_DEVICES_ENV_VAR,
        ):
            dcu_visible_devices = os.environ.get(env_var, None)

            if dcu_visible_devices is None:
                continue

            if dcu_visible_devices == "":
                return []

            if dcu_visible_devices == "NoDevFiles":
                return []

            return list(dcu_visible_devices.split(","))

        return None

    @staticmethod
    def get_current_node_num_accelerators() -> int:
        """Attempt to detect the number of DCUs on this machine.

        Count the KFD nodes that belong to Hygon. Ray Core does not depend on
        DTK's `hy-smi` tool, which is only available inside DTK containers.

        Returns:
             The number of DCUs if any were detected, otherwise 0.
        """
        try:
            node_properties_paths = glob.glob(KFD_NODE_PROPERTIES_PATTERN)
        except Exception as e:
            logger.debug("Failed to list KFD nodes: %s", e)
            return 0

        num_dcus = 0
        for properties_path in node_properties_paths:
            try:
                if HygonDCUAcceleratorManager._is_dcu_node(properties_path):
                    num_dcus += 1
            except Exception as e:
                logger.debug("Failed to read %s: %s", properties_path, e)

        return num_dcus

    @staticmethod
    def _is_dcu_node(properties_path: str) -> bool:
        """Check whether a KFD node is a Hygon DCU.

        Args:
            properties_path: Path of the KFD node's `properties` file.

        Returns:
            True if the node is a Hygon accelerator node, False otherwise.
        """
        properties = {}
        with open(properties_path) as f:
            for line in f:
                key, _, value = line.partition(" ")
                properties[key.strip()] = value.strip()

        if properties.get("vendor_id") not in HYGON_VENDOR_IDS:
            return False

        # KFD also exposes CPU nodes, which are common on Hygon hosts and
        # report a gfx_target_version of 0. Only accelerator nodes have a
        # non-zero one.
        gfx_target_version = properties.get("gfx_target_version")
        return gfx_target_version is not None and int(gfx_target_version, 0) > 0

    @staticmethod
    def get_current_node_accelerator_type() -> Optional[str]:
        """DCU type detection requires a device API that Ray does not depend on."""
        return None

    @staticmethod
    def validate_resource_request_quantity(
        quantity: float,
    ) -> Tuple[bool, Optional[str]]:
        return (True, None)

    @staticmethod
    def set_current_process_visible_accelerator_ids(
        visible_dcu_devices: List[str],
    ) -> None:
        if env_bool(NOSET_DCU_VISIBLE_DEVICES_ENV_VAR, False):
            return

        visible_devices = ",".join([str(i) for i in visible_dcu_devices])
        os.environ[DCU_VISIBLE_DEVICES_ENV_VAR] = visible_devices
        os.environ[HIP_VISIBLE_DEVICES_ENV_VAR] = visible_devices
