import glob
import logging
import os
import re
from typing import List, Optional, Tuple

from ray._private.accelerators.accelerator import AcceleratorManager
from ray._private.ray_constants import env_bool

logger = logging.getLogger(__name__)

ENFLAME_VISIBLE_DEVICES_ENV_VAR = "ENFLAME_VISIBLE_DEVICES"
# Older TopsRider releases and community images use the TOPS_ prefix, so Ray
# reads it as a fallback and keeps it in sync with ENFLAME_VISIBLE_DEVICES.
TOPS_VISIBLE_DEVICES_ENV_VAR = "TOPS_VISIBLE_DEVICES"
NOSET_ENFLAME_VISIBLE_DEVICES_ENV_VAR = "RAY_EXPERIMENTAL_NOSET_ENFLAME_VISIBLE_DEVICES"

# The TopsRider driver exposes one device file per GCU, e.g. /dev/gcu0.
GCU_DEVICE_FILE_PATTERN = "/dev/gcu[0-9]*"
# Virtualized setups also expose per-VCU nodes such as /dev/gcu0_vcu0, which
# are not separate accelerators.
GCU_DEVICE_FILE_REGEX = re.compile(r"/dev/gcu[0-9]+")


class EnflameGCUAcceleratorManager(AcceleratorManager):
    """Enflame GCU accelerators (Tops series, TopsRider software stack)."""

    @staticmethod
    def get_resource_name() -> str:
        return "GCU"

    @staticmethod
    def get_visible_accelerator_ids_env_var() -> str:
        return ENFLAME_VISIBLE_DEVICES_ENV_VAR

    @staticmethod
    def get_current_process_visible_accelerator_ids() -> Optional[List[str]]:
        for env_var in (
            ENFLAME_VISIBLE_DEVICES_ENV_VAR,
            TOPS_VISIBLE_DEVICES_ENV_VAR,
        ):
            gcu_visible_devices = os.environ.get(env_var, None)

            if gcu_visible_devices is None:
                continue

            if gcu_visible_devices == "":
                return []

            if gcu_visible_devices == "NoDevFiles":
                return []

            return list(gcu_visible_devices.split(","))

        return None

    @staticmethod
    def get_current_node_num_accelerators() -> int:
        """Attempt to detect the number of GCUs on this machine.

        Count the Enflame device files exposed to this node. Ray Core does not
        require a Python binding for the native EFML library, and the `efsmi`
        management tool needs privileges that Ray workers don't have.

        Returns:
             The number of GCUs if any were detected, otherwise 0.
        """
        try:
            device_files = glob.glob(GCU_DEVICE_FILE_PATTERN)
            return len([f for f in device_files if GCU_DEVICE_FILE_REGEX.fullmatch(f)])
        except Exception as e:
            logger.debug("Failed to detect number of GCUs: %s", e)
            return 0

    @staticmethod
    def get_current_node_accelerator_type() -> Optional[str]:
        """GCU type detection requires a device API that Ray does not depend on."""
        return None

    @staticmethod
    def validate_resource_request_quantity(
        quantity: float,
    ) -> Tuple[bool, Optional[str]]:
        return (True, None)

    @staticmethod
    def set_current_process_visible_accelerator_ids(
        visible_gcu_devices: List[str],
    ) -> None:
        if env_bool(NOSET_ENFLAME_VISIBLE_DEVICES_ENV_VAR, False):
            return

        visible_devices = ",".join([str(i) for i in visible_gcu_devices])
        os.environ[ENFLAME_VISIBLE_DEVICES_ENV_VAR] = visible_devices
        os.environ[TOPS_VISIBLE_DEVICES_ENV_VAR] = visible_devices
