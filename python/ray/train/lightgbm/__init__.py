from typing import TYPE_CHECKING

from ray.train.lightgbm._lightgbm_utils import (
    RayTrainReportCallback,
    normalize_pandas_for_lightgbm,
)
from ray.train.lightgbm.config import LightGBMConfig, get_network_params
from ray.train.lightgbm.lightgbm_checkpoint import LightGBMCheckpoint

# The v2 branch below rebinds these names. Hide the v1 imports from static
# type checkers so they type the names from the v2 API.
if not TYPE_CHECKING:
    from ray.train.lightgbm.lightgbm_trainer import LightGBMTrainer
from ray.train.v2._internal.constants import is_v2_enabled

# Static type checkers can't evaluate is_v2_enabled(), so TYPE_CHECKING makes
# them resolve the v2 API, which is the runtime default.
if TYPE_CHECKING or is_v2_enabled():
    from ray.train.v2.lightgbm.lightgbm_trainer import LightGBMTrainer  # noqa: F811

__all__ = [
    "RayTrainReportCallback",
    "LightGBMCheckpoint",
    "LightGBMTrainer",
    "LightGBMConfig",
    "get_network_params",
    "normalize_pandas_for_lightgbm",
]


# DO NOT ADD ANYTHING AFTER THIS LINE.
