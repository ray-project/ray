from typing import TYPE_CHECKING

from ray.train.v2._internal.constants import is_v2_enabled
from ray.train.xgboost._xgboost_utils import RayTrainReportCallback

# The v2 branch below rebinds these names. Hide the v1 imports from static
# type checkers so they type the names from the v2 API.
if not TYPE_CHECKING:
    from ray.train.xgboost.config import XGBoostConfig
from ray.train.xgboost.xgboost_checkpoint import XGBoostCheckpoint

if not TYPE_CHECKING:
    from ray.train.xgboost.xgboost_trainer import XGBoostTrainer

# Static type checkers can't evaluate is_v2_enabled(), so TYPE_CHECKING makes
# them resolve the v2 API, which is the runtime default.
if TYPE_CHECKING or is_v2_enabled():
    from ray.train.v2.xgboost.config import XGBoostConfig  # noqa: F811
    from ray.train.v2.xgboost.train_loop_utils import (  # noqa: F401
        ext_mem_quantile_dmatrix,
    )
    from ray.train.v2.xgboost.xgboost_trainer import XGBoostTrainer  # noqa: F811

__all__ = [
    "RayTrainReportCallback",
    "XGBoostCheckpoint",
    "XGBoostConfig",
    "XGBoostTrainer",
]

if TYPE_CHECKING or is_v2_enabled():
    __all__.append("ext_mem_quantile_dmatrix")


# DO NOT ADD ANYTHING AFTER THIS LINE.
