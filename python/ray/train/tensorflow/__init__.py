# isort: off
try:
    import tensorflow as tf  # noqa: F401
except ModuleNotFoundError:
    raise ModuleNotFoundError(
        "TensorFlow isn't installed. To install TensorFlow, run 'pip install "
        "tensorflow'."
    )
# isort: on

from typing import TYPE_CHECKING

from ray.train.tensorflow.config import TensorflowConfig
from ray.train.tensorflow.tensorflow_checkpoint import TensorflowCheckpoint

# The v2 branch below rebinds these names. Hide the v1 imports from static
# type checkers so they type the names from the v2 API.
if not TYPE_CHECKING:
    from ray.train.tensorflow.tensorflow_trainer import TensorflowTrainer
from ray.train.tensorflow.train_loop_utils import prepare_dataset_shard
from ray.train.v2._internal.constants import is_v2_enabled

# Static type checkers can't evaluate is_v2_enabled(), so TYPE_CHECKING makes
# them resolve the v2 API, which is the runtime default.
if TYPE_CHECKING or is_v2_enabled():
    from ray.train.v2.tensorflow.tensorflow_trainer import (  # noqa: F811
        TensorflowTrainer,
    )

__all__ = [
    "TensorflowCheckpoint",
    "TensorflowConfig",
    "prepare_dataset_shard",
    "TensorflowTrainer",
]


# DO NOT ADD ANYTHING AFTER THIS LINE.
