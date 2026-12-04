# isort: off
try:
    import torch  # noqa: F401
except ModuleNotFoundError:
    raise ModuleNotFoundError(
        "PyTorch isn't installed. To install PyTorch, run 'pip install torch'"
    )
# isort: on

from typing import TYPE_CHECKING

from ray.train.torch.config import TorchConfig
from ray.train.torch.torch_checkpoint import TorchCheckpoint

# The v2 branch below rebinds these names. Hide the v1 imports from static
# type checkers so they type the names from the v2 API.
if not TYPE_CHECKING:
    from ray.train.torch.torch_trainer import TorchTrainer
    from ray.train.torch.train_loop_utils import (
        accelerate,
        backward,
        enable_reproducibility,
        get_device,
        get_devices,
        prepare_data_loader,
        prepare_model,
        prepare_optimizer,
    )
from ray.train.v2._internal.constants import is_v2_enabled

# Static type checkers can't evaluate is_v2_enabled(), so TYPE_CHECKING makes
# them resolve the v2 API, which is the runtime default.
if TYPE_CHECKING or is_v2_enabled():
    from ray.train.v2.torch.torch_trainer import TorchTrainer  # noqa: F811
    from ray.train.v2.torch.torchft_config import TorchftConfig  # noqa: F401
    from ray.train.v2.torch.train_loop_utils import (  # noqa: F811
        accelerate,
        backward,
        enable_reproducibility,
        get_device,
        get_devices,
        prepare_data_loader,
        prepare_model,
        prepare_optimizer,
    )


__all__ = [
    "TorchTrainer",
    "TorchCheckpoint",
    "TorchConfig",
    "accelerate",
    "get_device",
    "get_devices",
    "prepare_model",
    "prepare_optimizer",
    "prepare_data_loader",
    "backward",
    "enable_reproducibility",
]

# TODO: consider implementing these in v1 and raising ImportError instead.
if is_v2_enabled():
    __all__.extend(
        [
            "TorchftConfig",
        ]
    )


# DO NOT ADD ANYTHING AFTER THIS LINE.
