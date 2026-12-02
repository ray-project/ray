# isort: off
try:
    import horovod  # noqa: F401
except ModuleNotFoundError:
    raise ModuleNotFoundError(
        "Horovod isn't installed. To install Horovod with PyTorch support, run 'pip "
        "install 'horovod[pytorch]''. To install Horovod with TensorFlow support, "
        "run 'pip install 'horovod[tensorflow]''."
    )
# isort: on

from typing import TYPE_CHECKING

from ray.train.horovod.config import HorovodConfig

# The v2 branch below rebinds these names. Hide the v1 imports from static
# type checkers so they type the names from the v2 API.
if not TYPE_CHECKING:
    from ray.train.horovod.horovod_trainer import HorovodTrainer
from ray.train.v2._internal.constants import is_v2_enabled

# Static type checkers can't evaluate is_v2_enabled(), so TYPE_CHECKING makes
# them resolve the v2 API, which is the runtime default.
if TYPE_CHECKING or is_v2_enabled():
    from ray.train.v2.horovod.horovod_trainer import HorovodTrainer  # noqa: F811

__all__ = ["HorovodConfig", "HorovodTrainer"]


# DO NOT ADD ANYTHING AFTER THIS LINE.
