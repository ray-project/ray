"""The sandbox backends, by the name ``SandboxConfig.backend`` takes.

Backends are imported only when first used, so that importing the config
doesn't import every backend.
"""

import importlib
from typing import TYPE_CHECKING, Dict, Tuple, Type

if TYPE_CHECKING:
    from ray.experimental.sandbox.backend.base import BaseSandboxBackend

DEFAULT_BACKEND = "gvisor"

_BACKENDS: Dict[str, Tuple[str, str]] = {
    "gvisor": ("ray.experimental.sandbox.backend.gvisor", "GVisorSandboxBackend"),
    "cloud-hypervisor": (
        "ray.experimental.sandbox.backend.cloud_hypervisor",
        "CloudHypervisorSandboxBackend",
    ),
}

BACKEND_NAMES = tuple(_BACKENDS)


def backend_class(name: str) -> Type["BaseSandboxBackend"]:
    """The backend class registered as ``name``.

    Args:
        name: A name in ``BACKEND_NAMES``.

    Returns:
        The class.

    Raises:
        ValueError: If no backend has that name.
    """
    try:
        module_name, class_name = _BACKENDS[name]
    except (KeyError, TypeError):
        raise ValueError(
            f"Unknown sandbox backend {name!r}. Expected one of {BACKEND_NAMES}."
        ) from None
    return getattr(importlib.import_module(module_name), class_name)
