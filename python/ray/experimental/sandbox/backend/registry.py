"""Selection of the sandbox backend that ``SandboxRuntime`` runs on.

gVisor is the default. The ``backend`` argument of ``SandboxRuntime`` or the
``RAY_SANDBOX_BACKEND`` environment variable selects another: ``gvisor``,
``substrate`` (Agent Substrate, see ``backend/substrate.py``), ``boxd``
(boxd machines, see ``backend/boxd.py``), or an import path
``package.module:ClassName`` of a ``BaseSandboxBackend`` subclass. The
backend is built with no arguments.
"""

import importlib
import os
from typing import Any, Callable, Dict, Optional

RAY_SANDBOX_BACKEND_ENV = "RAY_SANDBOX_BACKEND"
DEFAULT_BACKEND = "gvisor"
# Imported only when selected: substrate needs the optional ate-env-rl SDK,
# and boxd the optional boxd SDK.
BUILTIN_BACKENDS = {
    "gvisor": "ray.experimental.sandbox.backend.gvisor:GVisorSandboxBackend",
    "substrate": "ray.experimental.sandbox.backend.substrate:SubstrateSandboxBackend",
    "boxd": "ray.experimental.sandbox.backend.boxd:BoxdSandboxBackend",
}
# The handle_info of each backend whose checkpoints can be ``<name>://``
# handles. The modules import without their SDKs.
_HANDLE_INFO = {
    "substrate": "ray.experimental.sandbox.backend.substrate:handle_info",
    "boxd": "ray.experimental.sandbox.backend.boxd:handle_info",
}


def load_import_path(path: str) -> Any:
    """Return the object that a ``package.module:attr.sub`` path names."""
    module_name, _, attr = path.partition(":")
    if not module_name or not attr:
        raise ValueError(f"Invalid sandbox backend import path {path!r}")
    obj: Any = importlib.import_module(module_name)
    for part in attr.split("."):
        obj = getattr(obj, part)
    return obj


def resolve_backend_factory(name: Optional[str] = None) -> Callable[[], Any]:
    """Return the class (or factory) of the named backend.

    Args:
        name: Backend name; None reads ``RAY_SANDBOX_BACKEND`` and falls back
            to ``gvisor``.

    Returns:
        A callable that builds the backend.
    """
    if name is None:
        name = os.environ.get(RAY_SANDBOX_BACKEND_ENV, "").strip() or DEFAULT_BACKEND
    name = name.strip()
    if ":" in name:
        return load_import_path(name)
    path = BUILTIN_BACKENDS.get(name.lower())
    if path is None:
        raise ValueError(
            f"Unknown sandbox backend {name!r}: not one of "
            f"{sorted(BUILTIN_BACKENDS)} and not a 'module:Class' import path"
        )
    return load_import_path(path)


def checkpoint_handle_info(checkpoint: str) -> Optional[Dict[str, Any]]:
    """Describe a checkpoint handle, for scheduling a restore.

    Args:
        checkpoint: A checkpoint path or a ``substrate://`` or ``boxd://``
            handle.

    Returns:
        ``{"remote": True, "cpu": ..., "memory": ...}`` for a handle, or None
        if ``checkpoint`` isn't one.
    """
    scheme, sep, _ = str(checkpoint).partition("://")
    path = _HANDLE_INFO.get(scheme.lower()) if sep else None
    if path is None:
        return None
    return load_import_path(path)(str(checkpoint))
