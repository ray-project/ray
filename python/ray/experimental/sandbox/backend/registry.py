"""Selection of the sandbox backend that ``SandboxRuntime`` runs on.

gVisor is the default. The ``backend`` argument of ``SandboxRuntime`` or the
``RAY_SANDBOX_BACKEND`` environment variable selects another: ``gvisor``,
``cloud-hypervisor`` (a microVM per sandbox, see
``backend/cloud_hypervisor.py``), ``substrate`` (Agent Substrate, see
``backend/substrate.py``), or an import path ``package.module:ClassName`` of
a ``BaseSandboxBackend`` subclass. The backend is built with no arguments.
"""

import importlib
import os
from typing import Any, Callable, Dict, Optional

RAY_SANDBOX_BACKEND_ENV = "RAY_SANDBOX_BACKEND"
DEFAULT_BACKEND = "gvisor"
# Imported only when selected: substrate needs the optional ate-env-rl SDK.
BUILTIN_BACKENDS = {
    "gvisor": "ray.experimental.sandbox.backend.gvisor:GVisorSandboxBackend",
    "cloud-hypervisor": (
        "ray.experimental.sandbox.backend.cloud_hypervisor:"
        "CloudHypervisorSandboxBackend"
    ),
    "substrate": "ray.experimental.sandbox.backend.substrate:SubstrateSandboxBackend",
}
# The built-in backends' names, which the HTTP API's backend field takes.
BACKEND_NAMES = tuple(BUILTIN_BACKENDS)

# The node label that the cluster's operator sets, to NODE_LABEL_VALUE, on
# the nodes that can run a backend's sandboxes, for each backend whose
# sandboxes need more of a node than Ray does: a cloud-hypervisor sandbox
# needs KVM and a Kata Containers install. sandbox.create() and
# sandbox.restore() schedule such a sandbox's actor onto those nodes.
BACKEND_NODE_LABELS = {"cloud-hypervisor": "sandbox.ray.io/cloud-hypervisor"}
NODE_LABEL_VALUE = "true"


def node_label_selector(backend: Optional[str]) -> Dict[str, str]:
    """The label selector that places a sandbox of ``backend`` on a node
    that can run it.

    Args:
        backend: A backend name, or None.

    Returns:
        The selector, empty for a backend whose sandboxes run on any node.
    """
    key = BACKEND_NODE_LABELS.get((backend or "").strip().lower())
    return {key: NODE_LABEL_VALUE} if key else {}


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
    """Describe a ``substrate://`` checkpoint handle, for scheduling a restore.

    Args:
        checkpoint: A checkpoint path or handle.

    Returns:
        ``{"remote": True, "cpu": ..., "memory": ...}`` for a handle, or None
        if ``checkpoint`` isn't one.
    """
    scheme, sep, _ = str(checkpoint).partition("://")
    if not sep or scheme.lower() != "substrate":
        return None
    # The module imports without the SDK.
    from ray.experimental.sandbox.backend.substrate import handle_info

    return handle_info(str(checkpoint))
