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

# What a sandbox of a backend may use of its node's memory beyond its own
# ``memory``: a VM's hypervisor and helpers run outside the guest's RAM. The
# sandbox's cgroup allows it, so its actor reserves it too.
BACKEND_MEMORY_OVERHEAD_BYTES = {"cloud-hypervisor": 192 << 20}


def _built_in_name(backend: Optional[str]) -> str:
    return (backend or "").strip().lower()


def node_label_selector(backend: Optional[str]) -> Dict[str, str]:
    """The label selector that places a sandbox of ``backend`` on a node
    that can run it.

    Args:
        backend: A backend name, or None.

    Returns:
        The selector, empty for a backend whose sandboxes run on any node.
    """
    key = BACKEND_NODE_LABELS.get(_built_in_name(backend))
    return {key: NODE_LABEL_VALUE} if key else {}


def schedule_on_backend_nodes(
    actor_opts: Dict[str, Any], backend: Optional[str]
) -> None:
    """Require, in ``actor_opts``, a node that can run ``backend``'s
    sandboxes: one with the label the operator sets on such nodes
    (``node_label_selector``), and, for an actor that reserves the sandbox's
    ``memory``, with room for what the backend uses beyond it. A backend that
    runs on any node, in the sandbox's own memory, adds nothing.

    For every actor that hosts a sandbox: ``sandbox.create()`` and
    ``sandbox.restore()``'s, and the HTTP API's.

    Args:
        actor_opts: The actor's options; changed in place.
        backend: The sandbox's backend, or None for the actor's default.

    Raises:
        ValueError: If the caller's own ``label_selector`` asks for another
            value of that label.
    """
    overhead = BACKEND_MEMORY_OVERHEAD_BYTES.get(_built_in_name(backend), 0)
    if overhead and actor_opts.get("memory"):
        actor_opts["memory"] += overhead
    required = node_label_selector(backend)
    if not required:
        return
    selector = dict(actor_opts.get("label_selector") or {})
    for key, value in required.items():
        if selector.get(key, value) != value:
            raise ValueError(
                f"label_selector asks for {key}={selector[key]!r}, but a "
                f"backend={backend!r} sandbox runs only on nodes labeled "
                f"{key}={value}."
            )
        selector[key] = value
    actor_opts["label_selector"] = selector


def sandbox_memory_from_actor(reserved_bytes: int, backend: Optional[str]) -> int:
    """The ``memory`` of a sandbox that gets its actor's whole reservation:
    what's left of it beside what the backend uses beyond the sandbox's own.

    Args:
        reserved_bytes: The memory Ray reserved for the actor.
        backend: The sandbox's backend, or None for this process's default.

    Returns:
        The sandbox's memory, in bytes.

    Raises:
        ValueError: If the reservation leaves nothing for the sandbox.
    """
    if backend is None:
        backend = os.environ.get(RAY_SANDBOX_BACKEND_ENV)
    overhead = BACKEND_MEMORY_OVERHEAD_BYTES.get(_built_in_name(backend), 0)
    if reserved_bytes <= overhead:
        raise ValueError(
            f"The actor reserves {reserved_bytes >> 20} MiB of memory, and a "
            f"backend={_built_in_name(backend)!r} sandbox uses {overhead >> 20} "
            "MiB beyond its own. Reserve more, or pass the sandbox's memory."
        )
    return reserved_bytes - overhead


def check_config_before_scheduling(backend: Optional[str], **config: Any) -> None:
    """Refuse what ``backend`` can't create a sandbox from, in the process
    that asks for it, rather than in the sandbox's actor.

    Only for a backend that runs on labeled nodes: an actor that asks for,
    say, a GPU on one may never be scheduled, and so never report the error.
    Any other backend's configuration is checked in the actor.

    Args:
        backend: The sandbox's backend, or None for the actor's default.
        **config: ``SandboxConfig`` fields; None leaves one at its default.

    Raises:
        ValueError: If the backend refuses the configuration.
    """
    if not node_label_selector(backend):
        return
    from ray.experimental.sandbox.config import SandboxConfig

    SandboxConfig(
        backend=backend, **{key: v for key, v in config.items() if v is not None}
    )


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
