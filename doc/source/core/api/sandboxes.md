---
myst:
  html_meta:
    description: "API reference for Ray Sandboxes (gVisor-isolated container environments)."
---

(ray-sandbox-ref)=

# Sandbox API

:::{note}
Ray Sandboxes (`ray.util.sandbox`) is an {ref}`alpha <api-stability-alpha>` library. The API can change before it graduates to stable.

The package moved from `ray.experimental.sandbox` to `ray.util.sandbox`, which keeps the old path as a deprecated alias. See {ref}`ray-sandbox-migrate-from-experimental`.
:::

For an introduction and usage guides, see {ref}`ray-core-sandboxes`.

## Sandbox lifecycle and execution

```{eval-rst}
.. autosummary::
    :nosignatures:
    :toctree: doc/

    ray.util.sandbox.create
    ray.util.sandbox.restore
    ray.util.sandbox.Sandbox
    ray.util.sandbox.SandboxRuntime
```

## Data structures and status

```{eval-rst}
.. autosummary::
    :nosignatures:
    :toctree: doc/
    :template: autosummary/class_without_autosummary.rst

    ray.util.sandbox.ExecResult
    ray.util.sandbox.SandboxStatus
```

## Exceptions

```{eval-rst}
.. autosummary::
    :nosignatures:
    :toctree: doc/

    ray.util.sandbox.SandboxError
    ray.util.sandbox.SandboxCreationError
    ray.util.sandbox.SandboxTimeoutError
    ray.util.sandbox.SandboxExecError
    ray.util.sandbox.SandboxNotFoundError
```
