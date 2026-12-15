---
myst:
  html_meta:
    description: "API reference for Ray Sandboxes (gVisor-isolated container environments)."
---

(ray-sandbox-ref)=

# Sandbox API

:::{note}
Ray Sandbox uses the {ref}`alpha <api-stability-alpha>` API. Import it with `from ray import sandbox`.
Existing `ray.experimental.sandbox` imports still work and emit a deprecation warning.
See {ref}`ray-sandbox-migrate-from-experimental`.
:::

For an introduction and usage guides, see {ref}`ray-core-sandboxes`.

## Sandbox lifecycle and execution

```{eval-rst}
.. autosummary::
    :nosignatures:
    :toctree: doc/

    ray.sandbox.create
    ray.sandbox.restore
    ray.sandbox.Sandbox
    ray.sandbox.SandboxRuntime
```

## Data structures and status

```{eval-rst}
.. autosummary::
    :nosignatures:
    :toctree: doc/
    :template: autosummary/class_without_autosummary.rst

    ray.sandbox.ExecResult
    ray.sandbox.SandboxStatus
```

## Exceptions

```{eval-rst}
.. autosummary::
    :nosignatures:
    :toctree: doc/

    ray.sandbox.SandboxError
    ray.sandbox.SandboxCreationError
    ray.sandbox.SandboxTimeoutError
    ray.sandbox.SandboxExecError
    ray.sandbox.SandboxNotFoundError
    ray.sandbox.SandboxFileTooLargeError
```
