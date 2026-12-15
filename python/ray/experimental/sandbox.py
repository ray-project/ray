"""Deprecated alias of :mod:`ray.sandbox`, where Ray Sandbox moved.

Importing ``ray.experimental.sandbox`` or any module under it returns the
module object of the new path, not a copy, so classes, actor definitions,
module state, and pickles that name the old path stay the same objects.
Import paths such as Serve's ``ray.experimental.sandbox.http.app:build_app``
keep working.
"""

import importlib
import importlib.abc
import importlib.util
import sys
import warnings

import ray.sandbox
from ray.util.annotations import RayDeprecationWarning

_OLD = "ray.experimental.sandbox"
_NEW = "ray.sandbox"


class _AliasLoader(importlib.abc.Loader):
    def __init__(self, target: str):
        self._target = target

    def create_module(self, spec):
        module = importlib.import_module(self._target)
        self._target_spec = module.__spec__
        return module

    def exec_module(self, module):
        # The import system has just set the module's __spec__ to the alias
        # spec. Put its own back, which importlib.reload() looks up.
        module.__spec__ = self._target_spec

    def get_code(self, fullname):
        # Lets `python -m ray.experimental.sandbox.<module>` run the new module.
        spec = importlib.util.find_spec(self._target)
        get_code = getattr(spec.loader, "get_code", None) if spec is not None else None
        return get_code(self._target) if get_code is not None else None


class _AliasFinder(importlib.abc.MetaPathFinder):
    def find_spec(self, fullname, path, target=None):
        if not fullname.startswith(_OLD + "."):
            return None
        new_name = _NEW + fullname[len(_OLD) :]
        new_spec = importlib.util.find_spec(new_name)
        if new_spec is None:
            return None
        return importlib.util.spec_from_loader(
            fullname, _AliasLoader(new_name), origin=new_spec.origin
        )


# This module runs once per process: it replaces itself in sys.modules below.
warnings.warn(
    f"{_OLD} has moved to {_NEW}. Import {_NEW} instead: a future Ray release "
    f"removes the {_OLD} alias.",
    RayDeprecationWarning,
    stacklevel=2,
)
sys.meta_path.insert(0, _AliasFinder())
sys.modules[_OLD] = ray.sandbox
