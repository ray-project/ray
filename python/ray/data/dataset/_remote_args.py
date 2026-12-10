"""Helpers for the named remote arguments of Dataset transformations and reads."""

import inspect
import os
import warnings
from typing import Any, Callable, Dict, List, Optional

from ray.util.annotations import RayDeprecationWarning

# Where the Dataset methods are defined.
_PACKAGE_DIR = os.path.dirname(__file__)


def _warn_on_ray_remote_args_fn(
    ray_remote_args_fn: Optional[Callable[[], Dict[str, Any]]],
) -> None:
    if ray_remote_args_fn is not None:
        warnings.warn(
            "`ray_remote_args_fn` is deprecated and will be removed in Ray 2.64.",
            RayDeprecationWarning,
            stacklevel=3,
        )


def _warn_on_ray_remote_args(ray_remote_args: Dict[str, Any]) -> None:
    if ray_remote_args:
        # with_column, add_column, and drop_columns call other Dataset methods. Skip
        # every frame in this package so the warning points to where the public API
        # was called.
        stacklevel = 1
        frame = inspect.currentframe()
        while (
            frame is not None
            and os.path.dirname(frame.f_code.co_filename) == _PACKAGE_DIR
        ):
            stacklevel += 1
            frame = frame.f_back

        warnings.warn(
            "`ray_remote_args` is deprecated and will be removed in Ray 2.64. "
            "Use the named remote parameters instead.",
            RayDeprecationWarning,
            stacklevel=stacklevel,
        )


def _merge_named_ray_remote_args(
    ray_remote_args: Dict[str, Any],
    *,
    label_selector: Optional[Dict[str, str]],
    fallback_strategy: Optional[List[Dict[str, Any]]],
    max_calls: Optional[int],
    resources: Optional[Dict[str, float]],
    accelerator_type: Optional[str],
    runtime_env: Optional[Dict[str, Any]],
) -> Dict[str, Any]:
    """Merge named remote parameters into a copy of ``ray_remote_args``."""
    ray_remote_args = ray_remote_args.copy()
    named_args = {
        "label_selector": label_selector,
        "fallback_strategy": fallback_strategy,
        "max_calls": max_calls,
        "resources": resources,
        "accelerator_type": accelerator_type,
        "runtime_env": runtime_env,
    }
    ray_remote_args.update(
        {name: value for name, value in named_args.items() if value is not None}
    )
    return ray_remote_args
