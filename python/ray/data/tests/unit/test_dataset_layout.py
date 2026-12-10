"""Checks that keep the Dataset API in small modules, one per family.

The layout and the rules behind it are in python/ray/data/dataset/README.md.
"""

import collections
import importlib.util
import inspect
import pathlib
import sys

import pytest

import ray.data.dataset
from ray.data.dataset import Dataset
from ray.data.dataset.api_groups import (
    BT_API_GROUP,
    CD_API_GROUP,
    E_API_GROUP,
    EXPRESSION_API_GROUP,
    GGA_API_GROUP,
    IM_API_GROUP,
    IOC_API_GROUP,
    SMJ_API_GROUP,
    SSR_API_GROUP,
)
from ray.data.dataset.base import _DatasetBase

MAX_LINES_PER_MODULE = 1000

# The API groups that each module of ray.data.dataset may hold methods for.
MODULE_API_GROUPS = {
    "map": {BT_API_GROUP},
    "columns": {BT_API_GROUP},
    "expressions": {EXPRESSION_API_GROUP},
    "filter": {BT_API_GROUP},
    "shuffle": {SSR_API_GROUP},
    "split": {SMJ_API_GROUP},
    "combine": {SMJ_API_GROUP},
    "aggregate": {GGA_API_GROUP},
    "consume": {CD_API_GROUP},
    "metadata": {IM_API_GROUP},
    "convert": {IOC_API_GROUP},
    "write": {IOC_API_GROUP},
    "write_files": {IOC_API_GROUP},
    "write_ml_files": {IOC_API_GROUP},
    "write_tables": {IOC_API_GROUP},
    "write_databases": {IOC_API_GROUP},
    "execution": {E_API_GROUP},
}

# The modules that methods with these name prefixes go in, whatever their
# api_group. This also covers methods without one, such as DeveloperAPI writers.
NAME_PREFIX_MODULES = {
    "write_": {
        "write",
        "write_files",
        "write_ml_files",
        "write_tables",
        "write_databases",
    },
    "to_": {"convert"},
    "iter_": {"consume"},
}


def _mixins():
    return [
        cls
        for cls in Dataset.__mro__[1:]
        if cls.__module__.startswith(ray.data.dataset.__name__ + ".")
    ]


def _function(name):
    # Unwrap properties, static methods and class methods.
    member = inspect.getattr_static(Dataset, name)
    if isinstance(member, property):
        member = member.fget
    return getattr(member, "__func__", member)


def _module(function) -> str:
    return function.__module__.rpartition(".")[2]


def test_modules_stay_under_line_limit():
    package_dir = pathlib.Path(ray.data.dataset.__file__).parent
    line_counts = {
        path.name: len(path.read_text().splitlines())
        for path in package_dir.glob("*.py")
    }
    too_long = {
        name: count
        for name, count in line_counts.items()
        if count > MAX_LINES_PER_MODULE
    }
    assert not too_long, (
        f"Split these modules to stay under {MAX_LINES_PER_MODULE} lines: "
        f"{too_long}. See python/ray/data/dataset/README.md."
    )


def test_each_module_holds_the_mixin_named_after_it():
    # For example, write_ml_files.py holds _WriteMLFilesMixin. The comparison
    # ignores case, for acronyms.
    misnamed = {}
    for cls in _mixins():
        module = _module(cls)
        if cls is not _DatasetBase and cls.__name__.lower() != (
            "_" + module.replace("_", "") + "mixin"
        ):
            misnamed[cls.__name__] = module
    assert not misnamed, (
        f"Name each mixin after its module, as mixin: module: {misnamed}. "
        "See python/ray/data/dataset/README.md."
    )


def test_methods_live_in_the_module_for_their_api_group():
    misplaced = {}
    for name in dir(Dataset):
        function = _function(name)
        group = getattr(function, "_annotated_api_group", None)
        # Methods without a group of their own are listed under "Others".
        if group is None or group == "Others":
            continue
        module = _module(function)
        if group not in MODULE_API_GROUPS.get(module, set()):
            misplaced[name] = (module, group)
    assert not misplaced, (
        "These methods are in a module that doesn't hold their API group, as "
        f"(module, api_group): {misplaced}. See python/ray/data/dataset/README.md."
    )


def test_writers_converters_and_iterators_live_in_their_modules():
    misplaced = {}
    for name in dir(Dataset):
        for prefix, modules in NAME_PREFIX_MODULES.items():
            if name.startswith(prefix):
                module = _module(_function(name))
                if module not in modules:
                    misplaced[name] = module
    assert not misplaced, (
        "Methods named write_*, to_* and iter_* go in the write*, convert and "
        f"consume modules. These don't, as method: module: {misplaced}. "
        "See python/ray/data/dataset/README.md."
    )


def test_a_copy_of_the_package_under_another_name_imports_cleanly():
    # Under Bazel, pytest's doctest collection imports dataset/__init__.py a
    # second time, as python.ray.data.dataset. That copy must import, and must
    # leave the mixin modules bound to the real Dataset.
    path = pathlib.Path(ray.data.dataset.__file__)
    spec = importlib.util.spec_from_file_location("python.ray.data.dataset", path)
    assert spec is not None and spec.loader is not None
    copy = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(copy)

    assert copy.Dataset is not Dataset
    for cls in _mixins():
        assert sys.modules[cls.__module__].Dataset is Dataset


def test_mixins_do_not_redefine_each_others_attributes():
    # Dataset combines the mixins side by side, so a name defined in two of them
    # would silently resolve to the one that comes first in Dataset's bases.
    class _Empty:  # Every class statement adds these names, e.g. __firstlineno__.
        pass

    automatic = set(vars(_Empty))
    owners = collections.defaultdict(list)
    for cls in _mixins():
        for name in vars(cls).keys() - automatic:
            owners[name].append(cls.__name__)
    redefined = {name: found for name, found in owners.items() if len(found) > 1}
    assert not redefined, (
        f"Define each of these in one mixin only: {redefined}. "
        "See python/ray/data/dataset/README.md."
    )


if __name__ == "__main__":
    sys.exit(pytest.main(["-v", __file__]))
