"""Checks that keep each section of the Aggregation API in its own module.

The rules are in python/ray/data/aggregate/README.md.
"""

import importlib
import inspect
import pathlib
import pkgutil
import sys

import pytest

import ray.data.aggregate
from ray.data.aggregate import AggregateFnV2

MAX_LINES_PER_MODULE = 1000


def _public_classes():
    """Map each module of ray.data.aggregate to the public classes it defines."""
    classes = {}
    for info in pkgutil.iter_modules(ray.data.aggregate.__path__):
        module = importlib.import_module(f"ray.data.aggregate.{info.name}")
        classes[info.name] = [
            obj
            for name, obj in vars(module).items()
            if inspect.isclass(obj)
            and obj.__module__ == module.__name__
            and not name.startswith("_")
        ]
    return classes


def test_modules_stay_under_line_limit():
    package_dir = pathlib.Path(ray.data.aggregate.__file__).parent
    too_long = {
        path.name: count
        for path in package_dir.glob("*.py")
        if (count := len(path.read_text().splitlines())) > MAX_LINES_PER_MODULE
    }
    assert not too_long, (
        f"Split these modules to stay under {MAX_LINES_PER_MODULE} lines: "
        f"{too_long}. See python/ray/data/aggregate/README.md."
    )


def test_base_holds_the_classes_that_aggregations_extend():
    classes = _public_classes()
    all_classes = [cls for module in classes.values() for cls in module]
    not_extended = sorted(
        cls.__name__
        for cls in classes["base"]
        if not any(cls in other.__mro__[1:] for other in all_classes)
    )
    assert not not_extended, (
        f"Move these aggregations from base.py to the module of their section: "
        f"{not_extended}. See python/ray/data/aggregate/README.md."
    )
    not_aggregations = sorted(
        cls.__name__
        for module, module_classes in classes.items()
        if module != "base"
        for cls in module_classes
        if not issubclass(cls, AggregateFnV2) or inspect.isabstract(cls)
    )
    assert not not_aggregations, (
        f"Subclass AggregateFnV2 and implement its abstract methods in "
        f"{not_aggregations}, or move them to base.py."
    )


def test_no_class_hides_a_module():
    # __init__.py importing a class named like a module replaces that module on
    # the package, so `import ray.data.aggregate.<name> as m` returns the class.
    hidden = []
    for info in pkgutil.iter_modules(ray.data.aggregate.__path__):
        importlib.import_module(f"ray.data.aggregate.{info.name}")
        if not inspect.ismodule(getattr(ray.data.aggregate, info.name)):
            hidden.append(info.name)
    assert (
        not hidden
    ), f"Rename these modules, which a class of the same name hides: {hidden}."


def test_ray_data_aggregate_exports_every_class():
    not_exported = sorted(
        cls.__name__
        for module_classes in _public_classes().values()
        for cls in module_classes
        if getattr(ray.data.aggregate, cls.__name__, None) is not cls
        or cls.__name__ not in ray.data.aggregate.__all__
    )
    assert not not_exported, (
        f"Import these in ray/data/aggregate/__init__.py and add them to "
        f"__all__: {not_exported}."
    )
    for name in ray.data.aggregate.__all__:
        assert hasattr(ray.data.aggregate, name), name


if __name__ == "__main__":
    sys.exit(pytest.main(["-v", __file__]))
