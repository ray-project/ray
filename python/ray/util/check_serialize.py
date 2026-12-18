"""A utility for debugging serialization issues."""

import collections
import inspect
import types
from collections.abc import Mapping, Sequence, Set as AbstractSet
from contextlib import contextmanager
from typing import Any, Optional, Set, Tuple

import colorama

# Import ray first to use the bundled colorama
import ray  # noqa: F401
import ray.cloudpickle as cp
from ray.util.annotations import DeveloperAPI

_MATERIALIZED_CONTAINER_TYPES = (
    dict,
    list,
    tuple,
    set,
    frozenset,
    collections.deque,
    types.MappingProxyType,
)
_TRIVIALLY_SERIALIZABLE_TYPES = (int, float, str, bool, bytes, type(None))


@contextmanager
def _indent(printer):
    printer.level += 1
    yield
    printer.level -= 1


class _Printer:
    def __init__(self, print_file):
        self.level = 0
        self.print_file = print_file

    def indent(self):
        return _indent(self)

    def print(self, msg):
        indent = "    " * self.level
        print(indent + msg, file=self.print_file)


@DeveloperAPI
class FailureTuple:
    """Represents the serialization 'frame'.

    Attributes:
        obj: The object that fails serialization.
        path: Tuple of variable names representing the traversal path.
        parent: The object that references the `obj`.
    """

    def __init__(self, obj: Any, path: tuple[str, ...], parent: Any):
        """Initialize FailureTuple.

        Args:
            obj: The object that fails serialization.
            path: Tuple of variable names representing the traversal path.
            parent: The object that references the object.
        """
        self.obj = obj
        self.path = path
        self.parent = parent

    def __repr__(self):
        formatted_path = [str(p) if p is not None else "unknown" for p in self.path]
        path_str = " -> ".join(formatted_path)
        var_name = formatted_path[-1] if formatted_path else "unknown"
        return f"FailTuple({var_name} [path={path_str}, obj={self.obj}, parent={self.parent}])"


def _inspect_func_serialization(
    base_obj, depth, parent, failure_set, printer, path, seen
):
    """Adds the first-found non-serializable element to the failure_set."""
    assert inspect.isfunction(base_obj)
    printer.print(f"Inspecting closure of '{base_obj.__qualname__}':")
    closure = inspect.getclosurevars(base_obj)
    found = False
    if closure.globals:
        printer.print(
            f"Detected {len(closure.globals)} global variables. "
            "Checking serializability..."
        )

        with printer.indent():
            for name, obj in closure.globals.items():
                serializable, _ = _inspect_serializability(
                    obj,
                    name=name,
                    depth=depth - 1,
                    parent=parent,
                    failure_set=failure_set,
                    printer=printer,
                    path=path,
                    seen=seen,
                )
                found = found or not serializable
                if found:
                    break

    if closure.nonlocals:
        printer.print(
            f"Detected {len(closure.nonlocals)} nonlocal variables. "
            "Checking serializability..."
        )
        with printer.indent():
            for name, obj in closure.nonlocals.items():
                serializable, _ = _inspect_serializability(
                    obj,
                    name=name,
                    depth=depth - 1,
                    parent=parent,
                    failure_set=failure_set,
                    printer=printer,
                    path=path,
                    seen=seen,
                )
                found = found or not serializable
                if found:
                    break
    if not found:
        obj_name = getattr(base_obj, "__qualname__", None) or repr(base_obj)
        printer.print(
            f"WARNING: Did not find non-serializable object in {obj_name}. "
            "This may be because the object is only non-serializable when "
            "combined with other objects, or because cloudpickle and the "
            "traversal disagree on which object causes the failure. "
            "Try calling `ray.util.inspect_serializability` directly on "
            "the suspected object, or simplify the closure to isolate the cause."
        )
    return found


def _safe_str(obj: Any) -> str:
    """Keep a broken string representation from hiding a serialization failure."""
    try:
        return str(obj)
    except Exception:
        if isinstance(obj, FailureTuple):
            path = " -> ".join(obj.path)
            return f"FailTuple(path={path}, obj=<{type(obj.obj).__name__}>)"
        return f"<{type(obj).__name__}>"


def _key_repr(key: Any) -> str:
    """Keep mapping paths readable even for long or unprintable keys."""
    try:
        text = repr(key)
    except Exception:
        return f"<{type(key).__name__}>"
    if len(text) > 80:
        text = text[:38] + "..." + text[-39:]
    return text


def _iter_container_elements(base_obj, seen):
    """Yield names and values for children that need a serialization check."""

    def should_inspect(obj):
        """Skip primitive values and references back to active ancestors."""
        return type(obj) not in _TRIVIALLY_SERIALIZABLE_TYPES and id(obj) not in seen

    try:
        if isinstance(base_obj, Mapping):
            for key, value in base_obj.items():
                if should_inspect(key):
                    yield f"key({_key_repr(key)})", key
                if should_inspect(value):
                    yield f"[{_key_repr(key)}]", value
        elif isinstance(base_obj, tuple) and hasattr(base_obj, "_fields"):
            for field, value in zip(base_obj._fields, base_obj):
                if should_inspect(value):
                    yield field, value
        elif isinstance(base_obj, Sequence) and not isinstance(
            base_obj, (str, bytes, bytearray, memoryview, range)
        ):
            for index, value in enumerate(base_obj):
                if should_inspect(value):
                    yield f"[{index}]", value
        elif isinstance(base_obj, AbstractSet):
            for index, value in enumerate(base_obj):
                if should_inspect(value):
                    yield f"{{{index}}}", value
    except Exception:
        # Custom containers may fail even after yielding some elements.
        # Fall back to inspecting attributes without masking the original error.
        return


def _is_serializable(obj: Any) -> bool:
    """Return True if cloudpickle can serialize obj without raising."""
    try:
        cp.dumps(obj)
        return True
    except Exception:
        return False


def _is_materialized_container(obj: Any) -> bool:
    """Return True for built-in in-memory containers safe to binary search."""
    return isinstance(obj, _MATERIALIZED_CONTAINER_TYPES)


def _find_first_unserializable(entries):
    """Locate the first unserializable (name, obj) entry using binary search."""
    if not entries or _is_serializable([obj for _, obj in entries]):
        return None
    lo, hi = 0, len(entries)
    while hi - lo > 1:
        mid = (lo + hi) // 2
        if _is_serializable([obj for _, obj in entries[lo:mid]]):
            lo = mid
        else:
            hi = mid
    return entries[lo]


def _inspect_container_serialization(base_obj, depth, failure_set, printer, path, seen):
    """Return True if a failing child was found inside a built-in container."""
    if not _is_materialized_container(base_obj):
        return False
    entries = list(_iter_container_elements(base_obj, seen))
    failing = _find_first_unserializable(entries)
    if failing is None:
        return False
    name, obj = failing
    with printer.indent():
        serializable, _ = _inspect_serializability(
            obj,
            name=name,
            depth=depth - 1,
            parent=base_obj,
            failure_set=failure_set,
            printer=printer,
            path=path,
            seen=seen,
        )
    return not serializable


def _inspect_generic_serialization(
    base_obj, depth, parent, failure_set, printer, path, seen
):
    """Adds the first-found non-serializable element to the failure_set."""
    assert not inspect.isfunction(base_obj)
    try:
        members = inspect.getmembers(base_obj)
    except Exception:
        # A descriptor such as a custom mapping's items property may raise.
        members = list(getattr(base_obj, "__dict__", {}).items())
    with printer.indent():
        for name, obj in members:
            if not inspect.isfunction(obj):
                continue
            serializable, _ = _inspect_serializability(
                obj,
                name=name,
                depth=depth - 1,
                parent=parent,
                failure_set=failure_set,
                printer=printer,
                path=path,
                seen=seen,
            )
            if not serializable:
                return True

    found = False
    with printer.indent():
        for name, obj in members:
            if inspect.isfunction(obj):
                continue
            if (
                (name.startswith("__") and name.endswith("__"))
                or name == "_abc_impl"
                or inspect.isbuiltin(obj)
            ):
                continue
            # Methods like items() would lead straight back to the container.
            if (
                inspect.ismethod(obj)
                and obj.__self__ is base_obj
                and isinstance(base_obj, (Mapping, Sequence, AbstractSet))
            ):
                continue
            serializable, _ = _inspect_serializability(
                obj,
                name=name,
                depth=depth - 1,
                parent=parent,
                failure_set=failure_set,
                printer=printer,
                path=path,
                seen=seen,
            )
            found = found or not serializable
            if found:
                break
    if not found:
        obj_name = (
            base_obj.__name__ if inspect.isclass(base_obj) else type(base_obj).__name__
        )
        printer.print(
            f"WARNING: Did not find non-serializable object in "
            f"{obj_name if inspect.isclass(base_obj) else f'{obj_name} instance'}. "
            "This may be because the object is only non-serializable when "
            "combined with other objects, or because cloudpickle and the "
            "traversal disagree. "
            "Try calling `ray.util.inspect_serializability` on individual "
            "attributes to isolate the cause."
        )
    return found


@DeveloperAPI
def inspect_serializability(
    base_obj: Any,
    name: Optional[str] = None,
    depth: int = 3,
    print_file: Optional[Any] = None,
) -> Tuple[bool, Set[FailureTuple]]:
    """Identifies what objects are preventing serialization.

    Traverses functions (closures), built-in and standard containers
    (mappings, sequences, sets, namedtuples), and object attributes while
    skipping references to active ancestors.

    Args:
        base_obj: Object to be serialized.
        name: Optional name of string.
        depth: Depth of the scope stack to walk through. Defaults to 3.
        print_file: file argument that will be passed to print().

    Returns:
        bool: True if serializable.
        set[FailureTuple]: Set of unserializable objects.

    .. versionadded:: 1.1.0

    """
    printer = _Printer(print_file)
    return _inspect_serializability(base_obj, name, depth, None, None, printer)


def _inspect_serializability(
    base_obj,
    name,
    depth,
    parent,
    failure_set,
    printer,
    path=(),
    seen: frozenset[int] = frozenset(),
) -> Tuple[bool, Set[FailureTuple]]:
    colorama.init()
    if id(base_obj) in seen:
        return True, failure_set

    top_level = False
    declaration = ""
    found = False
    if failure_set is None:
        top_level = True
        failure_set = set()
        declaration = f"Checking Serializability of {_safe_str(base_obj)}"
        printer.print("=" * min(len(declaration), 80))
        printer.print(declaration)
        printer.print("=" * min(len(declaration), 80))
    else:
        printer.print(f"Serializing '{name}' {_safe_str(base_obj)}...")
    failure_path = path + ((name,) if name is not None else ())
    try:
        cp.dumps(base_obj)
        return True, failure_set
    except Exception as e:
        printer.print(
            f"{colorama.Fore.RED}!!! FAIL{colorama.Fore.RESET} " f"serialization: {e}"
        )
        found = True
        try:
            if depth == 0:
                failure_set.add(FailureTuple(base_obj, failure_path, parent))
        except Exception:
            pass

    if depth <= 0:
        return False, failure_set

    # Only ancestors on this path are active. Siblings can share objects.
    seen = seen | {id(base_obj)}
    if inspect.isfunction(base_obj):
        _inspect_func_serialization(
            base_obj,
            depth=depth,
            parent=base_obj,
            failure_set=failure_set,
            printer=printer,
            path=failure_path,
            seen=seen,
        )
    elif not _inspect_container_serialization(
        base_obj, depth, failure_set, printer, failure_path, seen
    ):
        _inspect_generic_serialization(
            base_obj,
            depth=depth,
            parent=base_obj,
            failure_set=failure_set,
            printer=printer,
            path=failure_path,
            seen=seen,
        )

    if not failure_set:
        failure_set.add(FailureTuple(base_obj, failure_path, parent))

    if top_level:
        printer.print("=" * min(len(declaration), 80))
        if not failure_set:
            printer.print(
                "Nothing failed the inspect_serialization test, though "
                "serialization did not succeed."
            )
        else:
            fail_vars = (
                f"\n\n\t{colorama.Style.BRIGHT}"
                + "\n".join(_safe_str(k) for k in failure_set)
                + f"{colorama.Style.RESET_ALL}\n\n"
            )
            printer.print(
                f"Variable: {fail_vars}was found to be non-serializable. "
                "There may be multiple other undetected variables that were "
                "non-serializable. "
            )
            printer.print(
                "Consider either removing the "
                "instantiation/imports of these variables or moving the "
                "instantiation into the scope of the function/class. "
            )
        printer.print("=" * min(len(declaration), 80))
        printer.print(
            "Check https://docs.ray.io/en/master/ray-core/objects/serialization.html#troubleshooting for more information."  # noqa
        )
        printer.print(
            "If you have any suggestions on how to improve "
            "this error message, please reach out to the "
            "Ray developers on github.com/ray-project/ray/issues/"
        )
        printer.print("=" * min(len(declaration), 80))
    return not found, failure_set
