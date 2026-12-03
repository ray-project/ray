"""Utilities for nested structures (lists, tuples, dicts) of arbitrary leaves.

This module offers the subset of the ``dm_tree`` API that RLlib uses,
implemented on top of ``optree``. Import it in place of ``dm_tree``:

.. testcode::

    from ray.rllib.utils import tree

    tree.map_structure(lambda x: x * 2, {"a": 1, "b": (2, 3)})

The functions follow ``dm_tree``'s behavior:

- ``None`` is a leaf, not an empty container.
- A ``dict``, including a ``collections.OrderedDict``, is visited in sorted
  key order.
- The functions that take several structures raise if the structures differ.

Known difference from ``dm_tree``:

- Only ``list``, ``tuple``, ``dict``, ``OrderedDict``, ``defaultdict``,
  ``deque``, namedtuples and the classes registered with
  :func:`register_mapping_class` are containers. Any other subclass of these
  types, and any other ``Mapping`` or ``Sequence``, is a leaf.
"""

import collections
import functools
from typing import Any, Callable, List, Optional, Tuple, Type

import optree

from ray.rllib.utils.annotations import DeveloperAPI

__all__ = [
    "MAP_TO_NONE",
    "assert_same_structure",
    "flatten",
    "flatten_with_path",
    "is_nested",
    "map_structure",
    "map_structure_up_to",
    "map_structure_with_path",
    "register_mapping_class",
    "traverse",
    "unflatten_as",
]

# The optree namespace that holds RLlib's own container classes, so that
# registering them doesn't change how other libraries see these classes.
_NAMESPACE = "rllib"
# The same classes again, read with ``__getitem__`` instead of
# ``dict.__getitem__``. See :func:`register_mapping_class`.
_GETITEM_NAMESPACE = "rllib.getitem"


_BUILTIN_DICTS = (dict, collections.OrderedDict, collections.defaultdict)


class _MapToNone:
    """The type of the :data:`MAP_TO_NONE` sentinel."""

    def __repr__(self) -> str:
        return "ray.rllib.utils.tree.MAP_TO_NONE"


#: Return this from the function passed to :func:`traverse` to replace a
#: subtree with ``None``. Returning ``None`` itself means "no change".
MAP_TO_NONE = _MapToNone()


@DeveloperAPI
def register_mapping_class(cls: Type) -> Type:
    """Registers a ``dict`` subclass as a container, like ``dm_tree`` sees it.

    The class is visited in sorted key order and rebuilt, with its original key
    order, by calling ``cls`` with an iterable of ``(key, value)`` pairs.

    As in ``dm_tree``, :func:`flatten`, :func:`map_structure` and
    :func:`unflatten_as` read the values straight from the underlying ``dict``,
    without calling the class's ``__getitem__``. The other functions call
    ``__getitem__``.

    Args:
        cls: The ``dict`` subclass to register.

    Returns:
        ``cls``, so this function can be used as a class decorator.
    """

    def flatten_raw(mapping):
        keys = sorted(mapping)
        values = [dict.__getitem__(mapping, k) for k in keys]
        return values, (list(mapping), keys), keys

    def flatten_getitem(mapping):
        keys = sorted(mapping)
        return [mapping[k] for k in keys], (list(mapping), keys), keys

    def unflatten_func(metadata, children):
        original_keys, sorted_keys = metadata
        values = dict(zip(sorted_keys, children))
        return cls((k, values[k]) for k in original_keys)

    optree.register_pytree_node(cls, flatten_raw, unflatten_func, namespace=_NAMESPACE)
    optree.register_pytree_node(
        cls, flatten_getitem, unflatten_func, namespace=_GETITEM_NAMESPACE
    )
    return cls


@functools.lru_cache(maxsize=4096)
def _leaf_order(spec: optree.PyTreeSpec) -> Optional[Tuple[int, ...]]:
    """The positions of ``spec``'s leaves in ``dm_tree``'s order, if it differs.

    optree visits an ``OrderedDict`` in insertion order, and doesn't allow
    registering the class again, but ``dm_tree`` sorts its keys. Without the
    same order here, leaves flattened from a ``dict`` would land under the
    wrong keys when packed into an ``OrderedDict`` with the same keys.

    Args:
        spec: The structure, as optree describes it.

    Returns:
        For each leaf in ``dm_tree``'s order, its index in optree's order, or
        None if the two orders are the same.
    """
    reordered = False

    def walk(node, offset):
        nonlocal reordered
        if node.is_leaf():
            return [offset]
        parts = []
        for child in node.children():
            parts.append(walk(child, offset))
            offset += child.num_leaves
        if node.type is collections.OrderedDict:
            entries = node.entries()
            try:
                by_key = sorted(range(len(entries)), key=entries.__getitem__)
            except TypeError:
                # Keys that can't be compared: keep the insertion order.
                by_key = list(range(len(entries)))
            if by_key != list(range(len(entries))):
                reordered = True
                parts = [parts[i] for i in by_key]
        return [index for part in parts for index in part]

    order = walk(spec, 0)
    return tuple(order) if reordered else None


def _flatten(structure: Any, namespace: str) -> Tuple[List[Any], optree.PyTreeSpec]:
    leaves, spec = optree.tree_flatten(
        structure, none_is_leaf=True, namespace=namespace
    )
    order = _leaf_order(spec)
    if order is not None:
        leaves = [leaves[i] for i in order]
    return leaves, spec


@DeveloperAPI
def is_nested(structure: Any) -> bool:
    """Returns whether ``structure`` is a container, not a leaf."""
    return not optree.tree_is_leaf(structure, none_is_leaf=True, namespace=_NAMESPACE)


@DeveloperAPI
def flatten(structure: Any) -> List[Any]:
    """Returns the leaves of ``structure`` as a flat list.

    Args:
        structure: The nested structure. A leaf gives a one-element list.

    Returns:
        The leaves, in a deterministic order (dicts in sorted key order).
    """
    return _flatten(structure, _NAMESPACE)[0]


def _path(accessor) -> Tuple:
    """A ``dm_tree`` path: namedtuple fields by name, all else by key or index."""
    return tuple(getattr(entry, "field", entry.entry) for entry in accessor)


@DeveloperAPI
def flatten_with_path(structure: Any) -> List[Tuple[Tuple, Any]]:
    """Returns ``(path, leaf)`` pairs for every leaf of ``structure``.

    Args:
        structure: The nested structure.

    Returns:
        One pair per leaf, in the order of :func:`flatten`. A path is the
        tuple of keys, indices and namedtuple field names that lead to the
        leaf.
    """
    accessors, leaves, spec = optree.tree_flatten_with_accessor(
        structure, none_is_leaf=True, namespace=_GETITEM_NAMESPACE
    )
    pairs = [(_path(accessor), leaf) for accessor, leaf in zip(accessors, leaves)]
    order = _leaf_order(spec)
    if order is not None:
        pairs = [pairs[i] for i in order]
    return pairs


@DeveloperAPI
def unflatten_as(structure: Any, flat_sequence: Any) -> Any:
    """Packs ``flat_sequence`` into the shape of ``structure``.

    Args:
        structure: The nested structure to copy the shape of.
        flat_sequence: The leaves, in the order of :func:`flatten`.

    Returns:
        A structure shaped like ``structure`` holding ``flat_sequence``'s
        items.

    Raises:
        ValueError: If the number of items doesn't match the number of leaves.
    """
    spec = optree.tree_structure(structure, none_is_leaf=True, namespace=_NAMESPACE)
    flat_sequence = list(flat_sequence)
    if len(flat_sequence) != spec.num_leaves:
        raise ValueError(
            f"Could not pack sequence: the structure has {spec.num_leaves} "
            f"leaves, but flat_sequence has {len(flat_sequence)} items. "
            f"Structure: {structure}, flat_sequence: {flat_sequence}."
        )
    order = _leaf_order(spec)
    if order is not None:
        leaves = [None] * len(order)
        for item, index in zip(flat_sequence, order):
            leaves[index] = item
        flat_sequence = leaves
    return spec.unflatten(flat_sequence)


class _Leaves:
    """One leaf from each structure; opaque to optree, unlike a tuple."""

    __slots__ = ("items",)

    def __init__(self, items: Tuple):
        self.items = items


def _children(structure: Any) -> Tuple[List[Any], Tuple]:
    children, _, entries, _ = optree.tree_flatten_one_level(
        structure, none_is_leaf=True, namespace=_NAMESPACE
    )
    return children, entries


def _check_same_structure(a: Any, b: Any, check_types: bool) -> None:
    """Raises as ``dm_tree`` does if ``a`` and ``b`` differ in structure.

    Dicts of different classes with the same keys always match. If
    ``check_types`` is False, containers only need the same number of children.
    """
    a_nested, b_nested = is_nested(a), is_nested(b)
    if a_nested != b_nested:
        raise ValueError(
            "The two structures don't have the same nested structure: "
            f"{a!r} vs. {b!r}."
        )
    if not a_nested:
        return
    a_children, a_entries = _children(a)
    b_children, b_entries = _children(b)
    if check_types:
        a_is_mapping, b_is_mapping = isinstance(a, dict), isinstance(b, dict)
        if a_is_mapping != b_is_mapping or (
            not a_is_mapping and type(a) is not type(b)
        ):
            raise TypeError(
                "The two structures don't have the same sequence type: "
                f"{type(a)} vs. {type(b)}."
            )
        if a_is_mapping and a_entries != b_entries:
            raise ValueError(
                f"The two structures don't have the same keys: {a!r} vs. {b!r}."
            )
    if len(a_children) != len(b_children):
        raise ValueError(
            "The two structures don't have the same nested structure: "
            f"{a!r} vs. {b!r}."
        )
    for a_child, b_child in zip(a_children, b_children):
        _check_same_structure(a_child, b_child, check_types)


@DeveloperAPI
def assert_same_structure(a: Any, b: Any, check_types: bool = True) -> None:
    """Raises if ``a`` and ``b`` don't have the same nested structure.

    Args:
        a: A nested structure.
        b: Another nested structure.
        check_types: Whether sequences must be of the same class, and
            dicts have the same keys. Dicts of different classes always
            match. If False, containers only need the same number of
            children.

    Raises:
        ValueError: If the structures differ.
        TypeError: If ``check_types`` is True and sequence classes differ.
    """
    _check_same_structure(a, b, check_types)


def _map(func: Callable, structures: Tuple, check_types: bool, with_path: bool) -> Any:
    if not callable(func):
        raise TypeError(f"func must be callable, got: {func}")
    if not structures:
        raise ValueError("Must provide at least one structure")
    first, others = structures[0], structures[1:]
    namespace = _GETITEM_NAMESPACE if with_path else _NAMESPACE

    if not others:
        if not with_path:
            return optree.tree_map(func, first, none_is_leaf=True, namespace=_NAMESPACE)
    elif check_types:
        # Fast path: optree checks the other structures against the first one
        # as it goes, but only down to the first one's leaves.
        def checked(*leaves):
            for leaf in leaves[1:]:
                if is_nested(leaf):
                    raise ValueError("deeper structure")
            return _Leaves(leaves)

        try:
            zipped = optree.tree_map(
                checked, *structures, none_is_leaf=True, namespace=namespace
            )
        except (ValueError, TypeError):
            zipped = None
        if zipped is not None:
            # func runs in a second pass, so that an error it raises isn't
            # taken for a structure mismatch.
            if with_path:
                return map_structure_with_path(
                    lambda path, leaves: func(path, *leaves.items), zipped
                )
            return optree.tree_map(
                lambda leaves: func(*leaves.items),
                zipped,
                none_is_leaf=True,
                namespace=_NAMESPACE,
            )

    # Slow path: the structures differ in a way optree rejects. Raise as
    # dm_tree does, or map them if dm_tree accepts the difference.
    for other in others:
        _check_same_structure(first, other, check_types)
    flats = [_flatten(s, namespace)[0] for s in structures]
    if with_path:
        paths = [path for path, _ in flatten_with_path(first)]
        results = [func(path, *leaves) for path, *leaves in zip(paths, *flats)]
    else:
        results = [func(*leaves) for leaves in zip(*flats)]
    return unflatten_as(first, results)


@DeveloperAPI
def map_structure(func: Callable, *structures: Any, check_types: bool = True) -> Any:
    """Applies ``func`` to the leaves of one or several structures.

    Args:
        func: Called with one leaf from each structure.
        *structures: Nested structures of the same shape.
        check_types: Whether sequences must be of the same class, and
            dicts have the same keys. Dicts of different classes always
            match. If False, containers only need the same number of
            children.

    Returns:
        A structure shaped like the first one, holding ``func``'s results.

    Raises:
        ValueError: If the structures differ.
        TypeError: If ``func`` isn't callable, or if ``check_types`` is True
            and sequence classes differ.
    """
    return _map(func, structures, check_types, with_path=False)


@DeveloperAPI
def map_structure_with_path(
    func: Callable, *structures: Any, check_types: bool = True
) -> Any:
    """Like :func:`map_structure`, but ``func`` also gets the leaf's path.

    Args:
        func: Called with ``(path, *leaves)``; see :func:`flatten_with_path`.
        *structures: Nested structures of the same shape.
        check_types: Whether sequences must be of the same class too.

    Returns:
        A structure shaped like the first one, holding ``func``'s results.
    """
    return _map(func, structures, check_types, with_path=True)


@DeveloperAPI
def map_structure_up_to(
    shallow_structure: Any, func: Callable, *structures: Any
) -> Any:
    """Applies ``func`` to ``structures``, descending only as far as
    ``shallow_structure`` does.

    Args:
        shallow_structure: Gives the depth to descend to. Whatever sits in
            ``structures`` where it has a leaf is passed to ``func`` whole.
        func: Called with one (possibly nested) item from each structure.
        *structures: Structures at least as deep as ``shallow_structure``.

    Returns:
        A structure shaped like ``shallow_structure``.
    """
    if not callable(func):
        raise TypeError(f"func must be callable, got: {func}")
    if not structures:
        raise ValueError("Must provide at least one structure")
    return optree.tree_map(
        lambda _, *args: func(*args),
        shallow_structure,
        *structures,
        none_is_leaf=True,
        namespace=_GETITEM_NAMESPACE,
    )


@DeveloperAPI
def traverse(fn: Callable, structure: Any, top_down: bool = True) -> Any:
    """Visits every subtree of ``structure``, optionally replacing some.

    Args:
        fn: Called with each subtree, leaves included. Return ``None`` to keep
            the subtree, :data:`MAP_TO_NONE` to replace it with ``None``, or
            any other value to replace it with that value.
        structure: The nested structure.
        top_down: If True, visit a subtree before its children, and don't
            descend into a subtree that ``fn`` replaced. If False, visit the
            children first and pass ``fn`` the rebuilt subtree.

    Returns:
        The structure, with the replacements made.
    """

    def result_of(subtree):
        result = fn(subtree)
        if result is None:
            return subtree, False
        return (None if result is MAP_TO_NONE else result), True

    def visit(subtree):
        if top_down:
            subtree, replaced = result_of(subtree)
            if replaced:
                return subtree
        if is_nested(subtree):
            children, metadata, entries, unflatten = optree.tree_flatten_one_level(
                subtree, none_is_leaf=True, namespace=_GETITEM_NAMESPACE
            )
            children = [visit(child) for child in children]
            if type(subtree) in _BUILTIN_DICTS:
                # optree rebuilds these in sorted key order; keep the original.
                values = dict(zip(entries, children))
                rebuilt = subtree.copy()
                rebuilt.update((key, values[key]) for key in subtree)
                subtree = rebuilt
            else:
                subtree = unflatten(metadata, children)
        if top_down:
            return subtree
        return result_of(subtree)[0]

    return visit(structure)
