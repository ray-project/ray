import collections

import numpy as np
import pytest

from ray.rllib.policy.sample_batch import SampleBatch
from ray.rllib.utils import tree

Point = collections.namedtuple("Point", ["x", "y"])

NESTED = {"b": 1, "a": {"d": None, "c": (2, [3])}}


@pytest.mark.parametrize(
    "structure, leaves",
    [
        (1, [1]),
        (None, [None]),
        ("text", ["text"]),
        ([], []),
        ({}, []),
        ([1, (2, [3])], [1, 2, 3]),
        # A dict is visited in sorted key order, and None is a leaf.
        (NESTED, [2, 3, None, 1]),
        (Point(1, {"z": 2}), [1, 2]),
        (collections.defaultdict(list, b=1, a=2), [2, 1]),
        (collections.deque([1, [2]]), [1, 2]),
        # A registered dict subclass is a container.
        (SampleBatch({"obs": 1, "actions": 2}), [2, 1]),
    ],
)
def test_flatten_and_unflatten_as(structure, leaves):
    assert tree.flatten(structure) == leaves
    assert tree.is_nested(structure) == isinstance(
        structure, (list, tuple, dict, collections.deque)
    )
    rebuilt = tree.unflatten_as(structure, leaves)
    assert rebuilt == structure
    assert type(rebuilt) is type(structure)


def test_an_array_is_a_leaf():
    array = np.arange(3)
    assert tree.flatten({"a": array})[0] is array


def test_unflatten_as_rejects_the_wrong_number_of_leaves():
    with pytest.raises(ValueError, match="2 leaves"):
        tree.unflatten_as([1, 2], [1, 2, 3])


def test_flatten_with_path_names_namedtuple_fields():
    structure = {"p": Point(1, [2]), "q": 3}
    assert tree.flatten_with_path(structure) == [
        (("p", "x"), 1),
        (("p", "y", 0), 2),
        (("q",), 3),
    ]


def test_map_structure_keeps_types_and_key_order():
    result = tree.map_structure(lambda x: x, NESTED)
    assert result == NESTED
    assert list(result) == ["b", "a"]
    batch = tree.map_structure(lambda x: x * 2, SampleBatch({"obs": 1, "actions": 2}))
    assert isinstance(batch, SampleBatch)
    assert dict(batch) == {"obs": 2, "actions": 4}
    assert tree.map_structure(lambda x: x + 1, Point(1, 2)) == Point(2, 3)


def test_map_structure_over_several_structures():
    assert tree.map_structure(
        lambda x, y, z: x + y + z, [1, {"a": 2}], [10, {"a": 20}], [100, {"a": 200}]
    ) == [111, {"a": 222}]
    # A leaf that is itself a tuple reaches func whole.
    assert tree.map_structure(lambda x, y: (x, y), [1], [2]) == [(1, 2)]
    # Dicts of different classes with the same keys match.
    result = tree.map_structure(lambda x, y: x + y, {"obs": 1}, SampleBatch({"obs": 2}))
    assert result == {"obs": 3} and type(result) is dict


@pytest.mark.parametrize(
    "a, b, error",
    [
        ({"a": 1}, {"a": 1, "b": 2}, ValueError),
        ({"a": 1}, {"b": 1}, ValueError),
        ([1, [2]], [1, 2], ValueError),
        ([1, 2], [1, [2]], ValueError),
        ([1, 2], [1, 2, 3], ValueError),
        (1, [1], ValueError),
        ([1, 2], (1, 2), TypeError),
        (Point(1, 2), (1, 2), TypeError),
        ({"a": 1}, [1], TypeError),
    ],
)
def test_structures_that_differ_are_rejected(a, b, error):
    with pytest.raises(error):
        tree.map_structure(lambda x, y: x, a, b)
    with pytest.raises(error):
        tree.map_structure_with_path(lambda path, x, y: x, a, b)
    with pytest.raises(error):
        tree.assert_same_structure(a, b)


def test_check_types_false_only_compares_shape():
    assert tree.map_structure(
        lambda x, y: x + y, [1, 2], (10, 20), check_types=False
    ) == [11, 22]
    tree.assert_same_structure([1, 2], (1, 2), check_types=False)
    with pytest.raises(ValueError):
        tree.assert_same_structure([1, [2]], [1, 2], check_types=False)


def test_an_error_in_func_is_not_taken_for_a_mismatch():
    def fail(x, y):
        raise ValueError("from func")

    with pytest.raises(ValueError, match="from func"):
        tree.map_structure(fail, [1], [2])


def test_map_structure_with_path():
    assert tree.map_structure_with_path(
        lambda path, x, y: (path, x + y), {"b": [1], "a": 2}, {"b": [10], "a": 20}
    ) == {"b": [(("b", 0), 11)], "a": (("a",), 22)}


def test_map_structure_up_to():
    assert tree.map_structure_up_to(
        {"a": 1, "b": 2}, lambda x: x, {"a": [1, 2], "b": (3,)}
    ) == {"a": [1, 2], "b": (3,)}
    assert tree.map_structure_up_to(
        [1, 2], lambda x, y: (x, y), [[1], 2], [[3], 4]
    ) == [([1], [3]), (2, 4)]


@pytest.mark.parametrize("top_down", [True, False])
def test_traverse_visits_every_subtree(top_down):
    visited = []
    result = tree.traverse(visited.append, NESTED, top_down=top_down)
    assert result == NESTED and list(result) == ["b", "a"]
    expected = [NESTED, NESTED["a"], (2, [3]), 2, [3], 3, None, 1]
    if not top_down:
        expected = [2, 3, [3], (2, [3]), None, NESTED["a"], 1, NESTED]
    assert visited == expected


def test_traverse_replaces_subtrees():
    def replace(subtree):
        if isinstance(subtree, list):
            return "list"
        if subtree == 2:
            return tree.MAP_TO_NONE
        return None

    for top_down in (True, False):
        assert tree.traverse(replace, NESTED, top_down=top_down) == {
            "b": 1,
            "a": {"d": None, "c": (None, "list")},
        }
    # Top-down, a replaced subtree is not descended into.
    visited = []
    tree.traverse(lambda x: visited.append(x) or "stop", [1, 2])
    assert visited == [[1, 2]]


def test_register_mapping_class():
    class Unregistered(dict):
        pass

    assert not tree.is_nested(Unregistered(a=1))

    @tree.register_mapping_class
    class Registered(dict):
        pass

    mapped = tree.map_structure(str, Registered(b=1, a=2))
    assert type(mapped) is Registered
    assert list(mapped.items()) == [("b", "1"), ("a", "2")]
    assert tree.flatten(Registered(b=1, a=2)) == [2, 1]


def test_a_registered_class_getitem_is_bypassed_as_in_dm_tree():
    # SampleBatch.__getitem__ converts values and records the access, and
    # dm_tree only went through it in the functions listed last here.
    @tree.register_mapping_class
    class Intercepting(dict):
        def __getitem__(self, key):
            return "intercepted"

    batch = Intercepting(b=1, a=2)
    assert tree.flatten(batch) == [2, 1]
    assert (
        dict.items(tree.map_structure(lambda x: x, batch)) == {"b": 1, "a": 2}.items()
    )
    assert (
        dict.items(tree.map_structure(lambda x, y: x + y, batch, batch))
        == {
            "b": 2,
            "a": 4,
        }.items()
    )
    assert (
        dict.items(tree.map_structure(lambda x: x, {"z": batch})["z"])
        == {
            "b": 1,
            "a": 2,
        }.items()
    )

    intercepted = {"b": "intercepted", "a": "intercepted"}.items()
    assert tree.flatten_with_path(batch) == [
        (("a",), "intercepted"),
        (("b",), "intercepted"),
    ]
    assert (
        dict.items(tree.map_structure_with_path(lambda _, x: x, batch)) == intercepted
    )
    assert (
        dict.items(tree.map_structure_up_to(batch, lambda x: x, batch)) == intercepted
    )
    assert dict.items(tree.traverse(lambda x: None, batch)) == intercepted


def test_an_ordered_dict_is_visited_in_sorted_key_order():
    # As in dm_tree. optree itself uses the insertion order.
    ordered = collections.OrderedDict(b=1, a=2)
    assert tree.flatten(ordered) == [2, 1]
    assert tree.flatten_with_path(ordered) == [(("a",), 2), (("b",), 1)]
    assert tree.flatten({"x": [ordered, 3]}) == [2, 1, 3]

    packed = tree.unflatten_as(ordered, [7, 8])
    assert list(packed.items()) == [("b", 8), ("a", 7)]
    # Leaves from a dict land under the same keys of an OrderedDict.
    weights = {"a": "A", "b": "B"}
    assert tree.unflatten_as(ordered, tree.flatten(weights)) == weights

    mapped = tree.map_structure(lambda x, y: (x, y), ordered, weights)
    assert list(mapped.items()) == [("b", (1, "B")), ("a", (2, "A"))]


if __name__ == "__main__":
    import sys

    sys.exit(pytest.main(["-v", __file__]))
