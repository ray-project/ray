from datetime import datetime

import numpy as np
import pandas as pd
import pyarrow as pa
import pytest

from ray.data._internal.planner.exchange.sort_task_spec import SortKey, SortTaskSpec
from ray.data.block import BlockAccessor, BlockColumnAccessor


def test_find_partitions_single_column_ascending():
    table = pa.table({"value": [1, 2, 2, 3, 5]})
    sort_key = SortKey(key=["value"], descending=[False])
    boundaries = [(0,), (2,), (4,), (6,)]
    partitions = BlockAccessor.for_block(table)._find_partitions_sorted(
        boundaries, sort_key
    )
    assert len(partitions) == 5
    assert partitions[0].to_pydict() == {"value": []}  # <0
    assert partitions[1].to_pydict() == {"value": [1]}  # [0,2)
    assert partitions[2].to_pydict() == {"value": [2, 2, 3]}  # [2,4)
    assert partitions[3].to_pydict() == {"value": [5]}  # [4,6)
    assert partitions[4].to_pydict() == {"value": []}  # >=6


def test_find_partitions_single_column_descending():
    table = pa.table({"value": [5, 3, 2, 2, 1]})
    sort_key = SortKey(key=["value"], descending=[True])
    boundaries = [(6,), (3,), (2,), (0,)]
    partitions = BlockAccessor.for_block(table)._find_partitions_sorted(
        boundaries, sort_key
    )
    assert len(partitions) == 5
    assert partitions[0].to_pydict() == {"value": []}  # >=6
    assert partitions[1].to_pydict() == {"value": [5, 3]}  # [3, 6)
    assert partitions[2].to_pydict() == {"value": [2, 2]}  # [2, 3)
    assert partitions[3].to_pydict() == {"value": [1]}  # [0, 2)
    assert partitions[4].to_pydict() == {"value": []}  # <0


def test_find_partitions_multi_column_ascending_first():
    table = pa.table({"col1": [1, 1, 1, 1, 1, 2, 2], "col2": [4, 3, 2.5, 2, 1, 2, 1]})
    sort_key = SortKey(key=["col1", "col2"], descending=[False, True])
    boundaries = [(1, 3), (1, 2), (2, 2), (2, 0)]
    partitions = BlockAccessor.for_block(table)._find_partitions_sorted(
        boundaries, sort_key
    )
    assert len(partitions) == 5
    assert partitions[0].to_pydict() == {"col1": [1], "col2": [4]}
    assert partitions[1].to_pydict() == {"col1": [1, 1], "col2": [3, 2.5]}
    assert partitions[2].to_pydict() == {"col1": [1, 1], "col2": [2, 1]}
    assert partitions[3].to_pydict() == {"col1": [2, 2], "col2": [2, 1]}
    assert partitions[4].to_pydict() == {"col1": [], "col2": []}


def test_find_partitions_multi_column_descending_first():
    table = pa.table({"col1": [2, 2, 1, 1, 1, 1, 1], "col2": [1, 2, 1, 2, 3, 4, 5]})
    sort_key = SortKey(key=["col1", "col2"], descending=[True, False])
    boundaries = [(2, 0), (2, 2), (1, 2), (1, 6)]
    partitions = BlockAccessor.for_block(table)._find_partitions_sorted(
        boundaries, sort_key
    )
    assert len(partitions) == 5
    assert partitions[0].to_pydict() == {"col1": [], "col2": []}
    assert partitions[1].to_pydict() == {"col1": [2, 2], "col2": [1, 2]}
    assert partitions[2].to_pydict() == {"col1": [1, 1], "col2": [1, 2]}
    assert partitions[3].to_pydict() == {"col1": [1, 1, 1], "col2": [3, 4, 5]}
    assert partitions[4].to_pydict() == {"col1": [], "col2": []}


@pytest.mark.parametrize("null", [None, np.nan])
def test_find_partitions_table_with_nulls(null):
    table = pa.table({"value": [1, 2, 3, null, null]})
    sort_key = SortKey(key=["value"], descending=[False])
    boundaries = [(2,), (4,)]

    partitions = BlockAccessor.for_block(table)._find_partitions_sorted(
        boundaries, sort_key
    )

    assert len(partitions) == 3
    assert partitions[0].to_pydict() == {"value": [1]}  # <2
    assert partitions[1].to_pydict() == {"value": [2, 3]}  # [2, 4)

    if null is None:
        assert partitions[2].to_pydict() == {"value": [null, null]}  # >=4
    else:
        # NOTE: NaNs couldn't be compared directly
        result = partitions[2].to_pydict()
        assert len(result["value"]) == 2 and all([np.isnan(v) for v in result["value"]])


@pytest.mark.parametrize("dtype", ["str", "datetime"])
def test_find_partitions_object_table_with_nulls(dtype):
    if dtype == "str":
        col = pa.array(["a", "b", "c", None, None])
    elif dtype == "datetime":
        col = pa.array(
            [
                datetime.fromordinal(1),
                datetime.fromordinal(2),
                datetime.fromordinal(3),
                None,
                None,
            ]
        )
    else:
        raise ValueError(f"Unexpected dtype={dtype}")

    table = pa.table({"value": col})

    sort_key = SortKey(key=["value"], descending=[False])

    ndarray = BlockColumnAccessor.for_column(col).to_numpy(zero_copy_only=False)

    # Compose boundaries
    boundaries = [(ndarray[1],), (None,)]

    partitions = BlockAccessor.for_block(table)._find_partitions_sorted(
        boundaries, sort_key
    )

    assert len(partitions) == 3
    assert (
        partitions[0]["value"].to_pylist() == col[0:1].to_pylist()
    )  # < second element
    assert partitions[1]["value"].to_pylist() == col[1:3].to_pylist()  # < None
    assert partitions[2]["value"].to_pylist() == col[3:].to_pylist()  # remaining


@pytest.mark.parametrize("null", [None, np.nan])
def test_find_partitions_null_boundary(null):
    table = pa.table({"value": [1, 2, 3]})
    sort_key = SortKey(key=["value"], descending=[False])
    boundaries = [(2,), (null,)]

    partitions = BlockAccessor.for_block(table)._find_partitions_sorted(
        boundaries, sort_key
    )

    assert len(partitions) == 3
    assert partitions[0].to_pydict() == {"value": [1]}  # <2
    assert partitions[1].to_pydict() == {"value": [2, 3]}  # < null (nulls go last)
    assert partitions[2].to_pydict() == {"value": []}


def test_find_partitions_duplicates():
    table = pa.table({"value": [2, 2, 2, 2, 2]})
    sort_key = SortKey(key=["value"], descending=[False])
    boundaries = [(1,), (2,), (3,)]
    partitions = BlockAccessor.for_block(table)._find_partitions_sorted(
        boundaries, sort_key
    )
    assert len(partitions) == 4
    assert partitions[0].to_pydict() == {"value": []}  # <1
    assert partitions[1].to_pydict() == {"value": []}  # [1,2)
    assert partitions[2].to_pydict() == {"value": [2, 2, 2, 2, 2]}  # [2,3)
    assert partitions[3].to_pydict() == {"value": []}  # >=3


def test_find_partitions_nulls_end_each_group_of_the_first_key():
    """With two keys, the second key's nulls end each group of the first key,
    not the block, so its null rows are found within the group."""
    table = pa.table(
        {
            "a": [1, 1, 1, 2, 2, 2],
            "b": pa.array([5, 6, None, 5, 6, None], pa.int64()),
        }
    )
    sort_key = SortKey(key=["a", "b"], descending=[False, False])

    partitions = BlockAccessor.for_block(table)._find_partitions_sorted(
        [(1, None), (2, 6)], sort_key
    )

    assert [p["b"].to_pylist() for p in partitions] == [[5, 6], [None, 5], [6, None]]


@pytest.mark.parametrize("descending", [False, True])
def test_find_partitions_large_ints_cut_the_same_with_nulls(descending):
    """float64 cannot tell these keys apart, so a block with a null must not
    fall back to it and be cut at different rows than a block without."""
    keys = [2**60 + i for i in range(8)]
    boundaries = [(2**60 + 3,), (2**60 + 6,)]
    expected = [keys[:3], keys[3:6]]
    if descending:
        keys, boundaries = keys[::-1], boundaries[::-1]
        expected = [keys[:2], keys[2:5]]
    sort_key = SortKey(key=["value"], descending=[descending])

    for values in (keys, keys + [None]):
        table = pa.table({"value": pa.array(values, pa.int64())})
        partitions = BlockAccessor.for_block(table)._find_partitions_sorted(
            boundaries, sort_key
        )
        assert [p["value"].to_pylist() for p in partitions[:2]] == expected
        assert partitions[2].num_rows == len(values) - sum(map(len, expected))


def test_get_boundaries_from_numeric_samples_with_mixed_directions():
    max_uint = 2**64 - 1
    samples = [
        pa.table(
            {"id": pa.array([0, max_uint], type=pa.uint64()), "score": [1.0, -0.0]}
        ),
        pa.table(
            {
                "id": pa.array([max_uint, max_uint, 0], type=pa.uint64()),
                "score": [0.0, -1.0, 0.0],
            }
        ),
    ]

    boundaries = SortTaskSpec.get_boundaries_from_samples(
        samples, SortKey(["id", "score"], descending=[True, False]), num_reducers=4
    )

    assert boundaries == [(max_uint, -0.0), (max_uint, 0.0), (0, 0.0)]
    assert np.signbit([score for _, score in boundaries]).tolist() == [
        True,
        False,
        False,
    ]


@pytest.mark.parametrize(
    "samples,sort_key,expected",
    [
        pytest.param(
            [pa.table({"score": [1.5, -2.5, 0.5, 4.5, 3.5, -1.5]})],
            SortKey("score", descending=True),
            [(3.5,), (1.5,), (0.5,)],
            id="arrow_descending_float",
        ),
        pytest.param(
            [pa.table({"flag": [False, True, False, True, False, True]})],
            SortKey("flag", descending=True),
            [(True,), (True,), (False,)],
            id="arrow_descending_bool",
        ),
        pytest.param(
            [
                pd.DataFrame({"score": [1.5, -2.5, 0.5]}),
                pd.DataFrame({"score": [4.5, 3.5, -1.5]}),
            ],
            SortKey("score", descending=True),
            [(3.5,), (1.5,), (0.5,)],
            id="pandas_descending_float",
        ),
    ],
)
def test_get_boundaries_from_numeric_samples(samples, sort_key, expected):
    assert (
        SortTaskSpec.get_boundaries_from_samples(samples, sort_key, num_reducers=4)
        == expected
    )


def test_get_boundaries_from_numeric_samples_with_null():
    samples = [pa.table({"score": [None, 1.0, 1.0, 2.0], "id": [3, 1, 2, 1]})]

    boundaries = SortTaskSpec.get_boundaries_from_samples(
        samples, SortKey(["score", "id"], descending=[True, True]), num_reducers=4
    )

    # Preserve the Python sort's NaN placement for descending sample keys.
    assert np.isnan(boundaries[0][0])
    assert boundaries[0][1] == 3
    assert boundaries[1:] == [(2.0, 1), (1.0, 2)]


@pytest.mark.parametrize(
    "samples,sort_key,expected",
    [
        pytest.param(
            [pa.table({"s": ["d", "a", "c", "b", "e", "f"]})],
            SortKey("s"),
            [("b",), ("c",), ("d",)],
            id="string_ascending",
        ),
        pytest.param(
            [pa.table({"s": ["d", "a", "c", "b", "e", "f"]})],
            SortKey("s", descending=True),
            [("e",), ("d",), ("c",)],
            id="string_descending",
        ),
        pytest.param(
            [pa.table({"b": pa.array([b"d", b"a", b"c", b"b", b"e", b"f"])})],
            SortKey("b"),
            [(b"b",), (b"c",), (b"d",)],
            id="binary_ascending",
        ),
        pytest.param(
            [
                pa.table(
                    {"a": ["x", "y", "x", "y", "x", "y"], "b": [1, 1, 2, 2, 3, 3]}
                )
            ],
            SortKey(["a", "b"], descending=[False, True]),
            [("x", 2), ("x", 1), ("y", 3)],
            id="mixed_string_int_directions",
        ),
        pytest.param(
            [
                pa.table(
                    {
                        "d": pa.array(
                            [
                                datetime(2021, 5, 3),
                                datetime(2020, 1, 1),
                                datetime(2022, 7, 7),
                                datetime(2021, 1, 1),
                                datetime(2023, 2, 2),
                                datetime(2024, 9, 9),
                            ],
                            pa.date32(),
                        )
                    }
                )
            ],
            SortKey("d"),
            [
                (np.datetime64("2021-01-01"),),
                (np.datetime64("2021-05-03"),),
                (np.datetime64("2022-07-07"),),
            ],
            id="date_ascending",
        ),
    ],
)
def test_get_boundaries_from_non_numeric_samples(samples, sort_key, expected):
    boundaries = SortTaskSpec.get_boundaries_from_samples(
        samples, sort_key, num_reducers=4
    )
    assert boundaries == expected


def test_get_boundaries_from_string_samples_with_null_keeps_fallback():
    # Samples with nulls take the legacy Python-sort fallback, which places null
    # keys first for descending sorts (as opposed to Arrow's null-last order).
    samples = [
        pa.table({"s": ["d", "a", None, "c", "b", None, "e", "f"]}),
    ]
    boundaries = SortTaskSpec.get_boundaries_from_samples(
        samples, SortKey("s", descending=True), num_reducers=4
    )
    assert boundaries == [(None,), ("e",), ("c",)]


def test_get_boundaries_from_dictionary_float_with_nan_keeps_fallback():
    # A dictionary-encoded float column has ``is_floating`` False on its column
    # type; NaN must be detected in the dictionary values so the sample still
    # takes the Python fallback (which sorts NaN as null, first for descending).
    samples = [
        pa.table(
            {
                "f": pa.array(
                    [1.0, 2.0, float("nan"), 3.0, 4.0, float("nan")],
                    type=pa.float64(),
                ).dictionary_encode()
            }
        )
    ]
    boundaries = SortTaskSpec.get_boundaries_from_samples(
        samples, SortKey("f", descending=True), num_reducers=4
    )
    assert np.isnan(boundaries[0][0])
    assert boundaries[1:] == [(4.0,), (3.0,)]



if __name__ == "__main__":
    import sys

    sys.exit(pytest.main(["-v", __file__]))
