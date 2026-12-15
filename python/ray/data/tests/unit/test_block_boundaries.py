import datetime
from decimal import Decimal

import numpy as np
import pandas as pd
import pyarrow as pa
import pytest

from ray.data._internal.arrow_block import ArrowBlockAccessor
from ray.data._internal.pandas_block import PandasBlockAccessor
from ray.data.block import _get_group_boundaries_sorted_numpy


def test_groupby_map_groups_get_block_boundaries():
    """Test for cases with Nan or None"""
    indices = _get_group_boundaries_sorted_numpy(
        [
            np.array([1, 1, 2, 2, 3, 3]),
            np.array([1, 1, 2, 2, 3, 4]),
        ]
    )

    assert list(indices) == [0, 2, 4, 5, 6]

    indices = _get_group_boundaries_sorted_numpy(
        [
            np.array([1, 1, 2, 2, 3, 3]),
            np.array(["a", "b", "a", "a", "b", "b"]),
        ]
    )

    assert list(indices) == [0, 1, 2, 4, 6]

    indices = _get_group_boundaries_sorted_numpy([np.array([1, 1, 2, 2, 3, 3])])

    assert list(indices) == [0, 2, 4, 6]


def test_groupby_map_groups_get_block_boundaries_with_nan():
    """Test for cases with Nan or None. Since the arrays are sorted
    in the groupby, they are located at the end. Also, nans/None are
    treated as the same group.
    """

    indices = _get_group_boundaries_sorted_numpy(
        [
            np.array([1, 1, 2, 2, 3, np.nan, np.nan]),
            np.array([1, 1, 2, 2, 3, 4, np.nan]),
        ]
    )

    assert list(indices) == [0, 2, 4, 5, 6, 7]

    indices = _get_group_boundaries_sorted_numpy(
        [
            np.array([1, 1, 2, 2, 3, 3, np.nan]),
            np.array(["a", "b", "a", "a", "b", "b", None]),
        ]
    )

    assert list(indices) == [0, 1, 2, 4, 6, 7]

    indices = _get_group_boundaries_sorted_numpy(
        [
            np.array([1, 1, 2, 2, 3, 3, 4]),
            np.array(["a", "b", "a", "a", "b", "b", None]),
        ]
    )

    assert list(indices) == [0, 1, 2, 4, 6, 7]


def test_numpy_group_boundaries_special_values():
    def np_b(*cols):
        return list(_get_group_boundaries_sorted_numpy(list(cols)))

    assert np_b(np.array([-np.inf, np.inf, np.nan, np.nan])) == [0, 1, 2, 4]
    vals = [-np.inf, -np.inf, -0.0, 0.0, -0.0, 1.0, np.inf, np.nan, np.nan]
    assert np_b(np.array(vals)) == [0, 2, 5, 6, 7, 9]
    k1, k2 = np.array([1, 1, 2, 2]), np.array([np.nan, np.nan, 1.0, 2.0])
    assert np_b(k1, k2) == [0, 2, 3, 4]
    c = np.array([-np.inf, -0.0, 0.0, np.inf, np.nan, 1j * np.nan], dtype=np.complex128)
    assert np_b(c) == [0, 1, 3, 4, 6]
    dt = np.array(["2024-01-01", "2024-01-01", "NaT", "NaT"], dtype="datetime64[ns]")
    assert np_b(dt) == [0, 2, 4]
    assert np_b(np.array([1, 1, "NaT", "NaT"], dtype="timedelta64[ns]")) == [0, 2, 4]
    assert np_b(np.array([], dtype=float)) == []
    assert np_b(np.array([np.nan])) == [0, 1]


def test_pandas_group_boundaries_missing_values():
    def pd_b(series):
        acc = PandasBlockAccessor(pd.DataFrame({"k": series}))
        return list(acc._get_group_boundaries_sorted(["k"]))

    s_f = pd.Series([-np.inf, -0.0, 0.0, np.inf, np.nan, np.nan])
    assert pd_b(s_f) == [0, 1, 3, 4, 6]
    dec = [Decimal("1"), Decimal("1"), Decimal("NaN"), Decimal("-NaN")]
    tz = pd.to_datetime(["2024-01-01", "2024-01-01", pd.NaT, pd.NaT], utc=True)
    for s in [
        pd.Series(["a", "a", None, None], dtype=object),
        pd.Series(["a", "a", np.nan, np.nan], dtype=object),
        pd.Series(["a", "a", None, None], dtype="str"),
        pd.Series([1, 1, pd.NA, pd.NA], dtype="Int64"),
        pd.Series([True, True, pd.NA, pd.NA], dtype="boolean"),
        pd.Series(["a", "a", pd.NA, pd.NA], dtype="string"),
        pd.Series(["a", "a", pd.NA, pd.NA], dtype="string[pyarrow]"),
        pd.Series(pd.Categorical(["a", "a", None, None])),
        pd.Series(dec, dtype=object),
        pd.Series(tz),
    ]:
        assert pd_b(s) == [0, 2, 4]
    assert pd_b(pd.Series([pd.NA, pd.NA], dtype="boolean")) == [0, 2]
    s_t = pd.Series([(1, 2), (1, 2), (1, 3), None, None], dtype=object)
    assert pd_b(s_t) == [0, 2, 3, 5]


@pytest.mark.parametrize(
    "column,expected",
    [
        # fixed-width numeric
        (pa.array([1, 1, 2, 2, 3]), [0, 2, 4, 5]),
        (pa.array([1, 2, 3]), [0, 1, 2, 3]),
        (pa.array([7, 7, 7]), [0, 3]),
        # nulls sort last and form one group
        (pa.array([1, 1, None, None]), [0, 2, 4]),
        # NaN and null are distinct groups
        (pa.array([1.0, float("nan"), float("nan"), None]), [0, 1, 3, 4]),
        # variable-width
        (pa.array(["a", "a", "b", "c", "c"]), [0, 2, 3, 5]),
        (pa.array([b"a", b"a", b"b"]), [0, 2, 3]),
        (pa.array([False, True, True]), [0, 1, 3]),
    ],
)
def test_arrow_group_boundaries(column, expected):
    table = pa.table({"k": column})
    acc = ArrowBlockAccessor(table)
    assert list(acc._get_group_boundaries_sorted(["k"])) == expected


def test_arrow_group_boundaries_special_types_and_chunks():
    def arrow_b(col):
        return list(
            ArrowBlockAccessor(pa.table({"k": col}))._get_group_boundaries_sorted(["k"])
        )

    fvals = [-np.inf, -0.0, 0.0, -0.0, 1.0, np.inf, np.nan, np.nan, None, None]
    assert arrow_b(pa.array(fvals, type=pa.float64())) == [0, 1, 4, 5, 6, 8, 10]
    assert arrow_b(pa.array(fvals, type=pa.float32())) == [0, 1, 4, 5, 6, 8, 10]
    f16 = np.array([-np.inf, -0.0, 0.0, np.inf, np.nan, np.nan], dtype=np.float16)
    assert arrow_b(pa.array(f16, type=pa.float16())) == [0, 1, 3, 4, 6]
    lstr = pa.array(["a", "a", "b", None, None], type=pa.large_string())
    assert arrow_b(lstr) == [0, 2, 3, 5]
    t0, t1 = datetime.datetime(2024, 1, 1), datetime.datetime(2024, 1, 2)
    assert arrow_b(pa.array([t0, t0, t1, None], type=pa.timestamp("us"))) == [
        0,
        2,
        3,
        4,
    ]
    dvals = [Decimal("100"), Decimal("100"), Decimal("200"), None]
    for dt in (
        pa.decimal32(5, -2),
        pa.decimal64(5, -2),
        pa.decimal128(5, -2),
        pa.decimal256(5, -2),
        pa.decimal128(10, 2),
    ):
        assert arrow_b(pa.array(dvals, type=dt)) == [0, 2, 3, 4]
    dneg = pa.array(dvals, type=pa.decimal128(5, -2)).dictionary_encode()
    assert arrow_b(dneg) == [0, 2, 3, 4]
    d1 = pa.array(["a", "b"]).dictionary_encode()
    d2 = pa.array(["b", "c"]).dictionary_encode()
    assert arrow_b(pa.chunked_array([d1, d2])) == [0, 1, 3, 4]
    df64 = pa.array([-0.0, 0.0, np.nan, np.nan, None]).dictionary_encode()
    assert arrow_b(df64) == [0, 2, 4, 5]
    df16 = pa.DictionaryArray.from_arrays(
        pa.array([0, 1, 2, 2, None], type=pa.int32()),
        pa.array(np.array([-0.0, 0.0, np.nan], dtype=np.float16), type=pa.float16()),
    )
    assert arrow_b(df16) == [0, 2, 4, 5]
    dnull = pa.DictionaryArray.from_arrays(
        pa.array([0, 0, 1, 1], type=pa.int32()), pa.array(["a", None])
    )
    assert arrow_b(dnull) == [0, 2, 4]
    assert arrow_b(pa.array([None, None, None], type=pa.null())) == [0, 3]
    sliced = pa.array([-1.0, -0.0, 0.0, -0.0, np.inf, np.nan, np.nan, None]).slice(1)
    assert arrow_b(sliced) == [0, 3, 4, 6, 7]
    chunks = [
        pa.array(xs, type=pa.float64())
        for xs in (
            [-0.0, 0.0],
            [],
            [-0.0, np.inf],
            [np.inf, np.nan, np.nan, None, None],
        )
    ]
    assert arrow_b(pa.chunked_array(chunks)) == [0, 3, 5, 7, 9]


def test_arrow_group_boundaries_multiple_keys():
    def arrow_multi(cols):
        acc = ArrowBlockAccessor(pa.table(cols))
        return list(acc._get_group_boundaries_sorted(list(cols)))

    assert arrow_multi({"k1": [1, 1, 1, 2, 2], "k2": ["a", "a", "b", "a", "a"]}) == [
        0,
        2,
        3,
        5,
    ]
    k1, k2 = [-0.0, 0.0, -0.0, 0.0, 1.0, 1.0], ["a", "a", "b", "b", "a", "a"]
    assert arrow_multi({"k1": k1, "k2": k2}) == [0, 2, 4, 6]
    assert arrow_multi({"k1": [1, 1, 2, 2], "k2": [np.nan, np.nan, 1.0, 2.0]}) == [
        0,
        2,
        3,
        4,
    ]
    nulls = pa.array([None, None, None], type=pa.null())
    assert arrow_multi({"k1": nulls, "k2": pa.array([1, 1, 2])}) == [0, 2, 3]


def test_arrow_group_boundaries_edge_cases():
    acc = ArrowBlockAccessor(pa.table({"k": pa.array([], type=pa.int64())}))
    assert list(acc._get_group_boundaries_sorted(["k"])) == []

    # No keys means the whole block is a single group.
    acc = ArrowBlockAccessor(pa.table({"k": [1, 2, 3]}))
    assert list(acc._get_group_boundaries_sorted([])) == [0, 3]

    # Single-row blocks (including struct) form one group.
    acc = ArrowBlockAccessor(pa.table({"k": pa.array([{"a": 1}])}))
    assert list(acc._get_group_boundaries_sorted(["k"])) == [0, 1]


if __name__ == "__main__":
    import sys

    import pytest

    sys.exit(pytest.main(["-v", __file__]))
