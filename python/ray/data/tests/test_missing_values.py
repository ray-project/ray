import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import ray
from ray.data._internal.util import rows_same
from ray.tests.conftest import *  # noqa

NAN = float("nan")

# "x" has a null (id 1), a NaN (id 2) and both kinds of missing value in one
# row with "s" (id 4). "id" is never missing.
ROWS = [
    {"id": 0, "x": 1.0, "s": "a"},
    {"id": 1, "x": None, "s": "b"},
    {"id": 2, "x": NAN, "s": "c"},
    {"id": 3, "x": 4.0, "s": None},
    {"id": 4, "x": None, "s": None},
    {"id": 5, "x": 6.0, "s": "f"},
]


@pytest.fixture
def pandas_ds(ray_start_regular_shared):
    # Each frame has its own 0-based index. With another index, expressions
    # give wrong results on pandas blocks until #69469 fixes #69468.
    df = pd.DataFrame(ROWS)
    frames = [df.iloc[:3], df.iloc[3:]]
    return ray.data.from_pandas([frame.reset_index(drop=True) for frame in frames])


def _rows_with_ids(ids):
    return pd.DataFrame([row for row in ROWS if row["id"] in ids])


@pytest.mark.parametrize(
    "kwargs,expected_ids",
    [
        pytest.param({}, [0, 5], id="any_all_columns"),
        pytest.param({"subset": ["x"]}, [0, 3, 5], id="null_and_nan"),
        pytest.param({"subset": "s"}, [0, 1, 2, 5], id="subset_str"),
        pytest.param({"how": "all"}, [0, 1, 2, 3, 4, 5], id="all_never_all_missing"),
        pytest.param({"how": "all", "subset": ["x", "s"]}, [0, 1, 2, 3, 5], id="all"),
        pytest.param({"thresh": 3}, [0, 5], id="thresh_all_columns"),
        pytest.param({"thresh": 1, "subset": ["x", "s"]}, [0, 1, 2, 3, 5], id="thresh"),
        pytest.param({"thresh": 0}, [0, 1, 2, 3, 4, 5], id="thresh_zero"),
        pytest.param(
            {"how": "all", "thresh": 2, "subset": ["x", "s"]},
            [0, 5],
            id="thresh_overrides_how",
        ),
    ],
)
def test_dropna(ray_start_regular_shared, kwargs, expected_ids):
    ds = ray.data.from_items(ROWS, override_num_blocks=3)

    assert rows_same(ds.dropna(**kwargs).to_pandas(), _rows_with_ids(expected_ids))


@pytest.mark.parametrize(
    "kwargs,expected_ids",
    [
        pytest.param({}, [0, 5], id="any"),
        pytest.param({"thresh": 1, "subset": ["x", "s"]}, [0, 1, 2, 3, 5], id="thresh"),
    ],
)
def test_dropna_pandas_blocks(pandas_ds, kwargs, expected_ids):
    assert rows_same(
        pandas_ds.dropna(**kwargs).to_pandas(), _rows_with_ids(expected_ids)
    )


def test_dropna_parquet(ray_start_regular_shared, tmp_path, datasource_v2):
    # Reading Parquet lets the optimizer push the filter into the read.
    pq.write_table(pa.Table.from_pylist(ROWS), tmp_path / "rows.parquet")
    ds = ray.data.read_parquet(str(tmp_path))

    assert rows_same(ds.dropna(subset=["x"]).to_pandas(), _rows_with_ids([0, 3, 5]))


def test_dropna_without_blocks(ray_start_regular_shared):
    # With no blocks, the dataset has no schema and no columns to check.
    assert ray.data.from_items([]).dropna().take_all() == []


@pytest.mark.parametrize(
    "kwargs,match",
    [
        pytest.param({"how": "some"}, "how must be", id="bad_how"),
        pytest.param({"thresh": -1}, "thresh must be", id="negative_thresh"),
        pytest.param({"subset": []}, "subset must name at least", id="empty_subset"),
        pytest.param({"subset": ["x", "x"]}, "subset repeats a column", id="repeated"),
        pytest.param(
            {"subset": ["missing"]}, "'missing', but there's no such", id="unknown"
        ),
    ],
)
def test_dropna_invalid_arguments(ray_start_regular_shared, kwargs, match):
    ds = ray.data.from_items(ROWS)

    with pytest.raises(ValueError, match=match):
        ds.dropna(**kwargs)


def _filled(fills):
    rows = []
    for row in ROWS:
        row = dict(row)
        for column, value in fills.items():
            if row[column] is None or row[column] != row[column]:  # null or NaN
                row[column] = value
        rows.append(row)
    return pd.DataFrame(rows)


@pytest.mark.parametrize(
    "args,kwargs,fills",
    [
        pytest.param([{"x": 0.0, "s": "?"}], {}, {"x": 0.0, "s": "?"}, id="dict"),
        pytest.param([-1.0], {"subset": ["x"]}, {"x": -1.0}, id="subset"),
        pytest.param(["?"], {"subset": "s"}, {"s": "?"}, id="subset_str"),
    ],
)
def test_fillna(ray_start_regular_shared, args, kwargs, fills):
    ds = ray.data.from_items(ROWS, override_num_blocks=3)

    assert rows_same(ds.fillna(*args, **kwargs).to_pandas(), _filled(fills))


def test_fillna_all_columns(ray_start_regular_shared):
    ds = ray.data.from_items(ROWS, override_num_blocks=3).drop_columns(["s"])

    expected = _filled({"x": 0}).drop(columns=["s"])
    assert rows_same(ds.fillna(0).to_pandas(), expected)


def test_fillna_pandas_blocks(pandas_ds):
    filled = pandas_ds.fillna({"x": 0.0, "s": "?"})
    assert rows_same(filled.to_pandas(), _filled({"x": 0.0, "s": "?"}))


@pytest.mark.parametrize(
    "column,value,expected_type,expected",
    [
        pytest.param(
            pa.array([1, None], pa.int32()), 0, pa.int32(), [1, 0], id="int_kept"
        ),
        pytest.param(
            pa.array([1, None], pa.int32()),
            0.5,
            pa.float64(),
            [1.0, 0.5],
            id="int_widened",
        ),
        pytest.param(
            pa.array([NAN, 1.5], pa.float32()),
            0.5,
            pa.float32(),
            [0.5, 1.5],
            id="float32_nan",
        ),
        pytest.param(
            pa.array([None, None]), "x", pa.string(), ["x", "x"], id="null_type"
        ),
    ],
)
def test_fillna_type(ray_start_regular_shared, column, value, expected_type, expected):
    ds = ray.data.from_arrow([pa.table({"c": column}), pa.table({"c": column})])

    filled = ds.fillna(value).materialize()
    assert filled.schema().types == [expected_type]
    assert rows_same(filled.to_pandas(), pd.DataFrame({"c": expected * 2}))


def test_fillna_without_blocks(ray_start_regular_shared):
    assert ray.data.from_items([]).fillna(0).take_all() == []


@pytest.mark.parametrize(
    "args,kwargs,match",
    [
        pytest.param([0], {}, "Can't fill column 's' of type string", id="type"),
        pytest.param([None], {"subset": "x"}, "non-null fill value", id="none"),
        pytest.param([{"x": 0}], {"subset": "x"}, "Pass subset only", id="dict_subset"),
        pytest.param(
            [{"missing": 0}], {}, "'missing', but there's no such", id="unknown"
        ),
        pytest.param([{}], {}, "value must name at least", id="empty_dict"),
    ],
)
def test_fillna_invalid_arguments(ray_start_regular_shared, args, kwargs, match):
    ds = ray.data.from_items(ROWS)

    with pytest.raises(ValueError, match=match):
        ds.fillna(*args, **kwargs)


if __name__ == "__main__":
    import sys

    sys.exit(pytest.main(["-v", __file__]))
