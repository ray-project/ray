import numpy as np
import pyarrow as pa
import pytest

from ray.data._internal.execution.operators.hash_shuffle_v2 import (
    _make_hash_partition_fn,
)
from ray.data._internal.tensor_extensions.arrow import ArrowTensorArray


@pytest.mark.parametrize("num_partitions", [1, 4])
@pytest.mark.parametrize(
    "drop_null_keys,expected", [(False, [0, 1, 2, 3]), (True, [0, 3])]
)
def test_drop_null_keys(num_partitions, drop_null_keys, expected):
    table = pa.table(
        {
            "a": [1.0, None, 3.0, float("nan")],
            "b": ["w", "x", None, "z"],
            "row": [0, 1, 2, 3],
            "tensor": ArrowTensorArray.from_numpy(np.arange(8).reshape(4, 2)),
        }
    )
    partition_fn = _make_hash_partition_fn(
        ["a", "b"], num_partitions, drop_null_keys=drop_null_keys
    )
    shards = partition_fn(table).values()

    assert sorted(r for s in shards for r in s["row"].to_pylist()) == expected
    assert all(s.schema.equals(table.schema) for s in shards)


@pytest.mark.parametrize("key_type", [pa.int64(), pa.null()])
def test_drop_null_keys_all_null(key_type):
    table = pa.table({"k": pa.nulls(3, key_type), "row": [0, 1, 2]})
    assert _make_hash_partition_fn(["k"], 4, drop_null_keys=True)(table) == {}


if __name__ == "__main__":
    import sys

    sys.exit(pytest.main(["-v", __file__]))
