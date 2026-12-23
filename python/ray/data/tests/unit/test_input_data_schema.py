import pyarrow as pa
import pytest

from ray.data._internal.execution.interfaces import RefBundle
from ray.data._internal.logical.operators import InputData


def test_empty_materialized_input_keeps_its_declared_schema():
    schema = pa.schema([("k", pa.int64()), ("score", pa.int64())])
    assert InputData(input_data=[], schema=schema).infer_schema() == schema


def test_materialized_blocks_take_precedence_over_fallback_schema():
    schema = pa.schema([("actual", pa.int64())])
    fallback = pa.schema([("fallback", pa.int64())])
    bundle = RefBundle((), schema=schema, owns_blocks=False)
    assert InputData(input_data=[bundle], schema=fallback).infer_schema() == schema


if __name__ == "__main__":
    import sys

    sys.exit(pytest.main(["-sv", __file__]))
