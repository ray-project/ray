import pyarrow as pa
import pytest

from ray.data._internal.execution.interfaces import RefBundle
from ray.data._internal.logical.operators import InputData
from ray.data.extensions import ArrowPythonObjectType, ArrowTensorTypeV2


@pytest.mark.parametrize(
    "first, second, error",
    [
        pytest.param(
            pa.schema([("payload", ArrowPythonObjectType())]),
            pa.schema([("payload", ArrowTensorTypeV2((2,), pa.int64()))]),
            ValueError,
            id="objects_and_tensors",
        ),
        pytest.param(
            pa.schema([("payload", pa.int64()), ("payload", pa.string())]),
            pa.schema([("payload", pa.int64())]),
            KeyError,
            id="duplicate_field",
        ),
    ],
)
def test_optional_schema_inference_tolerates_incompatible_blocks(first, second, error):
    op = InputData(
        input_data=[
            RefBundle((), schema=schema, owns_blocks=False)
            for schema in (first, second)
        ]
    )
    with pytest.raises(error, match="payload"):
        op.infer_schema()
    assert op.try_infer_schema() is None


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
