"""Unit tests for the NumPy DataSourceV2: reader, scanner and datasource."""

import gzip
import io
import pickle
from pathlib import Path
from typing import Any, List

import numpy as np
import pyarrow as pa
import pytest
from pyarrow.fs import LocalFileSystem

from ray.data._internal.datasource_v2.common.file_stream_reader import (
    FileStreamReader,
)
from ray.data._internal.datasource_v2.common.synthesized_columns import PathColumn
from ray.data._internal.datasource_v2.formats.numpy.numpy_datasource_v2 import (
    NumpyDatasourceV2,
)
from ray.data._internal.datasource_v2.formats.numpy.numpy_reader import (
    HEADER_BUFFER_SIZE,
    NumpyReader,
    array_to_table,
    infer_npy_schema,
)
from ray.data._internal.datasource_v2.interfaces.file_manifest import FileManifest
from ray.data._internal.object_extensions.arrow import ArrowPythonObjectType
from ray.data._internal.tensor_extensions.arrow import (
    ArrowVariableShapedTensorType,
    FixedShapeTensorFormat,
)
from ray.data._internal.untrusted_unpickling import forbid_untrusted_unpickling
from ray.data.block import BlockAccessor


def _save(path: Path, array: np.ndarray) -> Path:
    np.save(path, array)
    return path


def _manifest(*paths: Path) -> FileManifest:
    return FileManifest.construct_manifest(
        paths=[str(path) for path in paths],
        sizes=[path.stat().st_size for path in paths],
        chunk_metadatas=[None] * len(paths),
    )


def _infer(*paths: Path, **kwargs: Any) -> pa.Schema:
    datasource = NumpyDatasourceV2([str(path) for path in paths], **kwargs)
    return datasource.infer_schema(_manifest(*paths))


def _read(reader: FileStreamReader, *paths: Path) -> List[pa.Table]:
    """Read as a read task does, with unpickling forbidden."""
    with forbid_untrusted_unpickling():
        return list(reader.read(_manifest(*paths)))


def _values(table: pa.Table) -> np.ndarray:
    values = BlockAccessor.for_block(table).to_numpy("data")
    assert isinstance(values, np.ndarray)
    return values


ARRAYS = [
    pytest.param(np.arange(3), id="int64"),
    pytest.param(np.arange(4, dtype="f2").reshape(2, 2), id="float16-2d"),
    pytest.param(np.arange(24, dtype="u1").reshape(2, 4, 3), id="uint8-3d"),
    pytest.param(np.asfortranarray(np.arange(6).reshape(3, 2)), id="fortran"),
    pytest.param(np.array([[True, False], [False, False]]), id="bool-2d"),
    pytest.param(np.array(["a", "bcd"]), id="str"),
    pytest.param(np.array([["a", "bcd"], ["", "x"]]), id="str-2d"),
    pytest.param(np.array([b"a", b"bcd"]), id="bytes"),
    pytest.param(np.array(["2020-01-01"], "M8[D]"), id="date"),
    pytest.param(np.array([["2020-01-01"]], "M8[ns]"), id="timestamp-2d"),
    pytest.param(np.zeros((3, 0)), id="zero-width-rows"),
]


@pytest.mark.parametrize("tensor_format", list(FixedShapeTensorFormat))
@pytest.mark.parametrize("array", ARRAYS)
def test_planned_type_matches_the_block_and_values_round_trip(
    tmp_path, restore_data_context, array, tensor_format
):
    restore_data_context.arrow_fixed_shape_tensor_format = tensor_format
    path = _save(tmp_path / "a.npy", array)

    schema = _infer(path)
    (table,) = _read(NumpyReader(schema=schema), path)

    assert table.schema == schema
    np.testing.assert_array_equal(_values(table), array)


@pytest.mark.parametrize(
    "array",
    [
        np.array([1 + 2j, 3j]),
        np.array([(1, 2.0)], dtype=[("a", "i4"), ("b", "f8")]),
    ],
    ids=["complex", "structured"],
)
def test_reads_dtypes_arrow_lacks_as_python_objects(tmp_path, array):
    """Ray pickles these values itself, so the untrusted-pickle check must not
    reject them."""
    path = _save(tmp_path / "a.npy", array)

    schema = _infer(path)
    (table,) = _read(NumpyReader(schema=schema), path)

    assert schema.field("data").type == ArrowPythonObjectType()
    assert table.schema == schema
    assert table.column("data").to_pylist() == array.tolist()


@pytest.mark.parametrize("shape", [(4,), (2, 2)])
def test_reads_big_endian_values(tmp_path, shape):
    array = np.arange(4, dtype=">i4").reshape(shape)
    path = _save(tmp_path / "a.npy", array)

    schema = _infer(path)
    (table,) = _read(NumpyReader(schema=schema), path)

    assert schema == infer_npy_schema(shape, np.dtype("i4"))
    np.testing.assert_array_equal(_values(table), array)


def test_files_with_different_row_shapes_share_a_variable_shaped_type(tmp_path):
    arrays = [np.arange(6).reshape(3, 2), np.arange(3).reshape(1, 3)]
    paths = [_save(tmp_path / f"{i}.npy", a) for i, a in enumerate(arrays)]

    schema = _infer(*paths)
    tables = _read(NumpyReader(schema=schema), *paths)

    assert schema.field("data").type == ArrowVariableShapedTensorType(pa.int64(), 1)
    for table, array in zip(tables, arrays):
        assert table.schema == schema
        for actual, expected in zip(_values(table), array):
            np.testing.assert_array_equal(actual, expected)


def test_one_dimensional_numeric_dtypes_promote(tmp_path):
    first = _save(tmp_path / "a.npy", np.array([1, 2]))
    second = _save(tmp_path / "b.npy", np.array([0.5]))

    schema = _infer(first, second)
    tables = _read(NumpyReader(schema=schema), first, second)

    assert schema.field("data").type == pa.float64()
    assert pa.concat_tables(tables).column("data").to_pylist() == [1.0, 2.0, 0.5]


@pytest.mark.parametrize(
    "other",
    [np.zeros((1, 2, 2)), np.zeros(1), np.zeros((1, 2), dtype="i8")],
    ids=["more_dims", "fewer_dims", "tensor_dtype"],
)
def test_planning_names_a_file_that_cannot_be_unified(tmp_path, other):
    first = _save(tmp_path / "a.npy", np.zeros((1, 2)))
    second = _save(tmp_path / "other.npy", other)

    with pytest.raises((ValueError, pa.ArrowTypeError), match="other.npy"):
        _infer(first, second)


@pytest.mark.parametrize(
    "planned, unsampled",
    [
        (np.zeros((1, 2)), np.zeros((1, 3))),
        (np.zeros((1, 2)), np.zeros((1, 2), dtype="i8")),
        (np.zeros(1, dtype="i8"), np.array([0.5])),
        (np.array(["a"]), np.zeros(1, dtype="i8")),
    ],
    ids=["shape", "tensor_dtype", "lossy_number", "number_for_string"],
)
def test_unsampled_file_that_does_not_fit_fails_naming_file_and_column(
    tmp_path, planned, unsampled
):
    schema = array_to_table(planned).schema
    path = _save(tmp_path / "late.npy", unsampled)

    with pytest.raises(ValueError, match="Column 'data' of NumPy file .*late.npy"):
        _read(NumpyReader(schema=schema), path)


def test_unsampled_file_is_cast_when_no_value_changes(tmp_path):
    path = _save(tmp_path / "late.npy", np.arange(3, dtype="i4"))

    (table,) = _read(NumpyReader(schema=pa.schema([("data", pa.int64())])), path)

    assert table.schema.field("data").type == pa.int64()
    assert table.column("data").to_pylist() == [0, 1, 2]


def test_file_without_rows_neither_types_the_column_nor_yields_a_block(tmp_path):
    empty = _save(tmp_path / "a.npy", np.zeros((0, 5)))
    path = _save(tmp_path / "b.npy", np.arange(4).reshape(2, 2))

    schema = _infer(empty, path)

    assert schema == infer_npy_schema((2, 2), np.dtype("i8"))
    assert [t.num_rows for t in _read(NumpyReader(schema=schema), empty, path)] == [2]
    assert _infer(empty) == infer_npy_schema((0, 5), np.dtype("f8"))


def test_unreadable_sampled_file_fails_only_its_own_read(tmp_path):
    bad = tmp_path / "a.npy"
    bad.write_bytes(b"not a numpy file")
    good = _save(tmp_path / "b.npy", np.arange(3))

    schema = _infer(bad, good)

    reader = NumpyReader(schema=schema)
    assert len(_read(reader, good)) == 1
    with pytest.raises(ValueError, match="a.npy"):
        _read(reader, bad)
    with pytest.raises(ValueError, match="a.npy"):
        _infer(bad)


def _bytes(array: np.ndarray) -> bytes:
    out = io.BytesIO()
    np.save(out, array)
    return out.getvalue()


@pytest.mark.parametrize(
    "content",
    [b"", _bytes(np.arange(100))[:300], _bytes(np.array(7))],
    ids=["empty", "truncated", "zero_dimensional"],
)
def test_reader_rejects_bad_file(tmp_path, content):
    path = tmp_path / "bad.npy"
    path.write_bytes(content)

    with pytest.raises(ValueError, match="bad.npy"):
        _read(NumpyReader(), path)


class _Payload:
    ran = False

    def __reduce__(self):
        return (_run_payload, ())


def _run_payload():
    _Payload.ran = True


def test_pickle_payload_never_runs(tmp_path, monkeypatch):
    monkeypatch.setattr(_Payload, "ran", False)
    path = tmp_path / "object.npy"
    np.save(path, np.array([_Payload()], dtype=object), allow_pickle=True)
    bare = tmp_path / "bare.npy"
    bare.write_bytes(pickle.dumps(_Payload()))

    for file in (path, bare):
        with pytest.raises(ValueError):
            _infer(file)
        for columns in (None, []):
            # No guard here: the reader itself must refuse.
            with pytest.raises(ValueError):
                list(NumpyReader(columns=columns).read(_manifest(file)))
    assert not _Payload.ran


def test_projection_without_data_reads_only_the_header(tmp_path):
    path = tmp_path / "a.npy"
    path.write_bytes(_bytes(np.arange(100))[:128])
    reader = NumpyReader(columns=["path"], synthesized_columns=(PathColumn(),))

    (table,) = _read(reader, path)

    assert table.to_pydict() == {"path": [str(path)] * 100}


def test_header_reads_use_a_small_buffer(tmp_path, monkeypatch):
    """Planning and ``count()`` must not fetch megabytes of array data per file."""
    path = _save(tmp_path / "a.npy", np.arange(3))
    sizes = []

    def record(path, filesystem, open_stream_args):
        sizes.append(open_stream_args["buffer_size"])
        return LocalFileSystem().open_input_stream(path)

    monkeypatch.setattr(
        "ray.data._internal.datasource_v2.formats.numpy.numpy_reader.open_file_stream",
        record,
    )
    open_stream_args = {"buffer_size": 1 << 25}
    _infer(path, open_stream_args=open_stream_args)
    _read(NumpyReader(columns=[], open_stream_args=open_stream_args), path)

    assert sizes == [HEADER_BUFFER_SIZE] * 2


def test_compressed_file(tmp_path):
    path = tmp_path / "a.npy.gz"
    path.write_bytes(gzip.compress(_bytes(np.arange(3))))

    schema = _infer(path)
    (table,) = _read(NumpyReader(schema=schema), path)

    assert table.column("data").to_pylist() == [0, 1, 2]


def test_numpy_load_args(tmp_path):
    path = _save(tmp_path / "a.npy", np.arange(3))

    datasource = NumpyDatasourceV2(
        [str(path)], numpy_load_args={"max_header_size": 10, "encoding": "latin1"}
    )
    with pytest.raises(ValueError, match="max_header_size"):
        datasource.infer_schema(_manifest(path))
    scanner = datasource.create_scanner(infer_npy_schema((3,), np.dtype("i8")))
    with pytest.raises(ValueError, match="max_header_size"):
        _read(scanner.create_reader(), path)
    with pytest.raises(ValueError, match="mmap_mode"):
        NumpyDatasourceV2([str(path)], numpy_load_args={"mmap_mode": "r"})
    with pytest.raises(TypeError, match="nope"):
        NumpyDatasourceV2([str(path)], numpy_load_args={"nope": 1})


if __name__ == "__main__":
    import sys

    sys.exit(pytest.main(["-v", __file__]))
