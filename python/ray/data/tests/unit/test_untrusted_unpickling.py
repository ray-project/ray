"""The untrusted-unpickling guard, without a Ray cluster.

Covers the audit-hook mechanism, generator scoping, the pickled-object
extension-type check, the datasource hooks and the
``RAY_DATA_AUTOLOAD_PICKLE_OBJECT_SCALAR`` switch. The read-operator boundaries
and Ray-internal ``ray.get`` under the guard are covered end to end by
``python/ray/data/tests/test_untrusted_unpickling.py``.
"""

import abc
import gc
import io
import multiprocessing
import os
import pickle
import sys
import threading
import types
from typing import Any, Dict

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from ray.data._internal.object_extensions.arrow import (
    AUTOLOAD_PICKLE_OBJECT_SCALAR_ENV_VAR,
    ArrowPythonObjectType,
)
from ray.data._internal.untrusted_unpickling import (
    AUTOLOAD_PYEXTENSIONTYPE_ENV_VAR,
    UntrustedUnpicklingError,
    allow_unsafe_unpickling,
    forbid_untrusted_unpickling,
    guard_iterator,
    is_unpickling_forbidden,
)
from ray.data.datasource import Datasource
from ray.data.datasource.datasource import Reader
from ray.data.tests.conftest import *  # noqa: F401, F403


class _Plain:
    def __init__(self, value):
        self.value = value


PRIMITIVE_PICKLE = pickle.dumps({"a": [1, 2.0, "s", b"b", None]})
CLASS_PICKLE = pickle.dumps(_Plain(1))


def test_primitive_pickle_loads_inside_forbid():
    with forbid_untrusted_unpickling():
        assert pickle.loads(PRIMITIVE_PICKLE) == {"a": [1, 2.0, "s", b"b", None]}


def test_class_pickle_blocked_inside_forbid():
    with forbid_untrusted_unpickling("Opt in with allow_pickle=True."), pytest.raises(
        UntrustedUnpicklingError, match="allow_pickle=True"
    ) as exc_info:
        pickle.loads(CLASS_PICKLE)
    assert "_Plain" in str(exc_info.value)


def test_deserialization_blocked_before_it_runs(tmp_path):
    marker = tmp_path / "marker"

    class Exploit:
        def __reduce__(self):
            return (os.system, (f"touch {marker}",))

    payload = pickle.dumps(Exploit())
    with forbid_untrusted_unpickling(), pytest.raises(UntrustedUnpicklingError):
        pickle.loads(payload)
    assert not marker.exists()


def test_python_unpickler_subclass_blocked():
    class MyUnpickler(pickle.Unpickler):
        pass

    with forbid_untrusted_unpickling(), pytest.raises(UntrustedUnpicklingError):
        MyUnpickler(io.BytesIO(CLASS_PICKLE)).load()


def test_ray_cloudpickle_is_not_exempt():
    # Ray's own bytes are allowed per call site with
    # ``allow_unsafe_unpickling()``, not by exempting cloudpickle.
    import ray.cloudpickle as cloudpickle

    blob = cloudpickle.dumps(_Plain(2))
    with forbid_untrusted_unpickling(), pytest.raises(UntrustedUnpicklingError):
        cloudpickle.loads(blob)
    with forbid_untrusted_unpickling(), allow_unsafe_unpickling():
        assert cloudpickle.loads(blob).value == 2


def test_numpy_object_array_blocked_inside_forbid_allowed_outside():
    payload = pickle.dumps(np.array(["a", "b"], dtype=object))
    with forbid_untrusted_unpickling(), pytest.raises(UntrustedUnpicklingError):
        pickle.loads(payload)
    assert pickle.loads(payload).tolist() == ["a", "b"]


def test_allow_nested_inside_forbid_and_restores():
    with forbid_untrusted_unpickling():
        assert is_unpickling_forbidden()
        with allow_unsafe_unpickling():
            assert not is_unpickling_forbidden()
            assert pickle.loads(CLASS_PICKLE).value == 1
        assert is_unpickling_forbidden()
        with pytest.raises(UntrustedUnpicklingError):
            pickle.loads(CLASS_PICKLE)
    assert not is_unpickling_forbidden()


def test_guard_iterator_scopes_only_the_producer():
    def producer():
        assert is_unpickling_forbidden()
        with pytest.raises(UntrustedUnpicklingError):
            pickle.loads(CLASS_PICKLE)
        yield 1
        assert is_unpickling_forbidden()
        yield 2

    seen = []
    for item in guard_iterator(producer):
        # The consumer runs between yields and must not be blocked.
        assert not is_unpickling_forbidden()
        assert pickle.loads(CLASS_PICKLE).value == 1
        seen.append(item)
    assert seen == [1, 2]
    assert not is_unpickling_forbidden()


def test_guard_iterator_covers_eager_iterables():
    def eager():
        # Everything happens while building the list, before iteration.
        with pytest.raises(UntrustedUnpicklingError):
            pickle.loads(CLASS_PICKLE)
        return [1]

    assert list(guard_iterator(eager)) == [1]


def test_guard_iterator_propagates_producer_error():
    def failing():
        yield 1
        raise RuntimeError("boom")

    it = guard_iterator(failing)
    assert next(it) == 1
    with pytest.raises(RuntimeError, match="boom"):
        next(it)


def test_helper_thread_is_not_covered():
    # Known limit: the flag is per-thread. Readers must not start their own
    # threads for decoding (``make_async_gen`` copies the context).
    result = {}

    def unpickle_in_thread():
        try:
            result["value"] = pickle.loads(CLASS_PICKLE).value
        except UntrustedUnpicklingError:
            result["value"] = "blocked"

    with forbid_untrusted_unpickling():
        t = threading.Thread(target=unpickle_in_thread)
        t.start()
        t.join()
    assert result["value"] == 1


def _child_unpickles(blob):
    return pickle.loads(blob).value


@pytest.mark.skipif(sys.platform == "win32", reason="fork is POSIX only")
def test_forked_child_starts_unguarded():
    ctx = multiprocessing.get_context("fork")
    with forbid_untrusted_unpickling():
        with ctx.Pool(1) as pool:
            # The child inherits the flag through fork and must reset it, or it
            # would refuse to unpickle its own task.
            assert pool.apply(_child_unpickles, (CLASS_PICKLE,)) == 1


class _Payload:
    pass


def _object_array() -> pa.ExtensionArray:
    ext_type = ArrowPythonObjectType()
    storage = pa.array([pickle.dumps({"key": "value"})], type=ext_type.storage_type)
    return pa.ExtensionArray.from_storage(ext_type, storage)


def _nest(shape: str, obj: pa.Array) -> pa.Array:
    if shape == "top_level":
        return obj
    if shape == "list":
        return pa.ListArray.from_arrays([0, len(obj)], obj)
    if shape == "large_list":
        return pa.LargeListArray.from_arrays([0, len(obj)], obj)
    if shape == "fixed_size_list":
        return pa.FixedSizeListArray.from_arrays(obj, len(obj))
    if shape == "struct":
        return pa.StructArray.from_arrays([obj], ["field"])
    if shape == "list_of_struct":
        struct = pa.StructArray.from_arrays([obj], ["field"])
        return pa.ListArray.from_arrays([0, len(struct)], struct)
    if shape == "map":
        keys = pa.array([str(i) for i in range(len(obj))])
        return pa.MapArray.from_arrays([0, len(obj)], keys, obj)
    raise AssertionError(shape)


# pyarrow cannot write a dictionary-encoded extension column to parquet or IPC,
# so no file can carry that shape. The check runs when pyarrow resolves the type,
# however deeply it is nested, so nesting shapes are what matter here.
SHAPES = [
    "top_level",
    "list",
    "large_list",
    "fixed_size_list",
    "struct",
    "list_of_struct",
    "map",
]


@pytest.mark.parametrize("shape", SHAPES)
def test_pickled_column_in_parquet_refused_inside_read(tmp_path, shape):
    path = tmp_path / "data.parquet"
    pq.write_table(pa.table({"col": _nest(shape, _object_array())}), path)

    # pyarrow rebuilds the extension type while parsing the schema, which is
    # where the check fires: before any row exists.
    with forbid_untrusted_unpickling(), pytest.raises(
        UntrustedUnpicklingError, match="arrow_pickled_object"
    ):
        pq.read_table(path)

    # Outside a read (Ray's own transport, a user's own pyarrow call) the type
    # still resolves.
    assert pq.read_table(path).num_rows == 1


@pytest.mark.parametrize("shape", SHAPES)
def test_pickled_column_in_ipc_stream_refused_inside_read(shape):
    table = pa.table({"col": _nest(shape, _object_array())})
    sink = pa.BufferOutputStream()
    with pa.ipc.new_stream(sink, table.schema) as writer:
        writer.write_table(table)
    buf = sink.getvalue()

    with forbid_untrusted_unpickling(), pytest.raises(
        UntrustedUnpicklingError, match="arrow_pickled_object"
    ):
        pa.ipc.open_stream(buf).read_all()

    assert pa.ipc.open_stream(buf).read_all().num_rows == 1


@pytest.mark.parametrize("shape", SHAPES)
def test_arrow_block_from_bytes_refuses_pickled_column(shape):
    # ``from_arrow(bytes)`` decodes user-supplied IPC bytes through
    # ``ArrowBlockAccessor.from_bytes``, outside any datasource read, so the
    # decode itself must set the forbid flag.
    from ray.data._internal.arrow_block import ArrowBlockAccessor

    def to_ipc(table: pa.Table) -> bytes:
        sink = pa.BufferOutputStream()
        with pa.ipc.new_stream(sink, table.schema) as writer:
            writer.write_table(table)
        return sink.getvalue().to_pybytes()

    with pytest.raises(UntrustedUnpicklingError, match="arrow_pickled_object"):
        ArrowBlockAccessor.from_bytes(
            to_ipc(pa.table({"col": _nest(shape, _object_array())}))
        )
    assert not is_unpickling_forbidden()

    plain = ArrowBlockAccessor.from_bytes(to_ipc(pa.table({"x": [7]})))
    assert plain.to_arrow().to_pylist() == [{"x": 7}]


def test_arrow_block_from_bytes_autoload_env_var(monkeypatch):
    from ray.data._internal.arrow_block import ArrowBlockAccessor

    monkeypatch.setenv(AUTOLOAD_PICKLE_OBJECT_SCALAR_ENV_VAR, "1")
    table = pa.table({"col": _object_array()})
    sink = pa.BufferOutputStream()
    with pa.ipc.new_stream(sink, table.schema) as writer:
        writer.write_table(table)
    block = ArrowBlockAccessor.from_bytes(sink.getvalue().to_pybytes())
    assert block.to_arrow()["col"][0].as_py() == {"key": "value"}


@pytest.mark.parametrize("shape", SHAPES)
def test_pickled_column_via_c_data_interface_refused_inside_read(shape):
    # Native readers (e.g. Hudi, Lance) hand batches to pyarrow through the
    # Arrow C Data Interface, which also rebuilds the extension type on import.
    batch = pa.RecordBatch.from_arrays([_nest(shape, _object_array())], ["col"])

    class _NativeBatch:
        def __arrow_c_array__(self, requested_schema=None):
            return batch.__arrow_c_array__(requested_schema)

    with forbid_untrusted_unpickling(), pytest.raises(
        UntrustedUnpicklingError, match="arrow_pickled_object"
    ):
        pa.record_batch(_NativeBatch())

    assert pa.record_batch(_NativeBatch()).num_rows == 1


def test_types_built_outside_read_resolve_inside_read(tmp_path):
    # pyarrow rebuilds a type's Python instance once the old one is collected.
    # The type is a single long-lived instance, so a schema built outside a read
    # (a block from Ray's transport, schema inference on a helper thread) never
    # hits the refusal when touched inside one. Refusing there used to crash the
    # process in ``unify_schemas``.
    in_memory = pa.table({"col": _object_array()})
    for i in range(2):
        pq.write_table(in_memory, tmp_path / f"{i}.parquet")
    schemas = [pq.read_schema(tmp_path / f"{i}.parquet") for i in range(2)]
    gc.collect()
    with forbid_untrusted_unpickling():
        assert in_memory.schema.field("col").type == ArrowPythonObjectType()
        merged = pa.unify_schemas(schemas)
    assert merged.field("col").type is ArrowPythonObjectType()


def test_plain_columns_read_inside_read(tmp_path):
    path = tmp_path / "data.parquet"
    pq.write_table(
        pa.table(
            {
                "ints": pa.array([1, 2]),
                "strings": pa.array(["a", "b"]),
                "lists": pa.array([[1], [2]], type=pa.list_(pa.int64())),
            }
        ),
        path,
    )
    with forbid_untrusted_unpickling():
        assert pq.read_table(path).num_rows == 2


def test_autoload_env_var_disables_guard(tmp_path, monkeypatch):
    # RAY_DATA_AUTOLOAD_PICKLE_OBJECT_SCALAR=1 turns the guard off: the flag is
    # never set, so pickled columns read and libraries may unpickle.
    monkeypatch.setenv(AUTOLOAD_PICKLE_OBJECT_SCALAR_ENV_VAR, "1")
    path = tmp_path / "data.parquet"
    pq.write_table(pa.table({"col": _object_array()}), path)

    with forbid_untrusted_unpickling():
        assert not is_unpickling_forbidden()
        assert pq.read_table(path)["col"][0].as_py() == {"key": "value"}
        assert isinstance(pickle.loads(pickle.dumps(_Payload())), _Payload)
    assert list(guard_iterator(lambda: [1, 2])) == [1, 2]


class _Reduce:
    def __init__(self, cls, args):
        self.cls, self.args = cls, args

    def __reduce__(self):
        return self.cls, self.args


def _legacy_tensor_type_pickles(monkeypatch) -> Dict[bytes, pa.DataType]:
    # Ray 2.0-2.8 tensor types were ``pa.PyExtensionType``s: pyarrow stores the
    # pickled type, which names the class by its ``ray.air`` path.
    import ray.air.util.tensor_extensions.arrow as legacy

    blobs = {}
    for cls, args in [
        (legacy.ArrowTensorType, ((2, 3), pa.uint8())),
        (legacy.ArrowVariableShapedTensorType, (pa.float32(), 2)),
    ]:
        monkeypatch.setattr(cls, "__module__", legacy.__name__)
        blob = pickle.dumps(_Reduce(cls, args))
        assert legacy.__name__.encode() in blob
        blobs[blob] = cls(*args)
    return blobs


def test_legacy_tensor_types_load_inside_read_when_opted_in(monkeypatch):
    # Refusing them would only make pyarrow fall back to an unknown type on
    # guarded threads, unlike the threads Arrow starts itself.
    monkeypatch.setenv(AUTOLOAD_PYEXTENSIONTYPE_ENV_VAR, "1")
    blobs = _legacy_tensor_type_pickles(monkeypatch)
    with forbid_untrusted_unpickling():
        for blob, expected in blobs.items():
            assert pickle.loads(blob) == expected


def test_legacy_tensor_type_opt_in_still_refuses_other_globals(monkeypatch, tmp_path):
    monkeypatch.setenv(AUTOLOAD_PYEXTENSIONTYPE_ENV_VAR, "1")
    marker = tmp_path / "marker"

    payload = pickle.dumps(_Reduce(os.system, (f"touch {marker}",)))
    with forbid_untrusted_unpickling(), pytest.raises(
        UntrustedUnpicklingError, match="system"
    ):
        pickle.loads(payload)
    assert not marker.exists()
    with forbid_untrusted_unpickling(), pytest.raises(UntrustedUnpicklingError):
        pickle.loads(CLASS_PICKLE)


def test_legacy_tensor_types_refused_inside_read_without_opt_in(monkeypatch):
    monkeypatch.delenv(AUTOLOAD_PYEXTENSIONTYPE_ENV_VAR, raising=False)
    for blob in _legacy_tensor_type_pickles(monkeypatch):
        with forbid_untrusted_unpickling(), pytest.raises(
            UntrustedUnpicklingError, match="ray.air.util.tensor_extensions.arrow"
        ):
            pickle.loads(blob)


def test_guard_iterator_covers_producer_not_consumer():
    def producer():
        with pytest.raises(UntrustedUnpicklingError):
            pickle.loads(pickle.dumps(_Payload()))
        yield 1
        yield 2

    seen = []
    for item in guard_iterator(producer):
        # A fused UDF runs here, between yields, and must not be blocked.
        assert isinstance(pickle.loads(pickle.dumps(_Payload())), _Payload)
        seen.append(item)
    assert seen == [1, 2]


def test_guard_iterator_covers_threaded_reads():
    # Readers fan fragments out to worker threads via ``make_async_gen``; the
    # flag must follow them there.
    from ray.data._internal.util import make_async_gen

    def read_fragments(fragments):
        for _ in fragments:
            with pytest.raises(UntrustedUnpicklingError):
                pickle.loads(pickle.dumps(_Payload()))
            yield is_unpickling_forbidden()

    def reader():
        return make_async_gen(
            iter(range(4)), read_fragments, preserve_ordering=True, num_workers=2
        )

    assert list(guard_iterator(reader)) == [True] * 4


def test_guard_iterator_closes_producer_on_early_exit():
    closed_guarded = []

    def producer():
        try:
            yield 1
            yield 2
        finally:
            closed_guarded.append(is_unpickling_forbidden())

    gen = guard_iterator(producer)
    assert isinstance(gen, types.GeneratorType)
    assert next(gen) == 1
    gen.close()
    assert closed_guarded == [True]


class _RecordingDatasource(Datasource):
    """Records whether unpickling was forbidden in each driver-side hook."""

    def __init__(self):
        super().__init__()
        self.seen: Dict[str, Any] = {"__init__": is_unpickling_forbidden()}

    def estimate_inmemory_data_size(self):
        self.seen["estimate_inmemory_data_size"] = is_unpickling_forbidden()
        return None

    def get_read_tasks(self, parallelism, per_task_row_limit=None, data_context=None):
        self.seen["get_read_tasks"] = (is_unpickling_forbidden(), per_task_row_limit)
        return []


class _AbstractBase(abc.ABC):
    @abc.abstractmethod
    def extra(self) -> int:
        ...


class _AbcDatasource(_AbstractBase, _RecordingDatasource):
    """A datasource that also inherits ``ABC`` must not hit a metaclass conflict."""

    def extra(self) -> int:
        return 1


class _OuterDatasource(_RecordingDatasource):
    """Builds another datasource in its constructor, as some readers do."""

    def __init__(self):
        super().__init__()
        self.inner = _RecordingDatasource()


def test_datasource_construction_is_guarded():
    for ds in (_RecordingDatasource(), _AbcDatasource(), _OuterDatasource()):
        assert ds.seen["__init__"] is True
    assert _OuterDatasource().inner.seen["__init__"] is True
    assert not is_unpickling_forbidden()


def test_datasource_construction_refuses_unpickling():
    class _UnpicklesInInit(Datasource):
        def __init__(self, blob):
            super().__init__()
            self.value = pickle.loads(blob)

    with pytest.raises(UntrustedUnpicklingError):
        _UnpicklesInInit(CLASS_PICKLE)


def test_datasource_round_trips_through_pickle_outside_construction():
    # Unpickling doesn't call the class, so shipping a datasource to workers
    # isn't refused, and the guard isn't left set.
    ds = _RecordingDatasource()
    with forbid_untrusted_unpickling():
        blob = pickle.dumps(ds)
    copy = pickle.loads(blob)
    assert isinstance(copy, _RecordingDatasource)
    assert not is_unpickling_forbidden()


def test_abstract_datasource_still_rejects_missing_methods():
    class _Missing(_AbstractBase, Datasource):
        pass

    with pytest.raises(TypeError, match="abstract"):
        _Missing()  # pyrefly: ignore[bad-instantiation]
    assert not is_unpickling_forbidden()


class _RecordingLegacyReader(Reader):
    def __init__(self):
        self.seen = {}

    def estimate_inmemory_data_size(self):
        self.seen["estimate_inmemory_data_size"] = is_unpickling_forbidden()
        return None

    def get_read_tasks(self, parallelism):
        self.seen["get_read_tasks"] = is_unpickling_forbidden()
        return []


def test_datasource_guarded_entry_points():
    ds = _RecordingDatasource()
    assert ds.guarded_estimate_inmemory_data_size() is None
    assert ds.guarded_get_read_tasks(1, per_task_row_limit=5) == []
    assert ds.seen == {
        "__init__": True,
        "estimate_inmemory_data_size": True,
        "get_read_tasks": (True, 5),
    }
    # The hooks themselves are not wrapped; only the entry points guard.
    ds.get_read_tasks(1)
    assert ds.seen["get_read_tasks"] == (False, None)
    assert not is_unpickling_forbidden()


def test_legacy_reader_guarded_entry_points():
    reader = _RecordingLegacyReader()
    reader.guarded_estimate_inmemory_data_size()
    reader.guarded_get_read_tasks(1)
    assert reader.seen == {"estimate_inmemory_data_size": True, "get_read_tasks": True}


def test_duck_typed_legacy_reader_gets_guarded_entry_points():
    # A deprecated ``create_reader`` may return a reader that implements the
    # interface without subclassing ``Reader``.
    from ray.data.context import DataContext
    from ray.data.read_api import _get_datasource_or_legacy_reader

    class _DuckReader:
        seen: Dict[str, Any] = {}

        def estimate_inmemory_data_size(self):
            self.seen["estimate_inmemory_data_size"] = is_unpickling_forbidden()
            return 7

        def get_read_tasks(self, parallelism):
            self.seen["get_read_tasks"] = is_unpickling_forbidden()
            return []

    class _LegacyDatasource(Datasource):
        def create_reader(self, **read_args) -> Any:
            return _DuckReader()

    with pytest.warns(DeprecationWarning):
        reader = _get_datasource_or_legacy_reader(
            _LegacyDatasource(), DataContext.get_current(), {}
        )
    assert reader.guarded_estimate_inmemory_data_size() == 7
    assert reader.guarded_get_read_tasks(1) == []
    assert _DuckReader.seen == {
        "estimate_inmemory_data_size": True,
        "get_read_tasks": True,
    }


if __name__ == "__main__":
    sys.exit(pytest.main(["-v", __file__]))
