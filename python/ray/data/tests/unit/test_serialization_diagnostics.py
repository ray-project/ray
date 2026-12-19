import pickle
import threading

import numpy as np
import pytest

import ray.exceptions
from ray.data._internal.execution.interfaces.task_context import TaskContext
from ray.data._internal.execution.operators.map_transformer import (
    BatchMapTransformFn,
    MapTransformer,
    MapTransformFnDataType,
    RowMapTransformFn,
    _BlockShapingIterator,
)
from ray.data._internal.object_extensions.arrow import ArrowPythonObjectArray
from ray.data._internal.output_buffer import OutputBlockSizeOption
from ray.data._internal.serialization_diagnostics import (
    _MAX_INSPECT_OUTPUT_CHARS,
    _find_unserializable_target,
    _inspect_to_string,
    _is_serializable,
    _unwrap_unserializable_udf,
    raise_unserializable_data_error,
    raise_unserializable_map_transformer_error,
)
from ray.data._internal.size_estimator import SizeEstimator
from ray.data._internal.tensor_extensions.arrow import convert_to_pyarrow_array


class _Wrapper:
    def __init__(self, value):
        self.inner = value


class _CountingPicklable:
    def __init__(self, value):
        self.value = value
        self.getstate_calls = 0

    def __getstate__(self):
        self.getstate_calls += 1
        return {"value": self.value}

    def __setstate__(self, state):
        self.value = state["value"]
        self.getstate_calls = 0


def test_arrow_python_object_array_unserializable_error_includes_diagnostics():
    wrapped = _Wrapper(threading.Lock())
    with pytest.raises(TypeError) as exc_info:
        ArrowPythonObjectArray.from_objects([wrapped])

    assert type(exc_info.value) is TypeError
    msg = str(exc_info.value)
    assert "Error pickling object to convert to Arrow" in msg
    assert "Checking Serializability of" in msg
    assert "cannot pickle '_thread.lock' object" in msg
    assert "inner" in msg


def test_convert_to_pyarrow_array_unserializable_includes_column_name():
    wrapped = _Wrapper(threading.Lock())
    with pytest.raises(TypeError) as exc_info:
        convert_to_pyarrow_array([wrapped], column_name="mesh")

    assert type(exc_info.value) is TypeError
    msg = str(exc_info.value)
    assert "column 'mesh'" in msg
    assert "Checking Serializability of" in msg
    assert "cannot pickle '_thread.lock' object" in msg


def test_dict_cell_value_does_not_infer_fake_column_name():
    lock = threading.Lock()

    # ArrowPythonObjectArray.from_objects receives cell values, not dataset rows,
    # so a dict cell key must not be reported as a dataset column name.
    with pytest.raises(TypeError) as exc_info:
        ArrowPythonObjectArray.from_objects([{"not_a_col": lock}])
    msg = str(exc_info.value)
    assert "column 'not_a_col'" not in msg
    assert "cannot pickle '_thread.lock' object" in msg

    # When column_name is provided explicitly, preserve it rather than dict keys.
    with pytest.raises(TypeError) as exc_info:
        convert_to_pyarrow_array([{"inner_key": lock}], column_name="real_col")
    msg = str(exc_info.value)
    assert "column 'real_col'" in msg
    assert "column 'inner_key'" not in msg
    assert "cannot pickle '_thread.lock' object" in msg


def test_find_unserializable_target_nested_containers():
    lock = threading.Lock()
    wrapped = _Wrapper(lock)
    nested = {
        "ok": [1, 2, 3],
        "col_b": [{"arr": np.array([1, wrapped], dtype=object)}],
    }

    target, col_name, path = _find_unserializable_target(
        nested, infer_column_from_mapping=True
    )
    assert target is wrapped
    assert col_name == "col_b"
    assert path == "col_b[0]['arr'][1]"

    # With infer_column_from_mapping=False (default), top-level dict keys are not
    # treated as column names.
    target_no_col, col_none, path_no_col = _find_unserializable_target(nested)
    assert target_no_col is wrapped
    assert col_none is None
    assert path_no_col == "['col_b'][0]['arr'][1]"

    # Unserializable set item and dict key are also located.
    target_set, _, path_set = _find_unserializable_target({wrapped})
    assert target_set is wrapped
    assert path_set == "<set item>"

    target_key, _, _ = _find_unserializable_target({wrapped: 1})
    assert target_key is wrapped


def test_find_unserializable_target_cycles_continue_to_siblings():
    lock = threading.Lock()

    # Mutual dict cycle before unserializable sibling.
    a = {}
    b = {"a": a}
    a["b"] = b
    a["bad"] = lock

    target, col, path = _find_unserializable_target(a, infer_column_from_mapping=True)
    assert target is lock
    assert col == "bad"
    assert path == "bad"

    # Starting from the partner dict also finds the leaf without looping.
    outer = {"x": b}
    target_outer, col_outer, path_outer = _find_unserializable_target(
        outer, infer_column_from_mapping=True
    )
    assert target_outer is lock
    assert col_outer == "x"
    assert path_outer == "x['a']['bad']"

    # Self-referential list before unserializable sibling.
    lst = []
    lst.append(lst)
    lst.append(lock)
    target_lst, _, path_lst = _find_unserializable_target(lst)
    assert target_lst is lock
    assert path_lst == "[1]"


def test_find_unserializable_target_broken_and_long_keys():
    lock = threading.Lock()

    class _BrokenKey:
        def __str__(self):
            raise RuntimeError("str failed")

        def __repr__(self):
            raise RuntimeError("repr failed")

    # Broken __str__ / __repr__ on dict keys must not abort container traversal.
    target, col, path = _find_unserializable_target(
        {_BrokenKey(): lock}, infer_column_from_mapping=True
    )
    assert target is lock
    assert col == "<_BrokenKey>"
    assert path == "<_BrokenKey>"

    # Overly long keys are truncated.
    long_key = "k" * 500
    target_long, col_long, _ = _find_unserializable_target(
        {long_key: lock}, infer_column_from_mapping=True
    )
    assert target_long is lock
    assert col_long is not None
    assert len(col_long) < 100
    assert col_long.endswith("...")


def test_is_serializable_fast_paths_and_structured_ndarray(monkeypatch):
    import ray.data._internal.serialization_diagnostics as diag_mod

    dumps_calls = []
    real_dumps = diag_mod.cloudpickle.dumps

    def _tracking_dumps(obj):
        dumps_calls.append(obj)
        return real_dumps(obj)

    monkeypatch.setattr(diag_mod.cloudpickle, "dumps", _tracking_dumps)

    # Exact trivial types and non-object numeric ndarrays skip cloudpickle.dumps.
    for val in (
        1,
        1.5,
        True,
        "hello",
        b"bytes",
        bytearray(b"buf"),
        1 + 2j,
        None,
        np.zeros((16, 16), dtype=np.float32),
    ):
        assert _is_serializable(val) is True
    assert dumps_calls == []

    # Exact-type check: subclasses still go through cloudpickle.dumps.
    class _IntSub(int):
        pass

    assert _is_serializable(_IntSub(7)) is True
    assert len(dumps_calls) == 1

    # Structured numpy arrays with object fields (dtype.hasobject) are traversed.
    lock = threading.Lock()
    structured = np.array([(1, lock)], dtype=[("a", "i4"), ("b", "O")])
    target, _, path = _find_unserializable_target(structured)
    assert target is lock
    assert path == "[0]['b']"


def test_inspect_to_string_serializable_fallback_and_truncation(monkeypatch):
    # When inspect_serializability reports is_serializable=True, _inspect_to_string
    # returns "" so callers fall back to the original error instead of swallowing it.
    assert _inspect_to_string(123) == ""

    with pytest.raises(TypeError) as exc_info:
        raise_unserializable_data_error(
            123, TypeError("original serialization failure")
        )
    assert "original serialization failure" in str(exc_info.value)

    # Huge inspect_serializability outputs are capped with a truncation suffix.
    def _huge_inspect(obj, name=None, depth=3, print_file=None):
        print_file.write("x" * (_MAX_INSPECT_OUTPUT_CHARS + 5000))
        return False, set()

    monkeypatch.setattr(
        "ray.util.check_serialize.inspect_serializability", _huge_inspect
    )
    truncated = _inspect_to_string(object())
    assert truncated.endswith("\n... (truncated)")
    assert len(truncated) == _MAX_INSPECT_OUTPUT_CHARS + len("\n... (truncated)")


def test_size_estimator_unserializable_row_client_and_native_paths(monkeypatch):
    import ray.data._internal.size_estimator as se_mod

    row = {"ok": 1, "mesh": _Wrapper(threading.Lock())}

    # Client-mode branch uses cloudpickle.dumps directly.
    monkeypatch.setattr("ray.util.client.ray.is_connected", lambda: True)
    with pytest.raises(TypeError) as exc_info:
        SizeEstimator().add(row)

    assert type(exc_info.value) is TypeError
    msg = str(exc_info.value)
    assert "column 'mesh'" in msg
    assert "Checking Serializability of" in msg
    assert "cannot pickle '_thread.lock' object" in msg

    # Native branch uses global_worker.get_serialization_context().serialize.
    monkeypatch.setattr("ray.util.client.ray.is_connected", lambda: False)
    monkeypatch.setattr(se_mod, "_ray_initialized", True)

    class _FakeContext:
        def serialize(self, item):
            raise TypeError("cannot pickle '_thread.lock' object")

    monkeypatch.setattr(
        "ray._private.worker.global_worker.get_serialization_context",
        lambda: _FakeContext(),
    )
    with pytest.raises(TypeError) as exc_info:
        SizeEstimator().add(row)

    assert type(exc_info.value) is TypeError
    msg = str(exc_info.value)
    assert "column 'mesh'" in msg
    assert "Checking Serializability of" in msg
    assert "cannot pickle '_thread.lock' object" in msg


def test_happy_path_single_serialization_and_no_inspect_call(monkeypatch):
    def _fail_if_called(*args, **kwargs):
        raise AssertionError("inspect_serializability must not run on happy path")

    monkeypatch.setattr(
        "ray.util.check_serialize.inspect_serializability", _fail_if_called
    )

    obj_arrow = _CountingPicklable(42)
    arr = ArrowPythonObjectArray.from_objects([obj_arrow])
    assert len(arr) == 1
    assert obj_arrow.getstate_calls == 1

    monkeypatch.setattr("ray.util.client.ray.is_connected", lambda: True)
    obj_size = _CountingPicklable(99)
    est = SizeEstimator()
    est.add(obj_size)
    assert est.size_bytes() > 0
    assert obj_size.getstate_calls == 1


def test_raise_unserializable_data_error_fallback_and_pickling_error(monkeypatch):
    def _broken_inspect(*args, **kwargs):
        raise RuntimeError("inspect failed")

    monkeypatch.setattr(
        "ray.util.check_serialize.inspect_serializability", _broken_inspect
    )

    with pytest.raises(TypeError) as exc_info:
        raise_unserializable_data_error(
            {"col": threading.Lock()},
            TypeError("cannot pickle '_thread.lock' object"),
            infer_column_from_mapping=True,
        )
    assert type(exc_info.value) is TypeError
    msg = str(exc_info.value)
    assert "column 'col'" in msg
    assert "cannot pickle '_thread.lock' object" in msg

    with pytest.raises(pickle.PicklingError) as exc_info:
        raise_unserializable_data_error(
            {"col": threading.Lock()},
            pickle.PicklingError("custom pickling error"),
            infer_column_from_mapping=True,
        )
    assert type(exc_info.value) is pickle.PicklingError
    assert "custom pickling error" in str(exc_info.value)


def test_block_shaping_iterator_stage_attribution_and_passthrough():
    bad_batch = {"mesh": [_Wrapper(threading.Lock())]}
    ctx = TaskContext(task_idx=0, op_name="Map(step1)->Map(remesh_surface)")
    TaskContext.set_current(ctx)
    try:
        stage1 = _BlockShapingIterator(
            iter([bad_batch]),
            MapTransformFnDataType.Batch,
            OutputBlockSizeOption.of(target_max_block_size=1024),
            stage_name="Map(remesh_surface)",
        )
        # Wrap with a downstream shaping iterator to verify upstream attribution
        # is never overwritten by downstream fused stages.
        stage2 = _BlockShapingIterator(
            stage1,
            MapTransformFnDataType.Block,
            OutputBlockSizeOption.of(target_max_block_size=1024),
            stage_name="Map(downstream)",
        )
        with pytest.raises(TypeError) as exc_info:
            next(stage2)

        assert type(exc_info.value) is TypeError
        msg = str(exc_info.value)
        assert (
            "Failed to serialize output of operator 'Map(remesh_surface)' "
            "(in fused operator 'Map(step1)->Map(remesh_surface)', column 'mesh')"
            in msg
        )
        assert "Map(downstream)" not in msg
        assert "Checking Serializability of" in msg

        # Non-serialization TypeError from user code passes through unchanged.
        def _bad_user_iter():
            raise TypeError("unsupported operand type(s) for +: 'int' and 'str'")
            yield {}

        user_err_iter = _BlockShapingIterator(
            _bad_user_iter(),
            MapTransformFnDataType.Batch,
            OutputBlockSizeOption.of(target_max_block_size=1024),
            stage_name="Map(user_bug)",
        )
        with pytest.raises(TypeError) as user_exc:
            next(user_err_iter)
        assert (
            str(user_exc.value) == "unsupported operand type(s) for +: 'int' and 'str'"
        )
    finally:
        TaskContext.set_current(None)


def test_map_transformer_repr():
    opt = OutputBlockSizeOption.of(target_max_block_size=1024)
    named = MapTransformer(
        [
            RowMapTransformFn(
                lambda rows, ctx: rows, output_block_size_option=opt, name="Map(step1)"
            ),
            BatchMapTransformFn(
                lambda batches, ctx: batches,
                output_block_size_option=opt,
                name="MapBatches(step2)",
            ),
        ]
    )
    assert repr(named) == "MapTransformer(Map(step1)->MapBatches(step2))"

    unnamed = MapTransformer(
        [RowMapTransformFn(lambda rows, ctx: rows, output_block_size_option=opt)]
    )
    assert repr(unnamed).startswith("<")


def test_raise_unserializable_map_transformer_error_unwraps_fused_stage():
    opt = OutputBlockSizeOption.of(target_max_block_size=1024)
    lock = threading.Lock()

    def good_step(rows, ctx):
        return rows

    def bad_stage2(rows, ctx):
        return [{"l": lock} for _ in rows]

    transformer = MapTransformer(
        [
            RowMapTransformFn(
                good_step, output_block_size_option=opt, name="Map(good_step)"
            ),
            RowMapTransformFn(
                bad_stage2, output_block_size_option=opt, name="Map(bad_stage2)"
            ),
        ]
    )

    with pytest.raises(TypeError) as exc_info:
        raise_unserializable_map_transformer_error(
            transformer,
            "Map(good_step)->Map(bad_stage2)",
            TypeError("cannot pickle '_thread.lock' object"),
        )

    assert type(exc_info.value) is TypeError
    msg = str(exc_info.value)
    assert (
        "Failed to serialize UDF for operator 'Map(bad_stage2)' "
        "(in fused operator 'Map(good_step)->Map(bad_stage2)')" in msg
    )
    assert "Checking Serializability of" in msg
    assert "cannot pickle '_thread.lock' object" in msg
    assert "lock" in msg


def test_map_transformer_error_when_transform_fn_attr_fails_and_cause_preservation():
    opt = OutputBlockSizeOption.of(target_max_block_size=1024)
    lock = threading.Lock()

    def good_step(rows, ctx):
        return rows

    # Case 1: transform_fn._fn IS serializable, but an attribute on transform_fn
    # itself is unserializable. Must inspect transform_fn, not transform_fn._fn.
    bad_tf = RowMapTransformFn(
        good_step, output_block_size_option=opt, name="Map(good_step)"
    )
    bad_tf._extra_lock = lock
    transformer = MapTransformer([bad_tf])

    with pytest.raises(TypeError) as exc_info:
        raise_unserializable_map_transformer_error(
            transformer,
            "Map(good_step)",
            TypeError("cannot pickle '_thread.lock' object"),
        )
    msg = str(exc_info.value)
    assert "Failed to serialize UDF for operator 'Map(good_step)'" in msg
    assert "Checking Serializability of" in msg
    assert "cannot pickle '_thread.lock' object" in msg
    assert "_extra_lock" in msg

    # Case 2: Preserve PicklingError / OufOfBandObjectRefSerializationException when
    # __cause__ is a non-serialization exception (e.g. ValueError / RuntimeError).
    clean_transformer = MapTransformer(
        [RowMapTransformFn(good_step, output_block_size_option=opt, name="Map(ok)")]
    )

    pickling_err = pickle.PicklingError("outer pickling error")
    pickling_err.__cause__ = ValueError("inner value error")
    with pytest.raises(pickle.PicklingError) as exc_info:
        raise_unserializable_map_transformer_error(
            clean_transformer, "Map(ok)", pickling_err
        )
    assert type(exc_info.value) is pickle.PicklingError
    assert "outer pickling error" in str(exc_info.value)

    oob_err = ray.exceptions.OufOfBandObjectRefSerializationException(
        "oob ref not allowed"
    )
    oob_err.__cause__ = RuntimeError("inner runtime error")
    with pytest.raises(
        ray.exceptions.OufOfBandObjectRefSerializationException
    ) as exc_info:
        raise_unserializable_map_transformer_error(
            clean_transformer, "Map(ok)", oob_err
        )
    assert (
        type(exc_info.value) is ray.exceptions.OufOfBandObjectRefSerializationException
    )
    assert "oob ref not allowed" in str(exc_info.value)


def test_unwrap_unserializable_udf_ignores_module_globals():
    global_lock = threading.Lock()
    local_lock = threading.Lock()

    def user_fn(x):
        return local_lock

    # Build a synthetic internal Ray Data wrapper function whose globals contain an
    # unpicklable lock and whose nonlocals capture user_fn.
    ns = {"_GLOBAL_LOCK": global_lock}
    exec(
        "def _make_wrapper(udf):\n"
        "    def _internal_wrapper(x):\n"
        "        _ = _GLOBAL_LOCK\n"
        "        return udf(x)\n"
        "    _internal_wrapper.__module__ = 'ray.data._internal.fake_wrapper'\n"
        "    return _internal_wrapper\n",
        ns,
    )
    wrapper = ns["_make_wrapper"](user_fn)
    target, path = _unwrap_unserializable_udf(wrapper, path="Map(user_fn)")
    assert target is user_fn
    assert target is not global_lock
    assert path == "user_fn"

    # Even if nonlocals are serializable, globals must not be returned as the culprit.
    serializable_wrapper = ns["_make_wrapper"](lambda x: x)
    target2, path2 = _unwrap_unserializable_udf(
        serializable_wrapper, path="Map(serializable)"
    )
    assert target2 is serializable_wrapper
    assert target2 is not global_lock
    assert path2 == "Map(serializable)"


if __name__ == "__main__":
    import sys

    sys.exit(pytest.main(["-v", "-x", __file__]))
