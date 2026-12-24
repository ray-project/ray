import collections.abc
import inspect
import io
import itertools
import pickle
from typing import TYPE_CHECKING, Any, NamedTuple, Optional, Set, Tuple

import numpy as np

import ray.cloudpickle as cloudpickle
import ray.exceptions
from ray.data._internal.execution.interfaces.task_context import TaskContext

if TYPE_CHECKING:
    from ray.data._internal.execution.operators.map_transformer import MapTransformer

_MAX_CONTAINER_INSPECT_DEPTH = 4
_MAX_CONTAINER_INSPECT_ITEMS = 1000
_MAX_UDF_UNWRAP_DEPTH = 8
_UDF_INSPECT_DEPTH = 5
_MAX_KEY_DISPLAY_CHARS = 80
_MAX_INSPECT_OUTPUT_CHARS = 8192
_SERIALIZATION_INFO_ATTR = "_ray_data_serialization_info"

_TRIVIALLY_SERIALIZABLE_TYPES = {
    int,
    float,
    bool,
    str,
    bytes,
    bytearray,
    complex,
    type(None),
}

_PLAIN_CONTAINER_TYPES = {
    dict,
    list,
    tuple,
    set,
    frozenset,
    np.ndarray,
    np.void,
}

SERIALIZATION_ERROR_TYPES = (
    TypeError,
    pickle.PicklingError,
    ray.exceptions.OufOfBandObjectRefSerializationException,
)


class _SerializationErrorInfo(NamedTuple):
    column_name: Optional[str]
    inspect_output: str
    base_error_msg: str


def _is_serializable(obj: Any) -> bool:
    obj_type = type(obj)
    if obj_type in _TRIVIALLY_SERIALIZABLE_TYPES:
        return True
    if obj_type is np.ndarray and not obj.dtype.hasobject:
        return True
    try:
        cloudpickle.dumps(obj)
        return True
    except Exception:
        return False


def _truncate(text: str, max_chars: int) -> str:
    if len(text) <= max_chars:
        return text
    return text[:max_chars] + "..."


def _safe_key_str(key: Any) -> str:
    try:
        return _truncate(str(key), _MAX_KEY_DISPLAY_CHARS)
    except Exception:
        return f"<{type(key).__name__}>"


def _safe_key_repr(key: Any) -> str:
    try:
        return _truncate(repr(key), _MAX_KEY_DISPLAY_CHARS)
    except Exception:
        return f"<{type(key).__name__}>"


def _is_internal_ray_data_module(module_name: Optional[str]) -> bool:
    if not module_name:
        return False
    return module_name.startswith("ray.data.") and not module_name.startswith(
        "ray.data.tests."
    )


def _public_serialization_exc_cls(error: Exception) -> Optional[type]:
    if isinstance(error, TypeError):
        return TypeError
    if isinstance(error, pickle.PicklingError):
        return pickle.PicklingError
    if isinstance(error, ray.exceptions.OufOfBandObjectRefSerializationException):
        return ray.exceptions.OufOfBandObjectRefSerializationException
    return None


def _is_traversable_container(obj: Any) -> bool:
    if isinstance(obj, (collections.abc.Mapping, list, tuple, set, frozenset)):
        return True
    if isinstance(obj, np.ndarray) and obj.dtype.hasobject:
        return True
    if isinstance(obj, np.void) and obj.dtype.hasobject and obj.dtype.names:
        return True
    return False


def _find_unserializable_target_impl(
    obj: Any,
    *,
    column_name: Optional[str],
    path: Optional[str],
    depth: int,
    max_depth: int,
    max_items: int,
    infer_column_from_mapping: bool,
    seen: Set[int],
) -> Tuple[Any, Optional[str], Optional[str], bool]:
    if not _is_traversable_container(obj) or depth >= max_depth:
        return obj, column_name, path, True

    obj_id = id(obj)
    if obj_id in seen:
        return obj, column_name, path, False
    seen.add(obj_id)

    fallback: Optional[Tuple[Any, Optional[str], Optional[str]]] = None

    def _descend_unserializable(
        child: Any,
        child_col: Optional[str],
        child_path: Optional[str],
    ) -> Optional[Tuple[Any, Optional[str], Optional[str], bool]]:
        nonlocal fallback
        res_obj, res_col, res_path, found = _find_unserializable_target_impl(
            child,
            column_name=child_col,
            path=child_path,
            depth=depth + 1,
            max_depth=max_depth,
            max_items=max_items,
            infer_column_from_mapping=False,
            seen=seen,
        )
        if found:
            return res_obj, res_col, res_path, True
        if fallback is None:
            fallback = (res_obj, res_col, res_path)
        return None

    try:
        if isinstance(obj, collections.abc.Mapping):
            for key, val in itertools.islice(obj.items(), max_items):
                if id(val) not in seen and not _is_serializable(val):
                    if depth == 0 and column_name is None and infer_column_from_mapping:
                        col = _safe_key_str(key)
                        child_path = col
                    else:
                        col = column_name
                        key_repr = _safe_key_repr(key)
                        child_path = f"{path}[{key_repr}]" if path else f"[{key_repr}]"
                    hit = _descend_unserializable(val, col, child_path)
                    if hit is not None:
                        return hit
                if id(key) not in seen and not _is_serializable(key):
                    key_repr = _safe_key_repr(key)
                    key_path = f"{path}.<key {key_repr}>" if path else key_repr
                    hit = _descend_unserializable(key, column_name, key_path)
                    if hit is not None:
                        return hit
        elif isinstance(obj, (list, tuple)):
            for idx, elem in enumerate(itertools.islice(obj, max_items)):
                if id(elem) not in seen and not _is_serializable(elem):
                    child_path = f"{path}[{idx}]" if path else f"[{idx}]"
                    hit = _descend_unserializable(elem, column_name, child_path)
                    if hit is not None:
                        return hit
        elif isinstance(obj, (set, frozenset)):
            for elem in itertools.islice(obj, max_items):
                if id(elem) not in seen and not _is_serializable(elem):
                    child_path = f"{path}[<set item>]" if path else "<set item>"
                    hit = _descend_unserializable(elem, column_name, child_path)
                    if hit is not None:
                        return hit
        elif isinstance(obj, np.ndarray) and obj.dtype.hasobject:
            for idx, elem in enumerate(itertools.islice(obj.flat, max_items)):
                if id(elem) not in seen and not _is_serializable(elem):
                    child_path = f"{path}[{idx}]" if path else f"[{idx}]"
                    hit = _descend_unserializable(elem, column_name, child_path)
                    if hit is not None:
                        return hit
        elif isinstance(obj, np.void) and obj.dtype.hasobject and obj.dtype.names:
            for field_name in itertools.islice(obj.dtype.names, max_items):
                field_val = obj[field_name]
                if id(field_val) not in seen and not _is_serializable(field_val):
                    child_path = (
                        f"{path}[{field_name!r}]" if path else f"[{field_name!r}]"
                    )
                    hit = _descend_unserializable(field_val, column_name, child_path)
                    if hit is not None:
                        return hit
    except Exception:
        pass

    if fallback is not None:
        return fallback[0], fallback[1], fallback[2], False
    if type(obj) not in _PLAIN_CONTAINER_TYPES:
        return obj, column_name, path, True
    return obj, column_name, path, False


def _find_unserializable_target(
    obj: Any,
    *,
    column_name: Optional[str] = None,
    path: Optional[str] = None,
    depth: int = 0,
    max_depth: int = _MAX_CONTAINER_INSPECT_DEPTH,
    max_items: int = _MAX_CONTAINER_INSPECT_ITEMS,
    infer_column_from_mapping: bool = False,
) -> Tuple[Any, Optional[str], Optional[str]]:
    """Locate the innermost unserializable value inside nested containers.

    ``ray.util.inspect_serializability`` inspects object attributes and
    function closures, not container elements (``dict``, ``list``, ``tuple``,
    ``set``, or object-dtype ``numpy.ndarray``). Drilling through containers
    here pinpoints both the offending column name (when ``obj`` represents a
    mapping row) and the nested object causing serialization failure.
    """
    target, detected_col, target_path, _ = _find_unserializable_target_impl(
        obj,
        column_name=column_name,
        path=path,
        depth=depth,
        max_depth=max_depth,
        max_items=max_items,
        infer_column_from_mapping=infer_column_from_mapping,
        seen=set(),
    )
    return target, detected_col, target_path


def _inspect_to_string(
    obj: Any,
    *,
    name: Optional[str] = None,
    depth: int = 3,
) -> str:
    """Run ``ray.util.inspect_serializability`` safely and capture its output."""
    try:
        from ray.util.check_serialize import inspect_serializability

        sio = io.StringIO()
        is_serializable, _ = inspect_serializability(
            obj, name=name, depth=depth, print_file=sio
        )
        if is_serializable:
            return ""
        output = sio.getvalue()
        if len(output) > _MAX_INSPECT_OUTPUT_CHARS:
            return output[:_MAX_INSPECT_OUTPUT_CHARS] + "\n... (truncated)"
        return output
    except Exception:
        return ""


def _format_operator_qualifier(
    stage_name: Optional[str],
    op_name: Optional[str],
    column_name: Optional[str] = None,
) -> str:
    details = []
    if stage_name and op_name and op_name != stage_name:
        details.append(f"in fused operator '{op_name}'")
    if column_name is not None:
        details.append(f"column '{column_name}'")
    return f" ({', '.join(details)})" if details else ""


def format_operator_output_serialization_error(
    *,
    stage_name: Optional[str] = None,
    op_name: Optional[str] = None,
    column_name: Optional[str] = None,
    inspect_output: str = "",
    base_error_msg: str = "",
    context_msg: Optional[str] = None,
) -> str:
    """Build a clear error message for an unserializable operator output."""
    effective_stage = stage_name or op_name
    qualifier = _format_operator_qualifier(
        effective_stage, op_name, column_name=column_name
    )
    if effective_stage:
        header = (
            f"Failed to serialize output of operator '{effective_stage}'{qualifier}"
        )
    elif context_msg:
        header = f"{context_msg}{qualifier}"
    else:
        header = f"Failed to serialize object{qualifier}"

    if inspect_output:
        return f"{header}:\n{inspect_output}"
    if base_error_msg:
        return f"{header}: {base_error_msg}"
    return header


def attach_stage_context_if_serialization_error(
    error: Exception,
    stage_name: Optional[str],
    op_name: Optional[str],
) -> Optional[Exception]:
    """Return a plain public exception with stage context if ``error`` was
    produced by ``raise_unserializable_data_error``, else ``None``.

    The returned exception omits the internal diagnostic marker so downstream
    stages in a fused pipeline will not overwrite the offending stage's name.
    """
    info: Optional[_SerializationErrorInfo] = getattr(
        error, _SERIALIZATION_INFO_ATTR, None
    )
    if info is None:
        return None

    exc_cls = _public_serialization_exc_cls(error) or TypeError
    msg = format_operator_output_serialization_error(
        stage_name=stage_name,
        op_name=op_name,
        column_name=info.column_name,
        inspect_output=info.inspect_output,
        base_error_msg=info.base_error_msg,
    )
    return exc_cls(msg)


def raise_unserializable_data_error(
    obj: Any,
    original_error: Exception,
    *,
    column_name: Optional[str] = None,
    context_msg: Optional[str] = None,
    infer_column_from_mapping: bool = False,
) -> None:
    """Inspect an unserializable data object and raise an enriched error.

    Only called on the error path when serialization has already failed.
    """
    exc_cls = _public_serialization_exc_cls(original_error)
    if exc_cls is None:
        raise original_error

    target, detected_column, target_path = _find_unserializable_target(
        obj,
        column_name=column_name,
        path=column_name,
        infer_column_from_mapping=infer_column_from_mapping,
    )
    inspect_output = _inspect_to_string(target, name=target_path)

    task_ctx = TaskContext.get_current()
    op_name = task_ctx.op_name if task_ctx is not None else None
    base_error_msg = str(original_error)

    msg = format_operator_output_serialization_error(
        stage_name=op_name,
        op_name=op_name,
        column_name=detected_column,
        inspect_output=inspect_output,
        base_error_msg=base_error_msg,
        context_msg=context_msg,
    )

    err = exc_cls(msg)
    setattr(
        err,
        _SERIALIZATION_INFO_ATTR,
        _SerializationErrorInfo(
            column_name=detected_column,
            inspect_output=inspect_output,
            base_error_msg=base_error_msg,
        ),
    )
    raise err from original_error


def _unwrap_unserializable_udf(
    obj: Any,
    *,
    path: Optional[str] = None,
    depth: int = 0,
    seen: Optional[Set[int]] = None,
) -> Tuple[Any, Optional[str]]:
    """Unwrap internal Ray Data wrapper functions/specs to reach user code.

    ``MapTransformer`` wraps user UDFs inside internal functions such as
    ``_generate_transform_fn_for_map_batches.<locals>.transform_fn`` and
    ``_wrapped_udf_map_fn`` (and ``UDFSpec`` / ``_CallableClassSpec`` for actor
    callables). Unwrapping these internal layers on the error path lets
    ``inspect_serializability`` report the user's actual function or captured
    variable instead of stopping on Ray Data's internal wrapper list.
    """
    if seen is None:
        seen = set()
    obj_id = id(obj)
    if depth >= _MAX_UDF_UNWRAP_DEPTH or obj_id in seen:
        return obj, path
    seen.add(obj_id)

    try:
        if _is_traversable_container(obj):
            leaf, _, leaf_path = _find_unserializable_target(obj, path=path)
            if leaf is not obj:
                return _unwrap_unserializable_udf(
                    leaf, path=leaf_path, depth=depth + 1, seen=seen
                )
            return obj, path

        if inspect.isfunction(obj) and _is_internal_ray_data_module(
            getattr(obj, "__module__", None)
        ):
            closure = inspect.getclosurevars(obj)
            for var_name, var_val in closure.nonlocals.items():
                if not _is_serializable(var_val):
                    child_path = var_name
                    if inspect.isfunction(var_val) and not _is_internal_ray_data_module(
                        getattr(var_val, "__module__", None)
                    ):
                        child_path = getattr(var_val, "__name__", None) or var_name
                    return _unwrap_unserializable_udf(
                        var_val, path=child_path, depth=depth + 1, seen=seen
                    )
            return obj, path

        if not inspect.isfunction(obj) and not inspect.isclass(obj):
            if _is_internal_ray_data_module(getattr(type(obj), "__module__", None)):
                attrs = getattr(obj, "__dict__", None)
                if isinstance(attrs, dict):
                    for attr_name, attr_val in attrs.items():
                        if not _is_serializable(attr_val):
                            child_path = f"{path}.{attr_name}" if path else attr_name
                            return _unwrap_unserializable_udf(
                                attr_val, path=child_path, depth=depth + 1, seen=seen
                            )
    except Exception:
        pass

    return obj, path


def raise_unserializable_map_transformer_error(
    map_transformer: "MapTransformer",
    op_name: str,
    original_error: Exception,
) -> None:
    """Inspect a non-serializable ``MapTransformer`` and raise a clearer error.

    Only called on the error path when ``ray.put(self._map_transformer)`` fails.
    """
    stage_name: Optional[str] = None
    target: Any = map_transformer
    target_path: Optional[str] = op_name

    for transform_fn in map_transformer.get_transform_fns():
        if not _is_serializable(transform_fn):
            stage_name = transform_fn.name or op_name
            if not _is_serializable(transform_fn._fn):
                target, target_path = _unwrap_unserializable_udf(
                    transform_fn._fn, path=stage_name
                )
            else:
                target, target_path = _unwrap_unserializable_udf(
                    transform_fn, path=stage_name
                )
            break
    else:
        init_fn = getattr(map_transformer, "_init_fn", None)
        if init_fn is not None and not _is_serializable(init_fn):
            stage_name = op_name
            target, target_path = _unwrap_unserializable_udf(init_fn, path=op_name)

    effective_stage = stage_name or op_name
    qualifier = _format_operator_qualifier(effective_stage, op_name)
    inspect_output = _inspect_to_string(
        target, name=target_path, depth=_UDF_INSPECT_DEPTH
    )

    if (
        original_error.__cause__ is not None
        and _public_serialization_exc_cls(original_error.__cause__) is not None
    ):
        cause = original_error.__cause__
    else:
        cause = original_error
    exc_cls = _public_serialization_exc_cls(cause) or TypeError
    if inspect_output:
        msg = (
            f"Failed to serialize UDF for operator '{effective_stage}'{qualifier}:\n"
            f"{inspect_output}"
        )
    else:
        msg = (
            f"Failed to serialize UDF for operator '{effective_stage}'{qualifier}: "
            f"{cause}"
        )
    raise exc_cls(msg) from cause
