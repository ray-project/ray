import pickle
import typing

import numpy as np
import pyarrow as pa

import ray.data._internal.object_extensions.pandas
from ray._common.serialization import pickle_dumps
from ray.data._internal.untrusted_unpickling import (  # noqa: F401  (re-exported)
    AUTOLOAD_PICKLE_OBJECT_SCALAR_ENV_VAR,
    UntrustedUnpicklingError,
    is_unpickling_forbidden,
)
from ray.data._internal.utils.arrow_utils import _check_pyarrow_version
from ray.util.annotations import PublicAPI

# First, assert Arrow version is w/in expected bounds
_check_pyarrow_version()

ARROW_PYTHON_OBJECT_EXTENSION_NAME = "ray.data.arrow_pickled_object"
# Field-metadata key that holds an Arrow extension type's name.
_ARROW_EXTENSION_NAME_KEY = b"ARROW:extension:name"


def raise_on_pickle_object_columns(table: "pa.Table") -> None:
    """Raise if ``table`` has a pickled-object column and unpickling is forbidden.

    For datasources handed tables that were built before the read (so the
    extension type was never rebuilt under the guard), such as HuggingFace
    datasets loaded by the user, and for readers that read a table's values
    without yielding it.
    """
    raise_on_pickle_object_schema(table.schema)


def raise_on_pickle_object_schema(schema: "pa.Schema") -> None:
    """Raise if ``schema`` has a pickled-object column and unpickling is forbidden.

    Like :func:`raise_on_pickle_object_columns`, for callers that hold only a
    schema, such as the read schema a source builds from table metadata. A field
    that names the type in its metadata counts too, at any nesting depth: Arrow
    rebuilds the type from that metadata when the data is next serialized.
    """
    if not is_unpickling_forbidden():
        return
    pickle_cols = [
        field.name for field in schema if _field_contains_pickle_object(field)
    ]
    if pickle_cols:
        raise UntrustedUnpicklingError(
            f"This data contains columns stored as "
            f"'{ARROW_PYTHON_OBJECT_EXTENSION_NAME}': {pickle_cols}. Reading them "
            f"requires unpickling, which can execute arbitrary code and is unsafe "
            f"with untrusted data. If you trust the source of this data, set "
            f"{AUTOLOAD_PICKLE_OBJECT_SCALAR_ENV_VAR}=1 on the driver and on all "
            f"worker nodes ('runtime_env' sets it on the workers only)."
        )


def _field_contains_pickle_object(field: "pa.Field") -> bool:
    """Return whether ``field`` names the pickled-object type in its metadata, or
    its type is or nests that type."""
    metadata = field.metadata
    if (
        metadata is not None
        and metadata.get(_ARROW_EXTENSION_NAME_KEY)
        == ARROW_PYTHON_OBJECT_EXTENSION_NAME.encode()
    ):
        return True
    return _contains_pickle_object_type(field.type)


def _contains_pickle_object_type(dtype: "pa.DataType") -> bool:
    """Return whether ``dtype`` is, or nests, the pickled-object extension type."""
    # ``BaseExtensionType`` also covers the types PyArrow defines in C++, which
    # aren't ``ExtensionType`` subclasses.
    if isinstance(dtype, pa.BaseExtensionType):
        if dtype.extension_name == ARROW_PYTHON_OBJECT_EXTENSION_NAME:
            return True
        return _contains_pickle_object_type(dtype.storage_type)
    # Dictionary-encoded columns report ``num_fields == 0``, so recurse explicitly.
    if pa.types.is_dictionary(dtype):
        return _contains_pickle_object_type(dtype.value_type)
    return any(
        _field_contains_pickle_object(dtype.field(i)) for i in range(dtype.num_fields)
    )


# Please see https://arrow.apache.org/docs/python/extending_types.html for more info
@PublicAPI(stability="alpha")
class ArrowPythonObjectType(pa.ExtensionType):
    """Defines a new Arrow extension type for Python objects.
    We do not require a parametrized type, so the constructor does not
    take any arguments
    """

    _instance: typing.Optional["ArrowPythonObjectType"] = None

    def __new__(cls) -> "ArrowPythonObjectType":
        # Every construction returns one long-lived instance. pyarrow keeps only a
        # weak reference from the C++ type to its Python instance and, once that
        # instance is gone, rebuilds it through ``__arrow_ext_deserialize__``. A
        # rebuild that refuses inside ``forbid_untrusted_unpickling()`` from such
        # an internal path (schema merge, repr) crashes the process, so the
        # instance must never die. The module creates it at import.
        if cls._instance is None:
            instance = super().__new__(cls)
            # Defines the underlying storage type as the PyArrow LargeBinary type
            pa.ExtensionType.__init__(
                instance, pa.large_binary(), ARROW_PYTHON_OBJECT_EXTENSION_NAME
            )
            cls._instance = instance
        return cls._instance

    def __init__(self) -> None:
        # ``__new__`` already initialized the shared instance.
        pass

    def __arrow_ext_serialize__(self) -> bytes:
        # Since there are no type parameters, we are free to return empty
        return b""

    @classmethod
    def __arrow_ext_deserialize__(
        cls, storage_type: pa.DataType, serialized: bytes
    ) -> "ArrowPythonObjectType":
        # pyarrow calls this while parsing the schema of a file or stream. During
        # a read that means untrusted bytes declare a column that unpickles on
        # access, so refuse it. Ray's own transport rebuilds the type outside
        # reads or under ``allow_unsafe_unpickling()``, where the flag is off.
        if is_unpickling_forbidden():
            raise UntrustedUnpicklingError(
                f"This data contains a column stored as "
                f"'{ARROW_PYTHON_OBJECT_EXTENSION_NAME}'. Reading it requires "
                f"unpickling, which can execute arbitrary code and is unsafe with "
                f"untrusted files. The read is refused even if it doesn't select "
                f"that column, because pyarrow rebuilds the type of every column in "
                f"the schema. If you trust the source of this data, set "
                f"{AUTOLOAD_PICKLE_OBJECT_SCALAR_ENV_VAR}=1 on all worker nodes "
                f"(e.g. via 'runtime_env')."
            )
        return ArrowPythonObjectType()

    def __arrow_ext_scalar_class__(self) -> type:
        """Returns the scalar class of the extension type. Indexing out of the
        PyArrow extension array will return instances of this type.
        """
        return ArrowPythonObjectScalar

    def __arrow_ext_class__(self) -> type:
        """Returns the array type of the extension type. Selecting one array
        out of the ChunkedArray that makes up a column in a Table with
        this custom type will return an instance of this type.
        """
        return ArrowPythonObjectArray

    def to_pandas_dtype(self):
        """Pandas interoperability type. This describes the Pandas counterpart
        to the Arrow type. See https://pandas.pydata.org/docs/development/extending.html
        for more information.
        """
        return ray.data._internal.object_extensions.pandas.PythonObjectDtype()

    def __reduce__(self):
        # Earlier PyArrow versions require custom pickling behavior.
        return self.__arrow_ext_deserialize__, (
            self.storage_type,
            self.__arrow_ext_serialize__(),
        )

    def __hash__(self) -> int:
        return hash((type(self), self.storage_type.id, self.extension_name))


@PublicAPI(stability="alpha")
class ArrowPythonObjectScalar(pa.ExtensionScalar):
    """Scalar class for ArrowPythonObjectType"""

    def as_py(self, **kwargs) -> typing.Any:
        # Handle None/null values
        if self.value is None:
            return None

        if not isinstance(self.value, pa.LargeBinaryScalar):
            raise RuntimeError(
                f"{type(self.value)} is not the expected LargeBinaryScalar"
            )
        return pickle.load(pa.BufferReader(self.value.as_buffer()))


@PublicAPI(stability="alpha")
class ArrowPythonObjectArray(pa.ExtensionArray):
    """Array class for ArrowPythonObjectType"""

    def from_objects(
        objects: typing.Union[np.ndarray, typing.Iterable[typing.Any]],
    ) -> "ArrowPythonObjectArray":
        if isinstance(objects, np.ndarray):
            objects = objects.tolist()
        type_ = ArrowPythonObjectType()
        all_dumped_bytes = []
        for obj in objects:
            dumped_bytes = pickle_dumps(
                obj, "Error pickling object to convert to Arrow"
            )
            all_dumped_bytes.append(dumped_bytes)
        arr = pa.array(all_dumped_bytes, type=type_.storage_type)
        return type_.wrap_array(arr)

    def to_numpy(
        self, zero_copy_only: bool = False, writable: bool = False
    ) -> np.ndarray:
        """Convert this array to a NumPy array of Python objects.

        Args:
            zero_copy_only: Unused. The objects are always unpickled into a new
                array.
            writable: Unused.

        Returns:
            A NumPy array with ``dtype=object`` that holds the unpickled objects.
        """
        arr = np.empty(len(self), dtype=object)
        arr[:] = self.to_pylist()
        return arr


try:
    pa.register_extension_type(ArrowPythonObjectType())
except pa.ArrowKeyError:
    # Already registered
    pass
