"""``AudioReader``: decodes each audio file into one row with ``soundfile``."""

import io
from typing import Any, Iterable, Iterator

import numpy as np
import pyarrow as pa
from typing_extensions import override

from ray.data._internal.datasource_v2.common.file_stream_reader import (
    FileStreamReader,
)
from ray.data._internal.tensor_extensions.arrow import (
    ArrowVariableShapedTensorArray,
    ArrowVariableShapedTensorType,
)
from ray.util.annotations import DeveloperAPI

AMPLITUDE_COLUMN_NAME = "amplitude"
SAMPLE_RATE_COLUMN_NAME = "sample_rate"

# The sample types ``soundfile.read`` can return.
SUPPORTED_DTYPES = ("float64", "float32", "int32", "int16")
DEFAULT_DTYPE = "float32"

_PA_TYPES = {
    "float64": pa.float64(),
    "float32": pa.float32(),
    "int32": pa.int32(),
    "int16": pa.int16(),
}

# Subtypes whose samples fit in 16 or 32 bits, which ``soundfile`` decodes to
# integers scaled to the full range of that type. Every other subtype (lossy
# codecs such as Vorbis and MP3 included) decodes to floats.
_INT16_SUBTYPES = frozenset(
    {"PCM_S8", "PCM_U8", "PCM_16", "DPCM_8", "DPCM_16", "ALAC_16"}
)
_INT32_SUBTYPES = frozenset({"PCM_24", "PCM_32", "ALAC_20", "ALAC_24", "ALAC_32"})


def validate_dtype(dtype: Any) -> str:
    """Return ``dtype`` as one of :data:`SUPPORTED_DTYPES`, or raise."""
    try:
        name = np.dtype(dtype).name
    except TypeError:
        name = str(dtype)
    if name not in SUPPORTED_DTYPES:
        raise ValueError(
            f"Unsupported audio dtype {dtype!r}. Use one of {list(SUPPORTED_DTYPES)}."
        )
    return name


def audio_schema(dtype: str = DEFAULT_DTYPE) -> pa.Schema:
    """Return the schema of a decoded file: ``amplitude`` and ``sample_rate``.

    ``amplitude`` is (channels, samples). Both lengths differ from file to file,
    so the column is variable-shaped to give every block the planned schema.
    """
    return pa.schema(
        [
            pa.field(
                AMPLITUDE_COLUMN_NAME,
                ArrowVariableShapedTensorType(_PA_TYPES[dtype], ndim=2),
            ),
            pa.field(SAMPLE_RATE_COLUMN_NAME, pa.int64()),
        ]
    )


AUDIO_SCHEMA = audio_schema()


def dtype_of_schema(schema: pa.Schema) -> str:
    """Return the sample type a schema built by :func:`audio_schema` plans."""
    value_type = schema.field(AMPLITUDE_COLUMN_NAME).type.storage_type["data"].type
    value_type = value_type.value_type
    for name, pa_type in _PA_TYPES.items():
        if pa_type == value_type:
            return name
    raise ValueError(
        f"Unsupported audio sample type {value_type}. Use one of "
        f"{list(SUPPORTED_DTYPES)}."
    )


def native_dtype(subtype: str) -> str:
    """Return the type ``soundfile`` decodes a file with this subtype to."""
    if subtype in _INT16_SUBTYPES:
        return "int16"
    if subtype in _INT32_SUBTYPES:
        return "int32"
    if subtype == "DOUBLE":
        return "float64"
    return "float32"


def widest_dtype(dtypes: Iterable[str]) -> str:
    """Return the narrowest supported type that holds every one of ``dtypes``."""
    widest = np.result_type(*[np.dtype(d) for d in dtypes]).name
    return widest if widest in SUPPORTED_DTYPES else DEFAULT_DTYPE


@DeveloperAPI
class AudioReader(FileStreamReader):
    """Reads the files a manifest assigns to one task, one row per file."""

    def __init__(
        self,
        *,
        dtype: str = DEFAULT_DTYPE,
        check_dtype: bool = False,
        **kwargs: Any,
    ):
        """Initialize the reader.

        Args:
            dtype: Type to decode samples to.
            check_dtype: If ``True``, raise on a file whose own type is wider than
                ``dtype``, since decoding it would lose precision. Set when
                ``dtype`` was inferred from a sample of the files.
            **kwargs: Arguments of :class:`FileStreamReader`.
        """
        super().__init__(**kwargs)
        self._dtype = dtype
        self._check_dtype = check_dtype
        self._schema_with_dtype = audio_schema(dtype)

    @override
    def _read_stream(self, stream: pa.NativeFile, path: str) -> Iterator[pa.Table]:
        import soundfile

        # `soundfile` can't read from a `pyarrow.NativeFile`, so the file is
        # read into memory first.
        buffer = io.BytesIO(stream.read())
        if self._check_dtype:
            self._raise_if_wider_than_dtype(buffer, path)
        # Decoded even when the projection drops both columns, so that ``count()``
        # fails on an unreadable file as V1 does.
        amplitude, sample_rate = soundfile.read(
            buffer, always_2d=True, dtype=self._dtype
        )
        # (samples, channels) -> (channels, samples)
        amplitude = amplitude.transpose((1, 0))

        yield pa.Table.from_arrays(
            [
                ArrowVariableShapedTensorArray.from_numpy([amplitude]),
                pa.array([sample_rate], type=pa.int64()),
            ],
            schema=self._schema_with_dtype,
        )

    def _raise_if_wider_than_dtype(self, buffer: io.BytesIO, path: str) -> None:
        import soundfile

        try:
            subtype = soundfile.info(buffer).subtype
        except Exception:
            # Let the decode below raise the file's own error. Not every
            # ``soundfile`` version has ``LibsndfileError`` to catch by name.
            return
        finally:
            buffer.seek(0)
        native = native_dtype(subtype)
        merged = widest_dtype([native, self._dtype])
        if merged != self._dtype:
            raise ValueError(
                f"Audio file {path!r} stores {native} samples, which don't fit in "
                f"the {self._dtype} the other files were read as. Pass "
                f"`dtype={merged!r}` (or wider) to `read_audio` to read them all as "
                "one type."
            )
