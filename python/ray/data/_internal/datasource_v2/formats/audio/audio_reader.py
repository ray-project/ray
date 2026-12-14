"""``AudioReader``: decodes each audio file into one row with ``soundfile``."""

import io
from typing import Iterator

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

# ``amplitude`` is (channels, samples). Both lengths differ from file to file,
# so the column is variable-shaped to give every block the planned schema.
AUDIO_SCHEMA = pa.schema(
    [
        pa.field(
            AMPLITUDE_COLUMN_NAME, ArrowVariableShapedTensorType(pa.float32(), ndim=2)
        ),
        pa.field(SAMPLE_RATE_COLUMN_NAME, pa.int64()),
    ]
)


@DeveloperAPI
class AudioReader(FileStreamReader):
    """Reads the files a manifest assigns to one task, one row per file."""

    @override
    def _read_stream(self, stream: pa.NativeFile, path: str) -> Iterator[pa.Table]:
        import soundfile

        # Decoded even when the projection drops both columns, so that ``count()``
        # fails on an unreadable file as V1 does.
        # `soundfile` can't read from a `pyarrow.NativeFile`, so the file is
        # read into memory first.
        amplitude, sample_rate = soundfile.read(
            io.BytesIO(stream.read()), always_2d=True, dtype="float32"
        )
        # (samples, channels) -> (channels, samples)
        amplitude = amplitude.transpose((1, 0))

        yield pa.Table.from_arrays(
            [
                ArrowVariableShapedTensorArray.from_numpy([amplitude]),
                pa.array([sample_rate], type=pa.int64()),
            ],
            schema=AUDIO_SCHEMA,
        )
