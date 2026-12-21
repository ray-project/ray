"""Unit tests for the audio DataSourceV2: reader, scanner and datasource."""

from pathlib import Path

import numpy as np
import pyarrow as pa
import pytest

from ray.data._internal.datasource_v2.common.synthesized_columns import PathColumn
from ray.data._internal.datasource_v2.formats.audio.audio_datasource_v2 import (
    AudioDatasourceV2,
)
from ray.data._internal.datasource_v2.formats.audio.audio_reader import (
    AUDIO_SCHEMA,
    AudioReader,
)
from ray.data._internal.datasource_v2.formats.audio.audio_scanner import (
    AudioScanner,
)
from ray.data.tests.unit.datasource_v2.manifest_testing import manifest_of

soundfile = pytest.importorskip("soundfile")


def _write_wav(path: Path, amplitude: np.ndarray, sample_rate: int) -> Path:
    """Write ``amplitude``, shaped (channels, samples), losslessly."""
    path.parent.mkdir(parents=True, exist_ok=True)
    soundfile.write(path, amplitude.T, sample_rate, subtype="FLOAT")
    return path


def _amplitude(channels: int, samples: int) -> np.ndarray:
    return np.arange(channels * samples, dtype="float32").reshape(channels, samples) / (
        channels * samples
    )


def _read(reader: AudioReader, *paths: Path) -> pa.Table:
    return pa.concat_tables(list(reader.read(manifest_of(*paths))))


def test_reader_yields_one_row_per_file_with_channels_first(tmp_path):
    mono = _amplitude(1, 8)
    stereo = _amplitude(2, 5)
    first = _write_wav(tmp_path / "mono.wav", mono, 8000)
    second = _write_wav(tmp_path / "stereo.wav", stereo, 16000)

    table = _read(AudioReader(), first, second)

    assert table.schema == AUDIO_SCHEMA
    assert table.column("sample_rate").to_pylist() == [8000, 16000]
    amplitudes = table.column("amplitude").combine_chunks().to_numpy()
    np.testing.assert_array_equal(amplitudes[0], mono)
    np.testing.assert_array_equal(amplitudes[1], stereo)


def test_reader_applies_projection_and_path_column(tmp_path):
    path = _write_wav(tmp_path / "a.wav", _amplitude(1, 4), 8000)
    reader = AudioReader(
        columns=["path", "sample_rate"], synthesized_columns=(PathColumn(),)
    )

    table = _read(reader, path)

    assert table.column_names == ["path", "sample_rate"]
    assert table.to_pylist() == [{"path": str(path), "sample_rate": 8000}]


@pytest.mark.parametrize("content", [b"", b"not audio"], ids=["empty", "corrupt"])
@pytest.mark.parametrize("columns", [None, []], ids=["all_columns", "count"])
def test_reader_raises_on_unreadable_file(tmp_path, content, columns):
    path = tmp_path / "bad.wav"
    path.write_bytes(content)

    with pytest.raises(soundfile.LibsndfileError):
        _read(AudioReader(columns=columns), path)


def test_datasource_plans_fixed_schema_without_opening_files(tmp_path):
    path = tmp_path / "bad.wav"
    path.write_bytes(b"not audio")
    datasource = AudioDatasourceV2([str(tmp_path)])

    schema = datasource.infer_schema(manifest_of(path))

    assert schema == AUDIO_SCHEMA
    assert isinstance(datasource.create_scanner(schema), AudioScanner)


def test_datasource_sizes_read_tasks_by_decoded_bytes(tmp_path):
    path = _write_wav(tmp_path / "a.wav", _amplitude(2, 4000), 8000)
    datasource = AudioDatasourceV2([str(tmp_path)])

    (estimate,) = datasource._size_estimator().estimate_in_memory_sizes(
        manifest_of(path)
    )

    # float32 samples plus the sample rate, not the file's on-disk bytes.
    assert estimate == pytest.approx(2 * 4000 * 4, rel=0.1)
    assert estimate != path.stat().st_size


if __name__ == "__main__":
    import sys

    sys.exit(pytest.main(["-v", __file__]))
