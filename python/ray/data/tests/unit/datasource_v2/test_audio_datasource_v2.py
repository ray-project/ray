"""Unit tests for the audio DataSourceV2: reader, scanner and datasource."""

import gzip
from pathlib import Path
from typing import cast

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
    audio_schema,
    dtype_of_schema,
    native_dtype,
    widest_dtype,
)
from ray.data._internal.datasource_v2.formats.audio.audio_scanner import (
    AudioScanner,
)
from ray.data._internal.tensor_extensions.arrow import ArrowVariableShapedTensorType
from ray.data.tests.unit.datasource_v2.manifest_testing import manifest_of

soundfile = pytest.importorskip("soundfile")


def _write_wav(path: Path, amplitude: np.ndarray, sample_rate: int) -> Path:
    """Write ``amplitude``, shaped (channels, samples), losslessly."""
    path.parent.mkdir(parents=True, exist_ok=True)
    soundfile.write(path, amplitude.T, sample_rate, subtype="FLOAT")
    return path


def _write_pcm(path: Path, subtype: str, channels: int = 1, samples: int = 8) -> Path:
    soundfile.write(path, np.zeros((samples, channels)), 8000, subtype=subtype)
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


def test_datasource_plans_float32_when_no_sampled_file_is_readable(tmp_path):
    path = tmp_path / "bad.wav"
    path.write_bytes(b"not audio")
    datasource = AudioDatasourceV2([str(tmp_path)])

    schema = datasource.infer_schema(manifest_of(path))

    assert schema == AUDIO_SCHEMA
    assert isinstance(datasource.create_scanner(schema), AudioScanner)


@pytest.mark.parametrize(
    "subtype, expected",
    [
        ("PCM_16", "int16"),
        ("PCM_U8", "int16"),
        ("PCM_24", "int32"),
        ("PCM_32", "int32"),
        ("FLOAT", "float32"),
        ("DOUBLE", "float64"),
        ("VORBIS", "float32"),
        ("MPEG_LAYER_III", "float32"),
    ],
)
def test_native_dtype_follows_the_stored_subtype(subtype, expected):
    assert native_dtype(subtype) == expected


@pytest.mark.parametrize(
    "dtypes, expected",
    [
        (["int16"], "int16"),
        (["int16", "int32"], "int32"),
        (["int16", "float32"], "float32"),
        (["int32", "float32"], "float64"),
        (["float32", "float64"], "float64"),
    ],
)
def test_widest_dtype_holds_every_input(dtypes, expected):
    assert widest_dtype(dtypes) == expected


def test_datasource_infers_widest_dtype_from_sampled_files(tmp_path):
    narrow = _write_pcm(tmp_path / "a.wav", "PCM_16")
    wide = _write_pcm(tmp_path / "b.wav", "FLOAT")
    datasource = AudioDatasourceV2([str(tmp_path)])

    only_narrow = datasource.infer_schema(manifest_of(narrow))
    both = datasource.infer_schema(manifest_of(narrow, wide))

    assert only_narrow == audio_schema("int16")
    assert both == audio_schema("float32")


def test_datasource_skips_unreadable_files_when_inferring_dtype(tmp_path):
    good = _write_pcm(tmp_path / "a.wav", "PCM_16")
    bad = tmp_path / "bad.wav"
    bad.write_bytes(b"not audio")
    datasource = AudioDatasourceV2([str(tmp_path)])

    assert datasource.infer_schema(manifest_of(bad, good)) == audio_schema("int16")


def test_dtype_argument_overrides_inference(tmp_path):
    path = _write_pcm(tmp_path / "a.wav", "PCM_16")
    datasource = AudioDatasourceV2([str(tmp_path)], dtype="float64")

    schema = datasource.infer_schema(manifest_of(path))

    assert schema == audio_schema("float64")
    assert datasource.create_scanner(schema).check_dtype is False


def test_dtype_argument_rejects_unsupported_types():
    with pytest.raises(ValueError, match="Unsupported audio dtype"):
        AudioDatasourceV2(["/tmp"], dtype="uint8")


def test_reader_keeps_the_stored_integer_samples(tmp_path):
    path = tmp_path / "a.wav"
    soundfile.write(path, np.array([[0], [1000], [-1000]], dtype="int16"), 8000)

    table = _read(AudioReader(dtype="int16", check_dtype=True), path)

    (amplitude,) = table.column("amplitude").combine_chunks().to_numpy()
    assert amplitude.dtype == np.int16
    np.testing.assert_array_equal(amplitude, [[0, 1000, -1000]])


def test_reader_raises_on_file_wider_than_the_inferred_dtype(tmp_path):
    path = _write_pcm(tmp_path / "a.wav", "FLOAT")

    with pytest.raises(ValueError, match="dtype='float32'"):
        _read(AudioReader(dtype="int16", check_dtype=True), path)


def test_reader_narrows_to_an_explicit_dtype(tmp_path):
    path = _write_pcm(tmp_path / "a.wav", "FLOAT")

    table = _read(AudioReader(dtype="int16", check_dtype=False), path)

    assert table.schema == audio_schema("int16")


def test_reader_suggests_the_merged_dtype_not_the_files_own(tmp_path):
    path = _write_pcm(tmp_path / "a.wav", "PCM_24")

    # Reading float files as int32 would truncate them; the merge is float64.
    with pytest.raises(ValueError, match="dtype='float64'"):
        _read(AudioReader(dtype="float32", check_dtype=True), path)


@pytest.mark.parametrize(
    "subtype, dtype, bytes_per_sample",
    [("PCM_16", "int16", 2), ("FLOAT", "float32", 4), ("DOUBLE", "float64", 8)],
)
def test_size_estimate_follows_the_planned_dtype(
    tmp_path, subtype, dtype, bytes_per_sample
):
    path = _write_pcm(tmp_path / "a.wav", subtype, channels=2, samples=4000)
    datasource = AudioDatasourceV2([str(tmp_path)])
    datasource.infer_schema(manifest_of(path))

    (estimate,) = datasource._size_estimator().estimate_in_memory_sizes(
        manifest_of(path)
    )

    assert estimate == pytest.approx(2 * 4000 * bytes_per_sample, rel=0.1)


def test_size_estimate_honors_open_stream_args(tmp_path):
    path = tmp_path / "a.wav"
    plain = _write_pcm(tmp_path / "plain.wav", "FLOAT", channels=2, samples=4000)
    path.write_bytes(gzip.compress(plain.read_bytes()))
    datasource = AudioDatasourceV2(
        [str(tmp_path)], open_stream_args={"compression": "gzip"}
    )
    datasource.infer_schema(manifest_of(path))

    (estimate,) = datasource._size_estimator().estimate_in_memory_sizes(
        manifest_of(path)
    )

    assert estimate > path.stat().st_size


def test_datasource_does_not_open_compressed_files_to_infer_the_dtype(
    tmp_path, monkeypatch
):
    """Reading a header from a compressed file decompresses it whole on the driver."""
    plain = _write_pcm(tmp_path / "plain.wav", "PCM_16", channels=1, samples=100)
    compressed = tmp_path / "a.wav.gz"
    compressed.write_bytes(gzip.compress(plain.read_bytes()))
    datasource = AudioDatasourceV2([str(tmp_path)])
    opened = []
    real_open = datasource._filesystem.open_input_file
    monkeypatch.setattr(
        datasource._filesystem,
        "open_input_file",
        lambda path: opened.append(path) or real_open(path),
    )

    # Only the compressed file: nothing is read, so the type is the default.
    assert datasource.infer_schema(manifest_of(compressed)) == AUDIO_SCHEMA
    assert opened == []

    # Mixed: the uncompressed file decides.
    assert datasource.infer_schema(manifest_of(compressed, plain)) == audio_schema(
        "int16"
    )
    assert opened == [str(plain)]


def test_dtype_of_schema_round_trips_and_rejects_other_types():
    for dtype in ("float64", "float32", "int32", "int16"):
        assert dtype_of_schema(audio_schema(dtype)) == dtype

    unsupported = pa.schema(
        [pa.field("amplitude", ArrowVariableShapedTensorType(pa.float16(), ndim=2))]
    )
    with pytest.raises(ValueError, match="Unsupported audio sample type"):
        dtype_of_schema(unsupported)


def test_integer_dtypes_scale_to_the_full_range_of_the_type(tmp_path):
    path = tmp_path / "a.wav"
    soundfile.write(path, np.array([[1000]], dtype="int16"), 8000)

    as_int16 = _read(AudioReader(dtype="int16"), path).column("amplitude")
    as_int32 = _read(AudioReader(dtype="int32"), path).column("amplitude")

    (small,) = as_int16.combine_chunks().to_numpy()
    (large,) = as_int32.combine_chunks().to_numpy()
    assert small[0, 0] == 1000
    assert large[0, 0] == 1000 * 65536


def test_read_audio_refuses_dtype_on_the_v1_reader(restore_data_context):
    import ray

    restore_data_context.use_datasource_v2 = False

    with pytest.raises(ValueError, match="requires the DataSourceV2 reader"):
        ray.data.read_audio("/tmp", dtype="int16")


def test_read_audio_routes_to_v2_and_forwards_read_options(
    monkeypatch, restore_data_context, tmp_path
):
    from unittest.mock import Mock

    from ray.data import read_api

    result = object()
    captured = {}

    def _read_datasource_v2(datasource, **kwargs):
        captured["datasource"] = datasource
        captured["kwargs"] = kwargs
        return result

    monkeypatch.setattr(read_api, "_read_datasource_v2", _read_datasource_v2)
    restore_data_context.use_datasource_v2 = True
    partition_filter = Mock()

    actual = read_api.read_audio(
        str(tmp_path),
        dtype="int16",
        partition_filter=partition_filter,
        include_paths=True,
        shuffle="files",
        file_extensions=["wav"],
        ignore_missing_paths=True,
        concurrency=4,
        override_num_blocks=3,
        arrow_open_stream_args={"compression": "gzip"},
    )

    datasource = captured["datasource"]
    assert actual is result
    assert isinstance(datasource, AudioDatasourceV2)
    assert datasource.paths == [str(tmp_path)]
    assert datasource.file_extensions == ["wav"]
    assert datasource.shuffle == "files"
    assert datasource._dtype == "int16"
    assert datasource._open_stream_args == {"compression": "gzip"}
    assert datasource._ignore_missing_paths is True
    schema = cast(pa.Schema, datasource.infer_schema(None))
    assert schema.names == ["amplitude", "sample_rate", "path"]
    assert captured["kwargs"]["concurrency"] == 4
    assert captured["kwargs"]["partition_filter"] is partition_filter


if __name__ == "__main__":
    import sys

    sys.exit(pytest.main(["-v", __file__]))
