import numpy as np
import pyarrow as pa
import pyarrow.csv as pacsv
import pyarrow.parquet as pq
import pytest

import ray
from ray.data._internal.util import rows_same
from ray.data.tests.conftest import *  # noqa
from ray.tests.conftest import *  # noqa

TABLE = pa.table({"id": [1, 2]})

# Writers by file suffix. Files with any other suffix get two lines of text.
WRITERS = {
    ".parquet": lambda path: pq.write_table(TABLE, path),
    ".csv": lambda path: pacsv.write_csv(TABLE, path),
    ".jsonl": lambda path: TABLE.to_pandas().to_json(
        path, orient="records", lines=True
    ),
    ".npy": lambda path: np.save(path, np.array([1, 2])),
}


@pytest.fixture
def write_files(tmp_path):
    """Write each named file under ``tmp_path`` in the format its suffix names."""

    def write(names):
        for name in names:
            path = tmp_path / name
            path.parent.mkdir(parents=True, exist_ok=True)
            WRITERS.get(path.suffix, lambda p: p.write_text("1\n2\n"))(path)

    return write


@pytest.mark.parametrize(
    "files, paths, format, kwargs, reader, reader_paths",
    [
        pytest.param(
            ["a.parquet", "b.parquet"],
            ["."],
            None,
            {},
            ray.data.read_parquet,
            ["."],
            id="parquet",
        ),
        pytest.param(["a.csv"], ["."], None, {}, ray.data.read_csv, ["."], id="csv"),
        pytest.param(
            ["a.jsonl"], ["."], None, {}, ray.data.read_json, ["."], id="json"
        ),
        pytest.param(["a.txt"], ["."], None, {}, ray.data.read_text, ["."], id="text"),
        pytest.param(
            ["a.npy"], ["."], None, {}, ray.data.read_numpy, ["."], id="numpy"
        ),
        pytest.param(
            ["a.csv", "_SUCCESS", ".a.csv.crc"],
            ["."],
            None,
            {},
            ray.data.read_csv,
            ["a.csv"],
            id="skips_hidden_files",
        ),
        pytest.param(
            ["t.parquet/part-0.parquet"],
            ["."],
            None,
            {},
            ray.data.read_parquet,
            ["."],
            id="directory_named_like_a_file",
        ),
        pytest.param(
            ["a.csv"],
            ["a.csv", "missing.csv"],
            None,
            {"ignore_missing_paths": True},
            ray.data.read_csv,
            ["a.csv"],
            id="ignore_missing_paths",
        ),
        pytest.param(
            ["a.csv"],
            ["."],
            None,
            {"include_paths": True},
            ray.data.read_csv,
            ["."],
            id="include_paths",
        ),
        pytest.param(
            ["a.parquet", "b.csv", "c.md"],
            ["."],
            "csv",
            {},
            ray.data.read_csv,
            ["b.csv"],
            id="format_reads_only_its_files",
        ),
    ],
)
def test_read_files(
    ray_start_regular_shared,
    tmp_path,
    write_files,
    files,
    paths,
    format,
    kwargs,
    reader,
    reader_paths,
):
    write_files(files)

    actual = ray.data.read_files(
        [str(tmp_path / path) for path in paths], format=format, **kwargs
    )

    expected = reader([str(tmp_path / path) for path in reader_paths], **kwargs)
    assert rows_same(actual.to_pandas(), expected.to_pandas())


@pytest.mark.parametrize(
    "files, format, match",
    [
        pytest.param(
            ["a.parquet", "b.csv"],
            None,
            r"more than one format: csv \('.*b\.csv'\), parquet \('.*a\.parquet'\)",
            id="mixed_formats",
        ),
        pytest.param(
            ["a.parquet", "notes.md"],
            None,
            r"format of '.*notes\.md'",
            id="unknown_extension",
        ),
        # Both read_audio and read_videos claim ``.rm``.
        pytest.param(
            ["clip.rm"], None, r"format of '.*clip\.rm'", id="extension_of_two_formats"
        ),
        pytest.param([], None, "No files found", id="no_files"),
        # The check looks only for the log directory, so any file in it will do.
        pytest.param(
            ["_delta_log/00000000000000000000.json", "part-0.parquet"],
            None,
            r"is a Delta Lake table\. Read it with `ray\.data\.read_delta`",
            id="delta_table",
        ),
        pytest.param(
            [".hoodie/hoodie.properties", "part-0.parquet"],
            None,
            r"is a Hudi table\. Read it with `ray\.data\.read_hudi`",
            id="hudi_table",
        ),
        # Iceberg isn't checked for: its metadata files make the format mixed.
        pytest.param(
            ["metadata/v1.metadata.json", "metadata/snap-1.avro", "data/0.parquet"],
            None,
            r"more than one format: avro \(.*\), json \(.*\), parquet",
            id="iceberg_table",
        ),
        pytest.param(
            ["a.parquet"],
            "binary",
            "Unsupported format 'binary'",
            id="unsupported_format",
        ),
    ],
)
def test_read_files_errors(tmp_path, write_files, files, format, match):
    write_files(files)

    with pytest.raises(ValueError, match=match):
        ray.data.read_files(str(tmp_path), format=format)


if __name__ == "__main__":
    import sys

    sys.exit(pytest.main(["-v", __file__]))
