"""Write the CSV and JSONL inputs of the ``read_{csv,json}_*`` release tests.

Run once, by hand, on a cluster that can write the output bucket. The output
is a {CSV, JSONL} x {plain, gzip} x {512 MiB, 2 GiB per file} copy of the
source table:

    <output-root>/{csv,csv_gzip,jsonl,jsonl_gzip}/sf100/lineitem_{512mib,2gib}/
"""

import argparse
import io
import math
from typing import Any, Dict

import pyarrow as pa
import pyarrow.csv as pacsv

import ray
from ray.data import DataContext, Dataset
from ray.data.datasource import FilenameProvider

SOURCE = "s3://ray-benchmark-data/tpch/parquet/sf100/lineitem"
OUTPUT_ROOT = "s3://ray-benchmark-data/tpch"
TARGET_FILE_BYTES = {"512mib": 512 * 1024**2, "2gib": 2 * 1024**3}
# (format, encoding) -> (output directory, file extension).
OUTPUTS = {
    ("csv", "plain"): ("csv", "csv"),
    ("csv", "gzip"): ("csv_gzip", "csv.gz"),
    ("json", "plain"): ("jsonl", "jsonl"),
    ("json", "gzip"): ("jsonl_gzip", "jsonl.gz"),
}
SAMPLE_ROWS = 100_000


def encoded_bytes_per_row(sample: pa.Table, fmt: str) -> float:
    """Uncompressed bytes per row of ``sample`` as written by ``fmt``."""
    if fmt == "csv":
        buf = io.BytesIO()
        pacsv.write_csv(sample, buf)
        size = buf.tell()
    else:
        # Same encoding as JSONDatasink: pandas records, one per line.
        size = len(sample.to_pandas().to_json(orient="records", lines=True).encode())
    return size / sample.num_rows


def num_files(num_rows: int, bytes_per_row: float, target_file_bytes: int) -> int:
    return max(1, math.ceil(num_rows * bytes_per_row / target_file_bytes))


def write(ds: Dataset, fmt: str, path: str, extension: str, compressed: bool) -> None:
    kwargs: Dict[str, Any] = {
        "filename_provider": FilenameProvider(file_format=extension),
    }
    if compressed:
        kwargs["arrow_open_stream_args"] = {"compression": "gzip"}
    if fmt == "csv":
        ds.write_csv(path, **kwargs)
    else:
        ds.write_json(path, **kwargs)


def main(args: argparse.Namespace) -> None:
    # Plain and gzip outputs of one (format, size) then split rows into the
    # same files, so the two differ only in encoding.
    DataContext.get_current().execution_options.preserve_order = True

    source = ray.data.read_parquet(args.source)
    num_rows = source.count()
    sample_table = source.take_batch(SAMPLE_ROWS, batch_format="pyarrow")

    for fmt in ("csv", "json"):
        bytes_per_row = encoded_bytes_per_row(sample_table, fmt)
        for size, target_bytes in TARGET_FILE_BYTES.items():
            n = num_files(num_rows, bytes_per_row, target_bytes)
            ds = source.repartition(n)
            for encoding in ("plain", "gzip"):
                directory, extension = OUTPUTS[(fmt, encoding)]
                path = f"{args.output_root}/{directory}/sf100/lineitem_{size}"
                print(f"Writing {n} {extension} files to {path}")
                write(ds, fmt, path, extension, compressed=encoding == "gzip")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--source", default=SOURCE)
    parser.add_argument("--output-root", default=OUTPUT_ROOT)
    return parser.parse_args()


if __name__ == "__main__":
    ray.init()
    main(parse_args())
