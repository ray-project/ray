"""Derive benchmark inputs in other file formats from a parquet table.

Run once, by hand, with credentials that can write the output root. The source
is read once; every requested format is written in plain and gzip form at each
target file size:

    <output-root>/<format dir>{,_gzip}/<name>_{512mib,2gib}/part-NNNNN.<ext>[.gz]

Rows are streamed with pyarrow and encoded per format (no Ray), so peak memory
stays around one batch per output file. Plain and gzip copies of one
(format, size) hold the same rows per file.
"""

import argparse
import io
import json
import math
from dataclasses import dataclass
from typing import Callable, Dict, List, Optional, Sequence

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.csv as pacsv
import pyarrow.dataset as pds
import pyarrow.fs as pafs

SOURCE = "s3://ray-benchmark-data/tpch/parquet/sf10/lineitem"
OUTPUT_ROOT = "s3://ray-benchmark-data/tpch"
NAME = "sf10/lineitem"
TARGET_FILE_BYTES = {"512mib": 512 * 1024**2, "2gib": 2 * 1024**3}
SAMPLE_ROWS = 100_000
BATCH_ROWS = 65_536


def encode_csv(batch: pa.RecordBatch, header: bool) -> bytes:
    buf = io.BytesIO()
    options = pacsv.WriteOptions(include_header=header)
    pacsv.write_csv(pa.Table.from_batches([batch]), buf, options)
    return buf.getvalue()


def encode_jsonl(batch: pa.RecordBatch, header: bool) -> bytes:
    # json.dumps can't serialize dates; write them as ISO strings.
    columns = [
        pc.strftime(c, format="%Y-%m-%d") if pa.types.is_date(c.type) else c
        for c in batch.columns
    ]
    rows = pa.RecordBatch.from_arrays(columns, names=batch.schema.names).to_pylist()
    return "".join(json.dumps(r, separators=(",", ":")) + "\n" for r in rows).encode()


@dataclass(frozen=True)
class Format:
    directory: str
    extension: str
    encode: Callable[[pa.RecordBatch, bool], bytes]


FORMATS: Dict[str, Format] = {
    "csv": Format("csv", "csv", encode_csv),
    "json": Format("jsonl", "jsonl", encode_jsonl),
}


class SplitWriter:
    """Writes rows into numbered plain and gzip files of ``rows_per_file``."""

    def __init__(
        self,
        fs: pafs.FileSystem,
        fmt: Format,
        plain_dir: str,
        gzip_dir: str,
        rows_per_file: int,
    ):
        self._fs = fs
        self._fmt = fmt
        self._dirs = (plain_dir, gzip_dir)
        self._rows_per_file = rows_per_file
        self._rows_in_file = rows_per_file
        self._num_files = 0
        self._streams: List[pa.NativeFile] = []

    def write(self, batch: pa.RecordBatch) -> None:
        offset = 0
        while offset < batch.num_rows:
            header = self._rows_in_file == self._rows_per_file
            if header:
                self._open_next()
            take = min(
                batch.num_rows - offset, self._rows_per_file - self._rows_in_file
            )
            data = self._fmt.encode(batch.slice(offset, take), header)
            for stream in self._streams:
                stream.write(data)
            offset += take
            self._rows_in_file += take

    def close(self) -> int:
        for stream in self._streams:
            stream.close()
        return self._num_files

    def _open_next(self) -> None:
        self.close()
        name = f"part-{self._num_files:05d}.{self._fmt.extension}"
        plain_dir, gzip_dir = self._dirs
        self._streams = [
            self._fs.open_output_stream(f"{plain_dir}/{name}", compression=None),
            self._fs.open_output_stream(f"{gzip_dir}/{name}.gz", compression="gzip"),
        ]
        self._num_files += 1
        self._rows_in_file = 0


def bytes_per_row(sample: pa.Table, fmt: Format) -> float:
    size = sum(len(fmt.encode(b, False)) for b in sample.to_batches())
    return size / sample.num_rows


def main(args: argparse.Namespace) -> None:
    source_fs, source_path = pafs.FileSystem.from_uri(args.source)
    dataset = pds.dataset(source_path, filesystem=source_fs, format="parquet")
    num_rows = dataset.count_rows()
    sample = dataset.head(SAMPLE_ROWS)

    out_fs, out_root = pafs.FileSystem.from_uri(args.output_root)
    writers: List[SplitWriter] = []
    for fmt_name in args.formats:
        fmt = FORMATS[fmt_name]
        row_bytes = bytes_per_row(sample, fmt)
        for size, target_bytes in TARGET_FILE_BYTES.items():
            num_files = max(1, math.ceil(num_rows * row_bytes / target_bytes))
            rows_per_file = math.ceil(num_rows / num_files)
            plain_dir = f"{out_root}/{fmt.directory}/{args.name}_{size}"
            gzip_dir = f"{out_root}/{fmt.directory}_gzip/{args.name}_{size}"
            for d in (plain_dir, gzip_dir):
                out_fs.create_dir(d, recursive=True)
            print(f"{fmt_name} {size}: {num_files} files to {plain_dir}", flush=True)
            writers.append(SplitWriter(out_fs, fmt, plain_dir, gzip_dir, rows_per_file))

    for batch in dataset.to_batches(batch_size=BATCH_ROWS):
        for writer in writers:
            writer.write(batch)
    for writer in writers:
        writer.close()
    print(f"Done: {num_rows} rows per output", flush=True)


def parse_args(argv: Optional[Sequence[str]] = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", default=SOURCE)
    parser.add_argument("--output-root", default=OUTPUT_ROOT)
    parser.add_argument("--name", default=NAME)
    parser.add_argument(
        "--formats", nargs="+", choices=sorted(FORMATS), default=sorted(FORMATS)
    )
    return parser.parse_args(argv)


if __name__ == "__main__":
    main(parse_args())
