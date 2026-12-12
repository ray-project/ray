"""Generate the synthetic Parquet dataset read by the image classification tests.

``gpu_batch_inference.py`` and ``image_classification_from_parquet/main.py`` read
this data with ``--data-format parquet``. The previous dataset stored images as
Ray's legacy pickled tensor type (``pyarrow.PyExtensionType``), which current
pyarrow and Ray refuse to load. This script rewrites it with only the image type
changed:

- ``image``: random ``uint8`` tensors of shape ``(256, 256, 3)`` in Ray's
  current default tensor format. The old pixels were random too.
- ``label``: copied from the matching ``--labels-from`` file, so labels and row
  counts are unchanged. Only that column is read, so the source's pickled
  ``image`` type is never loaded.

Output files are named ``part-00000.parquet``, ``part-00001.parquet``, ... in
source order. Each file is generated and written by its own Ray task, so the
job scales with the cluster; each peaks at ~3 GiB of memory (~1,015 rows of
~192 KiB, plus Arrow and Parquet copies).
When you resize, update the knobs listed above the tests in
``release_data_tests.yaml``.

Upload (needs write access to the bucket: the release cloud's
``ray-autoscaler-v1`` instance profile, or AWS credentials in the standard
environment variables). Each file is seeded on its own, so ``--resume`` after
an interrupted run writes identical data:

    # Release tests: all 481 source files.
    python generate_image_classification_parquet.py --resume \\
        --output s3://air-example-data-2/300G-image-data-synthetic-raw-parquet-v2
    # Bazel smoke test: the first 2 source files.
    python generate_image_classification_parquet.py --num-files 2 \\
        --output s3://air-example-data-2/1G-image-data-synthetic-raw-parquet-v2
"""

import argparse
import os
import time
from concurrent.futures import ThreadPoolExecutor
from typing import Any, Dict, List, Optional

import numpy as np
import pyarrow as pa
import pyarrow.fs as pafs
import pyarrow.parquet as pq

import ray
from ray.data.extensions import ArrowTensorArray

IMAGE_SHAPE = (256, 256, 3)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Generate the image classification release test dataset."
    )
    parser.add_argument(
        "--output",
        required=True,
        help="Output directory: a pyarrow filesystem URI or a local path.",
    )
    parser.add_argument(
        "--labels-from",
        default="s3://air-example-data-2/300G-image-data-synthetic-raw-parquet",
        help="Source dataset whose files' `label` columns to copy.",
    )
    parser.add_argument(
        "--num-files", type=int, help="Copy only the first N source files."
    )
    parser.add_argument("--seed", type=int, default=0)
    parser.add_argument(
        "--resume", action="store_true", help="Skip files that already exist."
    )
    return parser.parse_args()


def _file_index(path: str) -> int:
    # Source names are `<uuid>_<n>.parquet` with varying zero padding.
    return int(path.rsplit("_", 1)[1].removesuffix(".parquet"))


def read_label_chunks(uri: str, num_files: Optional[int]) -> List[List[str]]:
    fs, root = pafs.FileSystem.from_uri(uri)
    paths = sorted(
        (
            info.path
            for info in fs.get_file_info(pafs.FileSelector(root))
            if info.path.endswith(".parquet")
        ),
        key=_file_index,
    )[:num_files]

    def read(path: str) -> List[str]:
        return pq.read_table(path, columns=["label"], filesystem=fs)[
            "label"
        ].to_pylist()

    with ThreadPoolExecutor(16) as pool:
        return list(pool.map(read, paths))


def make_table(labels: List[str], rng: np.random.Generator) -> pa.Table:
    images = rng.integers(0, 256, size=(len(labels), *IMAGE_SHAPE), dtype=np.uint8)
    return pa.table(
        {
            # Same converter Ray uses when writing blocks, so the column gets
            # Ray's current default tensor extension type.
            "image": ArrowTensorArray.from_numpy(images, column_name="image"),
            "label": pa.array(labels, type=pa.string()),
        }
    )


def log(msg: str) -> None:
    print(f"{time.strftime('%Y-%m-%dT%H:%M:%S%z')} {msg}", flush=True)


def write_file(row: Dict[str, Any], output: str, seed: int, resume: bool) -> dict:
    fs, root = pafs.FileSystem.from_uri(output)
    index, labels = row["index"], list(row["labels"])
    path = f"{root}/part-{index:05d}.parquet"
    if resume and fs.get_file_info(path).type != pafs.FileType.NotFound:
        log(f"skip existing {path}")
        return {"index": index, "rows": 0, "bytes": 0}
    start = time.time()
    rng = np.random.default_rng([seed, index])
    pq.write_table(make_table(labels, rng), path, filesystem=fs)
    size = fs.get_file_info(path).size
    log(f"wrote {path} rows={len(labels)} bytes={size} in {time.time() - start:.0f}s")
    return {"index": index, "rows": len(labels), "bytes": size}


def main(args: argparse.Namespace) -> None:
    output = args.output if "://" in args.output else os.path.abspath(args.output)
    fs, root = pafs.FileSystem.from_uri(output)
    fs.create_dir(root, recursive=True)

    chunks = read_label_chunks(args.labels_from, args.num_files)
    log(f"Writing {len(chunks)} files, {sum(map(len, chunks))} rows to {output}")

    start = time.time()
    results = (
        ray.data.from_items(
            [{"index": i, "labels": labels} for i, labels in enumerate(chunks)],
            override_num_blocks=len(chunks),
        )
        .map(
            write_file,
            fn_kwargs={"output": output, "seed": args.seed, "resume": args.resume},
            memory=4 * 2**30,
        )
        .take_all()
    )
    written = [r for r in results if r["rows"]]
    total_bytes = sum(r["bytes"] for r in written)
    log(
        f"Done: wrote {len(written)} files ({len(results) - len(written)} skipped), "
        f"{sum(r['rows'] for r in written)} rows, {total_bytes / 2**30:.1f} GiB "
        f"in {(time.time() - start) / 60:.1f} min"
    )


if __name__ == "__main__":
    main(parse_args())
