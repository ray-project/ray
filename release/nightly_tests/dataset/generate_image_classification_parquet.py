"""Generate the synthetic Parquet dataset read by the image classification tests.

``gpu_batch_inference.py`` and ``image_classification_from_parquet/main.py`` read
this data with ``--data-format parquet``. The previous dataset stored images as
Ray's legacy pickled tensor type (``pyarrow.PyExtensionType``), which current
pyarrow and Ray refuse to load. This script writes the same schema in Ray's
current default tensor format:

- ``image``: random ``uint8`` tensors of shape ``(256, 256, 3)``.
- ``label``: string.

Files are named ``part-00000.parquet``, ``part-00001.parquet``, ... and are
written one at a time, so memory stays at one file's worth of rows. Each row is
~192 KiB, so the size is ``--num-files * --rows-per-file * 192 KiB``. When you
resize, update the knobs listed above the tests in ``release_data_tests.yaml``.

Upload (needs AWS credentials with write access to the bucket, picked up from
the standard AWS environment variables or ``AWS_PROFILE``):

    python generate_image_classification_parquet.py \\
        --output s3://air-example-data-2/1G-image-data-synthetic-raw-parquet-v2
"""

import argparse
import os

import numpy as np
import pyarrow as pa
import pyarrow.fs as pafs
import pyarrow.parquet as pq

from ray.data.extensions import ArrowTensorArray

IMAGE_SHAPE = (256, 256, 3)
NUM_LABELS = 1000


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Generate the image classification release test dataset."
    )
    parser.add_argument(
        "--output",
        default="s3://air-example-data-2/1G-image-data-synthetic-raw-parquet-v2",
        help="Output directory: a pyarrow filesystem URI or a local path.",
    )
    parser.add_argument("--num-files", type=int, default=2)
    parser.add_argument("--rows-per-file", type=int, default=850)
    parser.add_argument("--seed", type=int, default=0)
    return parser.parse_args()


def make_table(num_rows: int, rng: np.random.Generator) -> pa.Table:
    images = rng.integers(0, 256, size=(num_rows, *IMAGE_SHAPE), dtype=np.uint8)
    labels = rng.integers(0, NUM_LABELS, size=num_rows).astype(str)
    return pa.table(
        {
            # Same converter Ray uses when writing blocks, so the column gets
            # Ray's current default tensor extension type.
            "image": ArrowTensorArray.from_numpy(images, column_name="image"),
            "label": pa.array(labels, type=pa.string()),
        }
    )


def main(args: argparse.Namespace) -> None:
    output = args.output if "://" in args.output else os.path.abspath(args.output)
    fs, root = pafs.FileSystem.from_uri(output)
    fs.create_dir(root, recursive=True)

    rng = np.random.default_rng(args.seed)
    for i in range(args.num_files):
        path = f"{root}/part-{i:05d}.parquet"
        pq.write_table(make_table(args.rows_per_file, rng), path, filesystem=fs)
        print(f"Wrote {args.rows_per_file} rows to {path}")


if __name__ == "__main__":
    main(parse_args())
