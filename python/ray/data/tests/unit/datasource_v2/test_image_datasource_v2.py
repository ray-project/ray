"""Unit tests for the image DataSourceV2: reader, scanner and datasource."""

from pathlib import Path
from typing import List

import numpy as np
import pytest
from PIL import Image

from ray.data._internal.datasource_v2.common.image_utils import (
    decode_image,
    decoded_image_spec,
)
from ray.data._internal.datasource_v2.common.size_estimators import (
    OnDiskSizeEstimator,
)
from ray.data._internal.datasource_v2.common.synthesized_columns import PathColumn
from ray.data._internal.datasource_v2.formats.image import image_reader
from ray.data._internal.datasource_v2.formats.image.image_datasource_v2 import (
    ImageDatasourceV2,
)
from ray.data._internal.datasource_v2.formats.image.image_reader import ImageReader
from ray.data._internal.datasource_v2.formats.image.image_scanner import ImageScanner
from ray.data._internal.datasource_v2.interfaces.file_manifest import FileManifest
from ray.data.tests.unit.datasource_v2.manifest_testing import manifest_of

RGB = np.random.default_rng(0).integers(0, 255, (5, 7, 3), np.uint8)
GRAY = np.full((3, 4), 7, np.uint8)


def _write_image(path: Path, array: np.ndarray) -> Path:
    """Write ``array`` losslessly, as a PNG."""
    path.parent.mkdir(parents=True, exist_ok=True)
    Image.fromarray(array).save(path)
    return path


def _images(reader: ImageReader, *paths: Path) -> List[np.ndarray]:
    images = []
    for table in reader.read(manifest_of(*paths)):
        (image,) = table.column("image").combine_chunks().to_numpy()
        images.append(image)
    return images


def test_reader_yields_one_row_per_file(tmp_path):
    first = _write_image(tmp_path / "rgb.png", RGB)
    second = _write_image(tmp_path / "gray.png", GRAY)

    images = _images(ImageReader(), first, second)

    assert len(images) == 2
    np.testing.assert_array_equal(images[0], RGB)
    np.testing.assert_array_equal(images[1], GRAY)


def test_reader_skips_decoding_when_the_image_is_not_selected(tmp_path, monkeypatch):
    path = _write_image(tmp_path / "a.png", RGB)
    monkeypatch.setattr(
        image_reader, "decode_image", lambda *args: pytest.fail("decoded")
    )
    reader = ImageReader(columns=["path"], synthesized_columns=(PathColumn(),))

    (table,) = reader.read(manifest_of(path))

    assert table.to_pylist() == [{"path": str(path)}]


def test_reader_counts_one_row_per_file_without_opening_it(tmp_path):
    manifest = FileManifest.construct_manifest(
        paths=[str(tmp_path / "missing1.png"), str(tmp_path / "missing2.png")],
        sizes=[1, 1],
        chunk_metadatas=[None, None],
    )

    assert [m.num_rows for m in ImageReader().read_metadata(manifest)] == [1, 1]


@pytest.mark.parametrize("mode", ["RGB", "RGBA", "L", "1", "I", "F"])
def test_decoded_image_spec_is_what_decode_image_returns(tmp_path, mode):
    path = _write_image(tmp_path / "a.png", RGB)

    array = decode_image(path.read_bytes(), str(path), (24, 16), mode)

    assert decoded_image_spec((24, 16), mode) == (array.shape, array.dtype)


@pytest.mark.parametrize(
    "size, mode",
    [(None, "RGB"), ((24, 16), None), (None, None), ((24, 16), "NOT-A-MODE")],
    ids=["no_size", "no_mode", "neither", "unknown_mode"],
)
def test_decoded_image_spec_is_none_unless_size_and_mode_fix_it(size, mode):
    assert decoded_image_spec(size, mode) is None


def test_datasource_plans_the_schema_when_size_and_mode_fix_it(tmp_path):
    path = _write_image(tmp_path / "a.png", RGB)
    datasource = ImageDatasourceV2([str(tmp_path)], size=(24, 16), mode="L")

    schema = datasource.infer_schema(manifest_of(path))

    scanner = datasource.create_scanner(schema)
    assert isinstance(scanner, ImageScanner)
    # The planned type is the type of the blocks the reader yields.
    (table,) = scanner.create_reader().read(manifest_of(path))
    assert schema == table.schema


@pytest.mark.parametrize(
    "size, mode",
    [(None, "RGB"), ((24, 16), None), (None, None)],
    ids=["no_size", "no_mode", "neither"],
)
def test_datasource_leaves_the_schema_to_the_first_block_otherwise(
    tmp_path, size, mode
):
    path = _write_image(tmp_path / "a.png", RGB)
    datasource = ImageDatasourceV2([str(tmp_path)], size=size, mode=mode)

    assert datasource.infer_schema(manifest_of(path)) is None


def test_datasource_sizes_tasks_by_decoded_bytes_when_known(tmp_path):
    path = _write_image(tmp_path / "a.png", RGB)
    manifest = manifest_of(path, path)

    fixed = ImageDatasourceV2([str(tmp_path)], size=(24, 16), mode="RGB")
    assert fixed._size_estimator().estimate_in_memory_sizes(manifest).tolist() == [
        24 * 16 * 3,
        24 * 16 * 3,
    ]

    # Bytes on disk when the decoded size isn't known.
    unknown = ImageDatasourceV2([str(tmp_path)], size=(24, 16))
    assert isinstance(unknown._size_estimator(), OnDiskSizeEstimator)


if __name__ == "__main__":
    import sys

    sys.exit(pytest.main(["-v", __file__]))
