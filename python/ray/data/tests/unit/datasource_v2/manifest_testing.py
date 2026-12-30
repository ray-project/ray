"""Helpers shared by the file-based DataSourceV2 unit tests."""

from pathlib import Path

from ray.data._internal.datasource_v2.interfaces.file_manifest import FileManifest


def manifest_of(*paths: Path) -> FileManifest:
    """Return a manifest listing ``paths`` with their on-disk sizes."""
    return FileManifest.construct_manifest(
        paths=[str(path) for path in paths],
        sizes=[path.stat().st_size for path in paths],
        chunk_metadatas=[None] * len(paths),
    )
