import posixpath
from typing import TYPE_CHECKING, Dict, List, Optional, Union

import pyarrow as pa
from pyarrow.fs import FileType

from ray.data._internal.datasource_v2.common.non_sampling_file_indexer import (
    NonSamplingFileIndexer,
)
from ray.data._internal.util import RetryingPyFileSystem
from ray.data.context import DataContext
from ray.data.datasource.path_util import (
    _has_file_extension,
    _resolve_paths_and_filesystem,
)

if TYPE_CHECKING:
    import pyarrow.fs

# The hidden directory at the root of a Delta Lake or Hudi table, with the
# format's name and reader. The listing skips hidden directories, so it would read
# the table's data files as plain files, including those the table no longer
# references.
TABLE_MARKERS = {
    "_delta_log": ("Delta Lake", "read_delta"),
    ".hoodie": ("Hudi", "read_hudi"),
}


def detect_file_format(
    paths: Union[str, List[str]],
    filesystem: Optional["pyarrow.fs.FileSystem"],
    ignore_missing_paths: bool,
    extensions: Dict[str, List[str]],
) -> str:
    """Return the format that every file under ``paths`` has, by extension.

    Lists the files on the driver with the indexer the file readers use, so it
    skips the same hidden and empty files they do.

    Args:
        paths: Files or directories to list.
        filesystem: The filesystem to list them with, or ``None`` to infer it.
        ignore_missing_paths: Whether to skip paths that don't exist.
        extensions: The file extensions of each format, keyed by format name.

    Returns:
        The key of ``extensions`` that every listed file matches.

    Raises:
        ValueError: If a path is the root of a Delta Lake or Hudi table, no file
            is found, a file's extension matches no format or more than one, or
            the files have more than one format.
    """
    resolved_paths, filesystem = _resolve_paths_and_filesystem(paths, filesystem)
    filesystem = RetryingPyFileSystem.wrap(
        filesystem, retryable_errors=DataContext.get_current().retried_io_errors
    )
    # Paths that end in a known extension are taken to be files, not table roots.
    roots = [
        path
        for path in resolved_paths
        if not any(_has_file_extension(path, exts) for exts in extensions.values())
    ]
    for info in filesystem.get_file_info(
        [posixpath.join(root, marker) for root in roots for marker in TABLE_MARKERS]
    ):
        if info.type == FileType.Directory:
            table_format, reader = TABLE_MARKERS[posixpath.basename(info.path)]
            raise ValueError(
                f"{posixpath.dirname(info.path)!r} is a {table_format} table. Read "
                f"it with `ray.data.{reader}`: `read_files` would read every data "
                "file under it, including those the table no longer references."
            )

    indexer = NonSamplingFileIndexer(ignore_missing_paths=ignore_missing_paths)
    # The first file found of each format.
    examples: Dict[str, str] = {}
    for file_info in indexer.list_file_infos(
        pa.array(resolved_paths, type=pa.string()), filesystem=filesystem
    ):
        formats = [
            name
            for name, format_extensions in extensions.items()
            if _has_file_extension(file_info.path, format_extensions)
        ]
        if len(formats) != 1:
            raise ValueError(
                f"Can't tell the format of {file_info.path!r} from its file "
                "extension. Pass `format` to read only the files of one format, "
                "or read these files with the reader for their format."
            )
        examples.setdefault(formats[0], file_info.path)

    if not examples:
        raise ValueError(f"No files found under {paths!r}.")
    if len(examples) > 1:
        found = ", ".join(f"{name} ({examples[name]!r})" for name in sorted(examples))
        raise ValueError(
            f"Found files of more than one format: {found}. Pass `format` to read "
            "the files of one format, or read each format with its own reader."
        )
    (detected,) = examples
    return detected
