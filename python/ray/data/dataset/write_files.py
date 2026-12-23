"""Writers for tabular file formats: Parquet, JSON, CSV and ORC.

API group: I/O and Conversion.
"""

from typing import TYPE_CHECKING, Any, Callable, Dict, List, Optional

from ray.data._internal.datasource.csv_datasink import CSVDatasink
from ray.data._internal.datasource.json_datasink import JSONDatasink
from ray.data._internal.datasource.orc_datasink import ORCDatasink
from ray.data._internal.datasource.parquet_datasink import ParquetDatasink
from ray.data._internal.util import (
    ConsumptionAPI,
    _validate_min_bytes_per_file_args,
    _validate_rows_per_file_args,
)
from ray.data.dataset.api_groups import IOC_API_GROUP
from ray.data.dataset.write import _WriteMixin
from ray.data.datasource import FilenameProvider, SaveMode
from ray.util.annotations import PublicAPI

if TYPE_CHECKING:
    import pyarrow

    from ray.data.catalog import Catalog


class _WriteFilesMixin(_WriteMixin):
    """Writes tabular file formats."""

    @ConsumptionAPI
    @PublicAPI(api_group=IOC_API_GROUP)
    def write_parquet(
        self,
        path: str,
        *,
        partition_cols: Optional[List[str]] = None,
        filesystem: Optional["pyarrow.fs.FileSystem"] = None,
        catalog: Optional["Catalog"] = None,
        try_create_dir: bool = True,
        arrow_open_stream_args: Optional[Dict[str, Any]] = None,
        filename_provider: Optional[FilenameProvider] = None,
        arrow_parquet_args_fn: Optional[Callable[[], Dict[str, Any]]] = None,
        min_rows_per_file: Optional[int] = None,
        max_rows_per_file: Optional[int] = None,
        min_bytes_per_file: Optional[int] = None,
        ray_remote_args: Optional[Dict[str, Any]] = None,
        concurrency: Optional[int] = None,
        num_rows_per_file: Optional[int] = None,
        mode: SaveMode = SaveMode.APPEND,
        **arrow_parquet_args,
    ) -> None:
        """Writes the :class:`~ray.data.Dataset` to parquet files under the provided ``path``.

        The number of files is determined by the number of blocks in the dataset.
        To control the number of blocks, call
        :meth:`~ray.data.Dataset.repartition`.

        If pyarrow can't represent your data, this method errors.

        By default, the format of the output files is ``{uuid}_{block_idx}.parquet``,
        where ``uuid`` is a unique id for the dataset. To modify this behavior,
        implement a custom :class:`~ray.data.datasource.FilenameProvider` and pass it in
        as the ``filename_provider`` argument.

        Examples:
            >>> import ray
            >>> ds = ray.data.range(100)
            >>> ds.write_parquet("local:///tmp/data/")

        Time complexity: O(dataset size / parallelism)

        Args:
            path: The path to the destination root directory, where
                parquet files are written to.
            partition_cols: Column names by which to partition the dataset.
                Files are writted in Hive partition style.
            filesystem: The pyarrow filesystem implementation to write to.
                These filesystems are specified in the
                `pyarrow docs <https://arrow.apache.org/docs\
                /python/api/filesystems.html#filesystem-implementations>`_.
                Specify this if you need to provide specific configurations to the
                filesystem. By default, the filesystem is automatically selected based
                on the scheme of the paths. For example, if the path begins with
                ``s3://``, the ``S3FileSystem`` is used.
            catalog: An optional :class:`~ray.data.Catalog` (e.g.
                :class:`~ray.data.DatabricksUnityCatalog`). When provided, ``path``
                is interpreted as a catalog table identifier (e.g.
                ``"catalog.schema.table"``) rather than a filesystem path, and the
                catalog resolves the physical write location and write credentials.
                If both ``filesystem`` and ``catalog`` are given, the
                catalog-resolved filesystem takes precedence.
            try_create_dir: If ``True``, attempts to create all directories in the
                destination path. Does nothing if all directories already
                exist. Defaults to ``True``.
            arrow_open_stream_args: kwargs passed to
                `pyarrow.fs.FileSystem.open_output_stream <https://arrow.apache.org\
                /docs/python/generated/pyarrow.fs.FileSystem.html\
                #pyarrow.fs.FileSystem.open_output_stream>`_, which is used when
                opening the file to write to.
            filename_provider: A :class:`~ray.data.datasource.FilenameProvider`
                implementation. Use this parameter to customize what your filenames
                look like. The filename is expected to be templatized with `{i}`
                to ensure unique filenames when writing multiple files. If it's not
                templatized, Ray Data will add `{i}` to the filename to ensure
                compatibility with the pyarrow `write_dataset <https://arrow.apache.org/docs/python/generated/pyarrow.dataset.write_dataset.html>`_.
            arrow_parquet_args_fn: Callable that returns a dictionary of write
                arguments that are provided to `pyarrow.parquet.ParquetWriter() <https:/\
                    /arrow.apache.org/docs/python/generated/\
                        pyarrow.parquet.ParquetWriter.html>`_
                when writing each block to a file. Overrides
                any duplicate keys from ``arrow_parquet_args``. Use this argument
                instead of ``arrow_parquet_args`` if any of your write arguments
                can't pickled, or if you'd like to lazily resolve the write
                arguments for each dataset block. See the note below for more details.
            min_rows_per_file: [Experimental] The target minimum number of rows to write
                to each file. If ``None``, Ray Data writes a system-chosen number of
                rows to each file. If the number of rows per block is larger than the
                specified value, Ray Data writes the number of rows per block to each file.
                The specified value is a hint, not a strict limit. Ray Data
                might write more or fewer rows to each file. Using this option with
                non-empty ``partition_cols`` is deprecated and will no longer be
                supported after February 2027. Use
                :meth:`~ray.data.Dataset.repartition` with the same partition columns,
                an explicit ``num_blocks``, and ``max_rows_per_file`` instead. When the
                rows for each partition are in a single block, removing
                ``min_rows_per_file`` doesn't change the output layout.
            max_rows_per_file: [Experimental] The target maximum number of rows to write
                to each file. If ``None``, Ray Data writes a system-chosen number of
                rows to each file. If the number of rows per block is smaller than the
                specified value, Ray Data writes the number of rows per block to each file.
                The specified value is a hint, not a strict limit. Ray Data
                might write more or fewer rows to each file. If both ``min_rows_per_file``
                and ``max_rows_per_file`` are specified, ``max_rows_per_file`` takes
                precedence when they cannot both be satisfied.
            min_bytes_per_file: [Experimental] The minimum in-memory size, in bytes,
                of input blocks to combine for each write. This must be a positive
                integer. Ray Data combines small input blocks until their total
                in-memory size reaches this value. Note that
                since this is compared against the uncompressed in-memory size, the
                resulting on-disk files will typically be much smaller than this value
                due to Parquet compression and encoding. Ray Data doesn't split blocks
                or write inputs that exceed this value, so output files can be larger.
                Partitioning can also cause actual file sizes to differ. Operator
                fusion is disabled when this parameter is set. You can't use this
                parameter with ``min_rows_per_file``, ``max_rows_per_file``, or
                ``num_rows_per_file``.
            ray_remote_args: Kwargs passed to :func:`ray.remote` in the write tasks.
            concurrency: The maximum number of Ray tasks to run concurrently. Set this
                to control number of tasks to run concurrently. This doesn't change the
                total number of tasks run. By default, concurrency is dynamically
                decided based on the available resources.
            num_rows_per_file: [Deprecated] Use min_rows_per_file instead.
            mode: Determines how to handle existing files. Valid modes are "overwrite", "error",
                "ignore", "append". Defaults to "append".
                NOTE: This method isn't atomic. "Overwrite" first deletes all the data
                before writing to `path`.
            **arrow_parquet_args: Options to pass to
                `pyarrow.parquet.ParquetWriter() <https:/\
                    /arrow.apache.org/docs/python/generated/\
                        pyarrow.parquet.ParquetWriter.html>`_, which is used to write
                out each block to a file. See `arrow_parquet_args_fn` for more detail.

        .. note::

            When using `arrow_parquet_args` or `arrow_parquet_args_fn` to pass extra
            options to pyarrow, there are some special cases:

            - `partitioning_flavor`: if it's not provided, default is "hive" in Ray Data.
              Otherwise, it follows pyarrow's behavior: `None` for pyarrow's DirectoryPartitioning,
              "hive" for HivePartitioning, and "filename" for FilenamePartitioning.
              See `pyarrow.dataset.partitioning` <https://arrow.apache.org/docs/python/generated/pyarrow.dataset.partitioning.html>_.
            - `row_group_size`: if provided, it's passed to
              `pyarrow.parquet.ParquetWriter.write_table() <https:/\
                  /arrow.apache.org/docs/python/generated/pyarrow\
                      .parquet.ParquetWriter.html\
                      #pyarrow.parquet.ParquetWriter.write_table>`_.

        """  # noqa: E501
        if arrow_parquet_args_fn is None:
            arrow_parquet_args_fn = lambda: {}  # noqa: E731

        if catalog is not None:
            from ray.data.catalog import CatalogAccessMode, ReaderFormat

            # A catalog resolves a pre-existing, credential-vended location, so
            # directory creation is both unnecessary and unsupported: it requires
            # bucket-level permissions the vended (prefix-scoped) credentials
            # typically lack.
            if try_create_dir:
                raise ValueError(
                    "`try_create_dir` is not supported when writing through a "
                    "`catalog`. The catalog resolves an existing location with "
                    "vended credentials, and directory creation on object storage "
                    "needs bucket-level access that the credentials may not have."
                )

            resolved = catalog.resolve(
                path, reader=ReaderFormat.PARQUET, mode=CatalogAccessMode.WRITE
            )
            path = resolved.path
            if resolved.filesystem is not None:
                if filesystem is not None:
                    raise ValueError(
                        "`filesystem` cannot be specified with `catalog`. The "
                        "`catalog` will resolve the `filesystem` with appropriate "
                        "credentials automatically."
                    )
                filesystem = resolved.filesystem

        _validate_min_bytes_per_file_args(
            min_bytes_per_file=min_bytes_per_file,
            num_rows_per_file=num_rows_per_file,
            min_rows_per_file=min_rows_per_file,
            max_rows_per_file=max_rows_per_file,
        )
        effective_min_rows, effective_max_rows = _validate_rows_per_file_args(
            num_rows_per_file=num_rows_per_file,
            min_rows_per_file=min_rows_per_file,
            max_rows_per_file=max_rows_per_file,
        )

        datasink = ParquetDatasink(
            path,
            partition_cols=partition_cols,
            arrow_parquet_args_fn=arrow_parquet_args_fn,
            arrow_parquet_args=arrow_parquet_args,
            min_rows_per_file=effective_min_rows,
            max_rows_per_file=effective_max_rows,
            min_bytes_per_file=min_bytes_per_file,
            filesystem=filesystem,
            try_create_dir=try_create_dir,
            open_stream_args=arrow_open_stream_args,
            filename_provider=filename_provider,
            dataset_uuid=self._uuid,
            mode=mode,
        )
        self.write_datasink(
            datasink,
            ray_remote_args=ray_remote_args,
            concurrency=concurrency,
        )

    @ConsumptionAPI
    @PublicAPI(api_group=IOC_API_GROUP)
    def write_json(
        self,
        path: str,
        *,
        filesystem: Optional["pyarrow.fs.FileSystem"] = None,
        try_create_dir: bool = True,
        arrow_open_stream_args: Optional[Dict[str, Any]] = None,
        filename_provider: Optional[FilenameProvider] = None,
        pandas_json_args_fn: Optional[Callable[[], Dict[str, Any]]] = None,
        min_rows_per_file: Optional[int] = None,
        ray_remote_args: Optional[Dict[str, Any]] = None,
        concurrency: Optional[int] = None,
        num_rows_per_file: Optional[int] = None,
        mode: SaveMode = SaveMode.APPEND,
        **pandas_json_args,
    ) -> None:
        """Writes the :class:`~ray.data.Dataset` to JSON and JSONL files.

        The number of files is determined by the number of blocks in the dataset.
        To control the number of number of blocks, call
        :meth:`~ray.data.Dataset.repartition`.

        This method is only supported for datasets with records that are convertible to
        pandas dataframes.

        By default, the format of the output files is ``{uuid}_{block_idx}.json``,
        where ``uuid`` is a unique id for the dataset. To modify this behavior,
        implement a custom :class:`~ray.data.datasource.FilenameProvider` and pass it in
        as the ``filename_provider`` argument.

        Examples:
            Write the dataset as JSON file to a local directory.

            >>> import ray
            >>> import pandas as pd
            >>> ds = ray.data.from_pandas([pd.DataFrame({"one": [1], "two": ["a"]})])
            >>> ds.write_json("local:///tmp/data")

            Write the dataset as JSONL files to a local directory.

            >>> ds = ray.data.read_json("s3://anonymous@ray-example-data/train.jsonl")
            >>> ds.write_json("local:///tmp/data")

        Time complexity: O(dataset size / parallelism)

        Args:
            path: The path to the destination root directory, where
                the JSON files are written to.
            filesystem: The pyarrow filesystem implementation to write to.
                These filesystems are specified in the
                `pyarrow docs <https://arrow.apache.org/docs\
                /python/api/filesystems.html#filesystem-implementations>`_.
                Specify this if you need to provide specific configurations to the
                filesystem. By default, the filesystem is automatically selected based
                on the scheme of the paths. For example, if the path begins with
                ``s3://``, the ``S3FileSystem`` is used.
            try_create_dir: If ``True``, attempts to create all directories in the
                destination path. Does nothing if all directories already
                exist. Defaults to ``True``.
            arrow_open_stream_args: kwargs passed to
                `pyarrow.fs.FileSystem.open_output_stream <https://arrow.apache.org\
                /docs/python/generated/pyarrow.fs.FileSystem.html\
                #pyarrow.fs.FileSystem.open_output_stream>`_, which is used when
                opening the file to write to.
            filename_provider: A :class:`~ray.data.datasource.FilenameProvider`
                implementation. Use this parameter to customize what your filenames
                look like.
            pandas_json_args_fn: Callable that returns a dictionary of write
                arguments that are provided to
                `pandas.DataFrame.to_json() <https://pandas.pydata.org/docs/reference/\
                    api/pandas.DataFrame.to_json.html>`_
                when writing each block to a file. Overrides
                any duplicate keys from ``pandas_json_args``. Use this parameter
                instead of ``pandas_json_args`` if any of your write arguments
                can't be pickled, or if you'd like to lazily resolve the write
                arguments for each dataset block.
            min_rows_per_file: [Experimental] The target minimum number of rows to write
                to each file. If ``None``, Ray Data writes a system-chosen number of
                rows to each file. If the number of rows per block is larger than the
                specified value, Ray Data writes the number of rows per block to each file.
                The specified value is a hint, not a strict limit. Ray Data
                might write more or fewer rows to each file.
            ray_remote_args: kwargs passed to :func:`ray.remote` in the write tasks.
            concurrency: The maximum number of Ray tasks to run concurrently. Set this
                to control number of tasks to run concurrently. This doesn't change the
                total number of tasks run. By default, concurrency is dynamically
                decided based on the available resources.
            num_rows_per_file: Deprecated. Use ``min_rows_per_file`` instead.
            mode: Determines how to handle existing files. Valid modes are "overwrite", "error",
                "ignore", "append". Defaults to "append".
                NOTE: This method isn't atomic. "Overwrite" first deletes all the data
                before writing to `path`.
            **pandas_json_args: These args are passed to
                `pandas.DataFrame.to_json() <https://pandas.pydata.org/docs/reference/\
                    api/pandas.DataFrame.to_json.html>`_,
                which is used under the hood to write out each
                :class:`~ray.data.Dataset` block. These
                are dict(orient="records", lines=True) by default.
        """
        if pandas_json_args_fn is None:
            pandas_json_args_fn = lambda: {}  # noqa: E731

        effective_min_rows, _ = _validate_rows_per_file_args(
            num_rows_per_file=num_rows_per_file, min_rows_per_file=min_rows_per_file
        )

        datasink = JSONDatasink(
            path,
            pandas_json_args_fn=pandas_json_args_fn,
            pandas_json_args=pandas_json_args,
            min_rows_per_file=effective_min_rows,
            filesystem=filesystem,
            try_create_dir=try_create_dir,
            open_stream_args=arrow_open_stream_args,
            filename_provider=filename_provider,
            dataset_uuid=self._uuid,
            mode=mode,
        )
        self.write_datasink(
            datasink,
            ray_remote_args=ray_remote_args,
            concurrency=concurrency,
        )

    @ConsumptionAPI
    @PublicAPI(api_group=IOC_API_GROUP)
    def write_csv(
        self,
        path: str,
        *,
        filesystem: Optional["pyarrow.fs.FileSystem"] = None,
        try_create_dir: bool = True,
        arrow_open_stream_args: Optional[Dict[str, Any]] = None,
        filename_provider: Optional[FilenameProvider] = None,
        arrow_csv_args_fn: Optional[Callable[[], Dict[str, Any]]] = None,
        min_rows_per_file: Optional[int] = None,
        ray_remote_args: Optional[Dict[str, Any]] = None,
        concurrency: Optional[int] = None,
        num_rows_per_file: Optional[int] = None,
        mode: SaveMode = SaveMode.APPEND,
        **arrow_csv_args,
    ) -> None:
        """Writes the :class:`~ray.data.Dataset` to CSV files.

        The number of files is determined by the number of blocks in the dataset.
        To control the number of number of blocks, call
        :meth:`~ray.data.Dataset.repartition`.

        This method is only supported for datasets with records that are convertible to
        pyarrow tables.

        By default, the format of the output files is ``{uuid}_{block_idx}.csv``,
        where ``uuid`` is a unique id for the dataset. To modify this behavior,
        implement a custom :class:`~ray.data.datasource.FilenameProvider`
        and pass it in as the ``filename_provider`` argument.


        Examples:
            Write the dataset as CSV files to a local directory.

            >>> import ray
            >>> ds = ray.data.range(100)
            >>> ds.write_csv("local:///tmp/data")

            Write the dataset as CSV files to S3.

            >>> import ray
            >>> ds = ray.data.range(100)
            >>> ds.write_csv("s3://bucket/folder/")  # doctest: +SKIP

        Time complexity: O(dataset size / parallelism)

        Args:
            path: The path to the destination root directory, where
                the CSV files are written to.
            filesystem: The pyarrow filesystem implementation to write to.
                These filesystems are specified in the
                `pyarrow docs <https://arrow.apache.org/docs\
                /python/api/filesystems.html#filesystem-implementations>`_.
                Specify this if you need to provide specific configurations to the
                filesystem. By default, the filesystem is automatically selected based
                on the scheme of the paths. For example, if the path begins with
                ``s3://``, the ``S3FileSystem`` is used.
            try_create_dir: If ``True``, attempts to create all directories in the
                destination path if ``True``. Does nothing if all directories already
                exist. Defaults to ``True``.
            arrow_open_stream_args: kwargs passed to
                `pyarrow.fs.FileSystem.open_output_stream <https://arrow.apache.org\
                /docs/python/generated/pyarrow.fs.FileSystem.html\
                #pyarrow.fs.FileSystem.open_output_stream>`_, which is used when
                opening the file to write to.
            filename_provider: A :class:`~ray.data.datasource.FilenameProvider`
                implementation. Use this parameter to customize what your filenames
                look like.
            arrow_csv_args_fn: Callable that returns a dictionary of write
                arguments that are provided to `pyarrow.write.write_csv <https://\
                arrow.apache.org/docs/python/generated/\
                pyarrow.csv.write_csv.html#pyarrow.csv.write_csv>`_ when writing each
                block to a file. Overrides any duplicate keys from ``arrow_csv_args``.
                Use this argument instead of ``arrow_csv_args`` if any of your write
                arguments cannot be pickled, or if you'd like to lazily resolve the
                write arguments for each dataset block.
            min_rows_per_file: [Experimental] The target minimum number of rows to write
                to each file. If ``None``, Ray Data writes a system-chosen number of
                rows to each file. If the number of rows per block is larger than the
                specified value, Ray Data writes the number of rows per block to each file.
                The specified value is a hint, not a strict limit. Ray Data
                might write more or fewer rows to each file.
            ray_remote_args: kwargs passed to :func:`ray.remote` in the write tasks.
            concurrency: The maximum number of Ray tasks to run concurrently. Set this
                to control number of tasks to run concurrently. This doesn't change the
                total number of tasks run. By default, concurrency is dynamically
                decided based on the available resources.
            num_rows_per_file: [Deprecated] Use min_rows_per_file instead.
            mode: Determines how to handle existing files. Valid modes are "overwrite", "error",
                "ignore", "append". Defaults to "append".
                NOTE: This method isn't atomic. "Overwrite" first deletes all the data
                before writing to `path`.
            **arrow_csv_args: Options to pass to `pyarrow.write.write_csv <https://\
                arrow.apache.org/docs/python/generated/pyarrow.csv.write_csv.html\
                    #pyarrow.csv.write_csv>`_
                when writing each block to a file.
        """
        if arrow_csv_args_fn is None:
            arrow_csv_args_fn = lambda: {}  # noqa: E731

        effective_min_rows, _ = _validate_rows_per_file_args(
            num_rows_per_file=num_rows_per_file, min_rows_per_file=min_rows_per_file
        )

        datasink = CSVDatasink(
            path,
            arrow_csv_args_fn=arrow_csv_args_fn,
            arrow_csv_args=arrow_csv_args,
            min_rows_per_file=effective_min_rows,
            filesystem=filesystem,
            try_create_dir=try_create_dir,
            open_stream_args=arrow_open_stream_args,
            filename_provider=filename_provider,
            dataset_uuid=self._uuid,
            mode=mode,
        )
        self.write_datasink(
            datasink,
            ray_remote_args=ray_remote_args,
            concurrency=concurrency,
        )

    @ConsumptionAPI
    @PublicAPI(stability="alpha", api_group=IOC_API_GROUP)
    def write_orc(
        self,
        path: str,
        *,
        filesystem: Optional["pyarrow.fs.FileSystem"] = None,
        try_create_dir: bool = True,
        arrow_open_stream_args: Optional[Dict[str, Any]] = None,
        filename_provider: Optional[FilenameProvider] = None,
        arrow_orc_args_fn: Optional[Callable[[], Dict[str, Any]]] = None,
        min_rows_per_file: Optional[int] = None,
        ray_remote_args: Optional[Dict[str, Any]] = None,
        concurrency: Optional[int] = None,
        mode: SaveMode = SaveMode.APPEND,
        **arrow_orc_args,
    ) -> None:
        """Writes the :class:`~ray.data.Dataset` to ORC files.

        The number of files is determined by the number of blocks in the dataset.
        To control the number of number of blocks, call
        :meth:`~ray.data.Dataset.repartition`.

        This method is only supported for datasets with records that are convertible to
        pyarrow tables.

        By default, the format of the output files is ``{uuid}_{block_idx}.orc``,
        where ``uuid`` is a unique id for the dataset. To modify this behavior,
        implement a custom :class:`~ray.data.datasource.FilenameProvider`
        and pass it in as the ``filename_provider`` argument.


        Examples:
            Write the dataset as ORC files to a local directory.

            >>> import ray
            >>> ds = ray.data.range(100)
            >>> ds.write_orc("/tmp/data")

            Write the dataset as ORC files to S3.

            >>> import ray
            >>> ds = ray.data.range(100)
            >>> ds.write_orc("s3://bucket/folder/")  # doctest: +SKIP

        Time complexity: O(dataset size / parallelism)

        Args:
            path: The path to the destination root directory, where
                the ORC files are written to.
            filesystem: The pyarrow filesystem implementation to write to.
                These filesystems are specified in the
                `pyarrow docs <https://arrow.apache.org/docs\
                /python/api/filesystems.html#filesystem-implementations>`_.
                Specify this if you need to provide specific configurations to the
                filesystem. By default, the filesystem is automatically selected based
                on the scheme of the paths. For example, if the path begins with
                ``s3://``, the ``S3FileSystem`` is used.
            try_create_dir: If ``True``, attempts to create all directories in the
                destination path if ``True``. Does nothing if all directories already
                exist. Defaults to ``True``.
            arrow_open_stream_args: kwargs passed to
                `pyarrow.fs.FileSystem.open_output_stream <https://arrow.apache.org\
                /docs/python/generated/pyarrow.fs.FileSystem.html\
                #pyarrow.fs.FileSystem.open_output_stream>`_, which is used when
                opening the file to write to. Don't pass ``compression`` here.
                To configure ORC compression, pass ``compression`` directly to
                :meth:`write_orc`.
            filename_provider: A :class:`~ray.data.datasource.FilenameProvider`
                implementation. Use this parameter to customize what your filenames
                look like.
            arrow_orc_args_fn: Callable that returns a dictionary of write
                arguments that are provided to `pyarrow.orc.write_table <https://\
                arrow.apache.org/docs/python/generated/\
                pyarrow.orc.write_table.html#pyarrow.orc.write_table>`_ when writing
                each block to a file. Overrides any duplicate keys from
                ``arrow_orc_args``. Use this argument instead of ``arrow_orc_args``
                if any of your write arguments cannot be pickled, or if you'd like to
                lazily resolve the write arguments for each dataset block.
            min_rows_per_file: [Experimental] The target minimum number of rows to write
                to each file. If ``None``, Ray Data writes a system-chosen number of
                rows to each file. If the number of rows per block is larger than the
                specified value, Ray Data writes the number of rows per block to each file.
                The specified value is a hint, not a strict limit. Ray Data
                might write more or fewer rows to each file.
            ray_remote_args: kwargs passed to :func:`ray.remote` in the write tasks.
            concurrency: The maximum number of Ray tasks to run concurrently. Set this
                to control number of tasks to run concurrently. This doesn't change the
                total number of tasks run. By default, concurrency is dynamically
                decided based on the available resources.
            mode: Determines how to handle existing files. Valid modes are "overwrite", "error",
                "ignore", "append". Defaults to "append".
                NOTE: This method isn't atomic. "Overwrite" first deletes all the data
                before writing to `path`.
            **arrow_orc_args: Options to pass to `pyarrow.orc.write_table <https://\
                arrow.apache.org/docs/python/generated/pyarrow.orc.write_table.html\
                    #pyarrow.orc.write_table>`_
                when writing each block to a file.
        """
        if arrow_orc_args_fn is None:
            arrow_orc_args_fn = lambda: {}  # noqa: E731

        effective_min_rows, _ = _validate_rows_per_file_args(
            min_rows_per_file=min_rows_per_file
        )

        datasink = ORCDatasink(
            path,
            arrow_orc_args_fn=arrow_orc_args_fn,
            arrow_orc_args=arrow_orc_args,
            min_rows_per_file=effective_min_rows,
            filesystem=filesystem,
            try_create_dir=try_create_dir,
            open_stream_args=arrow_open_stream_args,
            filename_provider=filename_provider,
            dataset_uuid=self._uuid,
            mode=mode,
        )
        self.write_datasink(
            datasink,
            ray_remote_args=ray_remote_args,
            concurrency=concurrency,
        )
