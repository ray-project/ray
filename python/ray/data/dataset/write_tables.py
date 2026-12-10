"""Writers for table formats that commit through a table log or catalog: Iceberg,
Delta Lake and Lance.

API group: I/O and Conversion.
"""

from typing import TYPE_CHECKING, Any, Dict, List, Optional

from ray.data._internal.datasource.delta_datasink import DeltaDatasink
from ray.data._internal.datasource.iceberg_datasink import IcebergDatasink
from ray.data._internal.datasource.lance_datasink import LanceDatasink
from ray.data._internal.util import ConsumptionAPI
from ray.data.dataset.api_groups import IOC_API_GROUP
from ray.data.dataset.write import _WriteMixin
from ray.data.datasource import SaveMode
from ray.data.expressions import Expr
from ray.util.annotations import PublicAPI

if TYPE_CHECKING:
    import pyarrow

    from ray.data.catalog import Catalog


class _WriteTablesMixin(_WriteMixin):
    """Writes table formats."""

    @ConsumptionAPI
    @PublicAPI(stability="alpha", api_group=IOC_API_GROUP)
    def write_iceberg(
        self,
        table_identifier: str,
        catalog_kwargs: Optional[Dict[str, Any]] = None,
        catalog: Optional["Catalog"] = None,
        snapshot_properties: Optional[Dict[str, str]] = None,
        mode: "SaveMode" = SaveMode.APPEND,
        overwrite_filter: Optional["Expr"] = None,
        upsert_kwargs: Optional[Dict[str, Any]] = None,
        overwrite_kwargs: Optional[Dict[str, Any]] = None,
        ray_remote_args: Optional[Dict[str, Any]] = None,
        concurrency: Optional[int] = None,
    ) -> None:
        """Writes the :class:`~ray.data.Dataset` to an Iceberg table.

        .. tip::
            For more details on PyIceberg, see
            - URI: https://py.iceberg.apache.org/

        Examples:
            >>> import ray  # doctest: +SKIP_EXAMPLE
            >>> import pandas as pd
            >>> from ray.data import SaveMode
            >>> from ray.data.expressions import col
            >>> # Basic append (default behavior)
            >>> docs = [{"id": i, "title": f"Doc {i}"} for i in range(4)]
            >>> ds = ray.data.from_pandas(pd.DataFrame(docs))
            >>> ds.write_iceberg(
            ...     table_identifier="db_name.table_name",
            ...     catalog_kwargs={"name": "default", "type": "sql"}
            ... )
            >>> # Schema evolution is automatic - new columns are added automatically
            >>> enriched_docs = [{"id": i, "title": f"Doc {i}", "category": "new"} for i in range(3)]
            >>> ds_enriched = ray.data.from_pandas(pd.DataFrame(enriched_docs))
            >>> ds_enriched.write_iceberg(
            ...     table_identifier="db_name.table_name",
            ...     catalog_kwargs={"name": "default", "type": "sql"}
            ... )
            >>> # Upsert mode - update existing rows or insert new ones
            >>> updated_docs = [{"id": 2, "title": "Updated Doc 2"}, {"id": 5, "title": "New Doc 5"}]
            >>> ds_updates = ray.data.from_pandas(pd.DataFrame(updated_docs))
            >>> ds_updates.write_iceberg(
            ...     table_identifier="db_name.table_name",
            ...     catalog_kwargs={"name": "default", "type": "sql"},
            ...     mode=SaveMode.UPSERT,
            ...     upsert_kwargs={"join_cols": ["id"]},
            ... )
            >>> # Partial overwrite with Ray Data expressions
            >>> ds.write_iceberg(
            ...     table_identifier="events.user_activity",
            ...     catalog_kwargs={"name": "default", "type": "rest"},
            ...     mode=SaveMode.OVERWRITE,
            ...     overwrite_filter=col("date") >= "2024-10-28"
            ... )

        Args:
            table_identifier: Fully qualified table identifier (``db_name.table_name``)
            catalog_kwargs: Optional arguments to pass to PyIceberg's catalog.load_catalog()
                function (such as name, type, etc.). For the function definition, see
                `pyiceberg catalog
                <https://py.iceberg.apache.org/reference/pyiceberg/catalog/\
                #pyiceberg.catalog.load_catalog>`_.
            catalog: An optional :class:`~ray.data.Catalog` (e.g.
                :class:`~ray.data.DatabricksUnityCatalog`). When provided, the catalog
                supplies ``catalog_kwargs`` pointing at its Iceberg REST endpoint.
                ``catalog`` is ignored if ``catalog_kwargs`` is also specified.
            snapshot_properties: Custom properties to write to snapshot when committing
                to an iceberg table.
            mode: Write mode using SaveMode enum. Options:

                * SaveMode.APPEND (default): Add new data to the table without checking for duplicates.
                * SaveMode.UPSERT: Update existing rows that match on the join condition (``join_cols`` in ``upsert_kwargs``),
                  or insert new rows if they don't exist in the table.
                * SaveMode.OVERWRITE: Replace all existing data in the table with new data, or replace
                  data matching overwrite_filter if specified.

            overwrite_filter: Optional filter for OVERWRITE mode to perform partial overwrites.
                Must be a Ray Data expression from `ray.data.expressions`. Only rows matching
                this filter are replaced. If None with OVERWRITE mode, replaces all table data.
                Example: `col("date") >= "2024-01-01"` or `(col("region") == "US") & (col("status") == "active")`
            upsert_kwargs: Optional arguments for upsert operations.
                Supported parameters: join_cols (List[str]), case_sensitive (bool), branch (str).
                Note: Ray Data uses a copy-on-write strategy that always updates all columns
                for matched keys and inserts all new keys for optimal parallelism.
            overwrite_kwargs: Optional arguments to pass through to PyIceberg's table.overwrite() method.
                Supported parameters: case_sensitive (bool), branch (str). See PyIceberg documentation
                for details.
            ray_remote_args: kwargs passed to :func:`ray.remote` in the write tasks.
            concurrency: The maximum number of Ray tasks to run concurrently. Set this
                to control number of tasks to run concurrently. This doesn't change the
                total number of tasks run. By default, concurrency is dynamically
                decided based on the available resources.

        Note:
            Schema evolution is automatically enabled. New columns in the incoming data
            are automatically added to the table schema. The schema is extracted
            automatically from the data being written.
        """
        if catalog is not None:
            if catalog_kwargs:
                raise ValueError("`catalog_kwargs` cannot be specified with `catalog`.")

            from ray.data.catalog import CatalogAccessMode, ReaderFormat

            resolved = catalog.resolve(
                table_identifier,
                reader=ReaderFormat.ICEBERG,
                mode=CatalogAccessMode.WRITE,
            )
            catalog_kwargs = resolved.catalog_kwargs or {}
            if resolved.table_identifier is not None:
                table_identifier = resolved.table_identifier

        datasink = IcebergDatasink(
            table_identifier=table_identifier,
            catalog_kwargs=catalog_kwargs,
            snapshot_properties=snapshot_properties,
            mode=mode,
            overwrite_filter=overwrite_filter,
            upsert_kwargs=upsert_kwargs,
            overwrite_kwargs=overwrite_kwargs,
        )

        self.write_datasink(
            datasink,
            ray_remote_args=ray_remote_args,
            concurrency=concurrency,
        )

    @ConsumptionAPI
    @PublicAPI(stability="alpha", api_group=IOC_API_GROUP)
    def write_delta(
        self,
        path: str,
        *,
        catalog: Optional["Catalog"] = None,
        mode: "SaveMode" = SaveMode.APPEND,
        partition_by: Optional[List[str]] = None,
        storage_options: Optional[Dict[str, str]] = None,
        schema_mode: str = "merge",
        filesystem: Optional["pyarrow.fs.FileSystem"] = None,
        name: Optional[str] = None,
        description: Optional[str] = None,
        ray_remote_args: Optional[Dict[str, Any]] = None,
        concurrency: Optional[int] = None,
    ) -> None:
        """Writes the :class:`~ray.data.Dataset` to a Delta Lake table.

        This is a prototype that supports ``APPEND`` and ``OVERWRITE`` modes. Each
        write task writes Parquet data files to the table location, and the driver
        performs a single atomic commit to the Delta transaction log using the
        ``deltalake`` library. If the table doesn't exist, it's created.

        .. tip::
            For more details on Delta Lake, see https://delta.io/ and the
            ``deltalake`` Python library.

        Examples:
            >>> import ray  # doctest: +SKIP_EXAMPLE
            >>> import pandas as pd
            >>> from ray.data import SaveMode
            >>> docs = [{"id": i, "title": f"Doc {i}"} for i in range(4)]
            >>> ds = ray.data.from_pandas(pd.DataFrame(docs))
            >>> # Append (default) - creates the table if it doesn't exist.
            >>> ds.write_delta("/tmp/my_delta_table")
            >>> # Overwrite the table contents.
            >>> ds.write_delta("/tmp/my_delta_table", mode=SaveMode.OVERWRITE)
            >>> # Partitioned write.
            >>> ds.write_delta("/tmp/my_delta_table", partition_by=["id"])
            >>> # A later append with an extra column adds it to the table
            >>> # automatically (the default schema_mode="merge") -- existing
            >>> # rows read back with None for it.
            >>> more_docs = [{"id": 4, "title": "Doc 4", "views": 100}]
            >>> ray.data.from_pandas(pd.DataFrame(more_docs)).write_delta(
            ...     "/tmp/my_delta_table"
            ... )
            >>> # Reject that same write instead, leaving the table untouched.
            >>> ray.data.from_pandas(pd.DataFrame(more_docs)).write_delta(
            ...     "/tmp/my_delta_table", schema_mode="error"
            ... )

        Args:
            path: URI of the Delta table (e.g. ``/tmp/my_table`` or
                ``s3://bucket/my_table``). If ``catalog`` is set, this is instead
                the table identifier the catalog resolves (e.g.
                ``"main.schema.table"``).
            catalog: Optional catalog (e.g. a Unity Catalog connector) that
                resolves ``path`` to its physical location and vends
                credentials for it. See :class:`~ray.data.catalog.Catalog`.
                Cannot be combined with ``filesystem``.
            mode: Write mode using the :class:`~ray.data.SaveMode` enum. Options:

                * ``SaveMode.APPEND`` (default): Add new data to the table.
                * ``SaveMode.OVERWRITE``: Replace all existing data in the table.

            partition_by: Optional list of columns to partition the table by.
            storage_options: A dictionary of storage options passed to the
                ``deltalake`` library for authentication and configuration (e.g.
                cloud credentials).
            schema_mode: How an ``APPEND`` handles a field present in the
                data being written but absent from the table's current
                schema, including fields nested in structs, lists, or maps.
                Has no effect on ``SaveMode.OVERWRITE`` (which always
                replaces the table's schema wholesale) or when the table
                doesn't exist yet (there's no existing schema to compare
                against). One of:

                * ``"merge"`` (default): Add the new field to the table
                  before committing the write, like SQL's
                  ``ALTER TABLE ... ADD COLUMN``. The new field is always
                  added as nullable, and every row written before this
                  reads back with ``None`` for it.
                * ``"error"``: Reject the write with a ``ValueError``
                  instead, leaving the table's schema unchanged.

                A field present in *both* the data and the table, but with
                an incompatible type (for example, writing a string into a
                column the table has as an integer), always raises a
                ``ValueError`` -- regardless of ``schema_mode``. Only adding
                a brand-new field is supported; changing an existing
                field's type is not.
            filesystem: Optional PyArrow filesystem used for worker Parquet
                writes, instead of one built from ``storage_options`` or ambient
                credentials. Cannot be combined with ``catalog``.
            name: Optional table name recorded in the Delta metadata when a new
                table is created.
            description: Optional table description recorded in the Delta metadata
                when a new table is created.
            ray_remote_args: kwargs passed to :func:`ray.remote` in the write tasks.
            concurrency: The maximum number of Ray tasks to run concurrently. Set
                this to control number of tasks to run concurrently. This doesn't
                change the total number of tasks run. By default, concurrency is
                dynamically decided based on the available resources.
        """
        # Only meaningful with a catalog: it's the identifier the catalog
        # resolves, captured before ``path`` is rewritten to the physical
        # location below, so a later refresh can re-resolve the same table.
        table_identifier = path if catalog is not None else None
        # Preserved before any catalog merge below, so a later credential
        # refresh can re-merge fresh catalog values with these (which should
        # always win) instead of with a since-stale merged dict.
        user_storage_options = storage_options
        if catalog is not None:
            from ray.data.catalog import CatalogAccessMode, ReaderFormat

            if filesystem is not None:
                raise ValueError(
                    "`filesystem` cannot be specified with `catalog`. The "
                    "`catalog` will resolve the `filesystem` with appropriate "
                    "credentials automatically."
                )
            resolved = catalog.resolve(
                path, reader=ReaderFormat.DELTA, mode=CatalogAccessMode.WRITE
            )
            path = resolved.path
            if resolved.storage_options:
                storage_options = {
                    **resolved.storage_options,
                    **(user_storage_options or {}),
                }
            if resolved.filesystem is not None:
                filesystem = resolved.filesystem

        datasink = DeltaDatasink(
            path=path,
            mode=mode,
            partition_by=partition_by,
            storage_options=storage_options,
            schema_mode=schema_mode,
            user_storage_options=user_storage_options,
            filesystem=filesystem,
            catalog=catalog,
            table_identifier=table_identifier,
            name=name,
            description=description,
        )

        self.write_datasink(
            datasink,
            ray_remote_args=ray_remote_args,
            concurrency=concurrency,
        )

    @ConsumptionAPI
    def write_lance(
        self,
        path: str,
        *,
        schema: Optional["pyarrow.Schema"] = None,
        mode: SaveMode = SaveMode.CREATE,
        min_rows_per_file: int = 1024 * 1024,
        max_rows_per_file: int = 64 * 1024 * 1024,
        data_storage_version: Optional[str] = None,
        storage_options: Optional[Dict[str, Any]] = None,
        table_id: Optional[List[str]] = None,
        namespace_impl: Optional[str] = None,
        namespace_properties: Optional[Dict[str, str]] = None,
        ray_remote_args: Optional[Dict[str, Any]] = None,
        concurrency: Optional[int] = None,
    ) -> None:
        """Write the dataset to a Lance dataset.

        Examples:
            >>> import os
            >>> import tempfile
            >>> import pandas as pd
            >>> import ray
            >>> from ray.data import SaveMode
            >>> lance_dir = tempfile.TemporaryDirectory()
            >>> docs = [{"title": "Lance data sink test"} for key in range(4)]
            >>> ds = ray.data.from_pandas(pd.DataFrame(docs))
            >>> ds.write_lance(
            ...     os.path.join(lance_dir.name, "lance_data"), mode=SaveMode.OVERWRITE
            ... )
            >>> lance_dir.cleanup()

        Args:
            path: The path to the destination Lance dataset. Ignored when namespace
                parameters are provided; the namespace-resolved location is used.
            schema: The schema of the dataset. If not provided, it is inferred from the data.
            mode: The write mode using SaveMode enum:
                SaveMode.CREATE, SaveMode.APPEND, or SaveMode.OVERWRITE.
                Namespace-backed writes currently support only SaveMode.CREATE.
            min_rows_per_file: The minimum number of rows per file.
            max_rows_per_file: The maximum number of rows per file.
            data_storage_version: The version of the data storage format to use. Newer versions are more
                efficient but require newer versions of lance to read.  The default is
                "legacy" which will use the legacy v1 version.  See the user guide
                for more details.
            storage_options: The storage options for the writer. Default is None.
            table_id: The table identifier as a list of strings, used with namespace params.
            namespace_impl: The namespace implementation type (e.g., "rest", "dir").
            namespace_properties: Properties for connecting to the namespace.
                When namespace params are provided, only SaveMode.CREATE is
                currently supported.
            ray_remote_args: Kwargs passed to :func:`ray.remote` in the write tasks.
            concurrency: The maximum number of Ray tasks to run concurrently. Set this
                to control number of tasks to run concurrently. This doesn't change the
                total number of tasks run. By default, concurrency is dynamically
                decided based on the available resources.
        """
        datasink = LanceDatasink(
            path,
            schema=schema,
            mode=mode,
            min_rows_per_file=min_rows_per_file,
            max_rows_per_file=max_rows_per_file,
            data_storage_version=data_storage_version,
            storage_options=storage_options,
            table_id=table_id,
            namespace_impl=namespace_impl,
            namespace_properties=namespace_properties,
        )

        self.write_datasink(
            datasink,
            ray_remote_args=ray_remote_args,
            concurrency=concurrency,
        )
