"""Writers for databases, warehouses and streaming services: SQL, Snowflake,
MongoDB, BigQuery, ClickHouse, Turbopuffer and Kafka.

API group: I/O and Conversion.
"""

import warnings
from typing import TYPE_CHECKING, Any, Callable, Dict, Optional

from ray.data._internal.datasource.bigquery_datasink import BigQueryDatasink
from ray.data._internal.datasource.clickhouse_datasink import (
    ClickHouseDatasink,
    ClickHouseTableSettings,
    SinkMode,
)
from ray.data._internal.datasource.kafka_datasink import KafkaDatasink
from ray.data._internal.datasource.mongo_datasink import MongoDatasink
from ray.data._internal.datasource.snowflake_datasink import SnowflakeDatasink
from ray.data._internal.datasource.sql_datasink import SQLDatasink
from ray.data._internal.datasource.turbopuffer_datasink import TurbopufferDatasink
from ray.data._internal.util import ConsumptionAPI
from ray.data.dataset.api_groups import IOC_API_GROUP
from ray.data.dataset.write import _WriteMixin
from ray.data.datasource import Connection
from ray.util.annotations import PublicAPI

if TYPE_CHECKING:
    import pyarrow


class _WriteDatabasesMixin(_WriteMixin):
    """Writes to databases, warehouses and streaming services."""

    @ConsumptionAPI
    def write_sql(
        self,
        sql: str,
        connection_factory: Callable[[], Connection],
        ray_remote_args: Optional[Dict[str, Any]] = None,
        concurrency: Optional[int] = None,
    ) -> None:
        """Write to a database that provides a
        `Python DB API2-compliant <https://peps.python.org/pep-0249/>`_ connector.

        .. note::

            This method writes data in parallel using the DB API2 ``executemany``
            method. To learn more about this method, see
            `PEP 249 <https://peps.python.org/pep-0249/#executemany>`_.

        Examples:

            >>> import os
            >>> import sqlite3
            >>> import tempfile
            >>> import ray
            >>> db_dir = tempfile.TemporaryDirectory()
            >>> db_path = os.path.join(db_dir.name, "example.db")
            >>> connection = sqlite3.connect(db_path)
            >>> _ = connection.execute("CREATE TABLE movie(title, year, score)")
            >>> dataset = ray.data.from_items([
            ...     {"title": "Monty Python and the Holy Grail", "year": 1975, "score": 8.2},
            ...     {"title": "And Now for Something Completely Different", "year": 1971, "score": 7.5}
            ... ])
            >>> dataset.write_sql(
            ...     "INSERT INTO movie VALUES(?, ?, ?)", lambda: sqlite3.connect(db_path)
            ... )
            >>> result = connection.execute("SELECT * FROM movie ORDER BY year")
            >>> print(result.fetchall())
            [('And Now for Something Completely Different', 1971, 7.5), ('Monty Python and the Holy Grail', 1975, 8.2)]
            >>> connection.close()
            >>> db_dir.cleanup()

        Arguments:
            sql: An ``INSERT INTO`` statement with one parameter per column, in the
                dataset's known column order. Ray binds each block by column name
                in that order. If the column order is unknown before execution,
                all nonempty blocks must have the same column order. Use
                :meth:`Dataset.select_columns` to set it explicitly. A mismatch
                across write tasks is reported after those tasks may have committed.
            connection_factory: A function that takes no arguments and returns a
                Python DB API2
                `Connection object <https://peps.python.org/pep-0249/#connection-objects>`_.
            ray_remote_args: Keyword arguments passed to :func:`ray.remote` in the
                write tasks.
            concurrency: The maximum number of Ray tasks to run concurrently. Set this
                to control number of tasks to run concurrently. This doesn't change the
                total number of tasks run. By default, concurrency is dynamically
                decided based on the available resources.
        """  # noqa: E501
        datasink = SQLDatasink(
            sql=sql,
            connection_factory=connection_factory,
            # Fetching a missing schema would run part of the dataset an extra time.
            column_names=self.columns(fetch_if_missing=False),
        )
        self.write_datasink(
            datasink,
            ray_remote_args=ray_remote_args,
            concurrency=concurrency,
        )

    @ConsumptionAPI
    def write_snowflake(
        self,
        table: str,
        connection_parameters: Dict[str, Any],
        *,
        ray_remote_args: Optional[Dict[str, Any]] = None,
        concurrency: Optional[int] = None,
    ) -> None:
        """Write this ``Dataset`` to a Snowflake table.

        Each write task loads its rows with ``write_pandas``, which stages them as
        Parquet files and runs ``COPY INTO``. If the table doesn't exist, Snowflake
        creates it with column types inferred from the data. Otherwise, the rows are
        appended to it.

        Examples:

            >>> import ray  # doctest: +SKIP_EXAMPLE
            >>> connection_parameters = dict(
            ...     user=...,
            ...     account="ABCDEFG-ABC12345",
            ...     password=...,
            ...     database="SNOWFLAKE_SAMPLE_DATA",
            ...     schema="TPCDS_SF100TCL"
            ... )
            >>> ds = ray.data.read_parquet("s3://anonymous@ray-example-data/iris.parquet")
            >>> ds.write_snowflake("MY_DATABASE.MY_SCHEMA.IRIS", connection_parameters)

        Args:
            table: The name of the table to write to, optionally qualified as
                ``schema.table`` or ``database.schema.table``. Unquoted names aren't
                case-sensitive, and double-quoted names are, as in Snowflake SQL.
                Column names are case-sensitive.
            connection_parameters: Keyword arguments to pass to
                ``snowflake.connector.connect``. To view supported parameters, read
                https://docs.snowflake.com/developer-guide/python-connector/python-connector-api#functions.
            ray_remote_args: Keyword arguments passed to :func:`ray.remote` in the
                write tasks.
            concurrency: The maximum number of Ray tasks to run concurrently. Set this
                to control number of tasks to run concurrently. This doesn't change the
                total number of tasks run. By default, concurrency is dynamically
                decided based on the available resources.
        """  # noqa: E501
        self.write_datasink(
            SnowflakeDatasink(table=table, connection_parameters=connection_parameters),
            ray_remote_args=ray_remote_args,
            concurrency=concurrency,
        )

    @PublicAPI(stability="alpha", api_group=IOC_API_GROUP)
    @ConsumptionAPI
    def write_mongo(
        self,
        uri: str,
        database: str,
        collection: str,
        ray_remote_args: Optional[Dict[str, Any]] = None,
        concurrency: Optional[int] = None,
    ) -> None:
        """Writes the :class:`~ray.data.Dataset` to a MongoDB database.

        This method is only supported for datasets convertible to pyarrow tables.

        The number of parallel writes is determined by the number of blocks in the
        dataset. To control the number of number of blocks, call
        :meth:`~ray.data.Dataset.repartition`.

        .. warning::
            This method supports only a subset of the PyArrow's types, due to the
            limitation of pymongoarrow which is used underneath. Writing unsupported
            types fails on type checking. See all the supported types at:
            https://mongo-arrow.readthedocs.io/en/stable/api/types.html.

        .. note::
            The records are inserted into MongoDB as new documents. If a record has
            the _id field, this _id must be non-existent in MongoDB, otherwise the write
            is rejected and fail (hence preexisting documents are protected from
            being mutated). It's fine to not have _id field in record and MongoDB will
            auto generate one at insertion.

        Examples:

            >>> import ray  # doctest: +SKIP_EXAMPLE
            >>> ds = ray.data.range(100)
            >>> ds.write_mongo(
            ...     uri="mongodb://username:password@mongodb0.example.com:27017/?authSource=admin",
            ...     database="my_db",
            ...     collection="my_collection"
            ... )

        Args:
            uri: The URI to the destination MongoDB where the dataset is
                written to. For the URI format, see details in the
                `MongoDB docs <https://www.mongodb.com/docs/manual/reference\
                    /connection-string/>`_.
            database: The name of the database. This database must exist otherwise
                a ValueError is raised.
            collection: The name of the collection in the database. This collection
                must exist otherwise a ValueError is raised.
            ray_remote_args: kwargs passed to :func:`ray.remote` in the write tasks.
            concurrency: The maximum number of Ray tasks to run concurrently. Set this
                to control number of tasks to run concurrently. This doesn't change the
                total number of tasks run. By default, concurrency is dynamically
                decided based on the available resources.

        Raises:
            ValueError: if ``database`` doesn't exist.
            ValueError: if ``collection`` doesn't exist.
        """
        datasink = MongoDatasink(
            uri=uri,
            database=database,
            collection=collection,
        )
        self.write_datasink(
            datasink,
            ray_remote_args=ray_remote_args,
            concurrency=concurrency,
        )

    @ConsumptionAPI
    def write_bigquery(
        self,
        project_id: str,
        dataset: str,
        max_retry_cnt: int = 10,
        overwrite_table: Optional[bool] = True,
        ray_remote_args: Optional[Dict[str, Any]] = None,
        concurrency: Optional[int] = None,
    ) -> None:
        """Write the dataset to a BigQuery dataset table.

        To control the number of parallel write tasks, use ``.repartition()``
        before calling this method.

        Examples:
            >>> import ray  # doctest: +SKIP_EXAMPLE
            >>> import pandas as pd
            >>> docs = [{"title": "BigQuery Datasource test"} for key in range(4)]
            >>> ds = ray.data.from_pandas(pd.DataFrame(docs))
            >>> ds.write_bigquery(
            ...     project_id="my_project_id",
            ...     dataset="my_dataset_table",
            ...     overwrite_table=True
            ... )

        Args:
            project_id: The name of the associated Google Cloud Project that hosts
                the dataset to read. For more information, see details in
                `Creating and managing projects <https://cloud.google.com/resource-manager/docs/creating-managing-projects>`_.
            dataset: The name of the dataset in the format of ``dataset_id.table_id``.
                The dataset is created if it doesn't already exist.
            max_retry_cnt: The maximum number of retries that an individual block write
                is retried due to BigQuery rate limiting errors. This isn't
                related to Ray fault tolerance retries. The default number of retries
                is 10.
            overwrite_table: Whether the write will overwrite the table if it already
                exists. The default behavior is to overwrite the table.
                ``overwrite_table=False`` will append to the table if it exists.
            ray_remote_args: Kwargs passed to :func:`ray.remote` in the write tasks.
            concurrency: The maximum number of Ray tasks to run concurrently. Set this
                to control number of tasks to run concurrently. This doesn't change the
                total number of tasks run. By default, concurrency is dynamically
                decided based on the available resources.
        """  # noqa: E501
        if ray_remote_args is None:
            ray_remote_args = {}

        # Each write task will launch individual remote tasks to write each block
        # To avoid duplicate block writes, the write task should not be retried
        if ray_remote_args.get("max_retries", 0) != 0:
            warnings.warn(
                "The max_retries of a BigQuery Write Task should be set to 0"
                " to avoid duplicate writes."
            )
        else:
            ray_remote_args["max_retries"] = 0

        datasink = BigQueryDatasink(
            project_id=project_id,
            dataset=dataset,
            max_retry_cnt=max_retry_cnt,
            overwrite_table=overwrite_table,
        )
        self.write_datasink(
            datasink,
            ray_remote_args=ray_remote_args,
            concurrency=concurrency,
        )

    @ConsumptionAPI
    def write_clickhouse(
        self,
        table: str,
        dsn: str,
        *,
        mode: SinkMode = SinkMode.CREATE,
        schema: Optional["pyarrow.Schema"] = None,
        client_settings: Optional[Dict[str, Any]] = None,
        client_kwargs: Optional[Dict[str, Any]] = None,
        table_settings: Optional[ClickHouseTableSettings] = None,
        max_insert_block_rows: Optional[int] = None,
        ray_remote_args: Optional[Dict[str, Any]] = None,
        concurrency: Optional[int] = None,
    ) -> None:
        """Write the dataset to a ClickHouse dataset table.

        To control the number of parallel write tasks, use ``.repartition()``
        before calling this method.

        Examples:
            >>> import ray  # doctest: +SKIP_EXAMPLE
            >>> import pyarrow as pa
            >>> import pandas as pd
            >>> docs = [{"title": "ClickHouse Datasink test"} for key in range(4)]
            >>> ds = ray.data.from_pandas(pd.DataFrame(docs))
            >>> user_schema = pa.schema(
            ...     [
            ...         ("id", pa.int64()),
            ...         ("title", pa.string()),
            ...     ]
            ... )
            >>> ds.write_clickhouse(
            ...     table="default.my_table",
            ...     dsn="clickhouse+http://user:pass@localhost:8123/default",
            ...     mode=ray.data.SinkMode.OVERWRITE,
            ...     schema=user_schema,
            ...     table_settings=ray.data.ClickHouseTableSettings(
            ...         engine="ReplacingMergeTree()",
            ...         order_by="id",
            ...     ),
            ... )

        Args:
            table: Fully qualified table identifier (e.g., "default.my_table").
                The table is created if it doesn't already exist.
            dsn: A string in DSN (Data Source Name) HTTP format
                (e.g., "clickhouse+http://username:password@host:8123/default").
                For more information, see `ClickHouse Connection String doc
                <https://clickhouse.com/docs/en/integrations/sql-clients/cli#connection_string>`_.
            mode: One of SinkMode.CREATE, SinkMode.APPEND, or
                SinkMode.OVERWRITE:

                * SinkMode.CREATE: Create a new table; fail if it already exists. If the table
                    does not exist, you must provide a schema (either via the `schema`
                    argument or as part of the dataset's first block).

                * SinkMode.APPEND: If the table exists, append data to it; if not, create
                    the table using the provided or inferred schema. If the table does
                    not exist, you must supply a schema.

                * SinkMode.OVERWRITE: Drop any existing table of this name, then create
                    a new table and write data to it. You **must** provide a schema in
                    this case, as the table is being re-created.

            schema: Optional :class:`pyarrow.Schema` specifying column definitions.
                This is mandatory if you are creating a new table (i.e., table doesn't
                exist in CREATE or APPEND mode) or overwriting an existing table (OVERWRITE).
                When appending to an existing table, a schema is optional, though you can
                provide one to enforce column types or cast data as needed. If omitted
                (and the table already exists), the existing table definition will be used.
                If omitted and the table must be created, the schema is inferred from
                the first block in the dataset.
            client_settings: Optional ClickHouse server settings to be used with the
                session/every request. For more information, see
                `ClickHouse Client Settings doc
                <https://clickhouse.com/docs/en/integrations/python#settings-argument>`_.
            client_kwargs: Optional keyword arguments to pass to the
                ClickHouse client. For more information, see
                `ClickHouse Core Settings doc
                <https://clickhouse.com/docs/en/integrations/python#additional-options>`_.
            table_settings: An optional :class:`ClickHouseTableSettings` dataclass
                that specifies additional table creation instructions, including:

                * engine (default: `"MergeTree()"`):
                    Specifies the engine for the `CREATE TABLE` statement.

                * order_by:
                    Sets the `ORDER BY` clause in the `CREATE TABLE` statement, iff not provided.
                    When overwriting an existing table, its previous `ORDER BY` (if any) is reused.
                    Otherwise, a "best" column is selected automatically (favoring a timestamp column,
                    then a non-string column, and lastly the first column).

                * partition_by:
                    If present, adds a `PARTITION BY <value>` clause to the `CREATE TABLE` statement.

                * primary_key:
                    If present, adds a `PRIMARY KEY (<value>)` clause.

                * settings:
                    Appends a `SETTINGS <value>` clause to the `CREATE TABLE` statement, allowing
                    custom ClickHouse settings.

            max_insert_block_rows: If you have extremely large blocks, specifying
                a limit here will chunk the insert into multiple smaller insert calls.
                Defaults to None (no chunking).
            ray_remote_args: Kwargs passed to :func:`ray.remote` in the write tasks.
            concurrency: The maximum number of Ray tasks to run concurrently. Set this
                to control number of tasks to run concurrently. This doesn't change the
                total number of tasks run. By default, concurrency is dynamically
                decided based on the available resources.
        """  # noqa: E501
        datasink = ClickHouseDatasink(
            table=table,
            dsn=dsn,
            mode=mode,
            schema=schema,
            client_settings=client_settings,
            client_kwargs=client_kwargs,
            table_settings=table_settings,
            max_insert_block_rows=max_insert_block_rows,
        )

        self.write_datasink(
            datasink,
            ray_remote_args=ray_remote_args,
            concurrency=concurrency,
        )

    @ConsumptionAPI
    def write_turbopuffer(
        self,
        *,
        namespace: Optional[str] = None,
        namespace_column: Optional[str] = None,
        region: Optional[str] = None,
        base_url: Optional[str] = None,
        api_key: Optional[str] = None,
        schema: Optional[Dict[str, Any]] = None,
        id_column: str = "id",
        vector_column: str = "vector",
        batch_size: int = 10000,
        distance_metric: str = "cosine_distance",
        ray_remote_args: Optional[Dict[str, Any]] = None,
        concurrency: Optional[int] = None,
    ) -> None:
        """Write the dataset to a Turbopuffer vector database namespace.

        Supports two modes:

        * **Single namespace** -- pass ``namespace`` to write all rows into
          one Turbopuffer namespace.
        * **Multi-namespace** -- pass ``namespace_column`` to route each row
          to the namespace whose name is stored in that column.  The column
          is dropped before the data is sent to Turbopuffer.

        Exactly one of ``namespace`` or ``namespace_column`` must be supplied.

        To control the number of parallel write tasks, use ``.repartition()``
        before calling this method.

        Examples:

            Write to a single namespace:

            >>> import ray  # doctest: +SKIP_EXAMPLE
            >>> ds = ray.data.range(100)
            >>> ds = ds.map_batches(
            ...     lambda batch: {
            ...         "id": batch["id"],
            ...         "vector": ...,
            ...     }
            ... )
            >>> ds.write_turbopuffer(
            ...     namespace="my-namespace",
            ...     api_key="<YOUR_API_KEY>",
            ...     region="gcp-us-central1",
            ... )

            Write to multiple namespaces driven by a column:

            >>> ds.write_turbopuffer(
            ...     namespace_column="tenant",
            ...     api_key="<YOUR_API_KEY>",
            ...     region="gcp-us-central1",
            ... )

        Args:
            namespace: Name of the Turbopuffer namespace to write into.
                Mutually exclusive with ``namespace_column``.
            namespace_column: Name of a column whose values determine the
                target namespace for each row.  Rows are grouped by this
                column and each group is written to its corresponding
                namespace.  The column is removed from the data before
                writing.  Mutually exclusive with ``namespace``.
            region: Turbopuffer region identifier (for example,
                ``"gcp-us-central1"``).  Mutually exclusive with
                ``base_url``.  Exactly one of ``region`` or ``base_url``
                must be supplied.
            base_url: Base URL for the Turbopuffer API (for example,
                ``"https://gcp-us-central1.turbopuffer.com"``).  Mutually
                exclusive with ``region``.  Exactly one of ``region`` or
                ``base_url`` must be supplied.
            api_key: Turbopuffer API key. If omitted, the value is read from
                the ``TURBOPUFFER_API_KEY`` environment variable.
            schema: Optional Turbopuffer schema definition to pass along with
                writes. If provided, it is forwarded as the ``schema`` argument
                to ``namespace.write``.
            id_column: Name of the column to treat as the document identifier.
                Rows with null IDs are dropped before writing. Defaults to
                ``"id"``.
            vector_column: Name of the column containing embedding vectors. If
                this differs from ``"vector"``, it is renamed to ``"vector"``
                before writing. Defaults to ``"vector"``.
            batch_size: Maximum number of rows to include in a single
                Turbopuffer write call (logical row batching; subject to
                Turbopuffer's 256MiB request-size limit). Defaults to ``10000``.
            distance_metric: Name of the distance metric to use for the
                Turbopuffer namespace. Defaults to ``"cosine_distance"``.
            ray_remote_args: Kwargs passed to :func:`ray.remote` in the write
                tasks.
            concurrency: The maximum number of Ray tasks to run concurrently.
                Set this to control number of tasks to run concurrently. This
                doesn't change the total number of tasks run. By default,
                concurrency is dynamically decided based on the available
                resources.
        """
        datasink = TurbopufferDatasink(
            namespace=namespace,
            namespace_column=namespace_column,
            region=region,
            base_url=base_url,
            api_key=api_key,
            schema=schema,
            id_column=id_column,
            vector_column=vector_column,
            batch_size=batch_size,
            distance_metric=distance_metric,
        )

        self.write_datasink(
            datasink,
            ray_remote_args=ray_remote_args,
            concurrency=concurrency,
        )

    @ConsumptionAPI
    @PublicAPI(stability="alpha", api_group=IOC_API_GROUP)
    def write_kafka(
        self,
        topic: str,
        bootstrap_servers: str,
        key_field: Optional[str] = None,
        key_serializer: str = "string",
        value_serializer: str = "json",
        producer_config: Optional[Dict[str, Any]] = None,
        *,
        ray_remote_args: Optional[Dict[str, Any]] = None,
        concurrency: Optional[int] = None,
    ) -> None:
        """Convenience method to write Ray Dataset to Kafka.

        Examples:
            >>> import ray  # doctest: +SKIP_EXAMPLE
            >>> ds = ray.data.range(100)
            >>> ds.write_kafka("my-topic", "localhost:9092")

        Args:
            topic: Kafka topic name
            bootstrap_servers: Comma-separated Kafka broker addresses
            key_field: Optional field name to use as message key
            key_serializer: Key serialization format ('json', 'string', or 'bytes')
            value_serializer: Value serialization format ('json', 'string', or 'bytes')
            producer_config: Additional Kafka producer configuration (confluent-kafka/librdkafka format)
            ray_remote_args: Kwargs passed to :func:`ray.remote` in the write tasks.
            concurrency: The maximum number of Ray tasks to run concurrently. Set this
                to control number of tasks to run concurrently. This doesn't change the
                total number of tasks run. By default, concurrency is dynamically
                decided based on the available resources.
        """
        sink = KafkaDatasink(
            topic=topic,
            bootstrap_servers=bootstrap_servers,
            key_field=key_field,
            key_serializer=key_serializer,
            value_serializer=value_serializer,
            producer_config=producer_config,
        )
        self.write_datasink(
            sink,
            ray_remote_args=ray_remote_args,
            concurrency=concurrency,
        )
