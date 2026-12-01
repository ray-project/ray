"""End-to-end ``read_iceberg`` tests through a real Glue catalog on S3.

The tests in ``test_iceberg.py`` use a local ``SqlCatalog`` on the local
filesystem, or a fake REST server. These run the read the way a production
table does: PyIceberg's ``GlueCatalog`` resolves the table to ``s3://`` paths,
the driver hands the table's metadata and ``FileIO`` to the listing and read
tasks, and Ray worker processes read the Parquet files over S3. Each test
compares the read with PyIceberg's own scan of the same table.

Glue and S3 are both served by a local ``moto`` server, via the ``s3_server``
fixture the rest of the Ray Data suite uses, so the tests are hermetic and skip
where ``moto_server`` isn't installed. The catalog's S3 endpoint and keys are
passed only as catalog properties, so a read task reaches the right endpoint
only if the table's ``FileIO`` carries them.

Not covered: a REST catalog, since there is no REST catalog server to run in
the test process; the fake server in ``test_iceberg.py`` covers that path.
"""

import sys
import uuid

import pyarrow as pa
import pytest
from pyiceberg import expressions as pyi_expr
from pyiceberg.catalog import load_catalog
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.transforms import IdentityTransform
from pyiceberg.types import LongType, NestedField, StringType

from ray.data import read_iceberg
from ray.data._internal.util import rows_same
from ray.data.expressions import col
from ray.data.tests.conftest import *  # noqa
from ray.tests.conftest import *  # noqa

_TABLE_IDENTIFIER = "e2e_db.e2e_table"
# moto accepts any region and any keys.
_REGION = "us-west-2"


@pytest.fixture
def glue_s3_table(aws_credentials, s3_server):
    """A table in a Glue catalog on S3, written as three appends.

    Yields ``(catalog_kwargs, table)``. The table is partitioned by ``part``,
    so each append writes two files.
    """
    import boto3

    bucket = f"iceberg-e2e-{uuid.uuid4().hex[:12]}"
    boto3.client(
        "s3",
        endpoint_url=s3_server,
        region_name=_REGION,
        aws_access_key_id=aws_credentials["access_key"],
        aws_secret_access_key=aws_credentials["secret_key"],
    ).create_bucket(
        Bucket=bucket, CreateBucketConfiguration={"LocationConstraint": _REGION}
    )
    catalog_kwargs = {
        "name": "glue_e2e",
        "type": "glue",
        "glue.endpoint": s3_server,
        "glue.region": _REGION,
        "glue.access-key-id": aws_credentials["access_key"],
        "glue.secret-access-key": aws_credentials["secret_key"],
        "s3.endpoint": s3_server,
        "s3.region": _REGION,
        "s3.access-key-id": aws_credentials["access_key"],
        "s3.secret-access-key": aws_credentials["secret_key"],
    }
    catalog = load_catalog(**catalog_kwargs)
    catalog.create_namespace(namespace="e2e_db")
    schema = Schema(
        NestedField(field_id=1, name="id", field_type=LongType(), required=False),
        NestedField(field_id=2, name="name", field_type=StringType(), required=False),
        NestedField(field_id=3, name="part", field_type=StringType(), required=False),
    )
    table = catalog.create_table(
        identifier=_TABLE_IDENTIFIER,
        schema=schema,
        partition_spec=PartitionSpec(
            PartitionField(
                source_id=3, field_id=1000, transform=IdentityTransform(), name="part"
            )
        ),
        location=f"s3://{bucket}/e2e_table",
    )
    for append in range(3):
        ids = list(range(append * 10, append * 10 + 10))
        table.append(
            pa.table(
                {
                    "id": ids,
                    "name": [f"name_{i}" for i in ids],
                    "part": ["a" if i % 2 else "b" for i in ids],
                },
                schema=schema.as_arrow(),
            )
        )
    yield catalog_kwargs, catalog.load_table(identifier=_TABLE_IDENTIFIER)


def _read(catalog_kwargs, **read_kwargs):
    return read_iceberg(
        table_identifier=_TABLE_IDENTIFIER,
        catalog_kwargs=catalog_kwargs.copy(),
        **read_kwargs,
    )


def test_read_matches_pyiceberg(ray_start_regular_shared, glue_s3_table):
    catalog_kwargs, table = glue_s3_table
    assert len(list(table.scan().plan_files())) == 6
    ds = _read(catalog_kwargs)
    assert rows_same(ds.to_pandas(), table.scan().to_pandas())


def test_count_matches_pyiceberg(ray_start_regular_shared, glue_s3_table):
    catalog_kwargs, table = glue_s3_table
    row_filter = pyi_expr.And(
        pyi_expr.EqualTo("part", "a"), pyi_expr.GreaterThan("id", 12)
    )
    assert _read(catalog_kwargs).count() == 30
    expected = table.scan(row_filter=row_filter).to_arrow().num_rows
    assert _read(catalog_kwargs, row_filter=row_filter).count() == expected


def test_filter_and_projection_match_pyiceberg(ray_start_regular_shared, glue_s3_table):
    catalog_kwargs, table = glue_s3_table
    row_filter = pyi_expr.And(
        pyi_expr.EqualTo("part", "a"), pyi_expr.GreaterThan("id", 12)
    )
    expected = table.scan(row_filter=row_filter, selected_fields=("id",)).to_pandas()

    ds = _read(catalog_kwargs, row_filter=row_filter).select_columns(["id"])
    assert rows_same(ds.to_pandas(), expected)
    # The same filter written as a Ray expression, which the read pushes down.
    ds = (
        _read(catalog_kwargs)
        .filter(expr=(col("part") == "a") & (col("id") > 12))
        .select_columns(["id"])
    )
    assert rows_same(ds.to_pandas(), expected)


def test_snapshot_id_reads_that_snapshot(ray_start_regular_shared, glue_s3_table):
    catalog_kwargs, table = glue_s3_table
    first_snapshot_id = table.history()[0].snapshot_id
    ds = _read(catalog_kwargs, snapshot_id=first_snapshot_id)
    expected = table.scan(snapshot_id=first_snapshot_id).to_pandas()
    assert len(expected) == 10
    assert rows_same(ds.to_pandas(), expected)


if __name__ == "__main__":
    sys.exit(pytest.main(["-v", __file__]))
