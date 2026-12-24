"""Shared test setup for Iceberg datasource tests."""

import json
import random
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Dict, Generator, List, Tuple

import pyarrow as pa
import pytest
from pyiceberg import (
    expressions as pyi_expr,
    schema as pyi_schema,
    types as pyi_types,
)
from pyiceberg.catalog import Catalog
from pyiceberg.catalog.rest import RestCatalog
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.table import Table
from pyiceberg.transforms import IdentityTransform

from ray.data._internal.logical.operators import Filter
from ray.data.tests.test_util import (
    get_operator_types as _get_operator_types,
    plan_has_operator as _has_operator_type,
)

_CATALOG_NAME = "ray_catalog"
_DB_NAME = "ray_db"
_TABLE_NAME = "ray_test"

_SCHEMA = pa.schema(
    [
        pa.field("col_a", pa.int32()),
        pa.field("col_b", pa.string()),
        pa.field("col_c", pa.int16()),
    ]
)


def create_pa_table() -> pa.Table:
    return pa.Table.from_pydict(
        mapping={
            "col_a": list(range(120)),
            "col_b": random.choices(["a", "b", "c", "d"], k=120),
            "col_c": random.choices(list(range(10)), k=120),
        },
        schema=_SCHEMA,
    )


@pytest.fixture
def iceberg_catalog_kwargs(tmp_path: Path) -> Dict[str, str]:
    """Give each test its own catalog database and warehouse."""
    return {
        "name": _CATALOG_NAME,
        "type": "sql",
        "uri": f"sqlite:///{tmp_path / 'catalog.db'}",
        "warehouse": tmp_path.as_uri(),
    }


@pytest.fixture
def iceberg_catalog(
    iceberg_catalog_kwargs: Dict[str, str]
) -> Generator[SqlCatalog, None, None]:
    catalog = SqlCatalog(**iceberg_catalog_kwargs)
    try:
        catalog.create_namespace(_DB_NAME)
        yield catalog
    finally:
        catalog.close()


@pytest.fixture
def pyiceberg_table(iceberg_catalog: SqlCatalog) -> Table:
    table = iceberg_catalog.create_table(
        f"{_DB_NAME}.{_TABLE_NAME}",
        schema=pyi_schema.Schema(
            pyi_types.NestedField(
                field_id=1,
                name="col_a",
                field_type=pyi_types.IntegerType(),
                required=False,
            ),
            pyi_types.NestedField(
                field_id=2,
                name="col_b",
                field_type=pyi_types.StringType(),
                required=False,
            ),
            pyi_types.NestedField(
                field_id=3,
                name="col_c",
                field_type=pyi_types.IntegerType(),
                required=False,
            ),
        ),
        partition_spec=PartitionSpec(
            PartitionField(
                source_id=3, field_id=3, transform=IdentityTransform(), name="col_c"
            )
        ),
    )
    table.append(create_pa_table())
    table.delete(delete_filter=pyi_expr.GreaterThanOrEqual("col_a", 101))
    return table


# Shared Iceberg fixtures and helpers for the V1 and V2 test modules.

# Older PyIceberg releases have no way to turn server-side planning on.
def _assert_filter_placement(plan) -> None:
    """Both readers push a filter Iceberg can express into the read."""
    assert not _has_operator_type(
        plan, Filter
    ), f"got operators: {_get_operator_types(plan)}"


@pytest.fixture
def empty_iceberg_table(iceberg_catalog: SqlCatalog) -> str:
    """A table that exists and declares its schema but holds no data files."""
    identifier = f"{_DB_NAME}.ray_empty"
    iceberg_catalog.create_table(
        identifier,
        schema=pyi_schema.Schema(
            pyi_types.NestedField(
                field_id=1,
                name="col_a",
                field_type=pyi_types.IntegerType(),
                required=False,
            ),
            pyi_types.NestedField(
                field_id=2,
                name="col_b",
                field_type=pyi_types.StringType(),
                required=False,
            ),
        ),
    )
    return identifier


@pytest.fixture
def clean_table(pyiceberg_table: Table) -> Tuple[Catalog, Table]:
    """Pytest fixture to get a clean Iceberg table by deleting all data."""
    pyiceberg_table.delete()
    return pyiceberg_table.catalog, pyiceberg_table


def _append_files(table: Table, rows: List[Dict[str, Any]]) -> None:
    """Append rows straight through PyIceberg, one call per data file.

    The test table is partitioned by ``col_c``, so each distinct ``col_c`` in a
    call produces its own data file. Building the files here instead of through
    ``write_iceberg`` keeps the file layout independent of how Ray splits blocks.
    """
    arrow_schema = table.schema().as_arrow()
    table.append(pa.Table.from_pylist([dict(row) for row in rows], schema=arrow_schema))


_requires_server_side_planning = pytest.mark.skipif(
    not hasattr(RestCatalog, "supports_server_side_planning"),
    reason="This PyIceberg can't plan scans on a REST server.",
)

_SERVER_SIDE_PLANNING_ON = {
    "rest-scan-planning-enabled": "true",
    "scan-planning-mode": "server",
}


@pytest.fixture
def fake_rest_catalog(pyiceberg_table: Table):
    """A minimal Iceberg REST catalog serving the fixture table.

    It offers server-side scan planning and records every request. Its plan is
    the table's first file only, unlike local planning, so the files a scan
    lists show whose plan it used.
    """
    from pyiceberg.catalog.rest import DEFAULT_ENDPOINTS, Capability

    table = pyiceberg_table
    with open(table.metadata_location.removeprefix("file://")) as f:
        metadata = json.load(f)
    planned = min(table.scan().plan_files(), key=lambda task: task.file.file_path)
    endpoints = {str(e) for e in DEFAULT_ENDPOINTS}
    endpoints.add(str(Capability.V1_SUBMIT_TABLE_SCAN_PLAN))
    table_path = f"/v1/namespaces/{_DB_NAME}/tables/{_TABLE_NAME}"
    responses = {
        ("GET", "/v1/config"): {
            "defaults": {},
            "overrides": {},
            "endpoints": sorted(endpoints),
        },
        ("GET", table_path): {
            "metadata-location": table.metadata_location,
            "metadata": metadata,
            "config": {},
        },
        ("POST", f"{table_path}/plan"): {
            "status": "completed",
            "plan-id": "plan-1",
            "file-scan-tasks": [
                {
                    "data-file": {
                        "spec-id": planned.file.spec_id,
                        "partition": list(planned.file.partition),
                        "content": "data",
                        "file-path": planned.file.file_path,
                        "file-format": "PARQUET",
                        "file-size-in-bytes": planned.file.file_size_in_bytes,
                        "record-count": planned.file.record_count,
                    }
                }
            ],
            "delete-files": [],
        },
    }
    requests = []

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: Any) -> None:
            pass

        def _respond(self, method):
            path = self.path.split("?")[0]
            length = int(self.headers.get("Content-Length") or 0)
            requests.append((method, path, json.loads(self.rfile.read(length) or "{}")))
            response = responses.get((method, path))
            code = 200 if response is not None else 404
            if response is None:
                response = {
                    "error": {"message": path, "type": "NotFound", "code": code}
                }
            body = json.dumps(response).encode()
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self):
            self._respond("GET")

        def do_POST(self):
            self._respond("POST")

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    yield SimpleNamespace(
        uri=f"http://127.0.0.1:{server.server_address[1]}",
        planned_path=planned.file.file_path,
        requests=requests,
    )
    server.shutdown()
    server.server_close()


@pytest.fixture
def nan_null_iceberg_table(iceberg_catalog: SqlCatalog) -> Tuple[str, pa.Table]:
    """Three files: NaN and null in the first, the rest plain.

    The first file's ``f`` bounds are ``[0.1, 0.1]``, since Iceberg and Parquet
    both leave NaN out of them, so a filter planned on bounds alone skips it.
    """
    identifier = f"{_DB_NAME}.ray_nan_null"
    table = iceberg_catalog.create_table(
        identifier,
        schema=pyi_schema.Schema(
            pyi_types.NestedField(
                field_id=1, name="f", field_type=pyi_types.DoubleType(), required=False
            ),
            pyi_types.NestedField(
                field_id=2, name="x", field_type=pyi_types.LongType(), required=False
            ),
        ),
    )
    arrow_schema = table.schema().as_arrow()
    for f, x in [
        ([0.1, float("nan")], [1, None]),
        ([0.2, 0.3], [1, 1]),
        ([2.0, 3.0], [2, 3]),
    ]:
        table.append(pa.table({"f": f, "x": x}, schema=arrow_schema))
    return identifier, table.scan().to_arrow()


@pytest.fixture
def widened_iceberg_table(iceberg_catalog: SqlCatalog) -> Tuple[str, pa.Table]:
    """Two files: ``w`` is an ``int`` in the first and a ``long`` in the second."""
    identifier = f"{_DB_NAME}.ray_widened"
    table = iceberg_catalog.create_table(
        identifier,
        schema=pyi_schema.Schema(
            pyi_types.NestedField(
                field_id=1, name="i", field_type=pyi_types.IntegerType(), required=False
            ),
            pyi_types.NestedField(
                field_id=2, name="w", field_type=pyi_types.IntegerType(), required=False
            ),
        ),
    )
    table.append(
        pa.table({"i": [0, None], "w": [1, None]}, schema=table.schema().as_arrow())
    )
    with table.update_schema() as update:
        update.update_column("w", pyi_types.LongType())
    table.append(
        pa.table({"i": [1, 2], "w": [2**40, 3]}, schema=table.schema().as_arrow())
    )
    return identifier, table.scan().to_arrow()


def _walk(op):
    yield op
    for child in op.input_dependencies:
        yield from _walk(child)


@pytest.fixture(scope="module")
def min_max_catalog(tmp_path_factory):
    """An empty SQL catalog; each example of a property makes its own table."""
    warehouse = tmp_path_factory.mktemp("min_max")
    catalog = SqlCatalog(
        "min_max",
        uri=f"sqlite:///{warehouse}/catalog.db",
        warehouse=f"file://{warehouse}",
    )
    catalog.create_namespace("ns")
    yield catalog
