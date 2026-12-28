"""On-demand tests with Gravitino 2.0.0, its Python SDK, and disposable S3 storage.

Set RAY_GRAVITINO_DELTA_TEST_{URI,METALAKE,TABLE,STORAGE_OPTIONS,ENDPOINT,
TABLE_ROOT,ACCESS,SECRET,LIMITED_ACCESS,LIMITED_SECRET}. The table has one row
for each id 0–3 in separate files. Use Simple auth with adminUser and a
read_denied user without table access. STORAGE_OPTIONS gives the driver access
to the Delta log. The limited S3 identity is used by the worker filesystem and
is denied access to Parquet files.
"""

import base64
import json
import os

import pyarrow.fs as pafs
import pytest

import ray
from ray.data.catalog import GravitinoCatalog
from ray.data.tests.conftest import *  # noqa: F401,F403
from ray.exceptions import RayTaskError


def _setting(name):
    return os.environ[f"RAY_GRAVITINO_DELTA_TEST_{name}"]


def _catalog(user="adminUser"):
    authorization = base64.b64encode(f"{user}:".encode()).decode()
    return GravitinoCatalog(
        uri=_setting("URI"),
        metalake=_setting("METALAKE"),
        main_api_headers={"Authorization": f"Basic {authorization}"},
    )


def _read(limited=False):
    prefix = "LIMITED_" if limited else ""
    fs = pafs.S3FileSystem(
        access_key=_setting(prefix + "ACCESS"),
        secret_key=_setting(prefix + "SECRET"),
        endpoint_override=_setting("ENDPOINT"),
        scheme="http",
        region="us-east-1",
    )
    return ray.data.read_delta(
        _setting("TABLE"),
        catalog=_catalog(),
        storage_options=json.loads(_setting("STORAGE_OPTIONS")),
        filesystem=pafs.SubTreeFileSystem(_setting("TABLE_ROOT"), fs),
        override_num_blocks=4,
    ).materialize()


def test_delta_multitask_read(ray_start_regular_shared, monkeypatch):
    monkeypatch.setenv("RAY_DATA_PARQUET_BIN_PACKING_BYTES", "1")
    ds = _read()
    assert sorted(row["id"] for row in ds.take_all()) == [0, 1, 2, 3]
    assert ds.get_stats_summary().extra_metrics["num_tasks_finished"] >= 2


def test_delta_worker_storage_denied(ray_start_regular_shared):
    with pytest.raises(RayTaskError, match="(?i)(access.?denied|forbidden|403)"):
        _read(limited=True)


def test_delta_metadata_access_denied(ray_start_regular_shared):
    with pytest.raises(PermissionError, match="denied access"):
        ray.data.read_delta(_setting("TABLE"), catalog=_catalog("read_denied"))


def test_delta_missing_table(ray_start_regular_shared):
    table = _setting("TABLE").rsplit(".", 1)[0] + ".missing_table"
    with pytest.raises(FileNotFoundError, match="not found"):
        ray.data.read_delta(table, catalog=_catalog())


if __name__ == "__main__":
    import sys

    sys.exit(pytest.main(["-v", __file__]))
