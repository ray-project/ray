"""Tests for the Catalog connector API (ray.data.catalog)."""

import contextlib
import os
import pickle
from unittest import mock

import pyarrow as pa
import pyarrow.fs as pafs
import pyarrow.parquet as pq
import pytest

import ray
from ray.data.catalog import (
    CatalogAccessMode,
    DatabricksUnityCatalog,
    ReaderFormat,
    ResolvedSource,
)
from ray.data.tests.catalog_test_utils import FakeCatalog

# conftest provides ray_start_regular_shared
from ray.data.tests.conftest import *  # noqa: F401,F403

uc_sdk = pytest.importorskip("databricks.sdk.service.catalog")
from databricks.sdk.service.catalog import (  # noqa: E402
    AwsCredentials,
    AzureUserDelegationSas,
    DataSourceFormat,
    GcpOauthToken,
    GenerateTemporaryTableCredentialResponse,
    TableInfo,
    VolumeInfo,
)

# databricks-sdk added volume credential vending in 0.106.0. Ray's Python 3.11
# CI images pin an older version.
requires_volume_api = pytest.mark.skipif(
    not hasattr(uc_sdk, "VolumeOperation"),
    reason="Unity Catalog volumes need databricks-sdk>=0.106.0",
)

AWS_RESP = GenerateTemporaryTableCredentialResponse(
    url="s3://bucket/path",
    aws_temp_credentials=AwsCredentials(
        access_key_id="AKIA",
        secret_access_key="secret",
        session_token="token",
    ),
)


def _mock_uc_sdk(*, data_source_format="DELTA", storage_location=None, creds=None):
    """Patch DatabricksUnityCatalog._workspace_client to return canned SDK responses.

    Replaces the catalog's two SDK calls (``tables.get`` /
    ``generate_temporary_table_credentials``) so no Databricks workspace is hit.
    Returns an already-started patcher; the caller is responsible for ``stop()``.
    """
    creds = creds if creds is not None else AWS_RESP
    table_info = TableInfo(
        table_id="tid-123",
        data_source_format=(
            DataSourceFormat(data_source_format) if data_source_format else None
        ),
        storage_location=storage_location,
    )
    client = mock.MagicMock()
    client.tables.get.return_value = table_info
    gen = client.temporary_table_credentials.generate_temporary_table_credentials
    gen.return_value = creds

    patcher = mock.patch.object(
        DatabricksUnityCatalog, "_workspace_client", return_value=client
    )
    patcher.start()
    return patcher


@pytest.fixture
def uc_catalog():
    return DatabricksUnityCatalog(
        url="https://dbc-test.cloud.databricks.com",
        token="dapi-test",
        region="us-west-2",
    )


@pytest.fixture
def isolated_env(monkeypatch):
    """A private copy of ``os.environ`` that must come back unchanged, and a
    ``ray.init`` that fails if called.

    ``resolve()`` must neither write vended credentials to the environment nor
    start Ray: in the environment they override the instance role for every
    other cloud access in the job.
    """
    monkeypatch.setattr(os, "environ", dict(os.environ))
    monkeypatch.setattr("ray.is_initialized", lambda: False)
    monkeypatch.setattr(
        "ray.init", mock.Mock(side_effect=AssertionError("resolve() started Ray"))
    )

    def snapshot():
        # pytest itself updates PYTEST_CURRENT_TEST at each test phase.
        return {k: v for k, v in os.environ.items() if k != "PYTEST_CURRENT_TEST"}

    env_before = snapshot()
    yield os.environ
    assert snapshot() == env_before, "resolve() changed os.environ"


# ---------------------------------------------------------------------------
# DatabricksUnityCatalog.resolve
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("reader", [ReaderFormat.DELTA, ReaderFormat.PARQUET])
def test_resolve_storage_aws(uc_catalog, isolated_env, reader):
    patcher = _mock_uc_sdk()
    try:
        resolved = uc_catalog.resolve("main.sales.txns", reader=reader)
    finally:
        patcher.stop()

    assert resolved.path == "s3://bucket/path"
    # Both readers get an explicit S3FileSystem carrying the vended creds, which
    # pickles into the read tasks; Delta also gets them in `storage_options`
    # for deltalake's transaction log read.
    assert isinstance(resolved.filesystem, pafs.S3FileSystem)
    if reader is ReaderFormat.DELTA:
        assert resolved.storage_options == {
            "AWS_ACCESS_KEY_ID": "AKIA",
            "AWS_SECRET_ACCESS_KEY": "secret",
            "AWS_SESSION_TOKEN": "token",
            "AWS_REGION": "us-west-2",
        }
    else:
        assert resolved.storage_options is None
    assert resolved.data_format is ReaderFormat.DELTA


@pytest.mark.parametrize("reader", [ReaderFormat.DELTA, ReaderFormat.PARQUET])
def test_resolve_aws_requires_region(isolated_env, reader):
    catalog = DatabricksUnityCatalog(
        url="https://h.databricks.com", token="t"
    )  # no region
    patcher = _mock_uc_sdk()
    try:
        with pytest.raises(ValueError, match="region"):
            catalog.resolve("main.sales.txns", reader=reader)
    finally:
        patcher.stop()


def test_resolve_rejects_unknown_credential_type(uc_catalog, isolated_env):
    patcher = _mock_uc_sdk(
        creds=GenerateTemporaryTableCredentialResponse(url="s3://bucket/path")
    )
    try:
        with pytest.raises(ValueError, match="No known credential type"):
            uc_catalog.resolve("main.sales.txns", reader=ReaderFormat.DELTA)
    finally:
        patcher.stop()


def test_resolve_retries_once_on_401(uc_catalog, isolated_env):
    # On a 401, the provider is invalidated and the SDK call is retried once
    # (mirrors the old request_with_401_retry behavior).
    from databricks.sdk.errors import Unauthenticated

    client = mock.MagicMock()
    client.tables.get.side_effect = [
        Unauthenticated("expired"),
        TableInfo(
            table_id="tid-123",
            data_source_format=DataSourceFormat("DELTA"),
            storage_location="s3://bucket/path",
        ),
    ]
    gen = client.temporary_table_credentials.generate_temporary_table_credentials
    gen.return_value = AWS_RESP

    with mock.patch.object(
        DatabricksUnityCatalog, "_workspace_client", return_value=client
    ), mock.patch.object(uc_catalog._provider, "invalidate") as invalidate:
        resolved = uc_catalog.resolve("main.sales.txns", reader=ReaderFormat.PARQUET)

    invalidate.assert_called_once()
    assert client.tables.get.call_count == 2
    assert resolved.path == "s3://bucket/path"


def test_resolve_iceberg(uc_catalog):
    # Iceberg resolution does not hit the credential-vending REST endpoints.
    resolved = uc_catalog.resolve("main.sales.txns", reader=ReaderFormat.ICEBERG)

    assert resolved.path is None
    assert resolved.filesystem is None
    assert resolved.data_format is ReaderFormat.ICEBERG
    ckw = resolved.catalog_kwargs
    assert ckw["type"] == "rest"
    assert ckw["uri"] == (
        "https://dbc-test.cloud.databricks.com/api/2.1/unity-catalog/iceberg-rest"
    )
    assert ckw["token"] == "dapi-test"
    assert ckw["header.X-Iceberg-Access-Delegation"] == "vended-credentials"


def test_resolve_azure_vends_sas_via_storage_options(isolated_env):
    catalog = DatabricksUnityCatalog(url="https://h.databricks.com", token="t")
    azure_resp = GenerateTemporaryTableCredentialResponse(
        url="abfss://c@acct.dfs.core.windows.net/path",
        azure_user_delegation_sas=AzureUserDelegationSas(sas_token="sv=2021&sig=abc"),
    )
    patcher = _mock_uc_sdk(creds=azure_resp)
    try:
        resolved = catalog.resolve("main.sales.txns", reader=ReaderFormat.DELTA)
    finally:
        patcher.stop()

    # There is no picklable pyarrow Azure filesystem to build a SAS into, so the
    # credential travels to the read tasks in `storage_options` -- a plain dict
    # that pickles with the read plan. It's not written to the environment.
    assert resolved.filesystem is None
    assert resolved.storage_options == {"azure_storage_sas_token": "sv=2021&sig=abc"}
    assert "AZURE_STORAGE_SAS_TOKEN" not in isolated_env


def test_resolve_azure_strips_leading_question_mark(isolated_env):
    # UC may return the SAS as a full query string ("?sv=..."); the leading "?"
    # must be stripped for deltalake's `storage_options`.
    catalog = DatabricksUnityCatalog(url="https://h.databricks.com", token="t")
    azure_resp = GenerateTemporaryTableCredentialResponse(
        url="abfss://c@acct.dfs.core.windows.net/path",
        azure_user_delegation_sas=AzureUserDelegationSas(sas_token="?sv=2021&sig=abc"),
    )
    patcher = _mock_uc_sdk(creds=azure_resp)
    try:
        resolved = catalog.resolve("main.sales.txns", reader=ReaderFormat.DELTA)
    finally:
        patcher.stop()

    assert resolved.storage_options == {"azure_storage_sas_token": "sv=2021&sig=abc"}


def _azure_parquet_resolve(isolated_env):
    """Resolve an Azure Parquet table that vends a SAS credential."""
    catalog = DatabricksUnityCatalog(url="https://h.databricks.com", token="t")
    azure_resp = GenerateTemporaryTableCredentialResponse(
        url="abfss://c@acct.dfs.core.windows.net/path",
        azure_user_delegation_sas=AzureUserDelegationSas(sas_token="sv=2021&sig=abc"),
    )
    patcher = _mock_uc_sdk(data_source_format="PARQUET", creds=azure_resp)
    try:
        return catalog.resolve("main.sales.txns", reader=ReaderFormat.PARQUET)
    finally:
        patcher.stop()


def test_resolve_azure_parquet_builds_filesystem(isolated_env):
    # The Parquet branch builds an explicit AzureFileSystem carrying the SAS --
    # `read_parquet` is filesystem-only, so that is the channel that has to be
    # populated.
    resolved = _azure_parquet_resolve(isolated_env)

    assert isinstance(resolved.filesystem, pafs.AzureFileSystem)
    # The `<container>@<account>.dfs.core.windows.net` authority must be gone:
    # pyarrow only parses that form when it builds the filesystem from the URI
    # itself, and here we are handing it one, so the authority would be taken as
    # part of the path and the read would 404.
    assert resolved.path == "abfs://c/path"
    # storage_options is still populated for readers that take it.
    assert resolved.storage_options == {"azure_storage_sas_token": "sv=2021&sig=abc"}


@pytest.mark.parametrize(
    "url,expected",
    [
        (
            "abfss://cont@acct.dfs.core.windows.net/a/b",
            ("acct", "cont", "a/b"),
        ),
        ("abfs://cont@acct.dfs.core.windows.net/x", ("acct", "cont", "x")),
        # Table at the container root: no key.
        ("abfss://cont@acct.dfs.core.windows.net/", ("acct", "cont", "")),
    ],
)
def test_parse_azure_url(url, expected):
    from ray.data.catalog import _parse_azure_url

    assert _parse_azure_url(url) == expected


@pytest.mark.parametrize(
    "url",
    [
        # No account authority -- nothing to take the account name from.
        "abfss://container/path",
        "s3://bucket/key",
        "https://acct.dfs.core.windows.net/cont/path",
    ],
)
def test_parse_azure_url_rejects_unexpected_shapes(url):
    from ray.data.catalog import _parse_azure_url

    with pytest.raises(ValueError):
        _parse_azure_url(url)


def _gcp_resp():
    return GenerateTemporaryTableCredentialResponse(
        url="gs://bucket/path",
        gcp_oauth_token=GcpOauthToken(oauth_token="ya29.tok"),
        expiration_time=4102444800000,  # far-future epoch ms
    )


def test_resolve_gcp_parquet_builds_filesystem(uc_catalog, isolated_env):
    # GCP vends an OAuth token (not a service-account JSON); for Parquet it rides
    # on an explicit GcsFileSystem (the data scan), never an env var.
    patcher = _mock_uc_sdk(creds=_gcp_resp(), storage_location="gs://bucket/path")
    try:
        resolved = uc_catalog.resolve("main.sales.txns", reader=ReaderFormat.PARQUET)
    finally:
        patcher.stop()

    assert isinstance(resolved.filesystem, pafs.GcsFileSystem)
    assert "GOOGLE_APPLICATION_CREDENTIALS" not in isolated_env


def test_resolve_gcp_delta_raises(uc_catalog, isolated_env):
    # deltalake's object_store can't use a GCS OAuth token, so GCP + Delta is
    # rejected up front with an actionable error instead of failing deep in the
    # log read against the GCE metadata server.
    patcher = _mock_uc_sdk(creds=_gcp_resp(), storage_location="gs://bucket/path")
    try:
        with pytest.raises(RuntimeError, match="GCP-backed Delta"):
            uc_catalog.resolve("main.sales.txns", reader=ReaderFormat.DELTA)
    finally:
        patcher.stop()


# ---------------------------------------------------------------------------
# DatabricksUnityCatalog volumes
# ---------------------------------------------------------------------------


@pytest.fixture
def uc_volume_client():
    """A faked workspace client that knows the volume ``main.raw.landing``."""
    client = mock.MagicMock()
    client.volumes.read.return_value = VolumeInfo(volume_id="vid-123")
    with mock.patch.object(
        DatabricksUnityCatalog, "_workspace_client", return_value=client
    ):
        yield client


def _vend_volume_creds(client, **creds):
    gen = client.temporary_volume_credentials.generate_temporary_volume_credentials
    gen.return_value = uc_sdk.GenerateTemporaryVolumeCredentialResponse(**creds)
    return gen


@requires_volume_api
@pytest.mark.parametrize("reader", [ReaderFormat.PARQUET, ReaderFormat.FILES])
@pytest.mark.parametrize(
    "creds,filesystem_type,expected_path",
    [
        (
            dict(
                url="s3://bucket/vol/",
                aws_temp_credentials=AWS_RESP.aws_temp_credentials,
            ),
            pafs.S3FileSystem,
            "s3://bucket/vol/docs",
        ),
        (
            dict(
                url="abfss://c@acct.dfs.core.windows.net/vol",
                azure_user_delegation_sas=AzureUserDelegationSas(sas_token="sv=1"),
            ),
            pafs.AzureFileSystem,
            # The account moves onto the filesystem, as for Parquet tables.
            "abfs://c/vol/docs",
        ),
        (
            dict(
                url="gs://bucket/vol",
                gcp_oauth_token=GcpOauthToken(oauth_token="ya29.tok"),
                expiration_time=4102444800000,
            ),
            pafs.GcsFileSystem,
            "gs://bucket/vol/docs",
        ),
    ],
)
def test_resolve_volume(
    uc_catalog,
    uc_volume_client,
    isolated_env,
    reader,
    creds,
    filesystem_type,
    expected_path,
):
    gen = _vend_volume_creds(uc_volume_client, **creds)

    resolved = uc_catalog.resolve("/Volumes/main/raw/landing/docs", reader=reader)

    uc_volume_client.volumes.read.assert_called_once_with(name="main.raw.landing")
    gen.assert_called_once_with(
        volume_id="vid-123", operation=uc_sdk.VolumeOperation.READ_VOLUME
    )
    assert resolved.path == expected_path
    assert isinstance(resolved.filesystem, filesystem_type)


@requires_volume_api
@pytest.mark.parametrize(
    "path,expected",
    [
        ("/Volumes/main/raw/landing", "s3://bucket/vol"),
        ("/Volumes/main/raw/landing/", "s3://bucket/vol"),
        ("/Volumes/main/raw/landing/a/b.png", "s3://bucket/vol/a/b.png"),
    ],
)
def test_resolve_volume_path_inside_volume(
    uc_catalog, uc_volume_client, isolated_env, path, expected
):
    _vend_volume_creds(
        uc_volume_client,
        url="s3://bucket/vol",
        aws_temp_credentials=AWS_RESP.aws_temp_credentials,
    )

    resolved = uc_catalog.resolve(path, reader=ReaderFormat.FILES)

    assert resolved.path == expected


@pytest.mark.parametrize(
    "path",
    [
        "/Volumes/main/raw",
        "/Volumes/main//landing/docs",
        "/Volumes/main/raw/landing/../other",
        "/Volumes/main/raw/landing/./docs",
    ],
)
def test_resolve_volume_rejects_malformed_path(uc_catalog, uc_volume_client, path):
    with pytest.raises(ValueError, match="Expected a volume path"):
        uc_catalog.resolve(path, reader=ReaderFormat.FILES)
    assert uc_volume_client.mock_calls == []


@pytest.mark.parametrize(
    "path,reader,mode,match",
    [
        # Volumes hold files; Delta and Iceberg tables resolve by name.
        (
            "/Volumes/main/raw/landing/t",
            ReaderFormat.DELTA,
            CatalogAccessMode.READ,
            "file readers",
        ),
        (
            "/Volumes/main/raw/landing/t",
            ReaderFormat.ICEBERG,
            CatalogAccessMode.READ,
            "file readers",
        ),
        (
            "/Volumes/main/raw/landing/out",
            ReaderFormat.PARQUET,
            CatalogAccessMode.WRITE,
            "Writing",
        ),
        # read_images and read_binary_files take a volume path, not a table.
        ("main.sales.txns", ReaderFormat.FILES, CatalogAccessMode.READ, "/Volumes/"),
    ],
)
def test_resolve_volume_rejects_unsupported_use(
    uc_catalog, uc_volume_client, path, reader, mode, match
):
    with pytest.raises(ValueError, match=match):
        uc_catalog.resolve(path, reader=reader, mode=mode)
    assert uc_volume_client.mock_calls == []


def test_resolve_volume_needs_recent_databricks_sdk(
    uc_catalog, uc_volume_client, monkeypatch
):
    monkeypatch.delattr(uc_sdk, "VolumeOperation", raising=False)

    with pytest.raises(ImportError, match="databricks-sdk>=0.106.0"):
        uc_catalog.resolve("/Volumes/main/raw/landing/docs", reader=ReaderFormat.FILES)
    assert uc_volume_client.mock_calls == []


# ---------------------------------------------------------------------------
# Reader integration via a fake catalog (no network)
# ---------------------------------------------------------------------------


# Defined in an importable module rather than here so it survives pickling to a
# Ray worker -- ``write_delta`` ships the catalog to its write tasks, and a class
# defined in a pytest module can't be imported back by name there.
_FakeCatalog = FakeCatalog


def test_read_parquet_with_catalog(ray_start_regular_shared, tmp_path):
    path = str(tmp_path / "data.parquet")
    pq.write_table(pa.table({"id": [1, 2, 3]}), path)

    catalog = _FakeCatalog(ResolvedSource(path=path))
    ds = ray.data.read_parquet("main.db.tbl", catalog=catalog)

    assert sorted(r["id"] for r in ds.take_all()) == [1, 2, 3]
    assert catalog.calls == [
        ("main.db.tbl", ReaderFormat.PARQUET, CatalogAccessMode.READ)
    ]


@pytest.mark.parametrize("reader", ["parquet", "delta"])
def test_catalog_filesystem_overrides_with_warning(reader):
    # The catalog-resolved filesystem overrides a user-supplied one, but warns.
    # The warning fires at the top of the reader body; suppress any downstream
    # failure from the (intentionally unreachable) s3 path.
    if reader == "delta":
        pytest.importorskip("deltalake")
    fs = pafs.S3FileSystem(
        access_key="AKIA", secret_key="secret", session_token="t", region="us-west-2"
    )
    catalog = _FakeCatalog(ResolvedSource(path="s3://b/p", filesystem=fs))
    read_fn = ray.data.read_parquet if reader == "parquet" else ray.data.read_delta

    with mock.patch.object(ray.data.read_api.logger, "warning") as warn:
        with contextlib.suppress(Exception):
            read_fn("main.db.tbl", catalog=catalog, filesystem=pafs.LocalFileSystem())

    assert any(
        "Overriding the provided `filesystem`" in str(c) for c in warn.call_args_list
    )


def test_read_delta_with_catalog(ray_start_regular_shared, tmp_path):
    deltalake = pytest.importorskip("deltalake")
    path = str(tmp_path / "delta-table")
    deltalake.write_deltalake(path, pa.table({"id": [1, 2, 3]}))

    catalog = _FakeCatalog(ResolvedSource(path=path))
    ds = ray.data.read_delta("main.db.tbl", catalog=catalog)

    assert sorted(r["id"] for r in ds.take_all()) == [1, 2, 3]
    assert catalog.calls == [
        ("main.db.tbl", ReaderFormat.DELTA, CatalogAccessMode.READ)
    ]


@pytest.mark.parametrize("read_fn", [ray.data.read_binary_files, ray.data.read_images])
def test_read_files_with_catalog(ray_start_regular_shared, tmp_path, read_fn):
    from PIL import Image

    Image.new("RGB", (4, 4)).save(tmp_path / "a.png")
    catalog = _FakeCatalog(
        ResolvedSource(path=str(tmp_path), filesystem=pafs.LocalFileSystem())
    )

    ds = read_fn("/Volumes/main/raw/landing/images", catalog=catalog)

    assert ds.count() == 1
    assert catalog.calls == [
        ("/Volumes/main/raw/landing/images", ReaderFormat.FILES, CatalogAccessMode.READ)
    ]


@pytest.mark.parametrize(
    "read_fn",
    [ray.data.read_parquet, ray.data.read_binary_files, ray.data.read_images],
)
def test_catalog_rejects_multiple_paths(read_fn):
    catalog = _FakeCatalog(ResolvedSource(path="unused"))
    with pytest.raises(ValueError, match="single table name or volume path"):
        read_fn(
            ["/Volumes/main/raw/landing/a", "/Volumes/main/raw/landing/b"],
            catalog=catalog,
        )
    assert catalog.calls == []


def test_read_iceberg_uses_catalog_resolved_kwargs():
    catalog = _FakeCatalog(
        ResolvedSource(catalog_kwargs={"type": "rest", "uri": "u", "token": "tk"})
    )
    with mock.patch(
        "ray.data._internal.datasource_v2.formats.iceberg.iceberg_datasource_v2."
        "IcebergDatasourceV2"
    ) as ds_cls, mock.patch("ray.data.read_api._read_datasource_v2"):
        ray.data.read_iceberg(table_identifier="main.db.tbl", catalog=catalog)

    _, kwargs = ds_cls.call_args
    assert kwargs["catalog_kwargs"] == {"type": "rest", "uri": "u", "token": "tk"}
    assert catalog.calls == [
        ("main.db.tbl", ReaderFormat.ICEBERG, CatalogAccessMode.READ)
    ]


def test_read_iceberg_explicit_catalog_kwargs_take_precedence():
    # When both catalog and catalog_kwargs are given, catalog is ignored.
    catalog = _FakeCatalog(ResolvedSource(catalog_kwargs={"type": "rest", "uri": "u"}))
    with mock.patch(
        "ray.data._internal.datasource_v2.formats.iceberg.iceberg_datasource_v2."
        "IcebergDatasourceV2"
    ) as ds_cls, mock.patch("ray.data.read_api._read_datasource_v2"):
        ray.data.read_iceberg(
            table_identifier="main.db.tbl",
            catalog=catalog,
            catalog_kwargs={"type": "sql", "uri": "explicit"},
        )

    _, kwargs = ds_cls.call_args
    assert kwargs["catalog_kwargs"] == {"type": "sql", "uri": "explicit"}
    assert catalog.calls == []  # catalog was not consulted


# ---------------------------------------------------------------------------
# CatalogAccessMode + write-mode credential vending
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "mode,expected_op",
    [(CatalogAccessMode.READ, "READ"), (CatalogAccessMode.WRITE, "READ_WRITE")],
)
def test_access_mode_maps_to_databricks_table_op(mode, expected_op):
    from databricks.sdk.service.catalog import TableOperation

    assert mode.as_databricks_table_op() == TableOperation[expected_op]


@pytest.mark.parametrize(
    "mode,expected_op",
    [(CatalogAccessMode.READ, "READ"), (CatalogAccessMode.WRITE, "READ_WRITE")],
)
def test_resolve_requests_operation_for_mode(
    uc_catalog, isolated_env, mode, expected_op
):
    # resolve() must vend credentials for the requested access mode.
    from databricks.sdk.service.catalog import TableOperation

    client = mock.MagicMock()
    client.tables.get.return_value = TableInfo(
        table_id="tid-123", data_source_format=DataSourceFormat("DELTA")
    )
    gen = client.temporary_table_credentials.generate_temporary_table_credentials
    gen.return_value = AWS_RESP
    with mock.patch.object(
        DatabricksUnityCatalog, "_workspace_client", return_value=client
    ):
        uc_catalog.resolve("main.sales.txns", reader=ReaderFormat.PARQUET, mode=mode)

    assert gen.call_args.kwargs["operation"] == TableOperation[expected_op]


def test_resolve_write_mode_builds_aws_filesystem(uc_catalog, isolated_env):
    # WRITE builds an explicit S3FileSystem (as READ does) so the vended
    # session token travels with the pickled datasink to the write workers.
    patcher = _mock_uc_sdk()
    try:
        resolved = uc_catalog.resolve(
            "main.sales.txns", reader=ReaderFormat.PARQUET, mode=CatalogAccessMode.WRITE
        )
    finally:
        patcher.stop()

    assert isinstance(resolved.filesystem, pafs.S3FileSystem)


# ---------------------------------------------------------------------------
# Writer integration via a fake catalog (no network)
# ---------------------------------------------------------------------------


def test_write_parquet_with_catalog(ray_start_regular_shared, tmp_path):
    # write_parquet resolves the table identifier on the driver and writes to the
    # catalog-resolved physical location, requesting WRITE access. The location is
    # pre-created and try_create_dir=False, since a catalog write targets an
    # existing location (try_create_dir=True with a catalog is rejected).
    out = str(tmp_path / "out")
    os.makedirs(out)
    catalog = _FakeCatalog(ResolvedSource(path=out))
    ray.data.range(3).write_parquet(
        "main.db.tbl", catalog=catalog, try_create_dir=False
    )

    assert catalog.calls == [
        ("main.db.tbl", ReaderFormat.PARQUET, CatalogAccessMode.WRITE)
    ]
    ds = ray.data.read_parquet(out)
    assert sorted(r["id"] for r in ds.take_all()) == [0, 1, 2]


def test_write_parquet_catalog_rejects_try_create_dir(ray_start_regular_shared):
    # try_create_dir=True (the default) with a catalog is rejected: the catalog
    # targets an existing location, and directory creation on object storage needs
    # bucket-level access the vended, prefix-scoped credentials may not have.
    catalog = _FakeCatalog(ResolvedSource(path="s3://bucket/prefix"))
    with pytest.raises(ValueError, match="try_create_dir"):
        ray.data.range(1).write_parquet("main.db.tbl", catalog=catalog)
    assert catalog.calls == []  # rejected before the catalog is consulted


def test_write_parquet_catalog_rejects_filesystem(ray_start_regular_shared):
    # Passing both `filesystem` and `catalog` is rejected — the catalog resolves
    # the filesystem itself with the appropriate credentials.
    catalog = _FakeCatalog(
        ResolvedSource(path="s3://bucket/prefix", filesystem=pafs.LocalFileSystem())
    )
    with pytest.raises(ValueError, match="filesystem"):
        ray.data.range(1).write_parquet(
            "main.db.tbl",
            catalog=catalog,
            try_create_dir=False,
            filesystem=pafs.LocalFileSystem(),
        )


def test_write_iceberg_uses_catalog_resolved_kwargs(ray_start_regular_shared):
    catalog = _FakeCatalog(
        ResolvedSource(
            catalog_kwargs={"type": "rest", "uri": "u", "token": "tk"},
            table_identifier="db.tbl",
        )
    )
    with mock.patch("ray.data.dataset.IcebergDatasink") as ds_cls, mock.patch.object(
        ray.data.Dataset, "write_datasink"
    ):
        ray.data.range(1).write_iceberg("main.db.tbl", catalog=catalog)

    _, kwargs = ds_cls.call_args
    assert kwargs["catalog_kwargs"] == {"type": "rest", "uri": "u", "token": "tk"}
    assert kwargs["table_identifier"] == "db.tbl"
    assert catalog.calls == [
        ("main.db.tbl", ReaderFormat.ICEBERG, CatalogAccessMode.WRITE)
    ]


def test_write_iceberg_rejects_catalog_kwargs_with_catalog(ray_start_regular_shared):
    # Passing both `catalog` and `catalog_kwargs` is rejected.
    catalog = _FakeCatalog(ResolvedSource(catalog_kwargs={"type": "rest", "uri": "u"}))
    with pytest.raises(ValueError, match="catalog_kwargs"):
        ray.data.range(1).write_iceberg(
            "main.db.tbl",
            catalog=catalog,
            catalog_kwargs={"type": "sql", "uri": "explicit"},
        )
    assert catalog.calls == []  # rejected before the catalog is consulted


def test_write_delta_with_catalog(ray_start_regular_shared, tmp_path):
    # write_delta resolves the table identifier on the driver and writes to the
    # catalog-resolved physical location, requesting WRITE access.
    deltalake = pytest.importorskip("deltalake")  # noqa: F841
    out = str(tmp_path / "delta-out")
    catalog = _FakeCatalog(ResolvedSource(path=out))

    ray.data.range(3).write_delta("main.db.tbl", catalog=catalog)

    assert catalog.calls == [
        ("main.db.tbl", ReaderFormat.DELTA, CatalogAccessMode.WRITE)
    ]
    ds = ray.data.read_delta(out)
    assert sorted(r["id"] for r in ds.take_all()) == [0, 1, 2]


def test_write_delta_catalog_rejects_filesystem(ray_start_regular_shared):
    # Passing both `filesystem` and `catalog` is rejected, matching write_parquet:
    # a silent credential swap is a bigger hazard on a write than on a read.
    catalog = _FakeCatalog(ResolvedSource(path="s3://bucket/prefix"))
    with pytest.raises(ValueError, match="filesystem"):
        ray.data.range(1).write_delta(
            "main.db.tbl", catalog=catalog, filesystem=pafs.LocalFileSystem()
        )


def test_write_delta_catalog_merges_storage_options_user_wins(
    ray_start_regular_shared, tmp_path
):
    # The catalog supplies defaults; the caller's own storage_options override
    # them. Asserted on the datasink rather than end-to-end, since the merged
    # dict is what gets forwarded to deltalake.
    out = str(tmp_path / "delta-out")
    catalog = _FakeCatalog(
        ResolvedSource(
            path=out,
            storage_options={
                "AWS_SESSION_TOKEN": "catalog-token",
                "AWS_REGION": "catalog-region",
            },
        )
    )

    with mock.patch(
        "ray.data.dataset.DeltaDatasink"
    ) as datasink_cls, mock.patch.object(ray.data.Dataset, "write_datasink"):
        ray.data.range(1).write_delta(
            "main.db.tbl",
            catalog=catalog,
            storage_options={"AWS_REGION": "user-region"},
        )

    _, kwargs = datasink_cls.call_args
    assert kwargs["storage_options"] == {
        "AWS_SESSION_TOKEN": "catalog-token",
        "AWS_REGION": "user-region",
    }
    # The caller's original values are threaded through separately so a later
    # credential refresh re-merges against them rather than the merged dict.
    assert kwargs["user_storage_options"] == {"AWS_REGION": "user-region"}


def test_write_delta_with_unity_catalog_builds_s3_filesystem(uc_catalog, monkeypatch):
    # The real DatabricksUnityCatalog (SDK mocked, no workspace hit) must hand
    # write_delta an S3FileSystem carrying the vended session token. That
    # explicit filesystem is the AWS-shaped signal a worker uses to decide a
    # credential refresh is safe -- see DeltaDatasink._can_refresh_worker_credentials.
    # Ray Data would start Ray for `ray.data.range`; the write itself is mocked.
    monkeypatch.setattr("ray.is_initialized", lambda: True)
    patcher = _mock_uc_sdk(storage_location="s3://bucket/tbl")
    try:
        with mock.patch(
            "ray.data.dataset.DeltaDatasink"
        ) as datasink_cls, mock.patch.object(ray.data.Dataset, "write_datasink"):
            ray.data.range(1).write_delta("main.sales.txns", catalog=uc_catalog)
    finally:
        patcher.stop()

    _, kwargs = datasink_cls.call_args
    assert isinstance(kwargs["filesystem"], pafs.S3FileSystem)
    # The driver's Delta commit reads these, not the environment.
    assert kwargs["storage_options"]["AWS_SESSION_TOKEN"] == "token"
    assert kwargs["storage_options"]["AWS_REGION"] == "us-west-2"
    assert kwargs["catalog"] is uc_catalog
    # The identifier, not the resolved physical path -- a refresh re-resolves it.
    assert kwargs["table_identifier"] == "main.sales.txns"


# ---------------------------------------------------------------------------
# Serialization
# ---------------------------------------------------------------------------


def test_unity_catalog_is_picklable(uc_catalog):
    restored = pickle.loads(pickle.dumps(uc_catalog))
    assert isinstance(restored, DatabricksUnityCatalog)
    assert restored.region == "us-west-2"


def test_resolved_source_with_filesystem_is_picklable():
    fs = pafs.S3FileSystem(
        access_key="AKIA", secret_key="secret", session_token="t", region="us-west-2"
    )
    src = ResolvedSource(path="s3://b/p", filesystem=fs, data_format=ReaderFormat.DELTA)
    restored = pickle.loads(pickle.dumps(src))
    assert restored.path == "s3://b/p"
    assert isinstance(restored.filesystem, pafs.S3FileSystem)
    assert restored.data_format is ReaderFormat.DELTA


# ---------------------------------------------------------------------------
# Deprecated read_unity_catalog shim
# ---------------------------------------------------------------------------


def test_read_unity_catalog_deprecation_delegates():
    with mock.patch("ray.data.read_api.read_delta") as read_delta:
        with pytest.warns(DeprecationWarning, match="read_unity_catalog"):
            ray.data.read_unity_catalog(
                table="main.db.tbl",
                url="https://h.databricks.com",
                token="t",
                data_format="delta",
            )

    read_delta.assert_called_once()
    _, kwargs = read_delta.call_args
    assert isinstance(kwargs["catalog"], DatabricksUnityCatalog)


def test_read_unity_catalog_infers_format_from_cred_url():
    # Metadata omits both data_source_format and storage_location; the vended
    # credential URL extension must still identify the format.
    creds = GenerateTemporaryTableCredentialResponse(url="s3://bucket/data.parquet")
    patcher = _mock_uc_sdk(data_source_format=None, storage_location=None, creds=creds)
    try:
        with mock.patch("ray.data.read_api.read_parquet") as read_parquet, pytest.warns(
            DeprecationWarning
        ):
            ray.data.read_unity_catalog(
                table="main.db.tbl", url="https://h.databricks.com", token="t"
            )
    finally:
        patcher.stop()

    read_parquet.assert_called_once()


if __name__ == "__main__":
    import sys

    sys.exit(pytest.main(["-v", __file__]))
