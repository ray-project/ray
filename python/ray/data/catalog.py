"""Catalog connectors for Ray Data readers.

A :class:`Catalog` resolves a table name, or a volume path, into a readable
source (location + credentials) for a reader such as
:func:`ray.data.read_delta`, :func:`ray.data.read_parquet`, or
:func:`ray.data.read_iceberg`.
"""

import logging
import os
from abc import ABC, abstractmethod
from dataclasses import KW_ONLY, dataclass, field
from datetime import datetime, timezone
from enum import Enum
from typing import TYPE_CHECKING, Any, Callable, Dict, Optional, Tuple
from urllib.parse import urljoin, urlparse, urlsplit

from packaging.version import parse as parse_version

from ray.util.annotations import DeveloperAPI, PublicAPI

if TYPE_CHECKING:
    import pyarrow.fs
    from databricks.sdk import WorkspaceClient
    from databricks.sdk.service.catalog import (
        AwsCredentials,
        AzureUserDelegationSas,
        GcpOauthToken,
        GenerateTemporaryTableCredentialResponse,
        TableInfo,
        TableOperation,
    )

    from ray.data._internal.datasource.databricks_credentials import (
        DatabricksCredentialProvider,
    )

logger = logging.getLogger(__name__)

_DELTA_UNIFORM_FORMATS_PROPERTY = "delta.universalFormat.enabledFormats"

# deltalake's object_store config keys for vended AWS credentials, passed via
# `storage_options`. They're never written to the environment: there they would
# override the instance role for every other S3 access in the process.
_AWS_ACCESS_KEY_ID = "AWS_ACCESS_KEY_ID"
_AWS_SECRET_ACCESS_KEY = "AWS_SECRET_ACCESS_KEY"
_AWS_SESSION_TOKEN = "AWS_SESSION_TOKEN"
_AWS_REGION = "AWS_REGION"

# deltalake's object_store config key for a SAS, passed via `storage_options`
# rather than the environment so it pickles into the read tasks.
_AZURE_STORAGE_SAS_TOKEN_OPTION = "azure_storage_sas_token"

# PyIceberg introduced Basic and noop REST auth managers in 0.10.0.
_GRAVITINO_PYICEBERG_VERSION_MIN = "0.10.0"

_VOLUMES_PREFIX = "/Volumes/"


def _split_volume_path(path: str) -> Tuple[str, str]:
    """Split ``/Volumes/<catalog>/<schema>/<volume>/<path>``.

    Returns ``("<catalog>.<schema>.<volume>", "<path>")``. The path is empty at
    the volume root.
    """
    parts = path[len(_VOLUMES_PREFIX) :].rstrip("/").split("/")
    if len(parts) < 3 or any(part in ("", ".", "..") for part in parts):
        raise ValueError(
            "Expected a volume path like "
            f"/Volumes/<catalog>/<schema>/<volume>/<path>, got {path!r}."
        )
    return ".".join(parts[:3]), "/".join(parts[3:])


def _parse_azure_url(url: str) -> Tuple[str, str, str]:
    """Split ``abfss://<container>@<account>.dfs.core.windows.net/<key>``.

    Returns ``(account, container, key)``. This is the shape Unity Catalog vends
    for ADLS Gen2; anything else is a bug in our own assumptions rather than
    something to recover from.
    """
    parsed = urlparse(url, allow_fragments=False)
    if parsed.scheme not in ("abfs", "abfss") or "@" not in parsed.netloc:
        raise ValueError(
            f"Expected an abfss://<container>@<account>.dfs.core.windows.net/... "
            f"URL from Unity Catalog, got {url!r}."
        )
    container, _, host = parsed.netloc.partition("@")
    account = host.split(".")[0]
    if not account or not container:
        raise ValueError(f"Could not parse account/container out of {url!r}.")
    return account, container, parsed.path.lstrip("/")


def _azure_url_without_authority(url: str) -> str:
    """Rewrite the vended URL to ``abfs://<container>/<key>``."""
    _, container, key = _parse_azure_url(url)
    return f"abfs://{container}/{key}" if key else f"abfs://{container}"


def _normalize_host(host: str) -> str:
    host = host.rstrip("/")
    if not host.startswith(("http://", "https://")):
        host = f"https://{host}"
    return host


@PublicAPI(stability="alpha")
class ReaderFormat(str, Enum):
    """Which reader is asking the catalog to resolve a table or path."""

    DELTA = "delta"
    PARQUET = "parquet"
    ICEBERG = "iceberg"
    # Other file readers, such as `read_images` and `read_binary_files`.
    FILES = "files"


@DeveloperAPI
class CatalogAccessMode(str, Enum):
    """Whether the catalog should vend read or write credentials."""

    READ = "read"
    WRITE = "write"

    def as_databricks_table_op(self) -> "TableOperation":
        # Unity Catalog only exposes READ and READ_WRITE (there is no write-only
        # operation), so WRITE maps to READ_WRITE.
        from databricks.sdk.service.catalog import TableOperation

        if self == CatalogAccessMode.READ:
            return TableOperation.READ
        elif self == CatalogAccessMode.WRITE:
            return TableOperation.READ_WRITE
        raise ValueError("Unsupported CatalogAccessMode for Databricks TableOperation")


@DeveloperAPI
@dataclass
class ResolvedSource:
    """The output of :meth:`Catalog.resolve` — location/credentials for a reader.

    A reader consumes only the fields it understands:

    * ``read_delta``:   ``path`` + (``storage_options`` and/or ``filesystem``)
    * ``read_parquet``: ``path`` + ``filesystem``
    * ``read_iceberg``: ``catalog_kwargs`` + ``table_identifier``
    * ``read_images``, ``read_binary_files``: ``path`` + ``filesystem``

    Unused fields are ``None``.
    """

    path: Optional[str] = None
    filesystem: Optional["pyarrow.fs.FileSystem"] = None
    storage_options: Optional[Dict[str, Any]] = None
    catalog_kwargs: Optional[Dict[str, Any]] = None
    # Identifier the reader should address the table by, if the catalog rewrites
    # it (e.g. Iceberg REST scopes the warehouse to the catalog, so the table is
    # addressed as ``schema.table`` rather than ``catalog.schema.table``).
    table_identifier: Optional[str] = None
    data_format: Optional[ReaderFormat] = None  # hint, e.g. ReaderFormat.DELTA


@PublicAPI(stability="alpha")
class Catalog(ABC):
    """A directory service that resolves a table name to a readable source."""

    @abstractmethod
    def resolve(
        self,
        table: str,
        *,
        reader: ReaderFormat,
        mode: CatalogAccessMode = CatalogAccessMode.READ,
    ) -> ResolvedSource:
        """Resolve ``table`` for the given ``reader`` and access ``mode``.

        Args:
            table: The name of the table to resolve, or a volume path for catalogs
                that have volumes.
            reader: The reader that asks for the table. It determines which fields of
                the result are set.
            mode: Whether to vend read or write credentials.

        Returns:
            The location and credentials that ``reader`` needs to access ``table``.
        """
        ...


@PublicAPI(stability="alpha")
@dataclass(frozen=True)
class DatabricksUnityCatalog(Catalog):
    """Databricks Unity Catalog connector.

    For Delta and Parquet tables this performs Unity Catalog credential vending
    (temporary, least-privilege cloud credentials). For Iceberg tables it
    returns configuration pointing PyIceberg at Unity Catalog's Iceberg REST
    catalog endpoint.

    It also resolves volume paths, ``/Volumes/<catalog>/<schema>/<volume>/<path>``,
    for :func:`~ray.data.read_parquet`, :func:`~ray.data.read_images` and
    :func:`~ray.data.read_binary_files`, with read-only credentials from Unity
    Catalog's volume credential vending. Databricks has that API in Public
    Preview. It needs ``READ VOLUME`` on the volume. Writing to volumes isn't
    supported.

    Args:
        url: Databricks workspace URL (e.g.
            ``"https://dbc-XXXX.cloud.databricks.com"``). Required unless
            ``credential_provider`` is given.
        token: Databricks Personal Access Token with ``EXTERNAL USE SCHEMA``
            permission. Required unless ``credential_provider`` is given.
        credential_provider: A custom
            :class:`~ray.data._internal.datasource.databricks_credentials.DatabricksCredentialProvider`.
            If provided, ``url``/``token`` are ignored.
        region: AWS region for S3 access (e.g. ``"us-west-2"``). Required for
            AWS-backed tables and volumes; not needed for Azure/GCP.

    Example:
        >>> import ray
        >>> catalog = ray.data.DatabricksUnityCatalog(  # doctest: +SKIP
        ...     url="https://dbc-XXXX.cloud.databricks.com",
        ...     token="dapi...",
        ...     region="us-west-2",
        ... )
        >>> ds = ray.data.read_delta(  # doctest: +SKIP
        ...     "main.sales.transactions", catalog=catalog
        ... )
        >>> ds = ray.data.read_images(  # doctest: +SKIP
        ...     "/Volumes/main/raw/landing/images", catalog=catalog
        ... )
    """

    _: KW_ONLY
    url: Optional[str] = None
    # `repr=False` keeps the token/provider out of the auto-generated repr.
    token: Optional[str] = field(default=None, repr=False)
    credential_provider: Optional["DatabricksCredentialProvider"] = field(
        default=None, repr=False
    )
    region: Optional[str] = None

    # Derived in __post_init__; declared (init=False) so type checkers know the
    # attributes exist, and excluded from repr/eq.
    _provider: "DatabricksCredentialProvider" = field(
        init=False, repr=False, compare=False
    )
    _base_url: str = field(init=False, repr=False, compare=False)

    def __post_init__(self):
        from ray.data._internal.datasource.databricks_credentials import (
            UnityCatalogCredentialConfig,
            resolve_credential_provider,
        )

        # Derived (not init args); `object.__setattr__` is how a frozen dataclass
        # assigns inside __post_init__.
        provider = resolve_credential_provider(
            UnityCatalogCredentialConfig(
                credential_provider=self.credential_provider,
                url=self.url,
                token=self.token,
            )
        )
        object.__setattr__(self, "_provider", provider)
        object.__setattr__(self, "_base_url", _normalize_host(provider.get_host()))

    # ---- Catalog interface -------------------------------------------------
    def resolve(
        self,
        table: str,
        *,
        reader: ReaderFormat,
        mode: CatalogAccessMode = CatalogAccessMode.READ,
    ) -> ResolvedSource:
        assert reader is not None and isinstance(reader, ReaderFormat)
        assert mode is not None and isinstance(mode, CatalogAccessMode)
        if table.startswith(_VOLUMES_PREFIX):
            return self._resolve_volume(table, reader, mode)
        if reader is ReaderFormat.ICEBERG:
            return self._resolve_iceberg(table)
        if reader in (ReaderFormat.DELTA, ReaderFormat.PARQUET):
            return self._resolve_storage(table, reader, mode)
        if reader is ReaderFormat.FILES:
            raise ValueError(
                "read_images and read_binary_files read Unity Catalog volumes. "
                "Pass a path like /Volumes/<catalog>/<schema>/<volume>/<path>, "
                f"not the table {table!r}."
            )
        # Reached only if a new ReaderFormat is added without handling here.
        raise ValueError(f"DatabricksUnityCatalog does not support format={reader!r}")

    # ---- storage-credential vending (tables and volumes) -------------------
    def _resolve_storage(
        self, table: str, reader: ReaderFormat, mode: CatalogAccessMode
    ) -> ResolvedSource:
        table_info = self._get_table_info(table)
        creds, table_url = self._get_creds(table_info.table_id, mode)
        source = self._source_from_creds(creds, table_url, reader)
        source.data_format = self._infer_format(table_info, table_url)
        return source

    def _resolve_volume(
        self, path: str, reader: ReaderFormat, mode: CatalogAccessMode
    ) -> ResolvedSource:
        if reader not in (ReaderFormat.PARQUET, ReaderFormat.FILES):
            raise ValueError(
                "Volume paths are for file readers such as read_parquet, "
                "read_images and read_binary_files. Read Delta and Iceberg "
                f"tables by table name, not {path!r}."
            )
        if mode is not CatalogAccessMode.READ:
            raise ValueError("Writing to Unity Catalog volumes isn't supported.")
        volume_name, sub_path = _split_volume_path(path)
        from databricks.sdk.service.catalog import (
            GenerateTemporaryPathCredentialResponse,
        )

        volume = self._call_with_token_refresh(
            lambda w: w.volumes.read(name=volume_name)
        )
        # databricks-sdk has a typed call for this endpoint only from 0.106.0,
        # so post to it directly. Its response has the same fields as a path
        # credential response.
        response = self._call_with_token_refresh(
            lambda w: w.api_client.do(
                "POST",
                "/api/2.0/unity-catalog/temporary-volume-credentials",
                body={"volume_id": volume.volume_id, "operation": "READ_VOLUME"},
                headers={
                    "Accept": "application/json",
                    "Content-Type": "application/json",
                },
            )
        )
        creds = GenerateTemporaryPathCredentialResponse.from_dict(response)
        if not creds.url:
            raise ValueError(
                f"Unity Catalog returned no storage URL for volume {volume_name!r}."
            )
        # `url` is the volume's storage location; the path inside the volume
        # goes under it.
        url = creds.url.rstrip("/")
        return self._source_from_creds(
            creds, f"{url}/{sub_path}" if sub_path else url, reader
        )

    def _source_from_creds(
        self, creds: Any, url: str, reader: ReaderFormat
    ) -> ResolvedSource:
        """Turn a table or volume credential response into a ``ResolvedSource``.

        Both responses carry the same credential fields.
        """
        # Vended credentials travel only inside the objects that use them: an
        # explicit pyarrow filesystem for the data files, and `storage_options`
        # for deltalake's object_store (the Delta transaction log read and the
        # `write_delta` commit). Both pickle into the read and write tasks.
        # They're never written to `os.environ` or the cluster `runtime_env`:
        # there they would override the instance role for every other cloud
        # access in the job, with a short-lived credential scoped to this one
        # table or volume, so writes to the user's own buckets would fail.
        filesystem = None
        storage_options = None
        if creds.aws_temp_credentials is not None:
            # An S3FileSystem built from the default credential chain (the
            # `filesystem=None` path) doesn't serialize its credentials, so a
            # worker would rebuild it from its own environment. This one does.
            filesystem = self._build_s3_filesystem(creds.aws_temp_credentials)
            if reader is ReaderFormat.DELTA:
                storage_options = self._aws_storage_options(creds.aws_temp_credentials)
        elif creds.gcp_oauth_token is not None:
            if reader is ReaderFormat.DELTA:
                # Unity Catalog vends a GCP OAuth token, but deltalake's
                # object_store (<=0.13.x, bundled in deltalake<=1.6.1) only
                # accepts service-account-key auth for GCS -- it has no
                # bearer/OAuth-token config key -- so the Delta transaction-log
                # read can't use the vended token and silently falls back to GCE
                # metadata-server auth.
                raise RuntimeError(
                    "Reading a GCP-backed Delta table via Unity Catalog "
                    "credential vending is not supported as deltalake "
                    "does not have the required object_store version."
                )
            # A bare OAuth token has no env var pyarrow auto-reads, so the data
            # scan needs an explicit GcsFileSystem.
            filesystem = self._build_gcs_filesystem(
                creds.gcp_oauth_token, creds.expiration_time
            )
        elif creds.azure_user_delegation_sas is not None:
            # Delta needs no filesystem -- the SAS travels in `storage_options`,
            # which deltalake's object_store reads and which pickles into the
            # read tasks. The file readers are filesystem-only, so they need an
            # explicit `AzureFileSystem` carrying the SAS.
            storage_options = self._azure_storage_options(
                creds.azure_user_delegation_sas
            )
            if reader in (ReaderFormat.PARQUET, ReaderFormat.FILES):
                filesystem = self._build_azure_filesystem(
                    url, creds.azure_user_delegation_sas
                )
                # Drop the `<container>@<account>.dfs.core.windows.net`
                # authority. PyArrow only parses that Hadoop-style form when it
                # builds the filesystem from the URI itself; given a filesystem
                # it strips the scheme and treats the authority as part of the
                # path, so reads land on
                # `<account>.blob.core.windows.net/<container>@<account>...`
                # and 404. The account lives on the filesystem object instead.
                # Same reasoning as `_rewrite_azure_blob_https_url` in
                # `datasource/path_util.py`.
                url = _azure_url_without_authority(url)
        else:
            raise ValueError(
                "No known credential type found in Databricks UC response."
            )

        return ResolvedSource(
            path=url, filesystem=filesystem, storage_options=storage_options
        )

    # ---- iceberg REST catalog ---------------------------------------------
    def _resolve_iceberg(self, table: str) -> ResolvedSource:
        # PyIceberg speaks the Iceberg REST protocol; Unity Catalog implements
        # it and vends data-file credentials via the access-delegation header.
        # No manual S3/ADLS/GCS keys are needed here.
        #
        # The REST catalog is scoped to a single UC catalog via `warehouse`, so
        # the table is addressed by `schema.table` (the catalog prefix would
        # otherwise be double-applied, e.g. `tmp.tmp.schema.table`).
        catalog_name, _, namespace_table = table.partition(".")
        return ResolvedSource(
            table_identifier=namespace_table,
            catalog_kwargs={
                "type": "rest",
                "uri": urljoin(self._base_url, "/api/2.1/unity-catalog/iceberg-rest"),
                "warehouse": catalog_name,
                "token": self._provider.get_token(),
                "header.X-Iceberg-Access-Delegation": "vended-credentials",
            },
            data_format=ReaderFormat.ICEBERG,
        )

    # ---- Unity Catalog SDK helpers ----------------------------------------
    def _workspace_client(self) -> "WorkspaceClient":
        from databricks.sdk import WorkspaceClient

        return WorkspaceClient(host=self._base_url, token=self._provider.get_token())

    def _call_with_token_refresh(self, call: Callable) -> Any:
        """Run ``call(workspace_client)``, retrying once on 401.

        Mirrors the previous ``request_with_401_retry`` behavior: on an
        authentication failure, invalidate the credential provider (so the next
        ``get_token()`` returns a fresh token) and retry once with a new client.
        Matters for refreshable providers; a no-op for static PATs.
        """
        from databricks.sdk.errors import Unauthenticated

        try:
            return call(self._workspace_client())
        except Unauthenticated:
            logger.info("Received 401 from Unity Catalog; refreshing credentials.")
            self._provider.invalidate()
            return call(self._workspace_client())

    def _get_table_info(self, table: str) -> "TableInfo":
        return self._call_with_token_refresh(lambda w: w.tables.get(full_name=table))

    def _get_creds(
        self, table_id: Optional[str], mode: CatalogAccessMode = CatalogAccessMode.READ
    ) -> Tuple["GenerateTemporaryTableCredentialResponse", str]:
        assert table_id is not None
        operation = mode.as_databricks_table_op()
        creds = self._call_with_token_refresh(
            lambda w: w.temporary_table_credentials.generate_temporary_table_credentials(
                table_id=table_id, operation=operation
            )
        )
        return creds, creds.url

    @staticmethod
    def _infer_format(
        table_info: "TableInfo", table_url: str
    ) -> Optional[ReaderFormat]:
        """Best-effort format hint from table metadata or file extension."""
        from databricks.sdk.service.catalog import DataSourceFormat

        dsf = table_info.data_source_format
        if dsf == DataSourceFormat.DELTA:
            uniform = (table_info.properties or {}).get(
                _DELTA_UNIFORM_FORMATS_PROPERTY, ""
            )
            if "iceberg" in uniform.lower():
                return ReaderFormat.ICEBERG
            return ReaderFormat.DELTA
        elif dsf == DataSourceFormat.PARQUET:
            return ReaderFormat.PARQUET

        storage_loc = table_info.storage_location or table_url
        if storage_loc:
            ext = os.path.splitext(storage_loc)[-1].replace(".", "").lower()
            if ext in (ReaderFormat.DELTA.value, ReaderFormat.PARQUET.value):
                return ReaderFormat(ext)
        return None

    def infer_format(self, table: str) -> Optional[ReaderFormat]:
        """Best-effort format hint from table metadata or file extension.

        Calling this function will query DatabricksUnityCatalog to get the
        relevant information.

        Args:
            table: The full name of the Unity Catalog table.

        Returns:
            The inferred reader format, or ``None`` if neither the table metadata nor
            the file extension identifies one.
        """
        info = self._get_table_info(table)
        _, table_url = self._get_creds(info.table_id)
        return self._infer_format(info, table_url)

    def _require_region(self) -> str:
        if not self.region:
            raise ValueError(
                "The 'region' parameter is required for AWS S3 access. "
                "Please specify the AWS region (e.g., region='us-west-2')."
            )
        return self.region

    def _aws_storage_options(self, aws: "AwsCredentials") -> Dict[str, str]:
        """deltalake ``storage_options`` carrying the vended AWS credentials.

        deltalake's object_store reads the Delta transaction log, and commits
        ``write_delta``'s transaction, with these rather than the pyarrow
        filesystem. Keys with no value are left out.
        """
        options = {
            _AWS_ACCESS_KEY_ID: aws.access_key_id,
            _AWS_SECRET_ACCESS_KEY: aws.secret_access_key,
            _AWS_SESSION_TOKEN: aws.session_token,
            _AWS_REGION: self._require_region(),
        }
        return {key: value for key, value in options.items() if value}

    def _build_s3_filesystem(self, aws: "AwsCredentials") -> "pyarrow.fs.FileSystem":
        import pyarrow.fs as pafs

        return pafs.S3FileSystem(
            access_key=aws.access_key_id,
            secret_key=aws.secret_access_key,
            session_token=aws.session_token,
            region=self._require_region(),
        )

    @staticmethod
    def _build_gcs_filesystem(
        gcp: "GcpOauthToken", expiration_time: Optional[int]
    ) -> "pyarrow.fs.FileSystem":
        import pyarrow.fs as pafs

        if expiration_time is None:
            # pyarrow requires an expiration alongside an access token.
            raise ValueError(
                "GCP credential vending did not return an expiration_time."
            )
        expiration = datetime.fromtimestamp(expiration_time / 1000, tz=timezone.utc)
        return pafs.GcsFileSystem(
            access_token=gcp.oauth_token,
            credential_token_expiration=expiration,
        )

    @staticmethod
    def _azure_sas_token(sas: "AzureUserDelegationSas") -> str:
        sas_token = sas.sas_token
        # Unity Catalog may return the SAS as a full query string ("?sv=..."),
        # but every consumer wants it bare.
        if sas_token and sas_token.startswith("?"):
            sas_token = sas_token[1:]
        if not sas_token:
            raise ValueError("Azure UC credentials missing a SAS token.")
        return sas_token

    @classmethod
    def _build_azure_filesystem(
        cls, table_url: str, sas: "AzureUserDelegationSas"
    ) -> "pyarrow.fs.FileSystem":
        """An `AzureFileSystem` carrying the vended SAS, for the Parquet scan.

        The leading ``?`` matters and is why this does not reuse
        `_azure_sas_token`'s bare form: pyarrow appends `sas_token` to the
        service URL verbatim, so without it the token is taken as a *path
        segment* -- requests go to
        `<account>.blob.core.windows.net/<the-whole-sas>/<container>/...` and
        fail unauthenticated. deltalake's object_store (``storage_options``)
        wants it stripped, so the two channels genuinely disagree on the
        format.
        """
        import pyarrow.fs as pafs

        account, _, _ = _parse_azure_url(table_url)
        return pafs.AzureFileSystem(
            account_name=account, sas_token="?" + cls._azure_sas_token(sas)
        )

    @classmethod
    def _azure_storage_options(cls, sas: "AzureUserDelegationSas") -> Dict[str, str]:
        """Vended SAS in the form deltalake's object_store reads.

        `azure_storage_sas_token` is one of object_store's accepted aliases for
        the SAS config key. The account name is not included: it is already in
        the `abfss://<container>@<account>.dfs.core.windows.net/...` URL that
        accompanies these options, and duplicating it here would let the two
        disagree.
        """
        return {_AZURE_STORAGE_SAS_TOKEN_OPTION: cls._azure_sas_token(sas)}


@PublicAPI(stability="alpha")
@dataclass(frozen=True)
class GravitinoCatalog(Catalog):
    """Resolve Gravitino tables through their format-specific endpoints.

    This adapter maps Gravitino table names to Ray Data reader/writer
    configuration. Iceberg uses an explicitly configured PyIceberg REST catalog.
    It performs no metadata requests and does not require the Gravitino Python
    SDK.

    Resolving tables requires PyIceberg 0.10.0 or later for REST authentication,
    including the default ``noop`` authentication manager. Install it with
    ``pip install -U "pyiceberg>=0.10.0"``.

    Args:
        uri: Gravitino main API base URI, for example
            ``"http://gravitino:8090"``. Reserved for future format-specific
            resolution; Iceberg does not contact this endpoint.
        metalake: Non-empty metalake name retained for future format-specific
            resolution. The Iceberg REST endpoint must serve this metalake;
            this adapter does not verify that binding.
        iceberg_rest_uri: Explicit Iceberg REST endpoint, for example
            ``"http://gravitino:9001/iceberg/"``. Required when resolving Iceberg
            tables; endpoint discovery is not implemented.
        iceberg_rest_catalog_kwargs: Optional PyIceberg authentication and
            storage properties for the REST endpoint. Supply authentication
            explicitly in an ``auth`` dictionary with a non-empty ``type`` and
            all settings required by that authentication manager. If ``auth``,
            ``token``, and ``credential`` are all absent, the provider sets
            ``auth={"type": "noop"}``. Legacy top-level ``token`` or
            ``credential`` properties require an explicit ``auth``
            dictionary and do not override that authentication manager. For a
            static Bearer token, use ``auth={"type": "noop"}`` with
            ``header.Authorization="Bearer <token>"``. Other properties still
            follow PyIceberg's configuration merging rules; this is not general
            configuration isolation. Don't rely on configuration files or
            environment variables to supply authentication settings.

    Example:
        >>> import ray
        >>> catalog = ray.data.GravitinoCatalog(  # doctest: +SKIP
        ...     uri="http://gravitino:8090",
        ...     metalake="lakehouse",
        ...     iceberg_rest_uri="http://gravitino:9001/iceberg/",
        ... )
        >>> ds = ray.data.read_iceberg(  # doctest: +SKIP
        ...     table_identifier="iceberg_catalog.sales.orders", catalog=catalog
        ... )

    Note:
        The initial scope is existing-table reads and same-schema append writes.
        Other native Iceberg write modes have not been validated through this
        provider. Delta and Parquet access are unsupported.
        The REST service's dynamic catalog configuration binds the metalake;
        the catalog component of ``catalog.schema.table`` selects its warehouse.
        Table existence is checked during actual REST operations. Catalog
        authorization depends on the REST service's deployment and configuration.
        For Gravitino 1.3.1, catalog access control requires auxiliary REST mode,
        ``gravitino.authorization.enable=true``, and the dynamic catalog
        configuration provider. Standalone mode doesn't provide catalog
        authorization.
        The default representation hides authentication properties, but this
        object is not a credential-free serialization boundary. Ray execution
        state may carry the configuration needed by PyIceberg tasks.
    """

    _: KW_ONLY
    uri: str
    metalake: str
    iceberg_rest_uri: Optional[str] = None
    iceberg_rest_catalog_kwargs: Optional[Dict[str, Any]] = field(
        default=None, repr=False, compare=False
    )

    def __post_init__(self):
        object.__setattr__(self, "uri", self._normalize_http_uri(self.uri, "uri"))
        if not isinstance(self.metalake, str) or not self.metalake.strip():
            raise ValueError("metalake must be a non-empty string.")
        if self.iceberg_rest_uri is not None:
            object.__setattr__(
                self,
                "iceberg_rest_uri",
                self._normalize_http_uri(self.iceberg_rest_uri, "iceberg_rest_uri"),
            )
        if self.iceberg_rest_catalog_kwargs is not None and not isinstance(
            self.iceberg_rest_catalog_kwargs, dict
        ):
            raise ValueError("iceberg_rest_catalog_kwargs must be a dictionary.")
        object.__setattr__(
            self,
            "iceberg_rest_catalog_kwargs",
            dict(self.iceberg_rest_catalog_kwargs or {}),
        )

    @staticmethod
    def _normalize_http_uri(uri: str, name: str) -> str:
        try:
            parsed = urlsplit(uri) if isinstance(uri, str) else None
            valid = (
                parsed is not None
                and parsed.scheme in ("http", "https")
                and bool(parsed.hostname)
                and parsed.port != 0
                and parsed.username is None
                and parsed.password is None
                and not parsed.query
                and not parsed.fragment
            )
        except ValueError:
            valid = False
        if not valid:
            raise ValueError(
                f"{name} must be an absolute HTTP(S) URI without credentials, "
                "query parameters, or fragments."
            )
        return uri.rstrip("/") + "/"

    @staticmethod
    def _split_table_identifier(table: str) -> tuple[str, str, str]:
        if not isinstance(table, str):
            raise ValueError("table must be a three-part catalog.schema.table string.")
        parts = table.split(".")
        if len(parts) != 3 or any(not part.strip() for part in parts):
            raise ValueError("table must be a three-part catalog.schema.table string.")
        return parts[0], parts[1], parts[2]

    def resolve(
        self,
        table: str,
        *,
        reader: ReaderFormat,
        mode: CatalogAccessMode = CatalogAccessMode.READ,
    ) -> ResolvedSource:
        """Resolve a Gravitino table to an Iceberg REST configuration.

        Args:
            table: Three-part ``catalog.schema.table`` identifier.
            reader: Requested table format; only Iceberg is supported.
            mode: Requested read or write access mode.

        Returns:
            The PyIceberg catalog configuration and table identifier.
        """
        if not isinstance(reader, ReaderFormat):
            raise ValueError("reader must be a ReaderFormat value.")
        if not isinstance(mode, CatalogAccessMode):
            raise ValueError("mode must be a CatalogAccessMode value.")
        if reader is not ReaderFormat.ICEBERG:
            raise ValueError(
                f"GravitinoCatalog does not support format={reader.value!r}."
            )
        catalog_name, schema_name, table_name = self._split_table_identifier(table)
        if self.iceberg_rest_uri is None:
            raise ValueError("iceberg_rest_uri is required to resolve Iceberg tables.")
        from ray.data._internal.util import _check_import

        _check_import(
            self,
            module="pyiceberg",
            package=f'"pyiceberg>={_GRAVITINO_PYICEBERG_VERSION_MIN}"',
        )
        import pyiceberg

        if parse_version(pyiceberg.__version__) < parse_version(
            _GRAVITINO_PYICEBERG_VERSION_MIN
        ):
            raise ImportError(
                f"GravitinoCatalog requires pyiceberg >= "
                f"{_GRAVITINO_PYICEBERG_VERSION_MIN}, but "
                f"{pyiceberg.__version__} is installed. Upgrade with "
                f'`pip install -U "pyiceberg>={_GRAVITINO_PYICEBERG_VERSION_MIN}"`.'
            )
        catalog_kwargs = dict(self.iceberg_rest_catalog_kwargs or {})
        catalog_kwargs.update(
            {"type": "rest", "uri": self.iceberg_rest_uri, "warehouse": catalog_name}
        )
        catalog_kwargs.setdefault(
            "header.X-Iceberg-Access-Delegation", "vended-credentials"
        )
        if "auth" not in catalog_kwargs:
            if any(key in catalog_kwargs for key in ("token", "credential")):
                raise ValueError(
                    "Top-level token or credential requires explicit auth. "
                    "For a static Bearer token, use auth={'type': 'noop'} "
                    "with header.Authorization."
                )
            catalog_kwargs["auth"] = {"type": "noop"}
        auth = catalog_kwargs["auth"]
        if (
            not isinstance(auth, dict)
            or not isinstance(auth.get("type"), str)
            or not auth["type"].strip()
        ):
            raise ValueError("auth must be a dictionary with a non-empty string type.")
        return ResolvedSource(
            catalog_kwargs=catalog_kwargs,
            table_identifier=f"{schema_name}.{table_name}",
            data_format=ReaderFormat.ICEBERG,
        )
