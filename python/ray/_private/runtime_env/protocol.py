import hashlib
import os
import re
import shutil
from ipaddress import ip_address
from tempfile import TemporaryDirectory
from urllib.parse import urlparse
from urllib.request import url2pathname

from ray._common.runtime_env_uri import Protocol, split_uri_sha256

RAY_RUNTIME_ENV_HTTP_USER_AGENT_ENV_VAR = "RAY_RUNTIME_ENV_HTTP_USER_AGENT"
RAY_RUNTIME_ENV_BEARER_TOKEN_ENV_VAR = "RAY_RUNTIME_ENV_BEARER_TOKEN"
RAY_RUNTIME_ENV_HTTP_KERBEROS_HOSTS_ENV_VAR = "RAY_RUNTIME_ENV_HTTP_KERBEROS_HOSTS"
_DEFAULT_HTTP_USER_AGENT = "ray-runtime-env-curl/1.0"


class ProtocolsProvider:
    _MISSING_DEPENDENCIES_WARNING = (
        "Note that these must be preinstalled "
        "on all nodes in the Ray cluster; it is not "
        "sufficient to install them in the runtime_env."
    )

    @classmethod
    def get_protocols(cls):
        return {
            # For packages dynamically uploaded and managed by the GCS.
            "gcs",
            # For conda environments installed locally on each node.
            "conda",
            # For pip environments installed locally on each node.
            "pip",
            # For uv environments install locally on each node.
            "uv",
            # Remote http path, assumes everything packed in one zip file.
            "http",
            # Remote https path, assumes everything packed in one zip file.
            "https",
            # Remote s3 path, assumes everything packed in one zip file.
            "s3",
            # Remote google storage path, assumes everything packed in one zip file.
            "gs",
            # Remote azure blob storage path, assumes everything packed in one zip file.
            "azure",
            # Remote Azure Blob File System Secure path, assumes everything packed in one zip file.
            "abfss",
            # File storage path, assumes everything packed in one zip file.
            "file",
            # A directory that is already present on every node. Assumes absolute path.
            "local",
        }

    @classmethod
    def get_remote_protocols(cls):
        return {"http", "https", "s3", "gs", "azure", "abfss", "file"}

    @classmethod
    def _handle_s3_protocol(cls):
        """Set up S3 protocol handling.

        Returns:
            tuple: (open_file function, transport_params)

        Raises:
            ImportError: If required dependencies are not installed.
        """
        try:
            import boto3
            from smart_open import open as open_file
        except ImportError:
            raise ImportError(
                "You must `pip install smart_open[s3]` "
                "to fetch URIs in s3 bucket. " + cls._MISSING_DEPENDENCIES_WARNING
            )

        # Create S3 client, falling back to unsigned for public buckets
        session = boto3.Session()
        # session.get_credentials() will return None if no credentials can be found.
        if session.get_credentials():
            # If credentials are found, use a standard signed client.
            s3_client = session.client("s3")
        else:
            # No credentials found, fall back to an unsigned client for public buckets.
            from botocore import UNSIGNED
            from botocore.config import Config

            s3_client = boto3.client("s3", config=Config(signature_version=UNSIGNED))

        transport_params = {"client": s3_client}
        return open_file, transport_params

    @classmethod
    def _handle_gs_protocol(cls):
        """Set up Google Cloud Storage protocol handling.

        Returns:
            tuple: (open_file function, transport_params)

        Raises:
            ImportError: If required dependencies are not installed.
        """
        try:
            from google.cloud import storage  # noqa: F401
            from smart_open import open as open_file
        except ImportError:
            raise ImportError(
                "You must `pip install smart_open[gcs]` "
                "to fetch URIs in Google Cloud Storage bucket."
                + cls._MISSING_DEPENDENCIES_WARNING
            )

        return open_file, None

    @classmethod
    def _handle_azure_protocol(cls):
        """Set up Azure blob storage protocol handling.

        Returns:
            tuple: (open_file function, transport_params)

        Raises:
            ImportError: If required dependencies are not installed.
            ValueError: If required environment variables are not set.
        """
        try:
            from azure.identity import DefaultAzureCredential
            from azure.storage.blob import BlobServiceClient  # noqa: F401
            from smart_open import open as open_file
        except ImportError:
            raise ImportError(
                "You must `pip install azure-storage-blob azure-identity smart_open[azure]` "
                "to fetch URIs in Azure Blob Storage. "
                + cls._MISSING_DEPENDENCIES_WARNING
            )

        # Define authentication variable
        azure_storage_account_name = os.getenv("AZURE_STORAGE_ACCOUNT")

        if not azure_storage_account_name:
            raise ValueError(
                "Azure Blob Storage authentication requires "
                "AZURE_STORAGE_ACCOUNT environment variable to be set."
            )

        account_url = f"https://{azure_storage_account_name}.blob.core.windows.net/"
        transport_params = {
            "client": BlobServiceClient(
                account_url=account_url, credential=DefaultAzureCredential()
            )
        }

        return open_file, transport_params

    @classmethod
    def _handle_abfss_protocol(cls):
        """Set up Azure Blob File System Secure (ABFSS) protocol handling.

        Returns:
            tuple: (open_file function, transport_params)

        Raises:
            ImportError: If required dependencies are not installed.
            ValueError: If the ABFSS URI format is invalid.
        """
        try:
            import adlfs
            from azure.identity import DefaultAzureCredential
        except ImportError:
            raise ImportError(
                "You must `pip install adlfs azure-identity` "
                "to fetch URIs in Azure Blob File System Secure. "
                + cls._MISSING_DEPENDENCIES_WARNING
            )

        def open_file(uri, mode, *, transport_params=None):
            # Parse and validate the ABFSS URI
            parsed = urlparse(uri)

            # Validate ABFSS URI format: abfss://container@account.dfs.core.windows.net/path
            if not parsed.netloc or "@" not in parsed.netloc:
                raise ValueError(
                    f"Invalid ABFSS URI format - missing container@account: {uri}"
                )

            container_part, hostname_part = parsed.netloc.split("@", 1)

            # Validate container name (must be non-empty)
            if not container_part:
                raise ValueError(
                    f"Invalid ABFSS URI format - empty container name: {uri}"
                )

            # Validate hostname format
            if not hostname_part or not hostname_part.endswith(".dfs.core.windows.net"):
                raise ValueError(
                    f"Invalid ABFSS URI format - invalid hostname (must end with .dfs.core.windows.net): {uri}"
                )

            # Extract and validate account name
            azure_storage_account_name = hostname_part.split(".")[0]
            if not azure_storage_account_name:
                raise ValueError(
                    f"Invalid ABFSS URI format - empty account name: {uri}"
                )

            # Handle ABFSS URI with adlfs
            filesystem = adlfs.AzureBlobFileSystem(
                account_name=azure_storage_account_name,
                credential=DefaultAzureCredential(),
            )
            return filesystem.open(uri, mode)

        return open_file, None

    @classmethod
    def _http_headers(cls) -> dict:
        headers = {
            "User-Agent": os.environ.get(
                RAY_RUNTIME_ENV_HTTP_USER_AGENT_ENV_VAR, _DEFAULT_HTTP_USER_AGENT
            ),
            "Accept": "*/*",
        }

        bearer_token = os.environ.get(RAY_RUNTIME_ENV_BEARER_TOKEN_ENV_VAR)
        if bearer_token:
            headers["Authorization"] = f"Bearer {bearer_token}"

        return headers

    @staticmethod
    def _use_http_kerberos(uri: str) -> bool:
        configured = os.environ.get(RAY_RUNTIME_ENV_HTTP_KERBEROS_HOSTS_ENV_VAR)
        if not configured:
            return False

        parsed = urlparse(uri)
        hosts = {h.strip().lower() for h in configured.split(",") if h.strip()}
        # A misconfigured gateway shouldn't break unrelated downloads.
        if parsed.scheme not in ("http", "https") or parsed.hostname not in hosts:
            return False

        for host in hosts:
            if len(host) > 253 or any(
                not re.fullmatch(r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?", label)
                for label in host.split(".")
            ):
                raise ValueError(
                    f"{RAY_RUNTIME_ENV_HTTP_KERBEROS_HOSTS_ENV_VAR} must contain "
                    "comma-separated DNS names without schemes, ports or wildcards."
                )
            try:
                ip_address(host)
            except ValueError:
                continue
            raise ValueError(
                f"{RAY_RUNTIME_ENV_HTTP_KERBEROS_HOSTS_ENV_VAR} requires DNS "
                "hostnames, not IP addresses. Use the server's DNS name in "
                "both the download URL and the host list."
            )
        if parsed.username is not None:
            raise ValueError(
                "Kerberos downloads require URLs without embedded credentials."
            )
        return True

    @classmethod
    def _handle_http_protocol(cls):
        """Set up HTTP/HTTPS protocol handling with curl-like headers."""

        try:
            from smart_open import open as smart_open_open
        except ImportError:
            raise ImportError(
                "You must `pip install smart_open` to fetch HTTP/HTTPS URIs. "
                + cls._MISSING_DEPENDENCIES_WARNING
            )

        def open_file(uri, mode, *, transport_params=None, **kwargs):
            params = {
                "headers": cls._http_headers(),
                "timeout": 60,
            }
            if transport_params:
                params.update(transport_params)
            if cls._use_http_kerberos(uri):
                if "Authorization" in params["headers"]:
                    raise ValueError(
                        "Kerberos and bearer token authentication cannot be used "
                        "together for the same download. Unset "
                        f"{RAY_RUNTIME_ENV_BEARER_TOKEN_ENV_VAR} or remove the host "
                        f"from {RAY_RUNTIME_ENV_HTTP_KERBEROS_HOSTS_ENV_VAR}."
                    )
                try:
                    import requests_kerberos  # noqa: F401
                except ImportError as exc:
                    raise ImportError(
                        "You must `pip install requests-kerberos` to fetch "
                        "Kerberos-protected HTTP/HTTPS URIs. "
                        + cls._MISSING_DEPENDENCIES_WARNING
                    ) from exc
                params["kerberos"] = True
            return smart_open_open(uri, mode, transport_params=params, **kwargs)

        return open_file, None

    @classmethod
    def download_remote_uri(
        cls, protocol: str, source_uri: str, dest_file: str
    ) -> None:
        """Download file from remote URI to destination file.

        Args:
            protocol: The protocol to use for downloading (e.g., 's3', 'https').
            source_uri: The source URI to download from.
            dest_file: The destination file path to save to.

        Raises:
            ImportError: If required dependencies for the protocol are not installed.
            ValueError: If an optional URI SHA-256 pin is invalid or doesn't match
                the downloaded archive bytes, or if the HTTP authentication settings
                are invalid or conflict.
        """
        assert protocol in cls.get_remote_protocols()
        source_uri, expected_sha256 = split_uri_sha256(source_uri)

        tp = None
        open_file = None

        if protocol == "file":
            source_uri = url2pathname(source_uri[len("file://") :])

            def open_file(uri, mode, *, transport_params=None):
                return open(uri, mode)

        elif protocol in ("http", "https"):
            open_file, tp = cls._handle_http_protocol()
        elif protocol == "s3":
            open_file, tp = cls._handle_s3_protocol()
        elif protocol == "gs":
            open_file, tp = cls._handle_gs_protocol()
        elif protocol == "azure":
            open_file, tp = cls._handle_azure_protocol()
        elif protocol == "abfss":
            open_file, tp = cls._handle_abfss_protocol()
        else:
            try:
                from smart_open import open as open_file
            except ImportError:
                raise ImportError(
                    "You must `pip install smart_open` "
                    f"to fetch {protocol.upper()} URIs. "
                    + cls._MISSING_DEPENDENCIES_WARNING
                )

        if expected_sha256 is None:
            with open_file(source_uri, "rb", transport_params=tp) as fin:
                with open(dest_file, "wb") as fout:
                    shutil.copyfileobj(fin, fout)
            return

        open_kwargs = {}
        if protocol not in ("file", "abfss"):
            # Hash the stored archive, not smart_open's decompressed stream.
            open_kwargs["compression"] = "disable"

        with TemporaryDirectory(dir=os.path.dirname(dest_file)) as staging:
            download_file = os.path.join(staging, "archive")
            digest = hashlib.sha256()
            with open_file(
                source_uri, "rb", transport_params=tp, **open_kwargs
            ) as fin, open(download_file, "wb") as fout:
                while chunk := fin.read(1024 * 1024):
                    digest.update(chunk)
                    fout.write(chunk)

            actual_sha256 = digest.hexdigest()
            if actual_sha256 != expected_sha256:
                raise ValueError(
                    "Runtime environment archive SHA-256 mismatch: "
                    + f"expected {expected_sha256}, got {actual_sha256}"
                )
            os.replace(download_file, dest_file)


def _download_remote_uri(self, source_uri, dest_file):
    return ProtocolsProvider.download_remote_uri(self.value, source_uri, dest_file)


Protocol.download_remote_uri = _download_remote_uri
