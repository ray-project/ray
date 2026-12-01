import enum

from ray._common.utils import env_bool

try:
    from ray._raylet import (
        AuthenticationMode,
        check_authentication_token,
        get_authentication_mode,
        is_k8s_token_auth_enabled as _is_k8s_token_auth_enabled,
        load_additional_authentication_tokens,
    )

    _RAYLET_AVAILABLE = True
except ImportError:
    # ray._raylet not available during doc builds
    _RAYLET_AVAILABLE = False


def is_token_auth_enabled() -> bool:
    """Check if token authentication is enabled.

    Returns:
        bool: True if AUTH_MODE is set to "token".
    """
    if not _RAYLET_AVAILABLE:
        return False

    return get_authentication_mode() == AuthenticationMode.TOKEN


def is_k8s_token_auth_enabled() -> bool:
    """Check if Kubernetes token authentication is enabled."""
    return _RAYLET_AVAILABLE and _is_k8s_token_auth_enabled()


def is_metrics_auth_skipped() -> bool:
    """Whether RAY_AUTH_SKIP_METRICS opens Ray's metrics endpoints while token
    auth protects everything else."""
    return env_bool("RAY_AUTH_SKIP_METRICS", False)


class TokenCheckResult(enum.Enum):
    VALID = "valid"
    # Missing, malformed or unknown token.
    UNAUTHENTICATED = "unauthenticated"
    # A known token whose scope doesn't cover the endpoint.
    PERMISSION_DENIED = "permission_denied"


class RequiredScope(enum.Enum):
    # Every HTTP endpoint: the cluster token or a kuberay-role token.
    FULL_ACCESS = "full_access"
    # Metrics servers: also a metrics-role token.
    METRICS = "metrics"
    # gRPC servers: only the cluster token.
    CLUSTER_TOKEN = "cluster_token"


def check_request_token(
    auth_header: str,
    endpoint: str,
    required_scope: RequiredScope = RequiredScope.FULL_ACCESS,
) -> TokenCheckResult:
    """Check the Authorization header of a request against the endpoint's scope.

    Args:
        auth_header: The Authorization header value (e.g., "Bearer <token>").
        endpoint: Names the endpoint in the log line for a rejected scope.
        required_scope: Which tokens the endpoint accepts.

    Returns:
        VALID, UNAUTHENTICATED for a missing or unknown token, or PERMISSION_DENIED
        for a known token whose scope doesn't cover the endpoint.
    """
    if not _RAYLET_AVAILABLE or not auth_header:
        return TokenCheckResult.UNAUTHENTICATED
    return TokenCheckResult(
        check_authentication_token(auth_header, required_scope.value, endpoint)
    )


def load_additional_tokens() -> None:
    """Read the RAY_AUTH_ADDITIONAL_TOKENS_PATH file when a server is built, so the
    server keeps that list. A bad file is logged and accepted as empty."""
    if _RAYLET_AVAILABLE and is_token_auth_enabled():
        load_additional_authentication_tokens()


def raise_if_additional_tokens_file_invalid() -> None:
    """For a node about to start its processes: report a bad
    RAY_AUTH_ADDITIONAL_TOKENS_PATH file at once. Otherwise the raylet exits on it
    and a worker node only reports a generic startup timeout.

    Raises:
        ValueError: The file can't be read or is invalid. Not AuthenticationError,
            whose message would add the unrelated fix for a missing cluster token.
    """
    if not (_RAYLET_AVAILABLE and is_token_auth_enabled()):
        return
    error = load_additional_authentication_tokens()
    if error:
        raise ValueError(error)


def get_authentication_mode_name(mode: AuthenticationMode) -> str:
    """Convert AuthenticationMode enum value to string name.

    Args:
        mode: AuthenticationMode enum value from ray._raylet

    Returns:
        String name: "disabled", "token"
    """
    from ray._raylet import AuthenticationMode

    _MODE_NAMES = {
        AuthenticationMode.DISABLED: "disabled",
        AuthenticationMode.TOKEN: "token",
    }
    return _MODE_NAMES.get(mode, "unknown")
