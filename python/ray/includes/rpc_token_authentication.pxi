from libcpp cimport bool as c_bool
from libcpp.memory cimport shared_ptr
from ray.includes.rpc_token_authentication cimport (
    CAuthenticationMode,
    GetAuthenticationMode,
    InvalidAuthenticationModeError,
    IsK8sTokenAuthEnabled,
    CAuthenticationToken,
    CAuthenticationTokenLoader,
    CAuthenticationTokenValidator,
    CTokenLoadResult,
    CAdditionalTokensLoadResult,
    CAuthenticationScope,
    CTokenValidationResult,
    AUTHENTICATION_SCOPE_FULL_ACCESS,
    AUTHENTICATION_SCOPE_METRICS,
    AUTHENTICATION_SCOPE_CLUSTER_TOKEN,
    TOKEN_VALIDATION_VALID,
    TOKEN_VALIDATION_PERMISSION_DENIED,
)
from ray._private.authentication.authentication_constants import AUTHORIZATION_HEADER_NAME
import logging

logger = logging.getLogger(__name__)


# Authentication mode enum exposed to Python
class AuthenticationMode:
    DISABLED = CAuthenticationMode.DISABLED
    TOKEN = CAuthenticationMode.TOKEN


def get_authentication_mode():
    """Get the current authentication mode.

    Returns:
        AuthenticationMode enum value (DISABLED or TOKEN)

    Raises:
        ValueError: RAY_AUTH_MODE is neither "token" nor "disabled".
    """
    error = InvalidAuthenticationModeError().decode()
    if error:
        raise ValueError(error)
    return GetAuthenticationMode()


def is_k8s_token_auth_enabled():
    """Returns whether Kubernetes token authentication is enabled.

    Returns:
        bool: True if Kubernetes token auth is enabled, false otherwise.
    """
    return IsK8sTokenAuthEnabled()


def check_authentication_token(
    provided_metadata: str, required_scope: str, endpoint: str
) -> str:
    """Check a provided authentication token against the endpoint's required scope.

    For TOKEN mode, compares against the cluster token, which has full access, and
    the additional tokens file. If K8S auth is enabled, validates against the
    Kubernetes API.

    Args:
        provided_metadata: Full authorization header value (e.g., "Bearer <token>").
        required_scope: "full_access", "metrics" or "cluster_token".
        endpoint: Names the endpoint in the log line for a rejected scope.

    Returns:
        "valid", "unauthenticated" or "permission_denied".
    """
    cdef shared_ptr[const CAuthenticationToken] expected_ptr
    cdef CAuthenticationScope scope
    if required_scope == "full_access":
        scope = AUTHENTICATION_SCOPE_FULL_ACCESS
    elif required_scope == "metrics":
        scope = AUTHENTICATION_SCOPE_METRICS
    elif required_scope == "cluster_token":
        scope = AUTHENTICATION_SCOPE_CLUSTER_TOKEN
    else:
        raise ValueError(f"Unknown required scope: {required_scope}")
    cdef CTokenValidationResult result

    if get_authentication_mode() == CAuthenticationMode.TOKEN and not is_k8s_token_auth_enabled():
        expected_ptr = CAuthenticationTokenLoader.instance().GetToken(False)
        if not expected_ptr:
            return "unauthenticated"

    result = CAuthenticationTokenValidator.instance().ValidateToken(
        expected_ptr, provided_metadata.encode(), scope, endpoint.encode())
    if result == TOKEN_VALIDATION_VALID:
        return "valid"
    if result == TOKEN_VALIDATION_PERMISSION_DENIED:
        return "permission_denied"
    return "unauthenticated"


def load_additional_authentication_tokens() -> str:
    """Read the RAY_AUTH_ADDITIONAL_TOKENS_PATH file now, so a server keeps the list
    it started with even if the file changes later.

    Returns:
        The file's error message, or an empty string when it loaded.
    """
    cdef shared_ptr[const CAdditionalTokensLoadResult] result = \
        CAuthenticationTokenLoader.instance().GetAdditionalTokens()
    if not result.get().hasError():
        return ""
    return result.get().error_message.decode('utf-8', 'replace')


class AuthenticationTokenLoader:
    """Python wrapper for C++ AuthenticationTokenLoader singleton."""

    @staticmethod
    def instance():
        """Get the singleton instance (returns a wrapper for convenience)."""
        return AuthenticationTokenLoader()

    def has_token(self, ignore_auth_mode=False):
        """Check if an authentication token exists without crashing.

        Args:
            ignore_auth_mode: If True, bypass auth mode check and attempt to load token
                            regardless of RAY_AUTH_MODE setting.

        Returns:
            bool: True if a token exists, False otherwise

        Raises:
            AuthenticationError: If any issues loading the token
        """
        cdef CTokenLoadResult result
        cdef c_bool c_ignore_auth_mode = ignore_auth_mode

        with nogil:
            result = CAuthenticationTokenLoader.instance().TryLoadToken(c_ignore_auth_mode)

        if result.hasError():
            from ray.exceptions import AuthenticationError
            raise AuthenticationError(result.error_message.decode('utf-8'))

        if not result.token.has_value() or result.token.value().empty():
            return False
        return True

    def create_token_if_missing(self):
        """Create ~/.ray/auth_token with a new random token, unless a token source
        already holds a token. Ignores RAY_AUTH_MODE.

        Raises:
            AuthenticationError: RAY_AUTH_TOKEN_PATH names a file that can't be read.
            RuntimeError: The token file can't be written.
        """
        cdef string error

        # Raises AuthenticationError for token sources that fail to load, so the
        # error below can only come from writing the file.
        if self.has_token(ignore_auth_mode=True):
            return
        with nogil:
            error = CAuthenticationTokenLoader.instance().CreateTokenIfMissing()

        if not error.empty():
            raise RuntimeError(error.decode('utf-8'))

    def reset_cache(self):
        """Reset the C++ authentication token cache.

        This forces the token loader to reload the token from environment
        variables or files on the next request.
        """
        CAuthenticationTokenLoader.instance().ResetCache()

    def get_token_for_http_header(self, ignore_auth_mode=False) -> dict:
        """Get authentication token as a dictionary for HTTP headers.

        This method loads the token from C++ AuthenticationTokenLoader and returns it
        as a dictionary that can be merged with existing headers. It returns an empty
        dictionary if:
        - A token does not exist
        - The token is empty

        Args:
            ignore_auth_mode: If True, bypass auth mode check and attempt to load token
                            regardless of RAY_AUTH_MODE setting.

        Returns:
            dict: Empty dict or {"authorization": "Bearer <token>"}
        """
        if not self.has_token(ignore_auth_mode):
            return {}

        # Get the token from C++ layer (returns shared_ptr)
        cdef shared_ptr[const CAuthenticationToken] token_ptr = \
            CAuthenticationTokenLoader.instance().GetToken(ignore_auth_mode)

        if not token_ptr or token_ptr.get().empty():
            return {}

        return {AUTHORIZATION_HEADER_NAME: token_ptr.get().ToAuthorizationHeaderValue().decode('utf-8')}

    def get_raw_token(self, ignore_auth_mode=False) -> str:
        """Get the raw authentication token value.

        Args:
            ignore_auth_mode: If True, bypass auth mode check and attempt to load token
                            regardless of RAY_AUTH_MODE setting.

        Returns:
            str: The raw token string, or empty string if no token exists
        """
        if not self.has_token(ignore_auth_mode):
            return ""

        # Get the token from C++ layer (returns shared_ptr)
        cdef shared_ptr[const CAuthenticationToken] token_ptr = \
            CAuthenticationTokenLoader.instance().GetToken(ignore_auth_mode)

        if not token_ptr or token_ptr.get().empty():
            return ""

        return token_ptr.get().GetRawValue().decode('utf-8')
