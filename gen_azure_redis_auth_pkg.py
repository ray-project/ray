"""Package the Azure credential helper for connecting Ray to external Redis servers.

Build it separately from the bundled Redis server/CLI so external Redis users can
include authentication support without building or shipping a local Redis server.
Keeping the Azure SDK/OpenSSL in a separate executable also isolates it from Ray's
BoringSSL dependencies.

At runtime, install ca-certificates or set SSL_CERT_FILE to a PEM CA bundle.
The helper discovers common Linux system bundles at runtime, not build time.
An invalid explicit SSL_CERT_FILE fails rather than falling back to system trust.
"""

from bazel.gen_extract import gen_extract

if __name__ == "__main__":
    gen_extract(["azure_redis_auth_pkg.zip"])
