"""Recheck missing GCS packages before reusing a cached setup failure."""

import re

_MISSING_PACKAGE = re.compile(
    r"^OSError: Failed to download runtime_env file package "
    r"(gcs://[^\s]+) from the GCS to the Ray worker node\.",
    re.MULTILINE,
)


async def missing_gcs_packages_restored(error, runtime_env, gcs_client, logger):
    """Return whether the missing packages belong to this env and exist again."""
    missing = set(_MISSING_PACKAGE.findall(error))
    if not missing:
        return False
    owned = set(runtime_env.get("py_modules") or [])
    working_dir = runtime_env.get("working_dir")
    if working_dir:
        owned.add(working_dir)
    if not missing.issubset(owned):
        return False
    for uri in sorted(missing):
        try:
            # Match the downloader's namespace; a failed lookup keeps its old error.
            value = await gcs_client.async_internal_kv_get(
                uri.encode(), namespace=None, timeout=5
            )
        except Exception:
            logger.warning("Could not recheck cached missing GCS package %s", uri)
            return False
        if value is None:
            return False
    return True
