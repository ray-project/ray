load("@rules_foreign_cc//foreign_cc:defs.bzl", "cmake")

exports_files(["LICENSE.txt"], visibility = ["@io_ray//:__pkg__"])

filegroup(
    name = "sources",
    srcs = glob(["**"]),
)

_CACHE_ENTRIES = {
    "BUILD_DOCUMENTATION": "OFF",
    "BUILD_PERFORMANCE_TESTS": "OFF",
    "BUILD_SAMPLES": "OFF",
    "BUILD_SHARED_LIBS": "OFF",
    "BUILD_TESTING": "OFF",
    "BUILD_TRANSPORT_CURL": "ON",
    "BUILD_TRANSPORT_WINHTTP": "OFF",
    "CMAKE_INSTALL_LIBDIR": "lib",
    "FETCH_SOURCE_DEPS": "OFF",
    "OPENSSL_CRYPTO_LIBRARY": "$$EXT_BUILD_DEPS$$/openssl/lib/libcrypto.a",
    "OPENSSL_INCLUDE_DIR": "$$EXT_BUILD_DEPS$$/openssl/include",
    "OPENSSL_SSL_LIBRARY": "$$EXT_BUILD_DEPS$$/openssl/lib/libssl.a",
    "WARNINGS_AS_ERRORS": "OFF",
}

# Build only these two SDK components. The SDK's root CMake project also builds
# unrelated services, and FETCH_SOURCE_DEPS would download unpinned dependencies.
cmake(
    name = "azure_core",
    cache_entries = _CACHE_ENTRIES,
    env = {"AZURE_SDK_DISABLE_AUTO_VCPKG": "1"},
    lib_source = ":sources",
    out_static_libs = ["libazure-core.a"],
    target_compatible_with = ["@platforms//os:linux"],
    working_directory = "sdk/core/azure-core",
    deps = [
        "@com_github_curl_curl//:curl",
        "@entra_openssl//:openssl",
    ],
)

_IDENTITY_CACHE_ENTRIES = dict(_CACHE_ENTRIES)
_IDENTITY_CACHE_ENTRIES["azure-core-cpp_DIR"] = "$$EXT_BUILD_DEPS$$/azure_core/share/azure-core-cpp"

cmake(
    name = "azure_identity",
    cache_entries = _IDENTITY_CACHE_ENTRIES,
    env = {"AZURE_SDK_DISABLE_AUTO_VCPKG": "1"},
    lib_source = ":sources",
    out_static_libs = ["libazure-identity.a"],
    target_compatible_with = ["@platforms//os:linux"],
    visibility = [
        "@io_ray//release/k8s_tests/entra_redis_spike/tests:__pkg__",
        "@io_ray//src/ray/gcs/azure_redis_auth:__pkg__",
        "@io_ray//src/ray/gcs/azure_redis_auth/tests:__pkg__",
    ],
    working_directory = "sdk/identity/azure-identity",
    deps = [
        ":azure_core",
        "@entra_openssl//:openssl",
    ],
)
