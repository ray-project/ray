load("@rules_foreign_cc//foreign_cc:defs.bzl", "cmake")

exports_files(["COPYING"], visibility = ["@io_ray//:__pkg__"])

filegroup(
    name = "sources",
    srcs = glob(["**"]),
)

# Only the isolated helper consumes this transport; Ray keeps its own BoringSSL.
cmake(
    name = "curl",
    cache_entries = {
        "BUILD_CURL_EXE": "OFF",
        "BUILD_LIBCURL_DOCS": "OFF",
        "BUILD_MISC_DOCS": "OFF",
        "BUILD_SHARED_LIBS": "OFF",
        "BUILD_STATIC_LIBS": "ON",
        "BUILD_TESTING": "OFF",
        "CMAKE_INSTALL_LIBDIR": "lib",
        "CURL_BROTLI": "OFF",
        # The helper resolves the runtime trust store, not the build host's paths.
        "CURL_CA_BUNDLE": "none",
        "CURL_CA_PATH": "none",
        "CURL_USE_LIBPSL": "OFF",
        "CURL_USE_LIBSSH2": "OFF",
        "CURL_USE_OPENSSL": "ON",
        "CURL_USE_PKGCONFIG": "OFF",
        "CURL_ZLIB": "OFF",
        "CURL_ZSTD": "OFF",
        "HTTP_ONLY": "ON",
        "OPENSSL_CRYPTO_LIBRARY": "$$EXT_BUILD_DEPS$$/openssl/lib/libcrypto.a",
        "OPENSSL_INCLUDE_DIR": "$$EXT_BUILD_DEPS$$/openssl/include",
        "OPENSSL_SSL_LIBRARY": "$$EXT_BUILD_DEPS$$/openssl/lib/libssl.a",
        "USE_LIBIDN2": "OFF",
        "USE_NGHTTP2": "OFF",
    },
    lib_source = ":sources",
    out_static_libs = ["libcurl.a"],
    target_compatible_with = ["@platforms//os:linux"],
    visibility = [
        "@com_github_azure_azure_sdk_for_cpp//:__pkg__",
        "@io_ray//src/ray/gcs/azure_redis_auth:__pkg__",
    ],
    deps = [
        "@entra_openssl//:openssl",
    ],
)
