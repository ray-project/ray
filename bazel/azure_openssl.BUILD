load("@rules_foreign_cc//foreign_cc:defs.bzl", "configure_make")

exports_files(["LICENSE.txt"], visibility = ["@io_ray//:__pkg__"])

filegroup(
    name = "sources",
    srcs = glob(["**"]),
)

# Isolated executables only. Never link this OpenSSL into Ray's BoringSSL processes.
configure_make(
    name = "openssl",
    configure_command = "config",
    configure_in_place = True,
    configure_options = [
        "no-shared",
        "no-tests",
        "no-module",
        "--libdir=lib",
    ],
    lib_source = ":sources",
    out_static_libs = [
        "libssl.a",
        "libcrypto.a",
    ],
    target_compatible_with = ["@platforms//os:linux"],
    targets = [
        "build_libs",
        "install_sw",
    ],
    visibility = [
        "@com_github_azure_azure_sdk_for_cpp//:__pkg__",
        "@com_github_curl_curl//:__pkg__",
        "@io_ray//src/ray/gcs/azure_redis_auth:__pkg__",
        "@io_ray//src/ray/gcs/azure_redis_auth/tests:__pkg__",
    ],
)
