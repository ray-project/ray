#!/bin/bash
# This script is used to build an extra layer on top of the base llm image
# to run the llm sglang release tests

set -exo pipefail
# Remove flashinfer along with vllm. vllm and sglang may have conflicting flashinfer versions.
mapfile -t FLASHINFER_JIT_CACHE_PACKAGES < <(pip3 list --format=freeze | grep -ioE '^flashinfer[-_]jit[-_]cache[^=]*')
pip3 uninstall -y vllm flashinfer-python flashinfer-cubin "${FLASHINFER_JIT_CACHE_PACKAGES[@]}"
# flashinfer-jit-cache's per-architecture packages share its flashinfer_jit_cache
# directory, and uninstalling them leaves it behind. flashinfer would import that
# leftover without __version__ and fail.
rm -rf "$(python3 -c 'import sysconfig; print(sysconfig.get_paths()["purelib"])')/flashinfer_jit_cache"
pip3 install "sglang[all,ray]==0.5.23"
# Reinstall opentelemetry-proto to regenerate _pb2.py files compatible with
# the protobuf version that sglang pulls in (protobuf 4.x+ removed old-style
# descriptor creation, causing Ray dashboard to crash on startup).
pip3 install --upgrade opentelemetry-proto opentelemetry-sdk opentelemetry-exporter-prometheus
