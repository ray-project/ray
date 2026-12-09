#!/bin/bash
# Writes a copy of requirements_compiled_py<version>.txt without its jax and
# jaxlib pins, for the TPU base deps. On Python < 3.14 that file pins
# jax==0.4.33, which the TPU images cannot use: tpu7x needs jax[tpu]>=0.8.2.

set -euo pipefail

PYTHON_VERSION=${1:?usage: strip-jax-constraint.sh PYTHON_VERSION}

CONSTRAINTS_FILE="python/requirements_compiled_py${PYTHON_VERSION}.txt"
OUTPUT_FILE="/tmp/ray-deps/requirements_compiled_py${PYTHON_VERSION}_no_jax.txt"

mkdir -p /tmp/ray-deps

sed -e '/^--extra-index-url /d' -e '/^--find-links /d' \
    -e '/^jax==/d' -e '/^jaxlib==/d' \
    "$CONSTRAINTS_FILE" > "$OUTPUT_FILE"
