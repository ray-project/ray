# syntax=docker/dockerfile:1.3-labs

ARG BASE_IMAGE

# Build the ModelExpress (MX) server on the same base image, so the binary links
# against the final image's glibc, and the matching Python client wheel from the
# same commit; only these two are copied into the final image.
FROM "$BASE_IMAGE" AS mx-server-builder

ARG MODELEXPRESS_REF="e865b20f2771f594b06dede75fc6ef0718af186e"
ARG PROTOC_VERSION="29.3"

RUN <<EOF
#!/bin/bash

set -euo pipefail

cd "$HOME"
# The base image has wget but not curl.
wget -qO- https://sh.rustup.rs | sh -s -- -y --profile minimal
PROTOC_ARCH="$(uname -m)"
if [[ "${PROTOC_ARCH}" == "aarch64" ]]; then
    PROTOC_ARCH="aarch_64"
fi
wget -qO protoc.zip \
    "https://github.com/protocolbuffers/protobuf/releases/download/v${PROTOC_VERSION}/protoc-${PROTOC_VERSION}-linux-${PROTOC_ARCH}.zip"
python -m zipfile -e protoc.zip protoc
chmod +x protoc/bin/protoc

git init -q modelexpress
cd modelexpress
git fetch -q --depth 1 https://github.com/ai-dynamo/modelexpress.git "${MODELEXPRESS_REF}"
git checkout -q FETCH_HEAD

# Redis and Kubernetes metadata backends are built by default; `memory`
# (single server, no external store) needs the feature.
PROTOC="$HOME/protoc/bin/protoc" "$HOME/.cargo/bin/cargo" build --release \
    -p modelexpress-server --features memory-backend --bin modelexpress-server

python -m pip wheel --no-deps --wheel-dir "$HOME/mx-wheel" modelexpress_client/python
EOF

FROM "$BASE_IMAGE"

# Default for RAY_MX_SERVER_BINARY_PATH
# (python/ray/llm/_internal/serve/serving_patterns/model_express/envs.py).
COPY --from=mx-server-builder /home/ray/modelexpress/target/release/modelexpress-server \
    /usr/local/bin/modelexpress-server
COPY --from=mx-server-builder /home/ray/mx-wheel/ ./mx-wheel/

COPY python/deplocks/llm/rayllm_*.lock ./
COPY python/requirements/llm/patches/vllm-device-aware-compile-cache.patch \
    python/requirements/llm/patches/vllm-preserve-model-eos-tokens.patch ./
COPY python/requirements/llm/nccl_overrides.txt ./

# vLLM version tag to use for EP kernel and DeepGEMM install scripts
# Keep in sync with vllm version in python/requirements/llm/llm-requirements.txt
ARG VLLM_SCRIPTS_REF="v0.34.0"

# Keep in sync with DEEPEP_COMMIT_HASH in vllm's docker/Dockerfile. This is
# DeepEP V2 ("NCCL Gin"), which needs NCCL >= 2.30.4 at build and run time;
# python/requirements/llm/nccl_overrides.txt lifts nvidia-nccl-cu13 above the
# version torch pins so the lock satisfies that.
ARG DEEPEP_COMMIT_HASH="a56d6156febcd9976e55adc85b5155bfac9f28f8"

# Any `uv pip install` that re-resolves torch (the vLLM EP kernel script below
# runs one unconstrained) would downgrade nvidia-nccl-cu13 to torch's pin, below
# the >= 2.30.4 that DeepEP V2's GIN backend needs at both build and run time.
# Keep the override set for the build and in the final image, so later installs
# (e.g. in derived images or via runtime_env) can't downgrade it either. vLLM's
# own release image does the same (UV_OVERRIDE in its docker/Dockerfile).
ENV UV_OVERRIDE=/home/ray/nccl_overrides.txt

RUN <<EOF
#!/bin/bash

set -euo pipefail

PYTHON_CODE="$(python -c "import sys; v=sys.version_info; print(f'py{v.major}{v.minor}')")"

if [[ "${PYTHON_CODE}" == "py312" ]]; then
    CUDA_CODE=cu130
    # Use nvshmem 3.3.24 which is the default for vLLM and compatible with CUDA 13
    # https://github.com/vllm-project/vllm/blob/64ac1395e8d52e3e38910a62c7eb8524126730d8/tools/ep_kernels/install_python_libraries.sh#L14
    NVSHMEM_VER=3.3.24
else
    echo "ray-llm supports Python 3.12 only (this image is ${PYTHON_CODE})."
    exit 1
fi

# Hash verification is disabled because uv pip compile generates hashes from
# PyPI, but unsafe-best-match may download from the CUDA index which serves
# different builds of some packages (e.g. triton). The lock file still pins
# exact versions, so integrity is maintained through version pinning.
uv pip install --system --no-cache-dir --no-deps \
    --index-strategy unsafe-best-match \
    --no-verify-hashes \
    -r "rayllm_${PYTHON_CODE}_${CUDA_CODE}.lock"

# The MX client that load_format="modelexpress" imports, from the same commit as
# the server binary. Its import-time dependencies are already installed;
# runai-model-streamer (streaming weights from object storage) is not.
uv pip install --system --no-cache-dir --no-deps ./mx-wheel/modelexpress-*.whl

# Install FlashInfer's precompiled kernels (flashinfer-cubin and
# flashinfer-jit-cache, matching the locked flashinfer-python) for all GPU
# architectures, as vLLM's own image does. Without them, FlashInfer JIT-compiles
# kernels on first use, which can stall engine startup for many minutes.
PIP_NO_CACHE_DIR=1 flashinfer download-kernels

# Include the CUDA device index in vLLM's compile cache paths so a worker never
# reloads a torch.compile artifact built for a different physical GPU.
# vllm-project/vllm#38962 was reverted by #53304; still needed in vLLM 0.34.0.
VLLM_DEVICE_AWARE_COMPILE_CACHE_PATCH="$(pwd)/vllm-device-aware-compile-cache.patch"
VLLM_PRESERVE_MODEL_EOS_TOKENS_PATCH="$(pwd)/vllm-preserve-model-eos-tokens.patch"
VLLM_SITE_PACKAGES="$(python - <<'PY'
import site
import sysconfig
from pathlib import Path

candidate_dirs = [
    Path(sysconfig.get_paths()["purelib"]),
    Path(sysconfig.get_paths()["platlib"]),
    *(Path(path) for path in site.getsitepackages()),
]

for base_dir in dict.fromkeys(candidate_dirs):
    import_utils = base_dir / "vllm" / "utils" / "import_utils.py"
    if import_utils.exists():
        print(base_dir)
        break
else:
    raise SystemExit("vLLM import_utils.py not found")
PY
)"
(
    cd "${VLLM_SITE_PACKAGES}"
    git apply "${VLLM_DEVICE_AWARE_COMPILE_CACHE_PATCH}"
    # TODO (jeffreywang): Remove this patch when https://github.com/vllm-project/vllm/pull/52153 is merged.
    git apply "${VLLM_PRESERVE_MODEL_EOS_TOKENS_PATCH}"
)

# libnuma-dev and numactl match vLLM's image: fastsafetensors loads libnuma, and
# vLLM's NUMA binding (numa_bind) launches workers under the numactl CLI.
sudo apt-get update -y && sudo apt-get install -y curl kmod pkg-config librdmacm-dev cmake \
    libnuma-dev numactl

# Fetch and run vLLM install scripts at pinned commit
VLLM_RAW="https://raw.githubusercontent.com/vllm-project/vllm/${VLLM_SCRIPTS_REF}"

# Tell uv to use system Python since the vLLM scripts use uv
export UV_SYSTEM_PYTHON=1

# Set CUDA architectures for building EP kernels
# EP kernels + DeepGEMM require Hopper+ features (matches vLLM Dockerfile)
export TORCH_CUDA_ARCH_LIST="9.0a 10.0a"

# The EP script patches DeepEP from a patches/ dir beside it, which piping it
# into bash doesn't provide, so fetch the patch from the same ref.
EP_PATCHES_DIR=/home/ray/llm_ep_support/patches
mkdir -p "${EP_PATCHES_DIR}"
curl -fsSL "${VLLM_RAW}/tools/ep_kernels/patches/deepep-gin-barrier-data-visibility.patch" \
    -o "${EP_PATCHES_DIR}/deepep-gin-barrier-data-visibility.patch"

# Install EP kernels (PPLX, DeepEP, and NVSHMEM)
curl -fsSL "${VLLM_RAW}/tools/ep_kernels/install_python_libraries.sh" | \
    PATCHES_DIR="${EP_PATCHES_DIR}" bash -s -- --workspace /home/ray/llm_ep_support --nvshmem-ver ${NVSHMEM_VER} --deepep-ref ${DEEPEP_COMMIT_HASH}

# DeepEP V2 links against NCCL's GIN API, so a downgrade slipped in by one of the
# scripts above breaks it at runtime even when the build succeeded. Fail here
# instead.
python - <<'PY'
from importlib.metadata import version

MINIMUM = (2, 30, 4)
installed = version("nvidia-nccl-cu13")
if tuple(int(part) for part in installed.split(".")[:3]) < MINIMUM:
    raise SystemExit(
        f"nvidia-nccl-cu13 {installed} is older than "
        f"{'.'.join(str(part) for part in MINIMUM)}, which DeepEP V2 requires"
    )
PY

# Install gdrcopy's user-space library (libgdrapi) as vLLM's image does. NVSHMEM
# (DeepEP) and UCX (NIXL) use it for low-latency GPU memory copies on hosts that
# load the gdrdrv kernel module. vLLM uses the CUDA 12.8 build on CUDA 13 too.
GDRCOPY_OS_VERSION="Ubuntu$(. /etc/os-release && echo "${VERSION_ID//./_}")"
curl -fsSL "${VLLM_RAW}/tools/install_gdrcopy.sh" | \
    sudo bash -s -- "${GDRCOPY_OS_VERSION}" 12.8 "$(uname -m)"

# uv skips bytecode compilation, so every new container recompiles vLLM and its
# deps on startup. Precompile all of site-packages here; UV_COMPILE_BYTECODE would
# miss packages from the base image and the vLLM files patched above.
python -m compileall -q -j 0 "${VLLM_SITE_PACKAGES}"

# Export installed packages
$HOME/anaconda3/bin/pip freeze > /home/ray/pip-freeze.txt

sudo rm -rf /var/lib/apt/lists/*
sudo apt-get clean

EOF


# vLLM 0.21.0 selects the FlashInfer top-k/top-p sampler during engine initialization
# instead of the previous PyTorch-native/Triton sampling path. The FlashInfer sampler
# introduces longer adds a large one-time engine initialization cost. To avoid performance
# surprises, we disable the FlashInfer sampler by default.
ENV VLLM_USE_FLASHINFER_SAMPLER=0

# Precompile packages installed at runtime (e.g. via runtime_env).
ENV UV_COMPILE_BYTECODE=1
