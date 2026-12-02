#!/bin/bash

set -ex

# Delete the existing bazel and replace it with bazelisk.
powershell ci/ray_ci/windows/install_bazelisk.ps1

# Install uv
powershell -ExecutionPolicy ByPass -c "irm https://astral.sh/uv/0.13.4/install.ps1 | iex"

conda init
# TODO(ci): Remove once conda fixes the splitext bug in delete.py (conda/conda#15760).
# Conda 26.3.1 crashes on Windows when it tries to clean up a locked exe during
# a build-variant swap. Preventing self-update avoids that code path.
conda config --set auto_update_conda false
# TEMPORARY (experimental-queue test): prefer IPv4 over IPv6 when resolving
# names such as "localhost". On Server 2022 a connect to "localhost" tries ::1
# first and takes 2s to fall back to 127.0.0.1 when the listener is IPv4-only
# (1s on Server 2019), which times out test_redeploy_single_replica.
MSYS_NO_PATHCONV=1 MSYS2_ARG_CONV_EXCL='*' netsh interface ipv6 set prefixpolicy ::ffff:0:0/96 60 4
MSYS_NO_PATHCONV=1 MSYS2_ARG_CONV_EXCL='*' netsh interface ipv6 show prefixpolicies
conda install -q -y python="${PYTHON_FULL_VERSION}" requests=2.32.3 pyopenssl=23.2.0
# Force CA trust stack to the newest versions available at build time.
conda update --freeze-installed -c conda-forge -q -y ca-certificates certifi

# Install the Windows test environment from its raydepsets lock file (see
# ci/raydepsets/configs/ci_windows.depsets.yaml). The lock resolves
# python/requirements.txt, test-requirements.txt and dl-cpu-requirements.txt
# for windows/py3.10, with torch overridden to 2.11.0: torch 2.8-2.10 Windows
# wheels are built without libuv and cannot initialize the gloo backend
# (pytorch/pytorch#150381). See python/requirements/windows-requirements.txt.
# Strip hashes and install --no-deps, like ci/ray_ci/macos/macos_ci.sh: the
# lock is a complete closure, and hash mode would choke on the unhashed
# packages that are intentionally excluded from it (ray, setuptools).
sed 's/ \\$//; s/ --hash[^ ]*//g' \
  python/deplocks/ci/windows-tests-torch-ci_depset_py3.10.lock \
  > /tmp/windows_tests_depset_no_hashes.txt
pip install -U --ignore-installed --no-deps -r /tmp/windows_tests_depset_no_hashes.txt

# Clean up caches to minimize image size. These caches are not needed, and
# removing them help with the build speed.
pip cache purge
powershell ci/ray_ci/windows/cleanup.ps1
