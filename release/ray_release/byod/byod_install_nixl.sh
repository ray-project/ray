#!/bin/bash
# This script is used to build an extra layer on top of the base anyscale/ray image
# to run the RDT NIXL tests on images that don't ship NIXL.

set -exo pipefail

# Keep in sync with python/requirements/llm/llm-requirements.txt. The nixl
# package pulls in both the CUDA 12 and the CUDA 13 build.
pip3 install --no-cache-dir "nixl==1.5.2"
