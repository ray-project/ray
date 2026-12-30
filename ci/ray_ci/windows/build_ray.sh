#!/bin/bash

set -ex

git config --global core.symlinks true
git config --global core.autocrlf false
mkdir -p /c/rayci
git clone . /c/rayci
cd /c/rayci

{
  echo "build --announce_rc";
  echo "build --config=ci";
  # Set a shorter output_base to avoid long file paths that Windows can't handle.
  echo "startup --output_base=c:/bzl";
  echo "build --remote_cache=${BUILDKITE_BAZEL_CACHE_URL}";
  # The remote cache is a plain S3 bucket, where an index entry can outlive
  # the files it points to. Download each cached output when its action is
  # looked up, so that a missing file is a cache miss and the action runs
  # locally, instead of failing the build later with "lost inputs".
  # TODO: remove this, to go back to downloading only the outputs a build
  # needs, once a postmerge Windows build has run with it and refilled the
  # cache, or once the cache is served by something that expires index
  # entries and files together (see the note on
  # --experimental_remote_cache_eviction_retries in .bazelrc).
  echo "build --remote_download_outputs=all";
} >> ~/.bazelrc

if [[ "${BUILDKITE_CACHE_READONLY:-}" == "true" ]]; then
  # Do not upload cache results for premerge pipeline
  echo "build --remote_upload_local_results=false" >> ~/.bazelrc
fi

# Fix network for remote caching
powershell ci/pipeline/fix-windows-container-networking.ps1

# Build ray and ray wheels
pip install -v -e python
pip wheel -e python -w .whl

# Clean up caches to speed up docker build
bazel clean --expunge
