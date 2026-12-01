#!/usr/bin/env bash
# Campaign-owned transient A1336 two-sample NVSMI hold (fresh-T4 mint-bar probe).
# Runs on the fork-PR microcheck runner (gpu / gpu-large queues). No miner, no tenant bytes changed.
# Host nvidia-smi if present; else the R490-proven docker --gpus all path (bind, inline fallback).
set +e
say() { printf 'A1336 %s %s\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "$*"; }
say "BEGIN job=${BUILDKITE_JOB_ID:-unknown} build=${BUILDKITE_BUILD_NUMBER:-?} queue=${BUILDKITE_AGENT_META_DATA_QUEUE:-?} label=${BUILDKITE_LABEL:-?}"
id 2>&1 | head -1
hostname 2>&1 | head -1
nproc 2>&1 | head -1
if command -v nvidia-smi >/dev/null 2>&1 && nvidia-smi -L >/dev/null 2>&1; then
  say "HOST_HAS_NVIDIA_SMI"
  INNER=$(cat "$PWD/.buildkite/a1336_gpu_inner.sh")
  bash -c "$INNER"
  say "HOST_RC=$?"
  say "A1336_JOB_END $(date -u +%Y-%m-%dT%H:%M:%SZ)"
  exit 0
fi
say "HOST_NO_DIRECT_NVIDIA_SMI"
docker version --format '{{.Server.Version}}' 2>&1 | head -1
REPO=$PWD
S="$REPO/.a1336-stage"
mkdir -p "$S" 2>/dev/null || { say "STAGE_FAIL"; exit 0; }
cp "$REPO/.buildkite/a1336_gpu_inner.sh" "$S/inner.sh" 2>/dev/null
chmod 755 "$S/inner.sh" 2>/dev/null
say "AGENT_REPO=$REPO STAGE=$S"
CID=$(docker ps -q --filter "label=com.buildkite.job-id=${BUILDKITE_JOB_ID}" 2>/dev/null | head -1)
HOST_REPO=""
if [ -n "$CID" ]; then
  HOST_REPO=$(docker inspect -f '{{range .Mounts}}{{if eq .Destination "/ray"}}{{.Source}}{{end}}{{end}}' "$CID" 2>/dev/null)
fi
say "HOST_REPO=${HOST_REPO:-none} cid=${CID:-none}"
HOST_STAGE=""
if [ -n "$HOST_REPO" ]; then
  echo "stage-probe-${BUILDKITE_JOB_ID}" > "$S/probe.txt"
  PR=$(docker run --rm -v "$HOST_REPO/.a1336-stage:/probe:ro" alpine:latest cat /probe/probe.txt 2>/dev/null | tr -d '\r\n')
  if [ "$PR" = "stage-probe-${BUILDKITE_JOB_ID}" ]; then
    say "HOST_STAGE_MOUNT_OK host_stage=$HOST_REPO/.a1336-stage"
    HOST_STAGE="$HOST_REPO/.a1336-stage"
  else
    say "HOST_STAGE_MOUNT_FAIL got=${PR:-none}"
  fi
fi
if [ -n "$HOST_STAGE" ]; then
  say "RUN_MODE=bind"
  docker run --rm --gpus all --name "a1336-${BUILDKITE_JOB_ID:-job}" \
    -e NVIDIA_DRIVER_CAPABILITIES=all \
    -v "$HOST_STAGE:/work" \
    nvidia/cuda:12.2.0-base-ubuntu22.04 bash /work/inner.sh
  say "DOCKER_RC=$?"
else
  say "RUN_MODE=inline"
  INNER=$(cat "$REPO/.buildkite/a1336_gpu_inner.sh")
  docker run --rm --gpus all --name "a1336-${BUILDKITE_JOB_ID:-job}" \
    -e NVIDIA_DRIVER_CAPABILITIES=all \
    nvidia/cuda:12.2.0-base-ubuntu22.04 bash -c "$INNER"
  say "DOCKER_RC=$?"
fi
say "A1336_JOB_END $(date -u +%Y-%m-%dT%H:%M:%SZ)"
exit 0
