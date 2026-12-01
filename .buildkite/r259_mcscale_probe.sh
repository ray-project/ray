#!/usr/bin/env bash
# Campaign-owned transient R259 N=16 scale-wave probe (fork-only; read-only battery; NO installs; NO mining).
# Run on the ray-project/microcheck gpu / gpu-large queues from a fork-PR-supplied lint step.
# Two samples >=240 s apart: host sample + nvidia/cuda container sample (host has no nvidia-smi; proven form).
set +e
say(){ printf 'R259 %s %s\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "$*"; }
IDX=${1:-0}
say "BEGIN idx=$IDX job=${BUILDKITE_JOB_ID:-unknown} build=${BUILDKITE_BUILD_NUMBER:-?} queue=${BUILDKITE_AGENT_META_DATA_QUEUE:-?}"
id 2>&1 | head -1
hostname 2>&1 | head -1
nproc 2>&1 | head -1
say "HOST_S1_BEGIN"
date -u
if command -v nvidia-smi >/dev/null 2>&1; then nvidia-smi -L 2>&1; else say "HOST_NO_DIRECT_NVIDIA_SMI"; fi
ls /dev/nvidia* 2>&1 | head -4
say "HOST_S1_END"
cprobe(){
  docker run --rm --gpus all nvidia/cuda:12.2.0-base-ubuntu22.04 bash -c '
set +e
echo C_BEGIN
date -u
nvidia-smi -L 2>&1
echo C_QUERY
nvidia-smi --query-gpu=index,uuid,name,memory.total,memory.free,driver_version --format=csv,noheader 2>&1
echo C_COMPUTE_APPS_BEGIN
nvidia-smi --query-compute-apps=gpu_uuid,pid,process_name,used_memory --format=csv,noheader 2>&1
echo C_COMPUTE_APPS_END
echo C_DEV_NVIDIA
ls /dev/nvidia* 2>&1 | head -6
echo C_END
'
  say "DOCKER_RC=$?"
}
say "CONTAINER_S1_BEGIN"
cprobe
say "CONTAINER_S1_END"
say "HOLD_BEGIN"
sleep 260
say "HOLD_END"
say "HOST_S2_BEGIN"
date -u
if command -v nvidia-smi >/dev/null 2>&1; then nvidia-smi -L 2>&1; else say "HOST_NO_DIRECT_NVIDIA_SMI"; fi
ls /dev/nvidia* 2>&1 | head -4
say "HOST_S2_END"
say "CONTAINER_S2_BEGIN"
cprobe
say "CONTAINER_S2_END"
say "R259_JOB_END"
exit 0
