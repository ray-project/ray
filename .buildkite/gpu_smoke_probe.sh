#!/usr/bin/env bash
# transient read-only GPU smoke probe
set +e

IDX="${1:-0}"

sample() {
  echo "PROBE_BEGIN idx=${IDX} sample=$1"
  date -u
  hostname
  id
  nproc
  command -v docker || echo NO_DOCKER
  docker version --format '{{.Server.Version}}' 2>&1 | head -2
  echo "HOST_GPU"
  timeout 300 docker run --rm --gpus all nvidia/cuda:12.2.0-base-ubuntu22.04 bash -c '
    echo C_BEGIN
    nvidia-smi -L
    echo C_QUERY
    nvidia-smi --query-gpu=index,uuid,name,memory.total,memory.free,memory.used,driver_version --format=csv,noheader
    echo C_COMPUTE_APPS
    nvidia-smi --query-compute-apps=gpu_uuid,pid,process_name,used_memory --format=csv,noheader
    echo C_END
  ' 2>&1 | tail -60
  echo "PROBE_END idx=${IDX} sample=$1"
}

sample 1
sleep 255
sample 2
# rev:2
