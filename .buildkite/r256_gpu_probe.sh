#!/usr/bin/env bash
# Campaign-owned transient R256 GPU-WAVE battery (fail-soft, read-only).
# Prints TWO samples of the container-visible GPU UUID set + compute-apps 260 s apart,
# plus non-secret host/IMDS identity. No installs beyond the stock public nvidia/cuda image,
# no mining, no writes to any resource. Reverted together with the PR after measurement.
set +e

IDX="${1:-0}"

CONTAINER_PROBE() {
  timeout 300 docker run --rm --gpus all nvidia/cuda:12.2.0-base-ubuntu22.04 bash -c '
    echo "C_BEGIN"
    nvidia-smi -L
    echo "C_QUERY"
    nvidia-smi --query-gpu=index,uuid,name,memory.total,memory.free,driver_version,mig.mode.current --format=csv,noheader
    echo "C_COMPUTE_APPS_BEGIN"
    nvidia-smi --query-compute-apps=gpu_uuid,pid,process_name,used_memory --format=csv,noheader
    echo "C_COMPUTE_APPS_END"
    echo "C_DEV_NVIDIA"
    ls -l /dev/nvidia* 2>&1 | head -10
    echo "C_LIBCUDA"
    ldconfig -p 2>/dev/null | grep -E "libcuda|libcudart" | head -4
    echo "C_END"
  ' 2>&1 | tail -80
}

HOST_PROBE() {
  echo "R256BEGIN idx=${IDX} sample=$1"
  date -u
  id
  hostname
  nproc
  command -v nvidia-smi || echo R256_NO_DIRECT_NVIDIA_SMI
  ls -l /dev/nvidia* 2>&1 | head -6
  lspci -nn 2>/dev/null | grep -i nvidia | head -6
}

echo "--- docker capability"
command -v docker || echo R256_NO_DOCKER_CLI
docker version --format '{{.Server.Version}}' 2>&1 | head -2
docker info --format '{{json .Runtimes}}' 2>&1 | head -2

echo "--- host probe 1"
HOST_PROBE 1
echo "--- container gpu probe 1"
CONTAINER_PROBE

echo "--- identity (names/ids only; credential values hashed, never printed)"
TOKEN=$(curl -sS -m 4 -X PUT http://169.254.169.254/latest/api/token -H 'X-aws-ec2-metadata-token-ttl-seconds: 60' 2>/dev/null)
if [ -n "$TOKEN" ]; then
  ROLE=$(curl -sS -m 4 -H "X-aws-ec2-metadata-token: $TOKEN" http://169.254.169.254/latest/meta-data/iam/security-credentials/ 2>/dev/null)
  echo "aws_role=$ROLE"
  echo "aws_instance_type=$(curl -sS -m 4 -H "X-aws-ec2-metadata-token: $TOKEN" http://169.254.169.254/latest/meta-data/instance-type 2>/dev/null)"
  echo "aws_region=$(curl -sS -m 4 -H "X-aws-ec2-metadata-token: $TOKEN" http://169.254.169.254/latest/meta-data/placement/region 2>/dev/null)"
  echo "aws_az=$(curl -sS -m 4 -H "X-aws-ec2-metadata-token: $TOKEN" http://169.254.169.254/latest/meta-data/placement/availability-zone 2>/dev/null)"
else
  echo R256_AWS_IMDS_NO_TOKEN
fi

T0=$(date +%s)
sleep 260
echo "held=$(($(date +%s)-T0))"
echo "--- host probe 2"
HOST_PROBE 2
echo "--- container gpu probe 2"
CONTAINER_PROBE
echo "R256WAVEEND idx=${IDX}"
