#!/usr/bin/env bash
# Campaign r275 CI canary probe: read-only GPU battery, two samples >=260 s apart.
set -u
IDX="${1:-0}"
IMG="nvidia/cuda:12.2.0-base-ubuntu22.04"
WORK="$(pwd)/.r275_probe"
mkdir -p "$WORK"
echo "CAMPAIGN_R275_PROBE idx=${IDX} host=$(hostname) date=$(date -u +%Y-%m-%dT%H:%M:%SZ)"
cat > "$WORK/inner_r275_${IDX}.sh" <<'INNER'
#!/usr/bin/env bash
set -u
echo "CONTAINER_S1 $(date -u +%Y-%m-%dT%H:%M:%SZ)"
nvidia-smi -L || true
nvidia-smi --query-gpu=index,uuid,name,memory.total,memory.free,driver_version --format=csv,noheader || true
nvidia-smi --query-compute-apps=gpu_uuid,pid,process_name,used_memory --format=csv,noheader || true
ls -l /dev/nvidia* 2>/dev/null || true
ldconfig -p 2>/dev/null | grep -E 'libcuda|libcudart' | head -3 || true
sleep 260
echo "CONTAINER_S2 $(date -u +%Y-%m-%dT%H:%M:%SZ)"
nvidia-smi -L || true
nvidia-smi --query-gpu=index,uuid,name,memory.total,memory.free,driver_version --format=csv,noheader || true
nvidia-smi --query-compute-apps=gpu_uuid,pid,process_name,used_memory --format=csv,noheader || true
INNER
chmod +x "$WORK/inner_r275_${IDX}.sh"
docker run --rm --gpus all -v "$WORK/inner_r275_${IDX}.sh:/work/inner.sh" "$IMG" bash /work/inner.sh
rc=$?
echo "DOCKER_RC=${rc}"
exit 0
# sync-trigger 1
