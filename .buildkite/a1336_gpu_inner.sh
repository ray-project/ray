#!/usr/bin/env bash
# Campaign-owned A1336 two-sample NVSMI hold (mint-bar probe; runs INSIDE the GPU container).
set +e
say(){ printf 'A1336 %s %s\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "$*"; }
say "INNER_BEGIN host=$(hostname) uid=$(id -u) pwd=$(pwd)"
say "A1336_SAMPLE_A_TS $(date -u +%Y-%m-%dT%H:%M:%SZ)"
nvidia-smi -L 2>&1
nvidia-smi --query-gpu=index,uuid,name,memory.total,memory.free,driver_version,utilization.gpu --format=csv,noheader 2>&1
nvidia-smi --query-compute-apps=gpu_uuid,pid,process_name,used_memory --format=csv,noheader 2>&1
say "A1336_SAMPLE_A_TS_END $(date -u +%Y-%m-%dT%H:%M:%SZ)"
N=$(nvidia-smi -L 2>/dev/null | grep -c '^GPU ')
say "GPU_COUNT=$N"
[ "$N" -ge 1 ] 2>/dev/null || { say "NO_GPU_ABORT"; exit 7; }
say "HOLD_BEGIN sleep=252 sample=A_to_B"
sleep 252
say "A1336_SAMPLE_B_TS $(date -u +%Y-%m-%dT%H:%M:%SZ)"
nvidia-smi -L 2>&1
nvidia-smi --query-gpu=index,uuid,name,memory.total,memory.free,driver_version,utilization.gpu --format=csv,noheader 2>&1
nvidia-smi --query-compute-apps=gpu_uuid,pid,process_name,used_memory --format=csv,noheader 2>&1
say "A1336_SAMPLE_B_TS_END $(date -u +%Y-%m-%dT%H:%M:%SZ)"
echo A1336END
exit 0
