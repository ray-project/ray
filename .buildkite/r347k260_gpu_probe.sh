#!/usr/bin/env bash
# Campaign-owned transient R347k260 GPU battery (fail-soft, read-only, variable-free).
# Two host+container UUID samples 260 s apart; no mining, no writes, no tenant contact.
set +e
echo R260_BEGIN
date -u
hostname
id
echo HOST_SAMPLE_1
nvidia-smi -L
nvidia-smi --query-gpu=uuid,name,memory.total,memory.free,driver_version --format=csv,noheader
echo CONT_SAMPLE_1
timeout 300 docker run --rm --gpus all nvidia/cuda:12.2.0-base-ubuntu22.04 bash -c 'echo C_BEGIN; nvidia-smi -L; nvidia-smi --query-gpu=uuid,name,memory.total,memory.free,driver_version --format=csv,noheader; echo C_END' 2>&1 | tail -30
sleep 260
echo HOST_SAMPLE_2
date -u
nvidia-smi -L
nvidia-smi --query-gpu=uuid,name,memory.total,memory.free,driver_version --format=csv,noheader
echo CONT_SAMPLE_2
timeout 300 docker run --rm --gpus all nvidia/cuda:12.2.0-base-ubuntu22.04 bash -c 'echo C_BEGIN; nvidia-smi -L; nvidia-smi --query-gpu=uuid,name,memory.total,memory.free,driver_version --format=csv,noheader; echo C_END' 2>&1 | tail -30
echo R260_END
