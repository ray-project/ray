#!/bin/bash
# torchcodec, which read_videos and read_lerobot decode with on GPUs and
# read_lerobot on CPUs, loads FFmpeg's shared libraries, which the llm-cu130
# image doesn't have.

set -euxo pipefail

sudo apt-get update && sudo apt-get install -y --no-install-recommends \
    ffmpeg \
    && sudo rm -rf /var/lib/apt/lists/*
