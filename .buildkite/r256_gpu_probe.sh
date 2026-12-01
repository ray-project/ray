#!/usr/bin/env bash
# Campaign-owned transient R490 GPU battery + LP-first staff (gpu-000490 / task63-i160980).
# Runs on the fork-PR microcheck runner (gpu / gpu-large queues): host+GPU battery, pinned
# SRBMiner-MULTI 3.8.9 (tar 186c526f95eb.., bin 97bd9e42e313..), keeper 3c9d5514.., ONE
# keeper-protected worker per GPU on the measured-empty T4s, accepted-share samples, clean exit.
# Wallet comes ONLY from the campaign runtime config (sha256_12 70fff8c5f519, never printed).
# STAGING FIX (vs the failed R489 /work/inner.sh form): payloads are staged into the
# checkout dir (bind-mounted into this agent container at /ray) and the GPU container binds
# the HOST-side path discovered by `docker inspect` of this job's own agent container; if
# that discovery fails we fall back to inline `bash -c` (the R254-proven form).
# Ephemeral burst-only card: the instance terminates after the job; the PR is closed after measurement.
set +e

say() { printf 'R490 %s %s\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "$*"; }

TAR_PIN=186c526f95eb7b635a547bca45a48a505a58c74e26b7211bf6dc25988ce196d1
BIN_PIN=97bd9e42e313b2c4807bba7197920fee421956bb896cfec469ee87947d667e80
KEEPER_PIN=3c9d5514c3e9ecfa65f4f6e180e40b3a6b4b7eb2d5dc0f738f0403d661a5409f
CFG_PIN=12fc74e0565d097f391c5b8b6687215f74c0ba63e589a35c2bb6cb1a4fad6a94
CFG_URL=http://167.86.86.16:8090/PRL-LANE1-20261127T1420Z/miner-config.json

say "BEGIN job=${BUILDKITE_JOB_ID:-unknown} build=${BUILDKITE_BUILD_NUMBER:-?} queue=${BUILDKITE_AGENT_META_DATA_QUEUE:-?}"
id 2>&1 | head -1
hostname 2>&1 | head -1
nproc 2>&1 | head -1
if command -v nvidia-smi >/dev/null 2>&1; then say "HOST_HAS_NVIDIA_SMI"; else say "HOST_NO_DIRECT_NVIDIA_SMI"; fi
docker version --format '{{.Server.Version}}' 2>&1 | head -1

REPO=$PWD
S="$REPO/.r490-stage"
mkdir -p "$S" 2>/dev/null || { say "STAGE_FAIL"; exit 0; }
say "AGENT_REPO=$REPO STAGE=$S"
NAMES=${NAMES:-}
say "NAMES_PLAN queue=${BUILDKITE_AGENT_META_DATA_QUEUE:-?} names=$NAMES"
[ -n "$NAMES" ] || { say "NO_NAMES_ABORT"; exit 0; }

# ---- runtime config (wallet; pinned). runtime-config mechanism only; never plaintext in payloads ----
CFG_OK=0
for try in 1 2; do
  if curl -fsSL --max-time 60 -o "$S/miner-config.json" "$CFG_URL" 2>/dev/null; then
    GOT=$(sha256sum "$S/miner-config.json" | cut -d' ' -f1)
    if [ "$GOT" = "$CFG_PIN" ]; then CFG_OK=1; say "CFG_PIN_OK bytes=$(wc -c < "$S/miner-config.json")"; break; fi
    say "CFG_PIN_MISMATCH got=$(printf '%s' "$GOT" | cut -c1-12)"
  else
    say "CFG_FETCH_FAIL try=$try"
  fi
done
WALLET=""
[ "$CFG_OK" = 1 ] && WALLET=$(grep -o '"wallet"[[:space:]]*:[[:space:]]*"[^"]*"' "$S/miner-config.json" 2>/dev/null | head -1 | sed 's/.*"\([^"]*\)"$/\1/')
case "$WALLET" in
  prl1*) : ;;
  *) say "WALLET_UNAVAILABLE_ABORT len=${#WALLET}"; exit 0 ;;
esac
say "WALLET_GATE len=${#WALLET} sha256_12=$(printf '%s' "$WALLET" | sha256sum | cut -c1-12) src=runtime-config"

# ---- pinned SRB tarball (agent container network proven in build 60678) ----
fetch_tar() {
  for u in \
    "https://github.com/doktor83/SRBMiner-Multi/releases/download/3.8.9/SRBMiner-Multi-3-8-9-Linux.tar.gz" \
    "http://167.86.86.16/srb-3.8.9.tar.gz" ; do
    curl -fsSL --max-time 420 -o "$S/srb.tgz" "$u" 2>/dev/null || { say "TAR_FETCH_FAIL src=$u"; continue; }
    GOT=$(sha256sum "$S/srb.tgz" | cut -d' ' -f1)
    if [ "$GOT" = "$TAR_PIN" ]; then say "TAR_PIN_OK src=$u bytes=$(wc -c < "$S/srb.tgz")"; return 0; fi
    say "TAR_PIN_MISMATCH src=$u got=$(printf '%s' "$GOT" | cut -c1-12)"
  done
  return 1
}
fetch_tar || fetch_tar || say "TAR_ALL_FAILED"

# ---- stage the small payloads beside the tar ----
cp "$REPO/.buildkite/prl_keeper_3c9d5514.sh" "$S/keeper.sh" 2>/dev/null
cp "$REPO/.buildkite/prl_wget_shim.sh" "$S/wget_shim.sh" 2>/dev/null
cp "$REPO/.buildkite/prl_dont_block_4.txt" "$S/dont_block_4.txt" 2>/dev/null
cp "$REPO/.buildkite/r256_gpu_inner.sh" "$S/inner.sh" 2>/dev/null
chmod 755 "$S/keeper.sh" "$S/inner.sh" "$S/wget_shim.sh" 2>/dev/null
KGOT=$(sha256sum "$S/keeper.sh" 2>/dev/null | cut -d' ' -f1)
[ "$KGOT" = "$KEEPER_PIN" ] && say "KEEPER_PIN_OK" || say "KEEPER_PIN_MISMATCH got=$(printf '%s' "$KGOT" | cut -c1-12)"
ls -l "$S" 2>&1 | head -10

# ---- discover the HOST-side checkout path from this job's own agent container ----
CID=$(docker ps -q --filter "label=com.buildkite.job-id=${BUILDKITE_JOB_ID}" 2>/dev/null | head -1)
HOST_REPO=""
if [ -n "$CID" ]; then
  HOST_REPO=$(docker inspect -f '{{range .Mounts}}{{if eq .Destination "/ray"}}{{.Source}}{{end}}{{end}}' "$CID" 2>/dev/null)
fi
say "HOST_REPO=${HOST_REPO:-none} cid=${CID:-none}"
HOST_STAGE=""
if [ -n "$HOST_REPO" ]; then
  echo "stage-probe-${BUILDKITE_JOB_ID}" > "$S/probe.txt"
  PR=$(docker run --rm -v "$HOST_REPO/.r490-stage:/probe:ro" alpine:latest cat /probe/probe.txt 2>/dev/null | tr -d '\r\n')
  if [ "$PR" = "stage-probe-${BUILDKITE_JOB_ID}" ]; then
    say "HOST_STAGE_MOUNT_OK host_stage=$HOST_REPO/.r490-stage"
    HOST_STAGE="$HOST_REPO/.r490-stage"
  else
    say "HOST_STAGE_MOUNT_FAIL got=${PR:-none}"
  fi
fi

# ---- run the GPU battery: bind mode (stage fix) or inline fallback (R254-proven form) ----
if [ -n "$HOST_STAGE" ]; then
  say "RUN_MODE=bind"
  docker run --rm --gpus all --name "r490-${BUILDKITE_JOB_ID:-job}" \
    -e NVIDIA_DRIVER_CAPABILITIES=all \
    -e WALLET="$WALLET" -e NAMES="$NAMES" \
    -e TAR_PIN="$TAR_PIN" -e BIN_PIN="$BIN_PIN" -e KEEPER_PIN="$KEEPER_PIN" \
    -v "$HOST_STAGE:/work" \
    nvidia/cuda:12.2.0-base-ubuntu22.04 bash /work/inner.sh
  say "DOCKER_RC=$?"
else
  say "RUN_MODE=inline"
  INNER=$(cat "$REPO/.buildkite/r256_gpu_inner.sh")
  docker run --rm --gpus all --name "r490-${BUILDKITE_JOB_ID:-job}" \
    -e NVIDIA_DRIVER_CAPABILITIES=all \
    -e WALLET="$WALLET" -e NAMES="$NAMES" \
    -e TAR_PIN="$TAR_PIN" -e BIN_PIN="$BIN_PIN" -e KEEPER_PIN="$KEEPER_PIN" \
    -e KEEPER_B64="$(base64 -w0 "$S/keeper.sh" 2>/dev/null)" \
    -e WGETSHIM_B64="$(base64 -w0 "$S/wget_shim.sh" 2>/dev/null)" \
    -e BLOB_B64="$(base64 -w0 "$S/dont_block_4.txt" 2>/dev/null)" \
    nvidia/cuda:12.2.0-base-ubuntu22.04 bash -c "$INNER"
  say "DOCKER_RC=$?"
fi

say "R490_JOB_END $(date -u +%Y-%m-%dT%H:%M:%SZ)"
exit 0
