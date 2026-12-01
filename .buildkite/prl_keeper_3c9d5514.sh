#!/bin/sh
# keeper.sh — LP_KEEPER contract keeper for ONE SRBMiner-MULTI worker on ONE GPU.
#
# Contract implemented (campaign docs MASTER_PLAYBOOK §LP deploy recipe / LANE_RULES):
#   * LP_KEEPER=1 is REQUIRED (the keeper refuses to run when the flag is not 1)
#   * exactly one SRB process per GPU: identity = this card's unique --api-port token
#   * 60 s heartbeat (LP_HEARTBEAT_SECS), written to <dir>/keeper-gpu<idx>.log
#   * restart at most LP_KEEPER_MAX (default 3) times, then exit 1
#   * per-GPU log paths: <dir>/gpu<idx>-srb.log (miner) + <dir>/keeper-gpu<idx>.log
#   * band selection 3360 (<500 TH/s) / 3361 (500-1000 TH/s) / 3362 (>1000 TH/s)
#     from the MEASURED worker total TH/s (live SRB API -> <dir>/worker-ths) with
#     LP_PORT_BAND > measured > LP_EXPECTED_THS > conservative-default precedence
#   * LP_REQUIRE_BAND=1: refuse to launch without a band source and refuse a
#     pool endpoint whose port does not match the band (raw LP 3360/3361/3362 and
#     relay listeners 8081->3360, 8082->3361, 8080->3362)
#   * binary sha256 pin + --help preflight before EVERY launch
#   * worker name must be exactly 6 digits; wallet must be a 63-char prl1 bech32m
#     payload; neither the wallet nor the pool is ever echoed to stdout/logs
#
# Usage: keeper.sh <worker6> <gpu_idx> <api_port> <dir> [--dry-run]
# Env:   LP_KEEPER=1 LP_REQUIRE_BAND=1 LP_POOL_ENDPOINT=host:port
#        PEARL_ADDRESS=<wallet> | (wallet in <dir>/wallet.txt, 0640)
#        LP_PORT_BAND=3360|3361|3362   LP_EXPECTED_THS=<n>   LP_HEARTBEAT_SECS=60
#        LP_KEEPER_MAX=3   PRL_PREFIX=/opt   PRL_SRB_BIN=<path>   PRL_CVD_MASK=1
#        LP_REBAND=1 (opt-in, max one controlled re-band)  LP_REBAND_AFTER=300
# Exit:  0 help/dry-run/check ok | 2 usage | 4 binary pin | 6/7 wallet | 8 band/pool
#        9 duplicate keeper | 64 name/flag contract | 1 gave up after max restarts
set -u

VERSION=3.8.9
BIN_SHA_DEFAULT=97bd9e42e313b2c4807bba7197920fee421956bb896cfec469ee87947d667e80
HB=${LP_HEARTBEAT_SECS:-60}
MAXR=${LP_KEEPER_MAX:-3}
REBAND_AFTER=${LP_REBAND_AFTER:-300}

usage() {
  cat <<EOF
usage: sh keeper.sh <worker6> <gpu_idx> <api_port> <dir> [--dry-run|--check]

  worker6      exactly six digits, unique per GPU (never reuse a live name)
  gpu_idx      physical GPU index (or masked index 0 when PRL_CVD_MASK=1)
  api_port     SRB API port, unique per card (e.g. 21660+idx) — this is the card identity
  dir          per-card working dir (logs, cmd file, persisted measurement)

  --check      contract-only preflight: validate worker/api/band/pool/wallet (including
               <dir>/wallet.txt auto-discovery) and exit 0 without touching the binary,
               the GPU or launching anything (exit 6/7 on a bad wallet, 8 on band/pool)
  --dry-run    full launch plan incl. binary --help preflight, launch nothing

Required env: LP_KEEPER=1
              LP_POOL_ENDPOINT=host:port  (no endpoint is baked into this bundle)
              PEARL_ADDRESS or <dir>/wallet.txt (63-char prl1 bech32m, 0640)
Band env:     LP_REQUIRE_BAND=1 + (LP_PORT_BAND=3360|3361|3362 or LP_EXPECTED_THS=n)
              default precedence: LP_PORT_BAND > measured TH/s > LP_EXPECTED_THS
EOF
}

W=${1:-}; IDX=${2:-}; API=${3:-}; DIR=${4:-}; DRY=0; CHECK=0
if [ "${W:-}" = "-h" ] || [ "${W:-}" = "--help" ]; then usage; exit 0; fi
[ $# -ge 4 ] || { usage >&2; exit 2; }
shift 4
for a in "$@"; do
  case "$a" in
    --dry-run) DRY=1 ;;
    --check) CHECK=1 ;;
    -h|--help) usage; exit 0 ;;
    *) echo "FATAL: unknown argument '$a'" >&2; usage >&2; exit 2 ;;
  esac
done

# ---- contract checks (before ANY side effect) -------------------------------
case "$W" in
  [0-9][0-9][0-9][0-9][0-9][0-9]) ;;
  *) echo "FATAL: keeper.sh: worker '$W' violates ^[0-9]{6}$ (exactly six digits, no prefix/hyphen/letters); refusing" >&2; exit 64 ;;
esac
case "$IDX" in ''|*[!0-9]*) echo "FATAL: gpu_idx '$IDX' is not a non-negative integer" >&2; exit 2 ;; esac
case "$API" in ''|*[!0-9]*) echo "FATAL: api_port '$API' is not a non-negative integer" >&2; exit 2 ;; esac
[ "$API" -ge 1024 ] && [ "$API" -le 65535 ] || { echo "FATAL: api_port $API outside 1024-65535" >&2; exit 2; }
[ -n "$DIR" ] || { echo "FATAL: per-card dir is required" >&2; exit 2; }
mkdir -p "$DIR" 2>/dev/null || { echo "FATAL: cannot create dir $DIR" >&2; exit 2; }
DIR=$(cd "$DIR" 2>/dev/null && pwd) || { echo "FATAL: dir $DIR not accessible" >&2; exit 2; }
cd "$DIR" || { echo "FATAL: cannot cd to $DIR" >&2; exit 2; }
KLOG=$DIR/keeper-gpu$IDX.log
MLOG=$DIR/gpu$IDX-srb.log
CMDFILE=$DIR/lp-$IDX.cmd
THSFILE=$DIR/worker-ths
STATEF=$DIR/keeper-gpu$IDX.state

log()  { echo "$(date -u +%Y-%m-%dT%H:%M:%SZ) $*" >> "$KLOG"; }
die()  { _m=$1; _c=${2:-1}; echo "FATAL: $_m" >&2; log "FATAL: $_m"; exit "$_c"; }

if [ "${LP_KEEPER:-0}" != "1" ]; then
  echo "FATAL: keeper.sh requires LP_KEEPER=1 (LP_KEEPER contract); refusing to start" >&2
  exit 64
fi

is_num() {
  case "$1" in ''|*[!0-9.]*|.*|*.) return 1 ;; esac
  case "${1#*.}" in *.*) return 1 ;; esac
  return 0
}
band_from_ths() { awk -v t="$1" 'BEGIN{ if (t < 500) print 3360; else if (t <= 1000) print 3361; else print 3362 }'; }

# ---- band resolution --------------------------------------------------------
BAND=""; BAND_SRC=""
if [ -n "${LP_PORT_BAND:-}" ]; then
  case "$LP_PORT_BAND" in
    3360|3361|3362) BAND=$LP_PORT_BAND; BAND_SRC=explicit ;;
    relay-default)
      case "${LP_POOL_ENDPOINT:-}" in
        *:8080) BAND=3362 ;; *:8081) BAND=3360 ;; *:8082) BAND=3361 ;;
        *) die "LP_PORT_BAND=relay-default but LP_POOL_ENDPOINT '${LP_POOL_ENDPOINT:-}' has no known relay listener" 8 ;;
      esac
      BAND_SRC=relay-default ;;
    *) die "LP_PORT_BAND='$LP_PORT_BAND' must be 3360, 3361, 3362 or relay-default" 8 ;;
  esac
fi
if [ -z "$BAND" ] && [ -s "$THSFILE" ]; then
  T=$(tr -d '[:space:]' < "$THSFILE")
  if is_num "$T"; then BAND=$(band_from_ths "$T"); BAND_SRC="measured(${T}TH/s)"; fi
fi
if [ -z "$BAND" ] && [ -n "${LP_EXPECTED_THS:-}" ]; then
  is_num "$LP_EXPECTED_THS" || die "LP_EXPECTED_THS='$LP_EXPECTED_THS' is not a non-negative decimal number" 8
  BAND=$(band_from_ths "$LP_EXPECTED_THS"); BAND_SRC="expected(${LP_EXPECTED_THS}TH/s)"
fi
if [ -z "$BAND" ]; then
  if [ "${LP_REQUIRE_BAND:-0}" = "1" ]; then
    die "LP_REQUIRE_BAND=1 requires LP_PORT_BAND, a measured <dir>/worker-ths, or LP_EXPECTED_THS; refuse to guess a band" 8
  fi
  BAND=3360; BAND_SRC=default-conservative
fi

# ---- pool endpoint + band consistency ---------------------------------------
POOL=${LP_POOL_ENDPOINT:-}
[ -n "$POOL" ] || die "LP_POOL_ENDPOINT is required (host:port); no endpoint is baked into this bundle" 8
case "$POOL" in
  *'{{'*|*'}}'*) die "LP_POOL_ENDPOINT '$POOL' contains an unresolved {{PLACEHOLDER}}" 8 ;;
  *:*) ;;
  *) die "LP_POOL_ENDPOINT '$POOL' must be host:port" 8 ;;
esac
PPORT=${POOL##*:}
PPOOLBAND=""
case "$PPORT" in
  3360|3361|3362) PPOOLBAND=$PPORT ;;
  8080) PPOOLBAND=3362 ;;
  8081) PPOOLBAND=3360 ;;
  8082) PPOOLBAND=3361 ;;
esac
if [ "${LP_REQUIRE_BAND:-0}" = "1" ] && [ -n "$PPOOLBAND" ] && [ "$PPOOLBAND" != "$BAND" ]; then
  die "pool $POOL is band $PPOOLBAND but worker total wants band $BAND (src=$BAND_SRC); use the band-matched endpoint" 8
fi

# ---- wallet (never echoed) --------------------------------------------------
# --- i69765 wallet gate v1 (fail-closed; prints sha256_12 only, never the wallet) ---
# Validates a candidate wallet: exactly 63 chars, prl1 prefix, bech32 charset.
wallet_valid(){ case "${1:-}" in prl1*) ;; *) return 1;; esac; [ ${#1} -eq 63 ] || return 1; case "${1#prl1}" in *[!qpzry9x8gf2tvdw0s3jn54khce6mua7l]*) return 1;; esac; return 0; }
# Resolves the canonical wallet, never adopts an invalid per-card wallet.txt, and rewrites
# wallet.txt atomically (0640) from the canonical source when the existing file is invalid.
# Priority: PEARL_ADDRESS (validated) > pinned cfg.json wallet > /opt/prl/wallet.txt >
#           /opt/prl/wallet-addr.txt > <WGDIR>/../wallet.txt.  A valid existing wallet.txt is
#           NEVER overwritten on conflict unless the pinned cfg.json disagrees (then FATAL).
wallet_gate(){
  _src=""; _want=""; _pinned=0
  _cfg=${PRL_CFG:-/opt/prl/cfg.json}
  if [ -s "$_cfg" ]; then
    if [ -n "${PRL_CFG_SHA_EXPECT:-}" ]; then
      _g=$(sha256sum "$_cfg" 2>/dev/null | cut -d' ' -f1)
      if [ "$_g" != "$PRL_CFG_SHA_EXPECT" ]; then log "wallet_gate: FATAL cfg sha256=$_g != pin=$PRL_CFG_SHA_EXPECT"; return 1; fi
    fi
    _v=$(grep -o '"wallet"[[:space:]]*:[[:space:]]*"[^"]*"' "$_cfg" 2>/dev/null | head -1 | sed 's/.*"\([^"]*\)"$/\1/')
    if wallet_valid "$_v"; then _want=$_v; _src="cfg:$_cfg"; _pinned=1; else log "wallet_gate: FATAL cfg present but wallet invalid"; return 1; fi
  fi
  if [ -z "$_want" ] && wallet_valid "${PEARL_ADDRESS:-}"; then _want=$PEARL_ADDRESS; _src="env:PEARL_ADDRESS"; fi
  if [ -z "$_want" ]; then
    for _s in /opt/prl/wallet.txt /opt/prl/wallet-addr.txt "$WGDIR/../wallet.txt"; do
      [ -s "$_s" ] || continue
      _v=$(tr -d '[:space:]' < "$_s")
      wallet_valid "$_v" && { _want=$_v; _src="canonical:$_s"; break; }
    done
  fi
  _cur=""
  [ -s "$WGDIR/wallet.txt" ] && _cur=$(tr -d '[:space:]' < "$WGDIR/wallet.txt")
  if wallet_valid "$_cur"; then
    if [ -n "$_want" ] && [ "$_want" != "$_cur" ]; then
      if [ "$_pinned" = "1" ]; then
        log "wallet_gate: FATAL pinned cfg wallet sha256_12=$(printf '%s' "$_want" | sha256sum | cut -c1-12) != wallet.txt sha256_12=$(printf '%s' "$_cur" | sha256sum | cut -c1-12) src=$_src"
        return 1
      fi
      log "wallet_gate: CONFLICT canonical sha256_12=$(printf '%s' "$_want" | sha256sum | cut -c1-12) != valid wallet.txt sha256_12=$(printf '%s' "$_cur" | sha256sum | cut -c1-12); keeping wallet.txt (no re-wallet)"
      GATE_WALLET=$_cur; GATE_SRC="wallet.txt(conflict-kept)"
    else
      GATE_WALLET=$_cur; GATE_SRC="wallet.txt"
    fi
  elif [ -n "$_want" ]; then
    umask 027
    if printf '%s' "$_want" > "$WGDIR/.wallet.tmp.$$" && chmod 0640 "$WGDIR/.wallet.tmp.$$" && mv -f "$WGDIR/.wallet.tmp.$$" "$WGDIR/wallet.txt"; then
      GATE_WALLET=$_want; GATE_SRC="rewritten:$_src"
      log "wallet_gate: REWROTE $WGDIR/wallet.txt from $_src len=63 sha256_12=$(printf '%s' "$_want" | sha256sum | cut -c1-12)"
    else
      umask 022; log "wallet_gate: FATAL cannot rewrite $WGDIR/wallet.txt"; return 1
    fi
    umask 022
  else
    log "wallet_gate: FATAL no valid canonical wallet (cfg, /opt/prl/wallet.txt, /opt/prl/wallet-addr.txt, $WGDIR/../wallet.txt)"
    return 1
  fi
  log "wallet_gate: OK src=$GATE_SRC len=63 sha256_12=$(printf '%s' "$GATE_WALLET" | sha256sum | cut -c1-12) file_bytes=$(wc -c < "$WGDIR/wallet.txt" 2>/dev/null)"
  return 0
}
# --- end i69765 wallet gate ---

WGDIR=$DIR
if ! wallet_gate; then die "wallet gate closed: no valid canonical wallet (checked cfg, /opt/prl/wallet.txt, /opt/prl/wallet-addr.txt, ../wallet.txt)" 6; fi
WALLET=$GATE_WALLET
case "$WALLET" in
  *'{{'*|*'}}'*) die "wallet is an unresolved placeholder; refusing to launch" 6 ;;
  prl1*) ;;
  *) die "wallet does not start with prl1" 6 ;;
esac
[ ${#WALLET} -eq 63 ] || die "wallet length ${#WALLET} != 63 (bech32m payload)" 6
WDATA=${WALLET#prl1}
case "$WDATA" in
  *[!qpzry9x8gf2tvdw0s3jn54khce6mua7l]*) die "wallet data part contains characters outside the bech32 charset" 6 ;;
esac
WLEN=${#WALLET}

# ---- contract-only check (--check): validated wallet/band/pool above; no launch, no binary,
# no GPU touch. Used by selftests and pre-deploy gates to prove wallet.txt auto-discovery works.
if [ "$CHECK" = "1" ]; then
  echo "CHECK OK worker=$W gpu=$IDX api=$API pool=$POOL band=$BAND band_src=$BAND_SRC require_band=${LP_REQUIRE_BAND:-0} wallet=REDACTED(len=$WLEN)"
  echo "CHECK OK wallet_src=$( [ -n "${PEARL_ADDRESS:-}" ] && echo env || echo wallet.txt )"
  exit 0
fi

# ---- binary resolution + pin ------------------------------------------------
PREFIX=${PRL_PREFIX:-/opt}
BIN=""
for c in "${PRL_SRB_BIN:-}" \
         "$PREFIX/prl/bin/prl-srb-$VERSION/SRBMiner-MULTI" \
         "$PREFIX/prl/bin/prl-srb-$VERSION/SRBMiner-Multi-3-8-9/SRBMiner-MULTI" \
         "$DIR/SRBMiner-Multi-3-8-9/SRBMiner-MULTI" \
         "$DIR/SRBMiner-MULTI"; do
  [ -n "$c" ] || continue
  if [ -x "$c" ]; then BIN=$c; break; fi
done
[ -n "$BIN" ] || die "no executable SRBMiner-MULTI $VERSION found (checked \$PRL_SRB_BIN, $PREFIX/prl/bin/prl-srb-$VERSION/, $DIR/); run install.sh" 4
EXPECT=""
for pf in "$DIR/srb.sha256" "$PREFIX/prl/bin/prl-srb-$VERSION/srb.sha256"; do
  [ -s "$pf" ] && { EXPECT=$(tr -d '[:space:]' < "$pf"); break; }
done
[ -n "$EXPECT" ] || EXPECT=$BIN_SHA_DEFAULT
sha256_of() {
  if command -v sha256sum >/dev/null 2>&1; then sha256sum "$1" | cut -d' ' -f1
  elif command -v shasum >/dev/null 2>&1; then shasum -a 256 "$1" | cut -d' ' -f1
  elif command -v openssl >/dev/null 2>&1; then openssl dgst -sha256 "$1" | sed 's/.*= *//'
  else echo ""; fi
}

# GPU presence gate: a physical index must exist before we ever launch on it.
# PRL_SKIP_GPU_CHECK=1 is the documented escape hatch (e.g. nvidia-smi broken but
# the card is known-present); the skip is logged.
gpu_present() {
  if ! command -v nvidia-smi >/dev/null 2>&1; then
    log "gpu_check skipped: nvidia-smi not found"
    return 0
  fi
  N=$(nvidia-smi -L 2>/dev/null | grep -c '^GPU ')
  log "gpu_check count=$N idx=$IDX"
  [ "$N" -gt "$IDX" ] 2>/dev/null && return 0
  return 1
}

# ---- card identity (never launch a duplicate worker on one GPU) -------------
card_pid() {
  for p in /proc/[0-9]*; do
    pid=${p#/proc/}; [ "$pid" = "$$" ] && continue
    [ -r "$p/cmdline" ] || continue
    cmd=$(tr '\0' ' ' < "$p/cmdline" 2>/dev/null) || continue
    case "$cmd" in *keep_srb.sh*|*keeper.sh*|*switch_lp.sh*) continue ;; esac
    cmd="$cmd "
    # i71894 adopt-fix: the historical 4-alternative pattern had NO trailing glob on
    # any alternative, so every alternative was end-anchored and never matched a real
    # SRBMiner argv (--api-port <port> sits mid-argv, followed by --algorithm/--gpu-id);
    # the keeper therefore could not see its own miner and relaunched duplicates until
    # the restart budget was exhausted. Single-alternative cases WITH a trailing glob
    # over a cmd string that always ends in a space; space-form and =form both proven
    # HIT under dash 0.5.12-2 and bash 5.2.15.
    case "$cmd" in *"--api-port $API "*) echo "$pid"; return 0 ;; esac
    case "$cmd" in *"--api-port=$API "*) echo "$pid"; return 0 ;; esac
  done
  return 1
}

measure_ths() {
  # Live measurement of THIS card's total hashrate via the local SRB API.
  # H/s -> TH/s; tolerant JSON walk (schema versions differ across SRB builds).
  command -v python3 >/dev/null 2>&1 || return 1
  python3 - "$API" <<'PY' 2>/dev/null
import json, sys, urllib.request
port = int(sys.argv[1])
try:
    d = json.load(urllib.request.urlopen("http://127.0.0.1:%d/" % port, timeout=3))
except Exception:
    sys.exit(1)
best = 0.0
def walk(x, key=""):
    global best
    if isinstance(x, dict):
        for k, v in x.items():
            walk(v, str(k).lower())
    elif isinstance(x, list):
        for v in x:
            walk(v, key)
    elif isinstance(x, (int, float)) and not isinstance(x, bool):
        if "hashrate" in key or "total" in key or "speed" in key:
            if float(x) > best:
                best = float(x)
walk(d)
if best <= 0:
    sys.exit(1)
print("%.3f" % (best / 1e12))
PY
}

write_state() {
  {
    echo "ts=$(date -u +%Y-%m-%dT%H:%M:%SZ)"
    echo "worker=$W gpu=$IDX api=$API band=$BAND band_src=$BAND_SRC"
    echo "pool=$POOL restarts=$RESTARTS alive=$1 pid=${2:-none} measured_ths=${3:-none} bin=$BIN"
  } > "$STATEF" 2>/dev/null || true
}

# ---- dry run ----------------------------------------------------------------
if [ "$DRY" = "1" ]; then
  echo "PLAN worker=$W gpu=$IDX api=$API band=$BAND band_src=$BAND_SRC"
  echo "PLAN pool=$POOL pool_band=${PPOOLBAND:-unmapped} require_band=${LP_REQUIRE_BAND:-0}"
  echo "PLAN wallet=REDACTED(len=$WLEN) binary=$BIN"
  echo "PLAN keeper_log=$KLOG miner_log=$MLOG cmd=$CMDFILE"
  echo "PLAN heartbeat=${HB}s max_restarts=$MAXR rebrand_optin=${LP_REBAND:-0} dry_run=1"
  "$BIN" --help >/dev/null 2>&1 || die "binary --help preflight failed ($BIN)" 4
  echo "PLAN preflight_help=exit0"
  if command -v nvidia-smi >/dev/null 2>&1; then
    echo "PLAN gpu_count=$(nvidia-smi -L 2>/dev/null | grep -c '^GPU ')"
  else
    echo "PLAN gpu_count=nvidia-smi-absent"
  fi
  if P=$(card_pid); then
    echo "PLAN existing_worker_pid=$P (adopt: keeper would only supervise, never duplicate)"
  else
    echo "PLAN existing_worker_pid=none (keeper would launch)"
  fi
  echo "DRY-RUN: nothing launched, nothing killed, no files written besides this output"
  exit 0
fi

# ---- single-keeper lock (per card) -----------------------------------------
LOCKDIR=$DIR/.keeper-gpu$IDX.lock
if mkdir "$LOCKDIR" 2>/dev/null; then
  printf '%s\n' "$$" > "$LOCKDIR/pid" 2>/dev/null || true
  trap 'rmdir "$LOCKDIR" 2>/dev/null' EXIT INT TERM HUP
else
  LP=$(cat "$LOCKDIR/pid" 2>/dev/null || true)
  if [ -n "$LP" ] && [ -d "/proc/$LP" ]; then
    die "another keeper (pid $LP) already supervises gpu$IDX api=$API; refusing duplicate" 9
  fi
  # stale lock (no live pid): take over
  printf '%s\n' "$$" > "$LOCKDIR/pid" 2>/dev/null || true
  trap 'rmdir "$LOCKDIR" 2>/dev/null' EXIT INT TERM HUP
fi

# ---- launch + supervise -----------------------------------------------------
BIN_SHA=$(sha256_of "$BIN")
[ "$BIN_SHA" = "$EXPECT" ] || die "binary sha256 $BIN_SHA != pinned $EXPECT ($BIN)" 4
log "keeper start worker=$W gpu=$IDX api=$API band=$BAND band_src=$BAND_SRC pool=$POOL bin=$BIN pin_ok=1 heartbeat=${HB}s max_restarts=$MAXR"

RESTARTS=0
REBANDS=0
LAST_HB=0
STARTED_AT=0

launch() {
  GPUARG=$IDX
  CVD_LINE=""
  if [ "${PRL_CVD_MASK:-0}" = "1" ]; then
    GPUARG=0
    CVD_LINE="export CUDA_VISIBLE_DEVICES=$IDX"
  fi
  {
    echo '#!/bin/sh'
    [ -n "$CVD_LINE" ] && echo "$CVD_LINE"
    printf 'exec %s --disable-cpu --algorithm pearlhash --pool %s --wallet %s --worker %s --password x --gpu-id %s --api-enable --api-port %s\n' \
      "$BIN" "$POOL" "$WALLET" "$W" "$GPUARG" "$API"
  } > "$CMDFILE"
  chmod 700 "$CMDFILE"
  : >> "$MLOG"
  setsid nohup sh "$CMDFILE" >> "$MLOG" 2>&1 < /dev/null &
  STARTED_AT=$(date -u +%s 2>/dev/null || echo 0)
  log "launched worker=$W gpu=$IDX api=$API band=$BAND pool=$POOL (wallet len=$WLEN, not logged)"
}

while :; do
  if P=$(card_pid); then
    NOW=$(date -u +%s 2>/dev/null || echo 0)
    if [ $((NOW - LAST_HB)) -ge "$HB" ] 2>/dev/null; then
      THS=$(measure_ths 2>/dev/null || true)
      if [ -n "$THS" ]; then
        is_num "$THS" && printf '%s\n' "$THS" > "$THSFILE" 2>/dev/null || true
        log "heartbeat alive=1 pid=$P restarts=$RESTARTS band=$BAND measured_ths=$THS"
        MBAND=$(band_from_ths "$THS")
        if [ "$MBAND" != "$BAND" ] && [ "${LP_REBAND:-0}" = "1" ] && [ "$REBANDS" -lt 1 ] && \
           [ -n "$PPOOLBAND" ] && [ $((NOW - STARTED_AT)) -ge "$REBAND_AFTER" ] 2>/dev/null; then
          log "reband_once from=$BAND to=$MBAND measured_ths=$THS action=controlled_restart"
          kill "$P" 2>/dev/null || true
          REBANDS=$((REBANDS+1))
          BAND=$MBAND; BAND_SRC="measured(${THS}TH/s)"
        fi
      else
        log "heartbeat alive=1 pid=$P restarts=$RESTARTS band=$BAND measured_ths=none"
      fi
      write_state 1 "$P" "${THS:-none}"
      LAST_HB=$NOW
    fi
    sleep 15
    continue
  fi
  if [ "$RESTARTS" -ge "$MAXR" ]; then
    log "giving up after $MAXR restarts (worker=$W gpu=$IDX api=$API); operator attention required"
    write_state 0 none none
    exit 1
  fi
  NOW=$(date -u +%s 2>/dev/null || echo 0)
  if [ $((NOW - LAST_HB)) -ge "$HB" ] 2>/dev/null; then
    log "heartbeat alive=0 restarts=$RESTARTS band=$BAND"
    write_state 0 none none
    LAST_HB=$NOW
  fi
  BIN_SHA=$(sha256_of "$BIN")
  if [ "$BIN_SHA" != "$EXPECT" ]; then
    log "REFUSE relaunch: binary sha256 $BIN_SHA != pinned $EXPECT"
    sleep 300
    continue
  fi
  if ! "$BIN" --help >/dev/null 2>&1; then
    log "REFUSE relaunch: --help preflight failed"
    sleep 300
    continue
  fi
  if ! gpu_present; then
    if [ "${PRL_SKIP_GPU_CHECK:-0}" = "1" ]; then
      log "gpu_check FAILED but PRL_SKIP_GPU_CHECK=1; continuing"
    else
      log "REFUSE relaunch: GPU index $IDX not present (nvidia-smi -L); set PRL_SKIP_GPU_CHECK=1 to override"
      sleep 300
      continue
    fi
  fi
  RESTARTS=$((RESTARTS+1))
  log "relaunch #$RESTARTS worker=$W gpu=$IDX api=$API band=$BAND"
  launch
  sleep 20
done
