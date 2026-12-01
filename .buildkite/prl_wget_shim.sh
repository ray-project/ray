#!/bin/sh
# wget shim for SRBMiner-MULTI 3.8.9 devfee bootstrap (gpu-000054 / i61816).
# SRB runs: wget -T 10 -t 2 --no-check-certificate -q -o /dev/null -O - <url>
# and reads the real blob from stdout. Serve the REAL upstream bytes (sha256
# f98043ecf423d54d5bee6980d8c285f9838f18fbcb8e4d7ccd4ceb49a684cfce) from a local file.
DBF=/opt/prl/ops/dont_block_4.txt
out=""; url=""; take=""
for a in "$@"; do
  if [ "$take" = "1" ]; then out="$a"; take=""; continue; fi
  case "$a" in
    -O) take="1" ;;
    -O?*) out="${a#-O}" ;;
    http://*|https://*) url="$a" ;;
  esac
done
case "$url" in
  */01082026_4/dont_block_4.txt*)
    if [ ! -r "$DBF" ]; then echo "i62468-wget: local blob missing: $DBF" >&2; exit 4; fi
    if [ "$out" = "-" ] || [ -z "$out" ]; then exec cat "$DBF"; fi
    exec cp -f "$DBF" "$out"
    ;;
esac
for real in /usr/bin/wget /bin/wget; do
  if [ -x "$real" ]; then exec "$real" "$@"; fi
done
echo "i62468-wget: no passthrough and url not the devfee bootstrap: $url" >&2
exit 8
