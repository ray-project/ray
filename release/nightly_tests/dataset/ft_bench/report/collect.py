"""Collect ft-bench release runs into one JSON file for the report card.

Usage:
    BUILDKITE_API_TOKEN=... python collect.py --builds 9677 9680 --out data.json \
        [--aws-profile NAME] [--cache DIR]

For every ``ft_bench_*`` job in the given rayturbo-release builds this downloads
``result.json`` and ``metrics.json.gz`` and, with ``--aws-profile``, the driver
py-spy profile from the profiling bucket. Each run is normalized so the two
backends report the same recovery metrics (see ``_matched_recovery``).
Later builds win when the same test ran more than once.
"""

import argparse
import gzip
import json
import os
import re
import subprocess
import sys
import urllib.error
import urllib.request
from collections import defaultdict
from typing import Any, Dict, List, Optional

BK = "https://api.buildkite.com/v2/organizations/anyscale/pipelines/rayturbo-release"
PROFILE_BUCKET = "anyscale-staging-data-cld-kvedzwag2qa8i5bjxuevf5i7"
# Benchmark() uploads under the script name; the jsonl test under its own prefix.
PROFILE_PREFIXES = ("main", "image-embedding-jsonl")
TEST_RE = re.compile(
    r"^ft_bench_(uris_proxy|uris_real|jsonl|imgcls)_cap(\d+)_"
    r"(actor_only_ftoff|actor_only|core|data)\b"
)
LR_REASON = "LINEAGE_RECONSTRUCTION"
# The scheduling loop runs on the executor's own thread.
LOOP_THREAD = "StreamingExecutor"
# Flame graph nodes below this share of the thread's samples are dropped.
FLAME_MIN_SHARE = 0.003
PYSPY_HZ = 100


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        return None


def _bk(path: str, raw: bool = False):
    req = urllib.request.Request(
        BK + path,
        headers={"Authorization": f"Bearer {os.environ['BUILDKITE_API_TOKEN']}"},
    )
    try:
        with urllib.request.build_opener(_NoRedirect).open(req) as resp:
            data = resp.read()
    except urllib.error.HTTPError as e:
        # Artifact downloads redirect to a signed S3 URL, which rejects the
        # Buildkite auth header, so follow it without the header.
        if e.code not in (301, 302, 303, 307):
            raise
        with urllib.request.urlopen(e.headers["Location"]) as resp:
            data = resp.read()
    return data if raw else json.loads(data)


def _cached(cache: str, name: str, fetch) -> bytes:
    path = os.path.join(cache, name)
    if not os.path.exists(path):
        data = fetch()
        with open(path, "wb") as f:
            f.write(data)
    with open(path, "rb") as f:
        return f.read()


def _artifacts(build: int, job_id: str, cache: str) -> Dict[str, bytes]:
    out = {}
    for art in _bk(f"/builds/{build}/jobs/{job_id}/artifacts"):
        name = os.path.basename(art["path"])
        if name in ("result.json", "metrics.json.gz"):
            url = f"/builds/{build}/jobs/{job_id}/artifacts/{art['id']}/download"
            out[name] = _cached(cache, f"{job_id}_{name}", lambda: _bk(url, raw=True))
    return out


def _ft_result(result: Dict[str, Any]) -> Dict[str, Any]:
    """The benchmark section holding ``ft`` (``main`` or ``batch-inference``)."""
    for section in (result.get("results") or {}).values():
        if isinstance(section, dict) and "ft" in section:
            return section
    return {}


def _op_of_task_name(name: str) -> str:
    """Op name from a Ray task name: the op itself, or ``MapWorker(op).method``."""
    m = re.match(r"^MapWorker\((.*)\)\.[A-Za-z_]+$", name)
    return m.group(1) if m else name


def _matched_recovery(
    arm: str, recovery: Dict[str, Any], killed: bool
) -> Dict[str, Any]:
    """Recovery metrics with one definition on both backends.

    - retries: task attempts that failed and were run again.
      Core: resubmissions with a failure reason. Data FT: re-runs of failed tasks.
    - rebuilds: upstream tasks re-run to rebuild a lost object.
      Core: resubmissions for LINEAGE_RECONSTRUCTION. Data FT: re-runs of tasks
      that had not failed.
    - objects_rebuilt: lost objects rebuilt and handed on.
      Core: ``object_recovery_attempts{Type=Reconstruct}`` (no op label).
      Data FT: re-run outputs marked OBJECT_REUSED.
    - pin_attempts: lost objects restored from a surviving copy (attempts); the
      same Core counter on both backends.
    - discarded: re-run outputs thrown away (Data FT only; Core keeps no count).
    - core_retries: every Ray Core resubmission, so Core-level actor task retries
      under the actor-only backend are visible too.
    """
    core = recovery.get("core") or {}
    data = recovery.get("data")
    by_op: Dict[str, Dict[str, float]] = defaultdict(lambda: defaultdict(float))
    core_retries: Dict[str, Dict[str, float]] = defaultdict(dict)
    subs = core.get("task_retry_submissions") or {}
    if "error" not in subs:
        for name, reasons in subs.items():
            if name.startswith("_"):
                # Benchmark helpers (profilers, monitors), not pipeline ops.
                continue
            op = _op_of_task_name(name)
            for reason, n in reasons.items():
                core_retries[op][reason] = core_retries[op].get(reason, 0) + n
    attempts = core.get("object_recovery_attempts") or {}
    out: Dict[str, Any] = {
        "pin_attempts": attempts.get("Pin", 0.0) if "error" not in attempts else None,
        "core_retries": core_retries,
        "core_query_ok": bool(subs) or "task_retry_submissions" in core,
    }
    if data is None:
        for op, reasons in core_retries.items():
            for reason, n in reasons.items():
                key = "rebuilds" if reason == LR_REASON else "retries"
                by_op[op][key] += n
        out["objects_rebuilt"] = attempts.get("Reconstruct", 0.0)
        out["objects_rebuilt_by_op"] = None
        out["discarded"] = None
        out["derived"] = False
    else:
        retry = data.get("retry_tasks")
        rebuild = data.get("rebuild_tasks")
        derived = retry is None
        if derived:
            # Runs before the split: a failed task is re-run once per failure.
            retry = data.get("failed_tasks", {})
            rebuild = {
                op: n - retry.get(op, 0)
                for op, n in data.get("rerun_tasks", {}).items()
            }
        for op, n in retry.items():
            by_op[op]["retries"] += n
        for op, n in rebuild.items():
            by_op[op]["rebuilds"] += n
        rebuilt = data.get("rebuilt_outputs", {})
        out["objects_rebuilt_by_op"] = {
            op: s.get("OBJECT_REUSED", 0) for op, s in rebuilt.items()
        }
        out["objects_rebuilt"] = sum(out["objects_rebuilt_by_op"].values())
        out["new_outputs"] = sum(s.get("OBJECT_NEW", 0) for s in rebuilt.values())
        out["discarded_by_op"] = {
            op: s.get("OBJECT_PRUNED", 0) + s.get("OBJECT_UNRELATED", 0)
            for op, s in rebuilt.items()
        }
        out["discarded"] = sum(out["discarded_by_op"].values())
        out["failure_causes"] = data.get("lost_outputs", {})
        out["plans"] = sum(data.get("seed_tasks", {}).values())
        out["plan_seeds"] = data.get("seed_tasks", {})
        out["derived"] = derived
    out["by_op"] = {op: dict(v) for op, v in by_op.items()}
    out["retries"] = sum(v.get("retries", 0) for v in by_op.values())
    out["rebuilds"] = sum(v.get("rebuilds", 0) for v in by_op.values())
    # A chaos run always has Core series (the node kills fail actor or task
    # attempts). None at all means the Prometheus query came back empty, so
    # the Core counts are unknown, not zero.
    out["core_missing"] = killed and not subs and not attempts
    if out["core_missing"]:
        out["pin_attempts"] = None
        out["core_retries"] = None
        if data is None:
            for key in ("retries", "rebuilds", "objects_rebuilt", "by_op"):
                out[key] = None
    return out


def _cluster_series(metrics_gz: Optional[bytes], t0: float) -> Dict[str, Any]:
    """Nodes, CPUs and CPU-weighted utilization over time, from Prometheus dumps."""
    if not metrics_gz:
        return {}
    m = json.loads(gzip.decompress(metrics_gz))
    cpus: Dict[int, float] = defaultdict(float)
    nodes: Dict[int, int] = defaultdict(int)
    busy: Dict[int, float] = defaultdict(float)
    util_by_node = {}
    for s in m.get("cpu_utilization") or []:
        series = util_by_node[s["metric"].get("NodeId")] = {}
        for t, v in s["values"]:
            series[int(t)] = float(v)
    for s in m.get("cpu_count") or []:
        if str(s["metric"].get("IsHeadNode")).lower() == "true":
            continue
        util = util_by_node.get(s["metric"].get("NodeId"), {})
        for t, v in s["values"]:
            t = int(t)
            cpus[t] += float(v)
            nodes[t] += 1
            busy[t] += float(v) * util.get(t, 0.0) / 100.0
    rows = [
        [
            round(t - t0, 1),
            nodes[t],
            cpus[t],
            round(busy[t] / cpus[t], 3) if cpus[t] else 0,
        ]
        for t in sorted(cpus)
    ]
    return {"rows": rows, "cols": ["t_s", "worker_nodes", "worker_cpus", "cpu_util"]}


def _short_frame(frame: Dict[str, Any]) -> str:
    path = frame.get("file") or ""
    for marker in ("site-packages/", "/python/", "/lib/python3"):
        if marker in path:
            path = path.split(marker, 1)[1]
            break
    line = frame.get("line")
    return f"{frame.get('name', '?')} ({path}{':' + str(line) if line else ''})"


def _is_loop_frame(frame: Dict[str, Any]) -> bool:
    return frame.get("name") == "run" and "streaming_executor.py" in (
        frame.get("file") or ""
    )


def _summarize_speedscope(doc: Dict[str, Any]) -> List[Dict[str, Any]]:
    """Per-thread top functions and a pruned flame graph tree.

    The scheduling loop is found by its frames, not its thread name: with
    --nonblocking, py-spy can file a busy thread's samples under another
    thread's name.
    """
    raw = doc["shared"]["frames"]
    frames = [_short_frame(f) for f in raw]
    loop_frames = {i for i, f in enumerate(raw) if _is_loop_frame(f)}
    buckets: Dict[str, List] = defaultdict(list)
    for prof in doc["profiles"]:
        samples = prof.get("samples") or []
        weights = prof.get("weights") or [1] * len(samples)
        scale = 1.0 if prof.get("unit") == "seconds" else 1.0 / PYSPY_HZ
        name = prof.get("name", "")
        for stack, w in zip(samples, weights):
            if not stack:
                continue
            key = LOOP_THREAD if loop_frames.intersection(stack) else name
            buckets[key].append((stack, w * scale))

    threads = []
    for name, rows in buckets.items():
        total = sum(w for _, w in rows)
        if not total:
            continue
        self_w: Dict[int, float] = defaultdict(float)
        incl_w: Dict[int, float] = defaultdict(float)
        root: Dict[str, Any] = {"n": "all", "v": 0.0, "c": {}}
        for stack, w in rows:
            self_w[stack[-1]] += w
            for f in set(stack):
                incl_w[f] += w
            node = root
            node["v"] += w
            for f in stack:
                node = node["c"].setdefault(f, {"n": frames[f], "v": 0.0, "c": {}})
                node["v"] += w

        def prune(node):
            kids = [
                prune(c)
                for c in node["c"].values()
                if c["v"] / total >= FLAME_MIN_SHARE
            ]
            kids.sort(key=lambda c: -c["v"])
            return {"n": node["n"], "v": round(node["v"] / total, 4), "c": kids}

        def top(weights_by_frame):
            items = sorted(weights_by_frame.items(), key=lambda kv: -kv[1])[:40]
            return [[frames[f], round(w / total, 4)] for f, w in items]

        is_loop = name == LOOP_THREAD
        threads.append(
            {
                "name": f"{LOOP_THREAD} (scheduling loop)" if is_loop else name,
                "is_loop": is_loop,
                "active_s": round(total, 2),
                "top_self": top(self_w),
                "top_total": top(incl_w),
                "flame": prune(root),
            }
        )
    threads.sort(key=lambda t: (not t["is_loop"], -t["active_s"]))
    return threads[:6]


def _pyspy_errors(log_path: str) -> Optional[Dict[str, int]]:
    """Samples and failed samples from py-spy's exit line."""
    try:
        with open(log_path, errors="replace") as f:
            m = re.search(r"Samples: (\d+) Errors: (\d+)", f.read())
    except OSError:
        return None
    return {"samples": int(m.group(1)), "errors": int(m.group(2))} if m else None


def _profile(prodjob: str, aws_profile: str, cache: str) -> Optional[Dict[str, Any]]:
    env = dict(os.environ, AWS_PROFILE=aws_profile)
    for prefix in PROFILE_PREFIXES:
        uri = f"s3://{PROFILE_BUCKET}/{prefix}/{prodjob}/"
        ls = subprocess.run(
            ["aws", "s3", "ls", uri], env=env, capture_output=True, text=True
        )
        names = [line.split()[-1] for line in ls.stdout.splitlines() if line.strip()]
        driver = [
            n for n in names if n.startswith("pyspy_driver") and n.endswith(".json")
        ]
        if not driver:
            continue
        name = driver[0]
        local = os.path.join(cache, f"{prodjob}_{name}")
        if not os.path.exists(local):
            subprocess.run(
                ["aws", "s3", "cp", uri + name, local],
                env=env,
                check=True,
                capture_output=True,
            )
        # Frame names can hold bytes that aren't UTF-8.
        with open(local, encoding="utf-8", errors="replace") as f:
            doc = json.load(f)
        out = {"uri": uri, "files": names, "threads": _summarize_speedscope(doc)}
        log = name.replace(".speedscope.json", ".log")
        if log in names:
            log_local = os.path.join(cache, f"{prodjob}_{log}")
            if not os.path.exists(log_local):
                subprocess.run(
                    ["aws", "s3", "cp", uri + log, log_local],
                    env=env,
                    capture_output=True,
                )
            out["pyspy"] = _pyspy_errors(log_local)
        return out
    return None


def _attempt(rec: Dict[str, Any]) -> Dict[str, Any]:
    return {
        k: rec.get(k)
        for k in ("state", "status", "bk_url", "anyscale_url", "pipeline_s")
    }


def _run_record(
    build: int, job: Dict[str, Any], arts: Dict[str, bytes]
) -> Dict[str, Any]:
    test, cap, arm = TEST_RE.match(job["name"]).groups()
    rec: Dict[str, Any] = {
        "build": build,
        "test": test,
        "cap": int(cap),
        "arm": arm,
        "state": job["state"],
        "retried": bool(job.get("retried")),
        "bk_url": job["web_url"],
    }
    if "result.json" not in arts:
        return rec
    result = json.loads(arts["result.json"])
    section = _ft_result(result)
    ft = section.get("ft") or {}
    rec.update(
        status=result.get("status"),
        anyscale_url=result.get("job_url"),
        prodjob=result.get("job_id"),
        pipeline_s=section.get("pipeline_s"),
        time_s=section.get("time"),
        nodes_killed=section.get("nodes_killed"),
    )
    if not ft:
        return rec
    t0 = ft["start_unix_s"]
    sched = dict(ft["sched_loop"])
    rec["sched"] = sched
    rec["kills"] = [round(k["t"] - t0, 1) for k in ft.get("kills") or []]
    rec["recovery"] = _matched_recovery(
        arm, ft.get("recovery") or {}, bool(rec["kills"])
    )
    rec["ao"] = ft.get("actor_only")
    rec["cluster"] = _cluster_series(arts.get("metrics.json.gz"), t0)
    return rec


def main(argv=None) -> int:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--builds", type=int, nargs="+", help="Builds of a single trial.")
    p.add_argument(
        "--trial",
        action="append",
        default=[],
        help=(
            "Comma-separated builds that make up one trial, e.g. a full build and "
            "its rerun; repeat for each trial. Within a trial a later build "
            "replaces an earlier one; trials are kept side by side."
        ),
    )
    p.add_argument("--out", required=True)
    p.add_argument("--aws-profile", help="Read driver py-spy profiles from S3.")
    p.add_argument("--cache", default=os.path.expanduser("~/.cache/ft_bench_report"))
    p.add_argument(
        "--note",
        action="append",
        default=[],
        help="A caveat to print on the Runs tab; repeatable.",
    )
    p.add_argument("--banner", help="A line shown above the title, e.g. for a preview.")
    args = p.parse_args(argv)
    trials = [[int(b) for b in t.split(",")] for t in args.trial]
    if args.builds:
        trials.append(args.builds)
    if not trials:
        p.error("give --builds or --trial")
    os.makedirs(args.cache, exist_ok=True)

    runs: Dict[tuple, Dict[str, Any]] = {}
    builds = []
    for trial, build in ((i + 1, b) for i, group in enumerate(trials) for b in group):
        b = _bk(f"/builds/{build}?include_retried_jobs=true")
        builds.append(
            {
                "number": build,
                "url": b["web_url"],
                "commit": b["commit"][:10],
                "created_at": b["created_at"],
                "state": b["state"],
                "trial": trial,
            }
        )
        for job in b["jobs"]:
            name = job.get("name") or ""
            if job.get("type") != "script" or not TEST_RE.match(name):
                continue
            if job["state"] not in ("passed", "failed", "timed_out"):
                continue
            arts = _artifacts(build, job["id"], args.cache)
            rec = _run_record(build, job, arts)
            if args.aws_profile and rec.get("prodjob"):
                try:
                    rec["profile"] = _profile(
                        rec["prodjob"], args.aws_profile, args.cache
                    )
                except Exception as e:  # noqa: BLE001
                    rec["profile"] = {"error": repr(e)[:300]}
            rec["trial"] = trial
            key = (trial, rec["test"], rec["cap"], rec["arm"])
            # A later build replaces an earlier one. Within a build the result is
            # the first attempt that produced metrics; every other attempt is
            # listed beside it, so a failure is never hidden by its retry.
            prev = runs.get(key)
            if prev is not None and prev["build"] == build:
                if prev.get("sched") is None and rec.get("sched") is not None:
                    rec["other_attempts"] = prev.pop("other_attempts", []) + [
                        _attempt(prev)
                    ]
                    runs[key] = rec
                else:
                    prev.setdefault("other_attempts", []).append(_attempt(rec))
            else:
                runs[key] = rec
            print(
                f"{build} {name.split()[0]} {rec.get('state')} "
                f"pipeline_s={rec.get('pipeline_s')}",
                file=sys.stderr,
            )

    with open(args.out, "w") as f:
        json.dump(
            {
                "builds": builds,
                "runs": list(runs.values()),
                "notes": args.note,
                "banner": args.banner,
            },
            f,
            separators=(",", ":"),
        )
    print(f"wrote {len(runs)} runs to {args.out}", file=sys.stderr)
    return 0


if __name__ == "__main__":
    sys.exit(main())
