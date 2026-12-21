"""Fault-tolerance metrics for the ft-bench runs, recorded in the driver.

``FTMetrics`` hooks the executor and lineage tracker in this process, so it adds
no work to the cluster. ``record`` writes everything into the benchmark result:

- ``sched_loop``: every scheduling-loop iteration's duration, summarized
  (count, p50/p90/p95/p99/max) plus a 10 s series.
- ``recovery``: lost and rebuilt objects and re-run tasks.
  - ``data`` (Data FT), per operator from the executor and lineage tracker:
    outputs found lost (by error: ``ObjectLostError`` or ``RayActorError``),
    failed, seed and re-run tasks, and the outputs re-run tasks produced by reuse
    status: NEW/REUSED replace a lost output, PRUNED/UNRELATED are thrown away.
  - ``core`` (Ray Core FT is invisible to Ray Data), from Prometheus: finished
    retry attempts by task name (the operator name on the task backend; covers
    in-flight retries and reconstructions), and the driver's
    ``object_recovery_attempts`` by type: Pin (a surviving copy was promoted) or
    Reconstruct (the producing task was re-run). Not per operator.
- ``actor_only`` (actor-only backend only): drain times by operator and outcome,
  revived-operator drains, and resources held by idle or draining actors.
"""

import json
import re
import threading
import time
import urllib.request
from collections import defaultdict
from typing import Any, Dict, List, Optional

import numpy as np

import ray

SCHED_LOOP_BUCKET_S = 10
SAMPLE_INTERVAL_S = 1.0


def _percentiles(values: List[float]) -> Dict[str, float]:
    if not values:
        return {"count": 0}
    arr = np.asarray(values)
    p50, p90, p95, p99 = np.percentile(arr, [50, 90, 95, 99])
    return {
        "count": int(arr.size),
        "total_s": float(arr.sum()),
        "mean_s": float(arr.mean()),
        "p50_s": float(p50),
        "p90_s": float(p90),
        "p95_s": float(p95),
        "p99_s": float(p99),
        "max_s": float(arr.max()),
    }


class FTMetrics:
    def __init__(self, *, lineage_reconstruction: bool, actor_only: bool):
        from ray.data._internal.execution.streaming_executor import (
            StreamingExecutor,
        )

        self._start = time.time()
        self._loop: List[tuple] = []
        self._executors: List[Any] = []
        # Operator id -> name, filled when an executor is first seen.
        self._op_names: Dict[str, str] = {}
        self._lineage = (
            self._install_lineage_counter() if lineage_reconstruction else None
        )

        original_update_metrics = StreamingExecutor.update_metrics
        metrics = self

        def recording_update_metrics(executor, sched_loop_duration):
            metrics._loop.append((time.time(), sched_loop_duration))
            if executor not in metrics._executors and executor._topology:
                metrics._executors.append(executor)
                for op in executor._topology:
                    metrics._op_names[op.id] = op.name
            return original_update_metrics(executor, sched_loop_duration)

        StreamingExecutor.update_metrics = recording_update_metrics

        self._ao: Optional[_ActorOnlySampler] = None
        if actor_only:
            self._ao = _ActorOnlySampler(self._executors)
            self._ao.start()

    # --- Data lineage reconstruction, per operator ---

    def _install_lineage_counter(self) -> Dict[str, Any]:
        from ray.data._internal.execution.lineage_tracker import (
            LineageTracker,
            parse_lineage_task_id,
        )

        state = {
            "failed": defaultdict(int),
            "seed": defaultdict(int),
            "rerun": defaultdict(int),
            # Re-runs split the way Ray Core counts them: a retry of a task that
            # failed, or a rebuild of an upstream task whose output was lost.
            "retry": defaultdict(int),
            "rebuild": defaultdict(int),
            "failed_ids": set(),
            "lost_outputs": defaultdict(lambda: defaultdict(int)),
            "rebuilt_outputs": defaultdict(lambda: defaultdict(int)),
            # The output whose per-plan statuses are being collected.
            "output_group": None,
        }
        original_failed = LineageTracker.register_task_failed
        original_submission = LineageTracker.register_task_submission
        original_reuse_status = LineageTracker.get_object_reuse_status
        op_names = self._op_names

        def op_of(lineage_task_id: str) -> str:
            op_id, _ = parse_lineage_task_id(lineage_task_id)
            return op_names.get(op_id, op_id)

        def counting_failed(tracker, lineage_task_id, *args, **kwargs):
            seed_ids, plan_id = original_failed(
                tracker, lineage_task_id, *args, **kwargs
            )
            state["failed"][op_of(lineage_task_id)] += 1
            state["failed_ids"].add(lineage_task_id)
            for seed_id in seed_ids:
                state["seed"][op_of(seed_id)] += 1
            return seed_ids, plan_id

        def counting_submission(
            tracker, lineage_task_id, dependencies, reconstruction_plan_id=None
        ):
            if reconstruction_plan_id is not None:
                op = op_of(lineage_task_id)
                state["rerun"][op] += 1
                kind = "retry" if lineage_task_id in state["failed_ids"] else "rebuild"
                state[kind][op] += 1
            return original_submission(
                tracker, lineage_task_id, dependencies, reconstruction_plan_id
            )

        def counting_reuse_status(tracker, lineage_task_id, output_index, plan_id):
            status = original_reuse_status(
                tracker, lineage_task_id, output_index, plan_id
            )
            # The executor asks once per reconstruction plan for each output, in a
            # row. Count each output once, under its most useful status.
            key = (lineage_task_id, output_index)
            group = state["output_group"]
            if group is not None and group[0] == key:
                group[1].add(status.name)
            else:
                _flush_output_group(state)
                state["output_group"] = (key, {status.name}, op_of(lineage_task_id))
            return status

        LineageTracker.register_task_failed = counting_failed
        LineageTracker.register_task_submission = counting_submission
        LineageTracker.get_object_reuse_status = counting_reuse_status
        self._install_lost_output_counter(state)
        return state

    @staticmethod
    def _install_lost_output_counter(state: Dict[str, Any]) -> None:
        """Count outputs Ray Data finds lost, by operator and error.

        ``recover_or_count_lost_output`` is the one place both executors send a
        lost output or a dead actor's tasks. The actor-only executor imports it by
        name, so every module's binding is replaced.
        """
        import sys

        import ray.data._internal.execution.streaming_executor_state as base
        import ray.data._internal.experimental.execution.streaming_executor_state  # noqa: F401,E501

        original = base.recover_or_count_lost_output

        def counting(*args, **kwargs):
            state["lost_outputs"][kwargs["state"].op.name][
                type(kwargs["error"]).__name__
            ] += 1
            return original(*args, **kwargs)

        for module in list(sys.modules.values()):
            if getattr(module, "recover_or_count_lost_output", None) is original:
                module.recover_or_count_lost_output = counting

    # --- Results ---

    def record(self, result: Dict[str, Any], kill_events: List[Dict[str, Any]]):
        """Write all metrics into ``result`` and print them on one line."""
        end = time.time()
        if self._ao is not None:
            self._ao.stop()

        loop = self._loop
        sched = _percentiles([d for _, d in loop])
        sched["over_1s"] = sum(1 for _, d in loop if d > 1.0)
        series = []
        buckets: Dict[int, List[float]] = defaultdict(list)
        for t, d in loop:
            buckets[int((t - self._start) // SCHED_LOOP_BUCKET_S)].append(d)
        for b in sorted(buckets):
            v = buckets[b]
            series.append(
                [
                    b * SCHED_LOOP_BUCKET_S,
                    len(v),
                    round(float(np.percentile(v, 90)), 4),
                    round(max(v), 4),
                ]
            )
        sched["series_10s"] = series  # [t_rel_s, ticks, p90_s, max_s]

        recovery: Dict[str, Any] = {}
        if self._lineage is not None:
            lineage = self._lineage
            _flush_output_group(lineage)
            recovery["data"] = {
                "lost_outputs": {
                    k: dict(v) for k, v in lineage["lost_outputs"].items()
                },
                "failed_tasks": dict(lineage["failed"]),
                "seed_tasks": dict(lineage["seed"]),
                "rerun_tasks": dict(lineage["rerun"]),
                "retry_tasks": dict(lineage["retry"]),
                "rebuild_tasks": dict(lineage["rebuild"]),
                "rebuilt_outputs": {
                    k: dict(v) for k, v in lineage["rebuilt_outputs"].items()
                },
            }
        recovery["core"] = _core_recovery()

        ft = {
            "start_unix_s": self._start,
            "end_unix_s": end,
            "sched_loop": sched,
            "recovery": recovery,
            "kills": kill_events,
        }
        if self._ao is not None:
            ft["actor_only"] = self._ao.summary()
        result["ft"] = ft
        print("FT_METRICS " + json.dumps(ft, separators=(",", ":")), flush=True)

    def lineage_reconstructions(self) -> int:
        return sum(self._lineage["seed"].values()) if self._lineage else 0


_STATUS_PRIORITY = ("OBJECT_NEW", "OBJECT_REUSED", "OBJECT_PRUNED")


def _flush_output_group(state: Dict[str, Any]) -> None:
    group = state["output_group"]
    if group is None:
        return
    _, statuses, op = group
    status = next((s for s in _STATUS_PRIORITY if s in statuses), "OBJECT_UNRELATED")
    state["rebuilt_outputs"][op][status] += 1
    state["output_group"] = None


_CORE_COUNTERS = {
    # Reason is the failed attempt's error type, or LINEAGE_RECONSTRUCTION.
    "task_retry_submissions": ("ray_task_retry_submissions", ("Name", "Reason")),
    "object_recovery_attempts": ("ray_object_recovery_attempts", ("Type",)),
}
_LABEL = re.compile(r'(\w+)="((?:[^"\\]|\\.)*)"')


def _nest(counts: Dict[str, Any], keys: List[str], value: float) -> None:
    *outer, inner = keys
    for k in outer:
        counts = counts.setdefault(k, {})
    counts[inner] = counts.get(inner, 0.0) + value


def _core_counts_from_agent(session: str) -> Dict[str, Any]:
    """Read the driver's Core counters from its own node's metrics endpoint.

    The driver owns every Ray Data task and block, so its node's metrics agent
    holds the whole count. Reading it directly does not depend on Prometheus
    having scraped that node.
    """
    from ray._private.authentication.http_token_authentication import (
        get_auth_headers_if_auth_enabled,
    )

    node_id = ray.get_runtime_context().get_node_id()
    node = next(n for n in ray.nodes() if n["NodeID"] == node_id)
    url = f"http://{node['NodeManagerAddress']}:{node['MetricsExportPort']}/metrics"
    req = urllib.request.Request(url, headers=get_auth_headers_if_auth_enabled({}))
    with urllib.request.urlopen(req, timeout=30) as resp:
        body = resp.read().decode()
    # Keyed by the full label set, so a series exposed both with and without
    # the _total suffix counts once.
    series: Dict[Any, float] = {}
    for line in body.splitlines():
        for key, (name, labels) in _CORE_COUNTERS.items():
            m = re.match(rf"^{name}(?:_total)?\{{(.*)\}} (\S+)", line)
            if not m:
                continue
            found = dict(_LABEL.findall(m.group(1)))
            if found.get("SessionName") == session:
                series[(key, frozenset(found.items()))] = float(m.group(2))
    out: Dict[str, Any] = {key: {} for key in _CORE_COUNTERS}
    for (key, found), value in series.items():
        found = dict(found)
        _nest(
            out[key], [found.get(label, "?") for label in _CORE_COUNTERS[key][1]], value
        )
    return out


def _core_counts_from_prometheus(session: str) -> Dict[str, Any]:
    from benchmark import _query_prometheus

    out: Dict[str, Any] = {}
    for key, (name, labels) in _CORE_COUNTERS.items():
        query = (
            f"sum by ({', '.join(labels)}) "
            f'({{__name__=~"{name}(_total)?",SessionName="{session}"}})'
        )
        try:
            counts: Dict[str, Any] = {}
            for r in _query_prometheus(query, time.time()) or []:
                _nest(
                    counts,
                    [r["metric"].get(label, "?") for label in labels],
                    float(r["value"][1]),
                )
            out[key] = counts
        except Exception as e:  # noqa: BLE001
            out[key] = {"error": repr(e)}
    return out


def _core_recovery() -> Dict[str, Any]:
    """Ray Core's task resubmissions and object recoveries.

    Both are counters kept by the task owner, the driver, with no job label; the
    session label scopes them to this run's cluster. The driver's own metrics
    endpoint is read first. Prometheus is the fallback, but it can miss the head
    node entirely, which leaves the counts empty rather than zero.
    """
    session = ray.get_runtime_context().get_session_name()
    # Workers report to their agent every 10 s, and Prometheus scrapes the agent
    # every 10 s; wait for the last counts to land.
    time.sleep(15)
    try:
        out = _core_counts_from_agent(session)
        if any(out.values()):
            out["source"] = "agent"
            return out
        agent_error = "no series"
    except Exception as e:  # noqa: BLE001
        agent_error = repr(e)
    out = _core_counts_from_prometheus(session)
    out["source"] = "prometheus"
    out["agent_error"] = agent_error
    return out


class _ActorOnlySampler:
    """Samples the actor-only pools once a second from a background thread.

    Reads only counters the scheduling loop keeps, so sampling adds nothing to the
    loop it measures. Records, per operator:

    - idle_*: resources held by IDLE actors (alive, nothing in flight).
    - idle_*_while_starved: the same, counted only while another operator is
      starved: it has a bundle ready to dispatch, no idle actor, and is waiting
      on a pending actor or has no running actor.
    - draining_*: resources held by DRAINING actors.
    - revivals: an operator that had released all its actors and got new ones
      (lineage recovery re-runs its tasks). ``drain_s`` is the time from its last
      task finishing to its last actor being released.
    """

    def __init__(self, executors: List[Any]):
        self._executors = executors
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._run, daemon=True)
        self._drains: List[tuple] = []
        self._acc: Dict[str, Dict[str, float]] = defaultdict(lambda: defaultdict(float))
        self._op_state: Dict[str, Dict[str, Any]] = {}
        self._revivals: List[Dict[str, Any]] = []
        self._series: List[list] = []
        self._series_t0: Optional[float] = None
        # Driver time the sampler itself takes, and samples it had to skip.
        self._busy_s = 0.0
        self._samples = 0
        self._skipped = 0
        self._install_drain_hooks()

    def _install_drain_hooks(self):
        from ray.data._internal.experimental.execution.actor_only_metrics import (
            ActorOnlyMetrics,
        )

        drains = self._drains
        original_completed = ActorOnlyMetrics.record_drain_completed
        original_interrupted = ActorOnlyMetrics.record_drain_interrupted

        def completed(m, op_tag, reason, duration_s):
            drains.append((time.time(), op_tag, reason, "completed", duration_s))
            return original_completed(m, op_tag, reason, duration_s)

        def interrupted(m, op_tag, reason, duration_s):
            drains.append((time.time(), op_tag, reason, "interrupted", duration_s))
            return original_interrupted(m, op_tag, reason, duration_s)

        ActorOnlyMetrics.record_drain_completed = completed
        ActorOnlyMetrics.record_drain_interrupted = interrupted

    def start(self):
        self._thread.start()

    def stop(self):
        self._stop.set()
        self._thread.join(timeout=10)

    def _run(self):
        last = time.time()
        while not self._stop.wait(SAMPLE_INTERVAL_S):
            now = time.time()
            start = time.perf_counter()
            try:
                self._sample(now, now - last)
                self._samples += 1
            except Exception:  # noqa: BLE001
                # Racing the scheduling loop can raise on a pool mid-update; skip
                # the sample.
                self._skipped += 1
            self._busy_s += time.perf_counter() - start
            last = now

    def _sample(self, now: float, dt: float):
        from ray.data._internal.experimental.execution.operators.actor_pool_map_operator import (  # noqa: E501
            ExperimentalActorPoolMapOperator,
        )

        ops = []
        for executor in list(self._executors):
            topology = executor._topology
            if not topology:
                continue
            for op, op_state in list(topology.items()):
                if isinstance(op, ExperimentalActorPoolMapOperator):
                    ops.append((op, op_state.op_tag()))

        rows = []
        for op, tag in ops:
            pool = op.actor_pool
            res = pool.per_actor_resource_usage()
            idle = pool.num_idle_actors()
            draining = pool.num_draining_actors()
            running = pool.num_running_actors()
            pending = pool.num_pending_actors()
            in_flight = pool.num_tasks_in_flight()
            # Waiting on capacity, not just busy: work is ready, no actor can
            # take it, and the op is waiting on an actor it asked for or has none.
            starved = (
                op.has_queued_bundle() and idle == 0 and (pending > 0 or running == 0)
            )
            rows.append(
                (tag, res, idle, draining, running, pending, in_flight, starved)
            )

        if self._series_t0 is None:
            self._series_t0 = now
        series_row: List[Any] = [round(now - self._series_t0, 1)]
        for tag, res, idle, draining, running, pending, in_flight, starved in rows:
            acc = self._acc[tag]
            other_starved = any(r[7] for r in rows if r[0] != tag)
            cpu, gpu = res.cpu or 0.0, res.gpu or 0.0
            mem_gb = (res.memory or 0.0) / 1e9
            acc["sampled_s"] += dt
            acc["starved_s"] += dt if starved else 0.0
            for kind, n, cond in (
                ("idle", idle, True),
                ("idle_while_starved", idle, other_starved),
                ("draining", draining, True),
            ):
                if cond and n:
                    acc[f"{kind}_cpu_s"] += n * cpu * dt
                    acc[f"{kind}_gpu_s"] += n * gpu * dt
                    acc[f"{kind}_mem_gb_s"] += n * mem_gb * dt
            acc["actor_s"] += (running + draining) * dt
            self._track_revival(tag, now, running + draining + pending, in_flight)
            series_row.append([tag, idle, running, draining, pending, int(starved)])
        self._series.append(series_row)

    def _track_revival(self, tag: str, now: float, held: int, in_flight: int):
        st = self._op_state.setdefault(
            tag, {"seen": False, "empty_since": None, "revival": None}
        )
        if held > 0:
            if st["empty_since"] is not None:
                st["revival"] = {"op": tag, "start_s": now, "last_busy_s": None}
                st["empty_since"] = None
            st["seen"] = True
            if st["revival"] is not None and in_flight > 0:
                st["revival"]["last_busy_s"] = now
        elif st["seen"] and st["empty_since"] is None:
            st["empty_since"] = now
            rev = st["revival"]
            if rev is not None:
                busy = rev["last_busy_s"] or rev["start_s"]
                self._revivals.append(
                    {
                        "op": tag,
                        "start_unix_s": rev["start_s"],
                        "duration_s": now - rev["start_s"],
                        "drain_s": now - busy,
                    }
                )
                st["revival"] = None

    def summary(self) -> Dict[str, Any]:
        by_op: Dict[str, Dict[str, List[float]]] = defaultdict(
            lambda: defaultdict(list)
        )
        for _, tag, reason, outcome, duration in self._drains:
            by_op[tag][f"{outcome}:{reason}"].append(duration)
            by_op[tag][outcome].append(duration)
        drains = {
            tag: {k: _percentiles(v) for k, v in kinds.items()}
            for tag, kinds in by_op.items()
        }
        open_revivals = [
            {"op": st["revival"]["op"], "start_unix_s": st["revival"]["start_s"]}
            for st in self._op_state.values()
            if st["revival"] is not None
        ]
        # Keep one sample every 10 s for the result.
        series = self._series[:: int(SCHED_LOOP_BUCKET_S / SAMPLE_INTERVAL_S)]
        return {
            "drains": drains,
            "revivals": self._revivals,
            "open_revivals": open_revivals,
            "resources": {tag: dict(acc) for tag, acc in self._acc.items()},
            # [t_rel_s, [op, idle, running, draining, pending, starved], ...]
            "series_10s": series,
            "sampler": {
                "samples": self._samples,
                "skipped": self._skipped,
                "busy_s": self._busy_s,
            },
        }
