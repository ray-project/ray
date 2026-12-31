# coding: utf-8
import copy
import os
import random
import sys
import time
from collections import Counter, defaultdict
from dataclasses import dataclass
from typing import Dict, Iterable, List, Optional, Sequence
from unittest import mock
from unittest.mock import MagicMock

import pytest

from ray._common.utils import binary_to_hex
from ray.autoscaler._private.kuberay.autoscaling_config import (
    _derive_autoscaling_config_from_ray_cr,
)
from ray.autoscaler.v2.instance_manager.cloud_providers.kuberay.cloud_provider import (
    KUBERAY_LABEL_KEY_REPLICA_NAME,
    KubeRayProvider,
)
from ray.autoscaler.v2.instance_manager.common import InstanceUtil
from ray.autoscaler.v2.instance_manager.config import (
    AutoscalingConfig,
    InstanceReconcileConfig,
    NodeTypeConfig,
    Provider,
    WorkerReplicaConfig,
)
from ray.autoscaler.v2.instance_manager.instance_manager import (
    InstanceManager,
    InstanceUpdatedSubscriber,
)
from ray.autoscaler.v2.instance_manager.instance_storage import InstanceStorage
from ray.autoscaler.v2.instance_manager.node_provider import (
    CloudInstance,
    LaunchNodeError,
    ReconcileStepContext,
    TerminateNodeError,
)
from ray.autoscaler.v2.instance_manager.reconciler import Reconciler
from ray.autoscaler.v2.instance_manager.replica_view import (
    BOOTING_INSTANCE_STATUSES,
    DRAINING_INSTANCE_STATUSES,
    TEARDOWN_INSTANCE_STATUSES,
    TERMINAL_INSTANCE_STATUSES,
    UNALLOCATED_INSTANCE_STATUSES,
    MultiHostReplicaView,
    get_replica_key,
    get_worker_replica_id,
)
from ray.autoscaler.v2.instance_manager.storage import InMemoryStorage
from ray.autoscaler.v2.instance_manager.subscribers.cloud_instance_updater import (
    CloudInstanceUpdater,
)
from ray.autoscaler.v2.instance_manager.subscribers.cloud_resource_monitor import (
    CloudResourceMonitor,
)
from ray.autoscaler.v2.instance_manager.subscribers.ray_stopper import RayStopError
from ray.autoscaler.v2.scheduler import (
    ResourceDemandScheduler,
    SchedulingReply,
    SchedulingRequest,
)
from ray.autoscaler.v2.tests.test_node_provider import MockKubernetesHttpApiClient
from ray.autoscaler.v2.tests.test_reconciler import (
    MockAutoscalingConfig,
    MockScheduler,
    s_to_ns,
)
from ray.autoscaler.v2.tests.util import MockSubscriber, create_instance
from ray.autoscaler.v2.utils import ResourceRequestUtil
from ray.core.generated.autoscaler_pb2 import (
    ClusterResourceConstraint,
    ClusterResourceState,
    GangResourceRequest,
    NodeState,
    NodeStatus,
    ResourceRequestByCount,
)
from ray.core.generated.common_pb2 import LabelSelectorOperator, PlacementStrategy
from ray.core.generated.instance_manager_pb2 import (
    Instance,
    InstanceUpdateEvent,
    LaunchRequest,
    NodeKind,
    TerminationRequest,
)
from ray.tests.kuberay.test_autoscaling_config import get_basic_ray_cr
from ray.util.debug import reset_log_once

# Short status aliases keep compact test fixtures under the 88-char line limit.
S_QUEUED = Instance.QUEUED
S_REQ = Instance.REQUESTED
S_ALLOC = Instance.ALLOCATED
S_INST = Instance.RAY_INSTALLING
S_RUN = Instance.RAY_RUNNING
S_STOP_REQ = Instance.RAY_STOP_REQUESTED
S_STOPPING = Instance.RAY_STOPPING
S_STOPPED = Instance.RAY_STOPPED
S_TERMING = Instance.TERMINATING
S_TERM = Instance.TERMINATED
S_ALLOC_FAIL = Instance.ALLOCATION_FAILED
S_ALLOC_TO = Instance.ALLOCATION_TIMEOUT


def _nid(tag: str, pad: bytes = b"0") -> bytes:
    return tag.encode().ljust(28, pad)


def _nid_hex(tag: str, pad: bytes = b"0") -> str:
    return binary_to_hex(_nid(tag, pad))


def _idx(n_or_range) -> Iterable[int]:
    return range(n_or_range) if isinstance(n_or_range, int) else n_or_range


def _inst(
    iid: str,
    status: int,
    nt: str = "tpu",
    *,
    cid: str = "",
    nid: str = "",
    lid: str = "",
    kind: int = NodeKind.WORKER,
    times=None,
    cfg_hash: str = "",
) -> Instance:
    inst = create_instance(
        iid,
        status=status,
        instance_type=nt,
        cloud_instance_id=cid,
        ray_node_id=nid,
        launch_request_id=lid,
        node_kind=kind,
        status_times=times,
    )
    if cfg_hash:
        inst.launch_config_hash = cfg_hash
    return inst


def _head(iid="head", nt="head", cid="c-head", nid="", times=None) -> Instance:
    return _inst(iid, S_RUN, nt, cid=cid, nid=nid, kind=NodeKind.HEAD, times=times)


def _req(iid, lid="", nt="tpu", ts=None) -> Instance:
    times = [(S_REQ, ts)] if ts is not None else None
    return _inst(iid, S_REQ, nt, lid=lid, times=times)


def _reqs(prefix, n, lid="", nt="tpu", ts=None, step=1) -> List[Instance]:
    return [
        _req(f"{prefix}{i}", lid, nt, None if ts is None else ts + i * step)
        for i in _idx(n)
    ]


def _run(iid, cid="", nid="", lid="", nt="tpu", cfg_hash="", times=None) -> Instance:
    return _inst(
        iid, S_RUN, nt, cid=cid, nid=nid, lid=lid, cfg_hash=cfg_hash, times=times
    )


def _runs(prefix, n, cid="", nid="", lid="", nt="tpu", cfg_hash="") -> List[Instance]:
    return [
        _run(
            f"{prefix}{i}",
            f"{cid}{i}" if cid else "",
            f"{nid}{i}" if nid else "",
            lid,
            nt,
            cfg_hash,
        )
        for i in _idx(n)
    ]


def _alloc_i(iid, cid="", lid="", nt="tpu", times=None) -> Instance:
    return _inst(iid, S_ALLOC, nt, cid=cid, lid=lid, times=times)


def _term_i(iid, cid="", lid="", nt="tpu", times=None) -> Instance:
    return _inst(iid, S_TERM, nt, cid=cid, lid=lid, times=times)


def _stop_i(iid, cid="", lid="", nt="tpu", times=None) -> Instance:
    return _inst(iid, S_STOPPED, nt, cid=cid, lid=lid, times=times)


def _stopped_times(now_ns: int, *, solicited: bool = True, via_stopping: bool = False):
    hist = [(S_RUN, now_ns - 4)]
    if solicited:
        hist.append((S_STOP_REQ, now_ns - 3))
    if via_stopping:
        hist.append((S_STOPPING, now_ns - 2))
    hist.append((S_STOPPED, now_ns - 1))
    return hist


def _nt_cfg(
    name: str,
    max_w: int,
    rep_size: Optional[int] = None,
    *,
    min_w: int = 0,
    res: Optional[dict] = None,
    cfg_hash: str = "",
    idle_s: Optional[float] = None,
) -> NodeTypeConfig:
    kw = dict(
        name=name,
        resources={"CPU": 4} if res is None else res,
        min_worker_nodes=min_w,
        max_worker_nodes=max_w,
        replica_config=(
            WorkerReplicaConfig(workers_per_replica=rep_size)
            if rep_size is not None
            else None
        ),
    )
    if cfg_hash:
        kw["launch_config_hash"] = cfg_hash
    if idle_s is not None:
        kw["idle_timeout_s"] = idle_s
    return NodeTypeConfig(**kw)


def _mk_cfg(nt_cfgs: Dict[str, NodeTypeConfig], **extra) -> MockAutoscalingConfig:
    return MockAutoscalingConfig(configs={"node_type_configs": nt_cfgs, **extra})


def _cloud(cid, nt="tpu", rep=None, *, kind=NodeKind.WORKER) -> CloudInstance:
    return CloudInstance(cid, nt, kind, True, replica_id=rep)


def _clouds(entries: Sequence[tuple], *, head: Optional[tuple] = None):
    out = {}
    if head is not None:
        out[head[0]] = _cloud(head[0], head[1], kind=NodeKind.HEAD)
    for entry in entries:
        if len(entry) == 2:
            out[entry[0]] = _cloud(entry[0], "tpu", entry[1])
        else:
            out[entry[0]] = _cloud(entry[0], entry[1], entry[2])
    return out


def _node(
    node_id,
    cid: str = "",
    nt: str = "tpu",
    status: int = NodeStatus.RUNNING,
    *,
    res: Optional[dict] = None,
    avail: Optional[dict] = None,
    idle_ms: int = 0,
    labels: Optional[dict] = None,
) -> NodeState:
    nid_b = _nid(node_id) if isinstance(node_id, str) else node_id
    kw = dict(node_id=nid_b, status=status)
    if cid:
        kw["instance_id"] = cid
    if nt:
        kw["ray_node_type_name"] = nt
    if res is not None:
        kw["total_resources"] = res
    if avail is not None:
        kw["available_resources"] = avail
    if idle_ms:
        kw["idle_duration_ms"] = idle_ms
    if labels is not None:
        kw["labels"] = labels
    return NodeState(**kw)


def _crs(*nodes, pending=(), gangs=()) -> ClusterResourceState:
    return ClusterResourceState(
        node_states=list(nodes),
        pending_resource_requests=list(pending),
        pending_gang_resource_requests=list(gangs),
    )


def _pending(resources: dict, count: int) -> ResourceRequestByCount:
    return ResourceRequestByCount(
        request=ResourceRequestUtil.make(resources), count=count
    )


def _treq(iid, nt="tpu", status=S_RUN, *, nid="", cause=TerminationRequest.Cause.IDLE):
    kw = dict(
        id=f"t-{iid}",
        instance_id=iid,
        instance_type=nt,
        instance_status=status,
        cause=cause,
    )
    if nid:
        kw["ray_node_id"] = nid
    return TerminationRequest(**kw)


def _lreq(nt="tpu", count=4, lid="l-1", ts=0) -> LaunchRequest:
    kw = dict(id=lid, instance_type=nt, count=count)
    if ts:
        kw["request_ts_ms"] = ts
    return LaunchRequest(**kw)


def _lerr(rid: str, nt: str, count: int, ts: int = 1, details: str = "quota"):
    return LaunchNodeError(
        request_id=rid, node_type=nt, count=count, timestamp_ns=ts, details=details
    )


def _wg(name, replicas=0, *, min_r=0, max_r=4, hosts=None, wtd=None) -> dict:
    spec = {
        "groupName": name,
        "replicas": replicas,
        "minReplicas": min_r,
        "maxReplicas": max_r,
        "template": {"spec": {"containers": [{}]}},
    }
    if hosts is not None:
        spec["numOfHosts"] = hosts
    if wtd is not None:
        spec["scaleStrategy"] = {"workersToDelete": list(wtd)}
    return spec


def _pod(name, group, rep=None, kind="worker", deleting=False, phase=None) -> dict:
    labels = {
        "ray.io/cluster": "test",
        "ray.io/node-type": kind,
        "ray.io/group": group,
    }
    if rep is not None:
        labels[KUBERAY_LABEL_KEY_REPLICA_NAME] = rep
    meta = {"name": name, "labels": labels}
    if deleting:
        meta["deletionTimestamp"] = "2026-01-01T00:00:00Z"
    status = {
        "containerStatuses": [
            {"state": {"terminated": {}} if phase == "Failed" else {"running": {}}}
        ]
    }
    if phase is not None:
        status["phase"] = phase
    return {
        "metadata": meta,
        "status": status,
    }


def _scale(
    im, cfg, cloud, *, sched=None, to_launch=None, to_term=None, rs=None, logger=None
):
    if sched is None:
        sched = MockScheduler(to_launch=to_launch, to_terminate=to_term)
    kw = dict(
        autoscaling_state=MagicMock(),
        instance_manager=im,
        cloud_resource_monitor=CloudResourceMonitor(),
        ray_state=rs or ClusterResourceState(),
        scheduler=sched,
        autoscaling_config=cfg,
        cloud_provider=MagicMock(),
        non_terminated_cloud_instances=cloud,
    )
    if logger is not None:
        kw["_logger"] = logger
    return Reconciler._scale_cluster(**kw)


def _expire_rows(store, instances, status, expired_ns):
    _, ver = store.get_instances()
    ok, _ = store.batch_upsert_instances(
        updates=[
            _inst(
                i.instance_id,
                status,
                i.instance_type,
                cid=i.cloud_instance_id,
                lid=i.launch_request_id,
                nid=i.node_id,
                times=[(status, expired_ns)],
            )
            for i in instances
        ],
        expected_storage_version=ver,
    )
    assert ok


def _status_counts(store: InstanceStorage, nt: Optional[str] = None) -> Counter:
    insts, _ = store.get_instances()
    return Counter(
        Instance.InstanceStatus.Name(i.status)
        for i in insts.values()
        if nt is None or i.instance_type == nt
    )


def _count(store: InstanceStorage, status: int, nt: Optional[str] = None) -> int:
    insts, _ = store.get_instances()
    return sum(
        i.status == status and (nt is None or i.instance_type == nt)
        for i in insts.values()
    )


@dataclass
class _ReconcileEnv:
    cfg: MockAutoscalingConfig
    store: InstanceStorage
    sub: MockSubscriber
    im: InstanceManager

    def scale(
        self,
        cloud,
        *,
        cfg=None,
        sched=None,
        to_launch=None,
        to_term=None,
        rs=None,
        log=None,
    ):
        return _scale(
            self.im,
            cfg or self.cfg,
            cloud,
            sched=sched,
            to_launch=to_launch,
            to_term=to_term,
            rs=rs,
            logger=log,
        )

    def alloc(self, cloud, errors=(), *, cfg=None):
        return Reconciler._handle_cloud_instance_allocation(
            self.im, cloud, list(errors), autoscaling_config=cfg or self.cfg
        )

    def terminate(self, cloud, *, cfg=None, rep_sizes=None):
        kw = dict(
            autoscaling_config=cfg or self.cfg, non_terminated_cloud_instances=cloud
        )
        if rep_sizes is not None:
            kw["replica_sizes"] = rep_sizes
        return Reconciler._terminate_instances(self.im, **kw)

    def set_status(self, mapping: Dict[str, int]):
        _, ver = self.store.get_instances()
        Reconciler._update_instance_manager(
            self.im,
            ver,
            {
                iid: InstanceUpdateEvent(instance_id=iid, new_instance_status=st)
                for iid, st in mapping.items()
            },
        )

    def add(self, instances):
        TestReconcilerMultiHost._add_instances(self.store, instances)

    def insts(self):
        return self.store.get_instances()[0]

    def events(self):
        return sorted((e.instance_id, e.new_instance_status) for e in self.sub.events)

    def clear(self):
        self.sub.clear()


class _StatefulK8sClient(MockKubernetesHttpApiClient):
    def __init__(self, pod_list, ray_cluster):
        super().__init__(pod_list, ray_cluster)
        self.get_calls = 0
        self.patch_calls = []

    def get(self, path: str):
        self.get_calls += 1
        return super().get(path)

    def patch(self, path: str, patches, content_type="application/json-patch+json"):
        self.patch_calls.append(list(patches))
        cur_rv = (self._ray_cluster.get("metadata") or {}).get("resourceVersion")
        for op in patches:
            if op.get("op") == "test" and op.get("path") == "/metadata/resourceVersion":
                if op.get("value") != cur_rv:
                    raise RuntimeError(
                        f"422 Unprocessable Entity: resourceVersion mismatch "
                        f"{op.get('value')!r} != {cur_rv!r}"
                    )
                continue
            parts = op["path"].split("/")
            self._ray_cluster["spec"]["workerGroupSpecs"][int(parts[3])][parts[4]] = op[
                "value"
            ]
        if cur_rv is not None and str(cur_rv).isdigit():
            self._ray_cluster["metadata"]["resourceVersion"] = str(int(cur_rv) + 1)
        return self._ray_cluster


class _OperatorSimClient(MockKubernetesHttpApiClient):
    """Realistic fake KubeRay operator for seeded multi-tick convergence tests."""

    def __init__(self, cr, labeled: bool):
        self.rv, self.seq, self.rep_seq = 10, 0, 0
        self.pods, self.inject_err, self.labeled = {}, False, labeled
        super().__init__({"metadata": {"resourceVersion": "10"}, "items": []}, cr)

    def get(self, path: str):
        if self.inject_err:
            self.inject_err = False
            raise RuntimeError("simulated transient apiserver error")
        if "rayclusters" in path:
            return copy.deepcopy(self._ray_cluster)
        if "pods" in path:
            items = [_pod("head-0", "headgroup", kind="head")]
            for name, info in sorted(self.pods.items()):
                items.append(_pod(name, "tpu", info["rep"], deleting=info["del"] > 0))
            return {"metadata": {"resourceVersion": str(self.rv)}, "items": items}
        raise NotImplementedError(path)

    def patch(self, path: str, patches, content_type="application/json-patch+json"):
        cur_rv = (self._ray_cluster.get("metadata") or {}).get("resourceVersion")
        for op in patches:
            if op.get("op") == "test" and op.get("path") == "/metadata/resourceVersion":
                if op.get("value") != cur_rv:
                    raise RuntimeError(
                        f"422 Unprocessable Entity: resourceVersion mismatch "
                        f"{op.get('value')!r} != {cur_rv!r}"
                    )
                continue
            parts = op["path"].split("/")
            self._ray_cluster["spec"]["workerGroupSpecs"][int(parts[3])][
                parts[4]
            ] = copy.deepcopy(op["value"])
        self.rv += 1
        if cur_rv is not None and str(cur_rv).isdigit():
            self._ray_cluster["metadata"]["resourceVersion"] = str(int(cur_rv) + 1)
        return copy.deepcopy(self._ray_cluster)

    def step_operator(self):
        for name in [n for n, info in self.pods.items() if info["del"] == 1]:
            self.pods.pop(name, None)
            self.rv += 1
        for info in self.pods.values():
            if info["del"] > 1:
                info["del"] -= 1
        wg = self._ray_cluster["spec"]["workerGroupSpecs"][0]
        hosts, replicas = wg["numOfHosts"], wg["replicas"]
        wtd = set(wg.get("scaleStrategy", {}).get("workersToDelete", []))
        if not self.labeled:
            for name in list(self.pods):
                if name in wtd and self.pods[name]["del"] == 0:
                    self.pods[name]["del"] = 2
                    self.rv += 1
            counted = [n for n in self.pods if n not in wtd]
            for _ in range(max(0, replicas * hosts - len(counted))):
                self.seq += 1
                self.pods[f"u-{self.seq}"] = {"rep": None, "del": 0}
                self.rv += 1
            return
        by_rep = defaultdict(list)
        for name, info in self.pods.items():
            if info["rep"]:
                by_rep[info["rep"]].append(name)
        for names in list(by_rep.values()):
            if len(names) < hosts:
                for name in names:
                    if self.pods[name]["del"] == 0:
                        self.pods[name]["del"] = 1
                        self.rv += 1
                return
        del_reps = set()
        for rep, names in list(by_rep.items()):
            if any(name in wtd for name in names):
                del_reps.add(rep)
                for name in names:
                    if self.pods[name]["del"] == 0:
                        self.pods[name]["del"] = 2
                        self.rv += 1
        for _ in range(replicas - (len(by_rep) - len(del_reps))):
            rname = f"rep-{self.rep_seq}"
            self.rep_seq += 1
            for _ in range(hosts):
                self.seq += 1
                self.pods[f"p-{self.seq}"] = {"rep": rname, "del": 0}
                self.rv += 1


class _DrainSub(InstanceUpdatedSubscriber):
    def __init__(self):
        self.ids = []

    def notify(self, events):
        self.ids.extend(
            ev.instance_id for ev in events if ev.new_instance_status == S_STOP_REQ
        )


@dataclass
class _KubeRayE2EEnv:
    cr: dict
    pods: dict
    client: _StatefulK8sClient
    provider: KubeRayProvider
    cfg: MockAutoscalingConfig
    store: InstanceStorage
    im: InstanceManager
    head_state: ClusterResourceState

    def wg(self, idx: int = 0) -> dict:
        return self.cr["spec"]["workerGroupSpecs"][idx]

    def insts(self):
        return self.store.get_instances()[0]

    def by_status(self, status: int, nt: Optional[str] = None):
        return [
            i
            for i in self.insts().values()
            if i.status == status and (nt is None or i.instance_type == nt)
        ]

    def rs(self, *nodes, pending=()) -> ClusterResourceState:
        return _crs(self.head_state.node_states[0], *nodes, pending=pending)

    def expire_reqs(self, rows, offset_s: int = 60):
        timeout_s = self.cfg.get_instance_reconcile_config().request_status_timeout_s
        _expire_rows(
            self.store, rows, S_REQ, time.time_ns() - (timeout_s + offset_s) * s_to_ns
        )

    @staticmethod
    def pod(name, group, rep=None, kind="worker", deleting=False, phase=None):
        return _pod(name, group, rep=rep, kind=kind, deleting=deleting, phase=phase)

    def add_pods(self, *items, rv: Optional[str] = None):
        self.pods["items"].extend(items)
        if rv is not None:
            self.pods["metadata"]["resourceVersion"] = rv

    def rm_pods(self, predicate, *, add=(), rv: Optional[str] = None):
        self.pods["items"] = [
            p for p in self.pods["items"] if not predicate(p["metadata"]["name"])
        ] + list(add)
        if rv is not None:
            self.pods["metadata"]["resourceVersion"] = rv

    def tick(
        self,
        *,
        sched=None,
        to_launch=None,
        to_term=None,
        rs=None,
        cloud=None,
        metrics=None,
        log=None,
    ):
        if sched is None and (to_launch is not None or to_term is not None):
            sched = MockScheduler(to_launch=to_launch, to_terminate=to_term)
        return TestReconcilerMultiHost.run_tick(
            self.im,
            self.cfg,
            scheduler=sched,
            cloud_provider=self.provider,
            ray_state=self.head_state if rs is None else rs,
            cloud_instances=cloud,
            metrics_reporter=metrics,
            _logger=log,
        )

    def fresh_autoscaler(self, tag: str, extra_subs=(), head_ts_ns=None):
        prov = KubeRayProvider(
            cluster_name="test",
            provider_config={"namespace": "default", "head_node_type": "headgroup"},
            gcs_client=MagicMock(),
            k8s_api_client=self.client,
        )
        store = InstanceStorage(cluster_id=tag, storage=InMemoryStorage())
        times = [(S_RUN, head_ts_ns)] if head_ts_ns is not None else None
        h_inst = _head("head-inst", "headgroup", "head-0", (b"h" * 28).hex(), times)
        store.batch_upsert_instances(updates=[h_inst], expected_storage_version=0)
        subs = [CloudInstanceUpdater(prov), *extra_subs]
        return (
            prov,
            store,
            InstanceManager(store, instance_status_update_subscribers=subs),
        )


_GKE_TPU_ACCEL = "cloud.google.com/gke-tpu-accelerator"
_GKE_TPU_TOPO = "cloud.google.com/gke-tpu-topology"
_TPU_SLICE_LABEL = "ray.io/tpu-slice-name"
_TPU_WORKER_ID_LABEL = "ray.io/tpu-worker-id"
_V6E_16_HEAD = "TPU-v6e-16-head"
_TPU_4CHIP_LIMITS = {"cpu": "8", "memory": "16Gi", "google.com/tpu": "4"}
_CR_WORKER_TYPES = ("v6e-16", "tpu7x-ds", "v6e-4", "gpu-lws")


class _SpyScheduler(ResourceDemandScheduler):
    def __init__(self, *, delegate: bool = True):
        super().__init__()
        self._delegate = delegate
        self.seen_requests: List[SchedulingRequest] = []

    def schedule(self, request: SchedulingRequest) -> SchedulingReply:
        self.seen_requests.append(request)
        return super().schedule(request) if self._delegate else SchedulingReply()


def _noop_provider() -> MagicMock:
    provider = MagicMock()
    provider.poll_errors.return_value = []
    provider.get_node_types_with_pending_deletes.return_value = set()
    return provider


def _cr_worker_group(
    base: dict,
    name: str,
    hosts: int,
    max_replicas: int,
    resources: dict,
    selector: Optional[dict] = None,
    annotations: Optional[dict] = None,
) -> dict:
    wg = copy.deepcopy(base)
    wg.update(
        groupName=name,
        replicas=0,
        minReplicas=0,
        maxReplicas=max_replicas,
        numOfHosts=hosts,
        rayStartParams={},
    )
    wg["template"].setdefault("metadata", {})["annotations"] = annotations or {}
    wg["template"]["spec"]["nodeSelector"] = selector or {}
    wg["template"]["spec"]["containers"][0]["resources"] = {
        "limits": resources,
        "requests": resources,
    }
    return wg


def _derive_multihost_cr_config():
    from ray.autoscaler._private.kuberay.autoscaling_config import (
        _derive_autoscaling_config_from_ray_cr,
    )

    ray_cr = get_basic_ray_cr()
    ray_cr["metadata"]["namespace"] = "default"
    ray_cr["spec"]["headGroupSpec"]["rayStartParams"] = {"num-cpus": "0"}
    base = ray_cr["spec"]["workerGroupSpecs"][0]
    group_specs = [
        (
            "v6e-16",
            4,
            3,
            _TPU_4CHIP_LIMITS,
            {_GKE_TPU_ACCEL: "tpu-v6e-slice", _GKE_TPU_TOPO: "4x4"},
            None,
        ),
        (
            "tpu7x-ds",
            2,
            2,
            _TPU_4CHIP_LIMITS,
            {_GKE_TPU_ACCEL: "tpu7x"},
            {"cloud.google.com/gke-tpu-slice-topology": "2x2x2"},
        ),
        (
            "v6e-4",
            1,
            2,
            {"cpu": "4", "memory": "8Gi", "google.com/tpu": "4"},
            {_GKE_TPU_ACCEL: "tpu-v6e-slice", _GKE_TPU_TOPO: "2x2"},
            None,
        ),
        (
            "gpu-lws",
            4,
            2,
            {"cpu": "8", "memory": "16Gi", "nvidia.com/gpu": "8"},
            None,
            None,
        ),
    ]
    ray_cr["spec"]["workerGroupSpecs"] = [
        _cr_worker_group(base, *spec) for spec in group_specs
    ]
    acfg = AutoscalingConfig(
        _derive_autoscaling_config_from_ray_cr(ray_cr), skip_content_hash=True
    )
    return acfg, acfg.get_node_type_configs()


def _tpu_gang_request(constraint, selector_sets) -> GangResourceRequest:
    op_in = LabelSelectorOperator.LABEL_OPERATOR_IN
    return GangResourceRequest(
        requests=[
            ResourceRequestUtil.make(
                {"CPU": 1, "TPU": 4},
                constraints=[constraint],
                label_selectors=[[(k, op_in, vals) for k, vals in sel]],
            )
            for sel in selector_sets
        ]
    )


def _cr_worker_counts(storage: InstanceStorage, status: int) -> Dict[str, int]:
    return {
        nt: count for nt in _CR_WORKER_TYPES if (count := _count(storage, status, nt))
    }


class TestReconcilerMultiHost:
    @staticmethod
    def _add_instances(instance_storage, instances):
        for instance in instances:
            ok, _ = instance_storage.upsert_instance(instance)
            assert ok

    @staticmethod
    def run_tick(
        im: InstanceManager,
        cfg,
        *,
        scheduler=None,
        cloud_provider=None,
        ray_state: Optional[ClusterResourceState] = None,
        cloud_instances=None,
        cloud_provider_errors=None,
        ray_install_errors=None,
        ray_stop_errors=None,
        cloud_resource_monitor=None,
        metrics_reporter=None,
        _logger=None,
    ):
        provider = cloud_provider if cloud_provider is not None else MagicMock()
        is_kr = isinstance(provider, KubeRayProvider)
        instances = (
            provider.get_non_terminated()
            if cloud_instances is None and is_kr
            else (cloud_instances or {})
        )
        errors = (
            provider.poll_errors()
            if cloud_provider_errors is None and is_kr
            else (cloud_provider_errors or [])
        )
        return Reconciler.reconcile(
            instance_manager=im,
            scheduler=scheduler if scheduler is not None else MockScheduler(),
            cloud_provider=provider,
            cloud_resource_monitor=cloud_resource_monitor or CloudResourceMonitor(),
            ray_cluster_resource_state=ray_state or ClusterResourceState(),
            non_terminated_cloud_instances=instances,
            autoscaling_config=cfg,
            cloud_provider_errors=errors,
            ray_install_errors=ray_install_errors or [],
            ray_stop_errors=ray_stop_errors or [],
            metrics_reporter=metrics_reporter,
            _logger=_logger,
        )

    @staticmethod
    def _replica_nt_cfg(name, max_w, workers_per_replica, resources=None):
        return _nt_cfg(
            name, max_w, workers_per_replica, res=resources or {"CPU": 8, "GPU": 4}
        )

    @staticmethod
    def _run_launch_tick(
        node_type_configs,
        queued_ids_by_type,
        requested_ids_by_type=None,
        upscaling_speed=1.0,
        max_concurrent_launches=10,
        queued_items=None,
    ):
        storage = InstanceStorage(
            cluster_id="tpu_launch_test", storage=InMemoryStorage()
        )
        sub = MockSubscriber()
        im = InstanceManager(storage, instance_status_update_subscribers=[sub])
        if queued_items is not None:
            rows = [
                _inst(iid, S_QUEUED, nt, times=[(S_QUEUED, ts)])
                for nt, iid, ts in queued_items
            ]
        else:
            rows, ts = [], 1
            for nt, ids in queued_ids_by_type.items():
                for iid in ids:
                    rows.append(_inst(iid, S_QUEUED, nt, times=[(S_QUEUED, ts)]))
                    ts += 1
        now_ns = time.time_ns()
        for nt, ids in (requested_ids_by_type or {}).items():
            rows.extend(_req(iid, "in-flight", nt, now_ns) for iid in ids)
        TestReconcilerMultiHost._add_instances(storage, rows)
        cfg = _mk_cfg(
            node_type_configs,
            upscaling_speed=upscaling_speed,
            max_concurrent_launches=max_concurrent_launches,
        )
        TestReconcilerMultiHost.run_tick(im, cfg)
        return storage, im, sub, storage.get_instances()[0]

    @staticmethod
    def _env(
        cluster_id: str,
        instances=(),
        max_w: int = 8,
        rep: int = 4,
        *,
        extra_nts=None,
        extra_cfg=None,
        subs=(),
    ) -> _ReconcileEnv:
        nts = {
            "tpu": _nt_cfg("tpu", max_w, rep, res={"CPU": 4, "TPU": 4}),
            **(extra_nts or {}),
        }
        cfg = _mk_cfg(nts, **(extra_cfg or {}))
        store = InstanceStorage(cluster_id=cluster_id, storage=InMemoryStorage())
        sub = MockSubscriber()
        im = InstanceManager(store, instance_status_update_subscribers=[sub, *subs])
        TestReconcilerMultiHost._add_instances(store, instances)
        sub.clear()
        return _ReconcileEnv(cfg, store, sub, im)

    @staticmethod
    def _replica_cloud(rep_ranges, include_head: bool = False):
        cloud = (
            {"c-head": _cloud("c-head", "head", kind=NodeKind.HEAD)}
            if include_head
            else {}
        )
        for rep, indices in rep_ranges.items():
            for h in indices:
                cloud[f"c-{h}"] = _cloud(f"c-{h}", "tpu", rep)
        return cloud

    @staticmethod
    def _kuberay_env(
        cluster_id, worker_groups, node_type_configs, max_w=8, initial_pods=None
    ) -> _KubeRayE2EEnv:
        cr = get_basic_ray_cr()
        cr["spec"]["workerGroupSpecs"] = worker_groups
        pods = {
            "metadata": {"resourceVersion": "1"},
            "items": [_pod("head-0", "headgroup", kind="head"), *(initial_pods or ())],
        }
        client = _StatefulK8sClient(pods, cr)
        provider = KubeRayProvider(
            cluster_name="test",
            provider_config={"namespace": "default", "head_node_type": "headgroup"},
            gcs_client=MagicMock(),
            k8s_api_client=client,
        )
        cfg = _mk_cfg(
            {"headgroup": _nt_cfg("headgroup", 1, res={"CPU": 1}), **node_type_configs},
            max_num_worker_nodes=max_w,
            upscaling_speed=10.0,
        )
        store = InstanceStorage(cluster_id=cluster_id, storage=InMemoryStorage())
        h_inst = _head("head-inst", "headgroup", "head-0", (b"h" * 28).hex())
        store.batch_upsert_instances(updates=[h_inst], expected_storage_version=0)
        im = InstanceManager(
            store, instance_status_update_subscribers=[CloudInstanceUpdater(provider)]
        )
        head_state = _crs(_node(b"h" * 28, "head-0", "headgroup"))
        return _KubeRayE2EEnv(cr, pods, client, provider, cfg, store, im, head_state)

    @staticmethod
    def _kr_single(
        tag: str,
        name: str,
        replicas: int = 0,
        *,
        min_r: int = 0,
        max_r: int = 4,
        hosts: Optional[int] = None,
        rep=None,
        res: Optional[dict] = None,
        idle_s: Optional[float] = None,
        wtd=None,
        pods=None,
        max_w: Optional[int] = None,
    ) -> _KubeRayE2EEnv:
        h = hosts if hosts and hosts > 0 else 1
        rep_size = hosts if rep is True else rep
        nt_max = max_r * h
        return TestReconcilerMultiHost._kuberay_env(
            tag,
            [_wg(name, replicas, min_r=min_r, max_r=max_r, hosts=hosts, wtd=wtd)],
            {
                name: _nt_cfg(
                    name, nt_max, rep_size, min_w=min_r * h, res=res, idle_s=idle_s
                )
            },
            max_w=nt_max if max_w is None else max_w,
            initial_pods=pods,
        )

    def test_multihost_replica_launch_batching_bounds_and_fifo(self):
        """Multi-worker replica groups launch whole replicas atomically without
        starving behind or blocking single-host types."""
        cpu_cfg = _nt_cfg("cpu", 8)
        v6e_64 = {"tpu64": self._replica_nt_cfg("tpu64", 32, 16)}
        v6e_16 = {"tpu16": self._replica_nt_cfg("tpu16", 16, 4)}
        q16 = [f"q{i}" for i in range(16)]

        # 16-host slice exceeds default cap=10: launches one whole slice solo or
        # alongside unrelated CPU launches.
        _, _, sub, _ = self._run_launch_tick(v6e_64, {"tpu64": q16})
        assert [e.instance_id for e in sub.events] == q16
        _, _, sub_cpu, _ = self._run_launch_tick(
            {**v6e_64, "cpu": cpu_cfg},
            {"tpu64": q16},
            requested_ids_by_type={"cpu": [f"r{i}" for i in range(4)]},
        )
        assert [e.instance_id for e in sub_cpu.events] == q16

        # Negative bounds: cap=0, 10/10 saturated CPU, or same-type in-flight batch.
        for nts, reqs, cap in (
            (v6e_64, None, 0),
            ({**v6e_64, "cpu": cpu_cfg}, {"cpu": [f"r{i}" for i in range(10)]}, 10),
            (v6e_64, {"tpu64": [f"r{i}" for i in range(4)]}, 10),
        ):
            _, _, s, _ = self._run_launch_tick(
                nts, {"tpu64": q16}, reqs, max_concurrent_launches=cap
            )
            assert s.events == []

        # Cross-type FIFO order invariance and anti-livelock behind CPU arrivals.
        t64_late = [("tpu64", f"t{i:02d}", 10 + i) for i in range(16)]
        for items in ([("cpu", "c0", 1), *t64_late], [*t64_late, ("cpu", "c0", 1)]):
            _, _, s, _ = self._run_launch_tick(
                {**v6e_64, "cpu": cpu_cfg},
                {},
                upscaling_speed=100.0,
                queued_items=items,
            )
            assert [e.instance_id for e in s.events] == [
                "c0",
                *(f"t{i:02d}" for i in range(16)),
            ]
        t64_early = [("tpu64", f"t{i:02d}", 1 + i) for i in range(16)]
        for items in ([("cpu", "c0", 50), *t64_early], [*t64_early, ("cpu", "c0", 50)]):
            _, _, s, _ = self._run_launch_tick(
                {**v6e_64, "cpu": cpu_cfg},
                {},
                upscaling_speed=100.0,
                queued_items=items,
            )
            assert [e.instance_id for e in s.events] == [f"t{i:02d}" for i in range(16)]
        t16_early = [("tpu16", f"t{i}", 10 + i) for i in range(4)]
        cpu_late = [("cpu", f"cn{i}", 100 + i) for i in range(5)]
        for items in ([*cpu_late, *t16_early], [*t16_early, *cpu_late]):
            _, _, s, _ = self._run_launch_tick(
                {**v6e_16, "cpu": cpu_cfg},
                {},
                {"cpu": [f"cr{i}" for i in range(8)]},
                upscaling_speed=100.0,
                queued_items=items,
            )
            assert [e.instance_id for e in s.events] == [f"t{i}" for i in range(4)]

        # Single-instance node types (replica_config=None) do not apply multi-host rounding.
        gcp_res = {"CPU": 8, "TPU": 4, "TPU-v4-16-head": 1}
        gcp_tpu = {"gcp_v4_16": self._replica_nt_cfg("gcp_v4_16", 1, None, gcp_res)}
        _, _, sub_gcp, _ = self._run_launch_tick(
            gcp_tpu, {"gcp_v4_16": ["gcp-pod-0", "gcp-pod-1"]}, upscaling_speed=0.0
        )
        assert [e.instance_id for e in sub_gcp.events] == ["gcp-pod-0"]

        e = self._env(
            "gcp_scale_test", [_head("head-0", cid="", nid=b"h".ljust(28, b"\0").hex())]
        )
        gcp_cfg = _mk_cfg(
            {**gcp_tpu, "head": _nt_cfg("head", 1, res={})},
            provider=Provider.GCP,
            disable_launch_config_check=True,
        )
        rs = _crs(
            _node(b"h".ljust(28, b"\0"), nt="head"),
            pending=[_pending({"TPU-v4-16-head": 1}, 1)],
        )
        self.run_tick(e.im, gcp_cfg, scheduler=ResourceDemandScheduler(), ray_state=rs)
        assert [
            (i.instance_type, i.status)
            for i in e.insts().values()
            if i.node_kind != NodeKind.HEAD
        ] == [("gcp_v4_16", S_REQ)]

    def test_multihost_replica_launch_batching_alignment_and_budget(self):
        """Launches stay whole-replica aligned across ticks and enforce global
        concurrency and per-type upscaling budgets without double-counting."""
        v6e_16 = {"tpu16": self._replica_nt_cfg("tpu16", 16, 4)}
        storage, im, sub1, insts = self._run_launch_tick(
            v6e_16, {"tpu16": [f"q{i}" for i in range(12)]}, upscaling_speed=1000.0
        )
        assert len(sub1.events) == 8
        assert sum(i.status == S_QUEUED for i in insts.values()) == 4
        cloud_8 = {f"pod-{i}": _cloud(f"pod-{i}", "tpu16") for i in range(8)}
        sub1.clear()
        cfg = _mk_cfg(v6e_16, upscaling_speed=1000.0, max_concurrent_launches=10)
        self.run_tick(im, cfg, cloud_instances=cloud_8)
        assert _status_counts(storage) == {"ALLOCATED": 8, "REQUESTED": 4}

        _, _, sub_cons, _ = self._run_launch_tick(
            v6e_16, {"tpu16": [f"q{i}" for i in range(4)]}, upscaling_speed=0.0
        )
        assert len(sub_cons.events) == 4

        def _q(iid, ts, nt="tpu16"):
            return _inst(iid, S_QUEUED, nt, times=[(S_QUEUED, ts)])

        def _ctl(*args):
            tmp = InstanceManager(
                InstanceStorage("ctl_tmp", InMemoryStorage()),
                instance_status_update_subscribers=[],
            )
            return Reconciler._compute_to_launch(tmp, *args)

        r0_strays = [_q(f"r0-{i}", 1 + i) for i in range(4)] + [
            _q(f"s-{i}", 10 + i) for i in range(2)
        ]
        for max_c in (100, 5):
            sel = _ctl(r0_strays, [], [], 1.0, max_c, {"tpu16": 4})["tpu16"]
            assert [i.instance_id for i in sel] == [f"r0-{i}" for i in range(4)]
        stray_first = [_q("stray", 1)] + [_q(f"r0-{i}", 5 + i) for i in range(4)]
        assert len(_ctl(stray_first, [], [], 1.0, 4, {"tpu16": 4})["tpu16"]) == 4
        req_old = _inst(
            "old", S_REQ, "tpu16", lid="req-old", times=[(S_QUEUED, 1), (S_REQ, 2)]
        )
        assert _ctl(r0_strays[:4], [req_old], [], 1.0, 2, {"tpu16": 4}) == {}
        assert len(_ctl(r0_strays[:4], [], [], 1.0, 2, {"tpu16": 4})["tpu16"]) == 4
        cpu_tpu = [_q(f"c{i}", 1 + i, "cpu") for i in range(4)] + [
            _q(f"t{i}", 10 + i) for i in range(4)
        ]
        res_ct = _ctl(cpu_tpu, [], [], 4.0, 4, {"tpu16": 4})
        assert [i.instance_id for i in res_ct["cpu"]] == [f"c{i}" for i in range(4)]
        assert "tpu16" not in res_ct

        two = [
            *(_q(f"a-{i}", 1 + i, "tpu_a") for i in range(4)),
            *(_q(f"b-{i}", 10 + i, "tpu_b") for i in range(4)),
        ]
        res_two = _ctl(two, [], [], 1.0, 3, {"tpu_a": 4, "tpu_b": 4})
        assert [i.instance_id for i in res_two["tpu_a"]] == [f"a-{i}" for i in range(4)]
        assert "tpu_b" not in res_two

        res_up = _ctl(
            [_q(f"q-{i}", 1 + i) for i in range(8)],
            [],
            _runs("run-", 4, nt="tpu16"),
            1.0,
            100,
            {"tpu16": 4},
        )
        assert [i.instance_id for i in res_up["tpu16"]] == [f"q-{i}" for i in range(4)]

    def test_multihost_replica_drain_and_partial_termination_filtering(self):
        """Solicited drains, mixed crash+drain completion, and partial-replica
        termination filtering preserve replica atomicity without pod churn."""
        v6e_16 = {"tpu16": self._replica_nt_cfg("tpu16", 16, 4)}
        nt_cfgs = {**v6e_16, "head": _nt_cfg("head", 1, res={})}
        rep_cloud = _clouds(
            [
                *((f"c0-{i}", "tpu16", "rep-0") for i in range(4)),
                *((f"c1-{i}", "tpu16", "rep-1") for i in range(4)),
                ("c-legacy", "tpu16", None),
            ],
            head=("c-head", "head"),
        )
        # (a) Solicited drain of degraded 3/4 slice + solicited ALLOCATED while rep-1 runs.
        e7 = self._env(
            "repro7a",
            [
                _head(nid=binary_to_hex(b"h")),
                *(
                    _run(
                        f"s0-{i}",
                        f"c0-{i}",
                        binary_to_hex(f"n0{i}".encode()),
                        nt="tpu16",
                    )
                    for i in range(3)
                ),
                _term_i("s0-3", nt="tpu16"),
                _alloc_i("alloc-0", "c-legacy", nt="tpu16"),
                *(
                    _run(
                        f"s1-{i}",
                        f"c1-{i}",
                        binary_to_hex(f"n1{i}".encode()),
                        nt="tpu16",
                    )
                    for i in range(4)
                ),
            ],
        )
        ray_7 = _crs(
            _node(b"h", nt=""),
            *(
                _node(f"n0{i}".encode(), nt="tpu16", status=NodeStatus.IDLE)
                for i in range(3)
            ),
            *(_node(f"n1{i}".encode(), nt="tpu16") for i in range(4)),
        )
        term_7 = [
            *(
                _treq(f"s0-{i}", "tpu16", nid=binary_to_hex(f"n0{i}".encode()))
                for i in range(3)
            ),
            _treq("alloc-0", "tpu16", S_ALLOC),
        ]
        self.run_tick(
            e7.im,
            _mk_cfg(nt_cfgs),
            scheduler=MockScheduler(to_terminate=term_7),
            ray_state=ray_7,
            cloud_instances={k: v for k, v in rep_cloud.items() if k != "c0-3"},
        )
        inst7 = e7.insts()
        assert all(inst7[f"s0-{i}"].status == S_STOP_REQ for i in range(3))
        assert inst7["alloc-0"].status == S_TERMING
        assert all(inst7[f"s1-{i}"].status == S_RUN for i in range(4))

        # (b) 3 solicited + 1 unsolicited crashed RAY_STOPPED terminate in 1 tick.
        sol_t = [(S_STOP_REQ, 1), (S_STOPPED, 2)]
        unsol_t = [(S_RUN, 1), (S_STOPPED, 2)]
        e8 = self._env(
            "repro8",
            [
                *(
                    _stop_i(f"s0-{i}", f"c0-{i}", nt="tpu16", times=sol_t)
                    for i in range(3)
                ),
                _stop_i("s0-3", "c0-3", nt="tpu16", times=unsol_t),
                *_runs("s1-", 4, "c1-", nt="tpu16"),
            ],
        )
        e8.terminate(rep_cloud, cfg=_mk_cfg(v6e_16))
        assert {ev.instance_id for ev in e8.sub.events} == {f"s0-{i}" for i in range(4)}

    def test_multihost_partial_termination_filtering_and_occupancy_clamp(self):
        """Booting slices drain as exact KubeRay replicas, partial booting
        terminations defer, and occupancy clamps respect partial/outdated slots."""
        head_cfg = _nt_cfg("head", 0, res={"CPU": 1})
        tpu_res = {"CPU": 4, "TPU": 4}
        tpu_cap4 = {"head": head_cfg, "tpu16": _nt_cfg("tpu16", 4, 4, res=tpu_res)}
        b_cloud = _clouds(
            [(f"cp-{i}", "tpu16", "G1" if i < 4 else "G2") for i in range(8)],
            head=("ch", "head"),
        )
        eb = self._env(
            "b1_boot",
            [
                _head("h", cid="ch", nid=(b"h" * 28).hex()),
                *(
                    _inst(
                        f"p{i}",
                        S_INST if i in (1, 6) else S_ALLOC,
                        "tpu16",
                        cid=f"cp-{i}",
                    )
                    for i in range(8)
                ),
            ],
        )
        eb.scale(
            b_cloud,
            cfg=_mk_cfg(tpu_cap4, disable_launch_config_check=True),
            sched=ResourceDemandScheduler(),
            rs=_crs(_node(b"h" * 28, nt="")),
        )
        term_boot = {
            ev.instance_id
            for ev in eb.sub.events
            if ev.new_instance_status == S_TERMING
        }
        assert term_boot in (
            {f"p{i}" for i in range(4)},
            {f"p{i}" for i in range(4, 8)},
        )

        # Partial booting G1 + REQUESTED defer while outdated drains & cpu clamps to 1.
        tpu_cap0 = {
            "head": head_cfg,
            "tpu16": _nt_cfg("tpu16", 0, 4, res=tpu_res),
            "tpu_active": _nt_cfg("tpu_active", 8, 4, min_w=8, res=tpu_res),
            "cpu": _nt_cfg("cpu", 2, min_w=2, res={"CPU": 2}),
        }
        ep = self._env(
            "b1_part",
            [
                _head("h", cid="ch", nid=(b"h" * 28).hex()),
                _alloc_i("g1-0", "cp-0", "req-g1", "tpu16"),
                _alloc_i("g1-1", "cp-1", "req-g1", "tpu16"),
                *_reqs("r-", range(2, 4), "req-g1", "tpu16"),
                _req("r-active", "req-active", "tpu_active"),
                _req("gpu-req", "req-gpu", "stale_gpu"),
                _run("g2-outdated", "cp-4", (b"o" * 28).hex(), nt="stale_tpu"),
            ],
        )
        part_log = MagicMock()
        ep.scale(
            b_cloud,
            cfg=_mk_cfg(tpu_cap0, max_num_worker_nodes=11),
            sched=ResourceDemandScheduler(),
            rs=_crs(_node(b"h" * 28, nt=""), _node(b"o" * 28, nt="stale_tpu")),
            log=part_log,
        )
        assert [
            (ev.instance_type or ev.instance_id, ev.new_instance_status)
            for ev in ep.sub.events
        ] == [
            ("g2-outdated", S_STOP_REQ),
            *(("tpu_active", S_QUEUED) for _ in range(4)),
            ("cpu", S_QUEUED),
        ]
        assert any(
            "partial replica or in-flight REQUESTED pods, waiting for remaining replica pods"
            in str(c)
            and "G1" in str(c)
            for c in part_log.warning.call_args_list
        )
        for max_w, exp_q in ((8, 0), (12, 4)):
            ep.clear()
            tpu_cap0["tpu_active"].max_worker_nodes = max_w
            ep.scale(
                b_cloud,
                cfg=_mk_cfg(tpu_cap0, max_num_worker_nodes=20),
                to_term=[
                    _treq(
                        "r-active",
                        "tpu_active",
                        S_REQ,
                        cause=TerminationRequest.Cause.OUTDATED,
                    )
                ],
                to_launch=[_lreq("tpu_active", 4, "l-rep", ts=1)],
                log=part_log,
            )
            assert len(ep.sub.events) == exp_q

    @pytest.mark.parametrize("include_tpu", [False, True])
    def test_single_host_draining_replacement_not_clamped(self, include_tpu):
        """A draining single-host node (RAY_STOPPING) does not delay its
        replacement launch in either a pure single-host or mixed cluster."""
        nts = {
            "head": _nt_cfg("head", 0, res={"CPU": 1}),
            "cpu": _nt_cfg("cpu", 1, min_w=1, res={"CPU": 2}),
        }
        if include_tpu:
            nts["tpu"] = _nt_cfg("tpu", 4, 4, res={"CPU": 4, "TPU": 4})
        e = self._env(
            f"sh_drain_{include_tpu}",
            [_head(), _inst("cpu-0", S_STOPPING, "cpu", cid="c-cpu-0", nid="n-cpu-0")],
        )
        e.scale(
            _clouds([("c-cpu-0", "cpu", None)], head=("c-head", "head")),
            cfg=_mk_cfg(nts, max_num_worker_nodes=5 if include_tpu else 1),
            to_launch=[_lreq("cpu", 1, "l-cpu")],
        )
        assert [(ev.instance_type, ev.new_instance_status) for ev in e.sub.events] == [
            ("cpu", S_QUEUED)
        ]

    def test_multihost_crashed_worker_terminates_replica_while_drained_worker_waits(
        self,
    ):
        cloud = self._replica_cloud({"rep-0": range(4)})
        now_ns = time.time_ns()
        ec = self._env(
            "crash",
            [
                *_runs("w-", 3, "c-"),
                _stop_i("w-3", "c-3", times=_stopped_times(now_ns, solicited=False)),
            ],
        )
        ec.terminate(cloud)
        assert ec.events() == [(f"w-{h}", S_TERMING) for h in range(4)]

        ed = self._env(
            "drain",
            [
                *_runs("w-", 3, "c-"),
                _stop_i("w-3", "c-3", times=_stopped_times(now_ns, solicited=True)),
            ],
        )
        ed.terminate(cloud)
        assert ed.sub.events == []

    def test_multihost_idle_scale_down_leaves_booting_worker_until_drain_accepted(self):
        workers = [*_runs("w-", 3, "c-", "n-"), _alloc_i("w-3", "c-3")]
        e = self._env("boot_hold", [_head(), *workers])
        e.scale(
            self._replica_cloud({"rep-0": range(4)}, include_head=True),
            to_term=[
                _treq(w.instance_id, status=w.status, nid=w.node_id) for w in workers
            ],
        )
        assert e.events() == [(f"w-{h}", S_STOP_REQ) for h in range(3)]
        assert e.insts()["w-3"].status == S_ALLOC

    def test_multihost_replica_atomic_termination_on_drain_and_crash(self):
        cloud = self._replica_cloud({"rep-0": range(4)}, include_head=True)
        now_ns = time.time_ns()
        sol = _stopped_times(now_ns, solicited=True)
        ed = self._env(
            "boot_done",
            [
                *(_stop_i(f"w-{h}", f"c-{h}", times=sol) for h in range(3)),
                _alloc_i("w-3", "c-3"),
            ],
        )
        ed.terminate(cloud)
        assert ed.events() == [(f"w-{h}", S_TERMING) for h in range(4)]

        unsol = _stopped_times(now_ns, solicited=False)
        ec = self._env(
            "crash_sib", [_stop_i("w-0", "c-0", times=unsol), _alloc_i("w-3", "c-3")]
        )
        ec.terminate(cloud)
        assert ec.events() == [("w-0", S_TERMING), ("w-3", S_TERMING)]

    @pytest.mark.parametrize("sibling_status", [S_RUN, S_STOP_REQ, S_STOPPING])
    def test_multihost_drain_hold_timeout_terminates_transitionable_siblings(
        self, sibling_status
    ):
        now_ns = time.time_ns()
        e = self._env("hold_timeout")
        hold_s = e.cfg.get_instance_reconcile_config().terminating_status_timeout_s
        exp_ns = now_ns - (hold_s + 60) * s_to_ns
        sol_exp = [(S_RUN, exp_ns - 2), (S_STOP_REQ, exp_ns - 1), (S_STOPPED, exp_ns)]
        sol_now = _stopped_times(now_ns, solicited=True)
        e.add(
            [
                _stop_i("w-0", "c-0", times=sol_exp),
                _inst("w-1", sibling_status, cid="c-1", nid="n-1"),
                _alloc_i("w-2", "c-2"),
                _inst("w-3", S_INST, cid="c-3"),
                *(_stop_i(f"w-{h}", f"c-{h}", times=sol_now) for h in range(4, 7)),
                _alloc_i("w-7", "c-7"),
            ]
        )
        cloud = self._replica_cloud({"rep-0": range(4), "rep-1": range(4, 8)})

        # At hold_s - 1s, rep-0 still holds while rep-1 sweeps immediately.
        with mock.patch("time.time_ns", return_value=exp_ns + (hold_s - 1) * s_to_ns):
            copies = [Instance() for _ in range(8)]
            for cp, inst in zip(copies, e.insts().values()):
                cp.CopyFrom(inst)
            e_pre = self._env("hold_timeout_pre", copies)
            e_pre.terminate(cloud)
            assert e_pre.events() == [(f"w-{h}", S_TERMING) for h in range(4, 8)]

        e.clear()
        e.terminate(cloud)
        assert e.events() == [(f"w-{h}", S_TERMING) for h in range(8)]

        e.clear()
        Reconciler._handle_cloud_instance_terminated(
            e.im, {k: v for k, v in cloud.items() if v.replica_id != "rep-0"}
        )
        assert e.events() == [(f"w-{h}", S_TERM) for h in range(4)]

    def test_multihost_ray_stopping_sibling_defers_solicited_stop_but_not_unsolicited(
        self,
    ):
        now_ns = time.time_ns()
        cloud = self._replica_cloud({"rep-0": range(3)}, include_head=True)
        e = self._env(
            "stopping_hold",
            [
                _head(),
                _inst("w-0", S_STOPPING, cid="c-0", nid="n-0"),
                _alloc_i("w-1", "c-1"),
                _stop_i(
                    "w-2",
                    "c-2",
                    times=_stopped_times(now_ns, solicited=True, via_stopping=True),
                ),
            ],
        )
        e.scale(cloud, to_term=[_treq("w-1", status=S_ALLOC)])
        assert e.sub.events == []
        e.terminate(cloud)
        assert e.sub.events == []

        e.set_status({"w-0": S_STOPPED})
        e.clear()
        e.terminate(cloud)
        assert e.events() == [(f"w-{h}", S_TERMING) for h in range(3)]

        eu = self._env(
            "unsolicited_stopping",
            [
                _run("w-0", "c-0", "n-0"),
                _alloc_i("w-1", "c-1"),
                _stop_i(
                    "w-2",
                    "c-2",
                    times=_stopped_times(now_ns, solicited=False, via_stopping=True),
                ),
            ],
        )
        eu.terminate(cloud)
        assert eu.events() == [(f"w-{h}", S_TERMING) for h in range(3)]

    def test_multihost_draining_replica_clamps_replacement_launches(self):
        head_cfg = _nt_cfg("head", 0, res={"CPU": 1})

        def _cfg(max_w: int, max_num_w: Optional[int] = None):
            extra = {"disable_launch_config_check": False, "max_concurrent_launches": 0}
            if max_num_w is not None:
                extra["max_num_worker_nodes"] = max_num_w
            tpu = _nt_cfg(
                "tpu", max_w, 4, min_w=4, res={"CPU": 4, "TPU": 4}, cfg_hash="new-hash"
            )
            return _mk_cfg({"head": head_cfg, "tpu": tpu}, **extra)

        head = _head(nid=(b"h" * 28).hex())
        outdated = [
            _run(f"w-{h}", f"c-{h}", (bytes([h + 1]) * 28).hex(), cfg_hash="old-hash")
            for h in range(4)
        ]
        cloud = self._replica_cloud({"rep-0": range(4)}, include_head=True)
        rs_run = _crs(
            _node(b"h" * 28, nt=""), *(_node(bytes([h + 1]) * 28) for h in range(4))
        )
        cfg4, sched = _cfg(4), ResourceDemandScheduler()

        e = self._env("drain_clamp", [head, *outdated])
        e.scale(cloud, cfg=cfg4, sched=sched, rs=rs_run)
        assert e.events() == [(f"w-{h}", S_STOP_REQ) for h in range(4)]

        for c in (cfg4, _cfg(8, max_num_w=4)):
            e.clear()
            e.scale(cloud, cfg=c, sched=sched, rs=rs_run)
            assert e.sub.events == []

        e.set_status({f"w-{h}": S_STOPPING for h in range(4)})
        e.clear()
        rs_dr = _crs(
            _node(b"h" * 28, nt=""),
            *(_node(bytes([h + 1]) * 28, status=NodeStatus.DRAINING) for h in range(4)),
        )
        e.scale(cloud, cfg=cfg4, sched=sched, rs=rs_dr)
        assert e.sub.events == []

        e.set_status({f"w-{h}": S_STOPPED for h in range(3)})
        e.clear()
        e.scale(
            cloud,
            cfg=cfg4,
            sched=sched,
            rs=_crs(
                _node(b"h" * 28, nt=""),
                _node(bytes([4]) * 28, status=NodeStatus.DRAINING),
            ),
        )
        assert e.sub.events == []

        e.set_status({"w-3": S_STOPPED})
        e.clear()
        Reconciler._step_next(
            autoscaling_state=MagicMock(),
            instance_manager=e.im,
            cloud_provider=MagicMock(),
            cloud_resource_monitor=CloudResourceMonitor(),
            ray_cluster_resource_state=_crs(_node(b"h" * 28, nt="")),
            non_terminated_cloud_instances=cloud,
            scheduler=sched,
            autoscaling_config=cfg4,
        )
        assert sum(ev.new_instance_status == S_QUEUED for ev in e.sub.events) == 4
        assert {
            ev.instance_id for ev in e.sub.events if ev.new_instance_status == S_TERMING
        } == {f"w-{h}" for h in range(4)}

        # Negative counter-case: below max_w=8 and max_num_w=8 queues 4 immediately.
        e2 = self._env("drain_surge", [head, *outdated])
        e2.scale(cloud, cfg=_cfg(8, 8), sched=sched, rs=rs_run)
        assert sorted(
            (ev.instance_type or ev.instance_id, ev.new_instance_status)
            for ev in e2.sub.events
        ) == [
            *(("tpu", S_QUEUED) for _ in range(4)),
            *((f"w-{h}", S_STOP_REQ) for h in range(4)),
        ]

        # N >= 2 degraded replicas fill max_w=8 -> clamps 3rd slice.
        e3 = self._env(
            "drain_2deg",
            [
                head,
                *(
                    _inst(
                        f"r0-{h}",
                        S_STOP_REQ,
                        cid=f"c-{h}",
                        nid=f"n0-{h}",
                        lid="req-old-0",
                    )
                    for h in range(2)
                ),
                *(
                    _run(f"r1-{h}", f"c-{4 + h}", f"n1-{h}", "req-old-1")
                    for h in range(2)
                ),
            ],
        )
        c3 = self._replica_cloud(
            {"rep-0": range(2), "rep-1": range(4, 6)}, include_head=True
        )
        e3.scale(c3, cfg=_cfg(8), to_launch=[_lreq("tpu", 4, "l-3")])
        assert e3.sub.events == []

        # Partial TERMINATING + RAY_INSTALLING + unrelated 4 REQUESTED fill max_w=8.
        e4 = self._env(
            "drain_boot_disjoint",
            [
                head,
                *(
                    _inst(f"t-{h}", S_TERMING, cid=f"c-{h}", lid="req-old")
                    for h in range(2)
                ),
                *(
                    _inst(f"b-{h}", S_INST, cid=f"c-{h}", lid="req-old")
                    for h in range(2, 4)
                ),
                *_reqs("r-", 4, "req-new"),
            ],
        )
        e4.scale(cloud, cfg=_cfg(8), to_launch=[_lreq("tpu", 4, "l-4")])
        assert e4.sub.events == []

    def test_multihost_mid_materialization_running_replica_defers_drain(self):
        # 1. Incomplete 2 RAY_RUNNING + 2 REQUESTED (same lid) defers drain.
        e1 = self._env(
            "mid_mat_run",
            [
                _head(),
                *_runs("w-", 2, "c-", "n-", "req-mid"),
                *_reqs("r-", range(2, 4), "req-mid"),
            ],
        )
        e1.scale(
            self._replica_cloud({"rep-0": range(2)}, True),
            to_term=[_treq(f"w-{h}", nid=f"n-{h}") for h in range(2)],
        )
        assert e1.sub.events == []

        # 2. N >= 2 concurrent half-running replicas (4 total REQUESTED) still defer.
        e2 = self._env(
            "mid_mat_two",
            [
                _head(),
                *(
                    _run(f"w-{h}", f"c-{h}", f"n-{h}", "req-a" if h < 2 else "req-b")
                    for h in (0, 1, 4, 5)
                ),
                *(_req(f"r-{h}", "req-a" if h < 4 else "req-b") for h in (2, 3, 6, 7)),
            ],
        )
        c2 = self._replica_cloud({"rep-0": range(2), "rep-1": range(4, 6)}, True)
        e2.scale(c2, to_term=[_treq(f"w-{h}", nid=f"n-{h}") for h in (0, 1, 4, 5)])
        assert e2.sub.events == []

        # 3. Negative counter-case: degraded 3/4 old slice beside fresh 4 REQUESTED drains.
        e3 = self._env(
            "deg_plus_new",
            [
                _head(),
                *_runs("w-", 3, "c-", "n-", "req-old"),
                *_reqs("r-", 4, "req-new"),
            ],
        )
        e3.scale(
            self._replica_cloud({"rep-0": range(3)}, True),
            to_term=[_treq(f"w-{h}", nid=f"n-{h}") for h in range(3)],
        )
        assert e3.events() == [(f"w-{h}", S_STOP_REQ) for h in range(3)]

    def test_multihost_replica_batch_affinity_and_unaligned_retry_isolation(self):
        # 1. Interleaved pod arrival across N >= 2 batches preserves 1:1 affinity.
        e = self._env(
            "affinity",
            [
                *_runs("old-", 3, "c-old-", lid="req-old"),
                *_runs("ext-", 2, "c-ext-"),
                *_reqs("r0-", 4, "req-0", ts=100, step=0),
                *_reqs("r1-", 4, "req-1", ts=200, step=0),
            ],
        )
        cloud = _clouds(
            [
                *((f"c-old-{h}", "rep-old") for h in range(4)),
                *((f"c-ext-{h}", "rep-ext") for h in range(3)),
                ("c-a-0", "rep-a"),
                ("c-b-0", "rep-b"),
                ("c-a-1", "rep-a"),
                ("c-b-1", "rep-b"),
            ]
        )
        e.alloc(cloud)
        Reconciler._handle_extra_cloud_instances_from_cloud_provider(e.im, cloud)
        cloud.update(
            _clouds(
                [
                    ("c-b-2", "rep-b"),
                    ("c-a-2", "rep-a"),
                    ("c-b-3", "rep-b"),
                    ("c-a-3", "rep-a"),
                ]
            )
        )
        e.alloc(cloud)
        Reconciler._handle_extra_cloud_instances_from_cloud_provider(e.im, cloud)
        by_rep = defaultdict(set)
        for inst in e.insts().values():
            by_rep[cloud[inst.cloud_instance_id].replica_id].add(inst.launch_request_id)
        assert by_rep["rep-old"] == {"req-old", ""} and by_rep["rep-ext"] == {""}
        assert len(by_rep["rep-a"]) == 1 and len(by_rep["rep-b"]) == 1
        assert by_rep["rep-a"] | by_rep["rep-b"] == {"req-0", "req-1"}

        # 2. LaunchNodeError fails req-a without stealing fresh rep-b's pod.
        ee = self._env(
            "affinity_err",
            [
                _alloc_i("a0", "ca-0", "req-a"),
                *_reqs("a", range(1, 4), "req-a", ts=100, step=0),
                *_reqs("b", 4, "req-b", ts=200, step=0),
            ],
        )
        ee.alloc(
            _clouds([("ca-0", "rep-a"), ("cb-0", "rep-b")]),
            [_lerr("req-a", "tpu", 2)],
        )
        insts = ee.insts()
        assert sum(insts[f"a{h}"].status == S_ALLOC_FAIL for h in range(1, 4)) == 2
        assert any(insts[f"b{h}"].cloud_instance_id == "cb-0" for h in range(4))

    def test_multihost_degraded_replica_drain_and_teardown_isolation(self):
        cfg8 = _mk_cfg(
            {
                "head": _nt_cfg("head", 0, res={}),
                "tpu": _nt_cfg("tpu", 8, 4, res={"CPU": 4, "TPU": 4}),
            },
            max_concurrent_launches=16,
        )
        # 3. Degraded slice (3/4 RAY_RUNNING) beside unaligned 2 REQUESTED drains & clamps.
        e3 = self._env(
            "unaligned_retry",
            [
                _head(),
                *_runs("w-", 3, "c-", "n-", "req-old"),
                *_reqs("r-", 2, "req-new"),
            ],
        )
        e3.scale(
            self._replica_cloud({"rep-old": range(3)}, True),
            cfg=cfg8,
            to_term=[_treq(f"w-{h}", nid=f"n-{h}") for h in range(3)],
            to_launch=[_lreq("tpu", 4, "l-1")],
        )
        assert e3.events() == [(f"w-{h}", S_STOP_REQ) for h in range(3)]

        # 4. Incomplete rep-0 (1+1 req-0) beside 4 req-1 occupies 4+4=8.
        e4 = self._env(
            "no_cross_batch_steal",
            [
                _head(),
                _alloc_i("w-0", "c-0", "req-0"),
                _req("r0-1", "req-0"),
                *_reqs("r1-", 4, "req-1"),
            ],
        )
        e4.scale(
            self._replica_cloud({"rep-0": range(1)}, True),
            cfg=cfg8,
            to_launch=[_lreq("tpu", 4, "l-2")],
        )
        assert e4.sub.events == []

        # 5. Teardown/timed-out replicas stay protected; req-a2 claims rep-a2; shadowed stop keeps rep-live fillable.
        et = self._env(
            "affinity_teardown",
            [
                _inst("t0", S_TERMING, cid="ct-0", lid="req-a1"),
                _alloc_i("t1", "ct-1", "req-a1"),
                _alloc_i("t2", "ct-2", "req-a1"),
                _req("ta-0", "req-a1", ts=100),
                *_reqs("ta-", range(1, 5), "req-a2", ts=100, step=0),
                _inst("to-0", S_ALLOC_TO, cid="co-0", lid="req-old"),
                _req("b-0", "req-b", ts=200),
                _stop_i("l-stale", "cl-0", "req-live"),
                _run("l-0", "cl-0", "nl-0", "req-live"),
                _req("l-1", "req-live", ts=300),
            ],
        )
        td_cloud = _clouds(
            [
                *((f"ct-{h}", "rep-term") for h in range(4)),
                ("co-0", "rep-timeout"),
                ("co-1", "rep-timeout"),
                ("ca2-0", "rep-a2"),
                ("cl-0", "rep-live"),
                ("cl-1", "rep-live"),
            ]
        )
        et.alloc(td_cloud)
        ti = et.insts()
        assigned = {i.cloud_instance_id for i in ti.values() if i.cloud_instance_id}
        assert "ct-3" not in assigned and "co-1" not in assigned
        assert ti["ta-0"].status == S_ALLOC_FAIL and ti["b-0"].status == S_REQ
        assert any(ti[f"ta-{h}"].cloud_instance_id == "ca2-0" for h in range(1, 5))
        assert ti["l-1"].cloud_instance_id == "cl-1"

        # 6. Exhaustive disjoint partition of all non-UNKNOWN InstanceStatus values.
        buckets = [
            TERMINAL_INSTANCE_STATUSES,
            UNALLOCATED_INSTANCE_STATUSES,
            BOOTING_INSTANCE_STATUSES,
            {S_RUN},
            DRAINING_INSTANCE_STATUSES,
            TEARDOWN_INSTANCE_STATUSES,
        ]
        all_non_unknown = {
            v for v in Instance.InstanceStatus.values() if v != Instance.UNKNOWN
        }
        assert sum(len(b) for b in buckets) == len(all_non_unknown)
        assert set().union(*buckets) == all_non_unknown

    def test_multihost_healed_and_non_fillable_allocation_isolation(self):
        cfg8 = _mk_cfg(
            {
                "head": _nt_cfg("head", 0, res={}),
                "tpu": _nt_cfg("tpu", 8, 4, res={"CPU": 4, "TPU": 4}),
            },
            max_concurrent_launches=16,
        )
        # 7. Sub-replica stale REQUESTED leftover cannot claim fresh replica.
        es = self._env(
            "stale_partial_leftover",
            [
                _term_i("old-0", "cold-0", "req-stale"),
                _term_i("old-1", "cold-1", "req-stale"),
                *_reqs("sr-", 2, "req-stale", ts=50, step=0),
                *_reqs("fr-", 4, "req-fresh", ts=100, step=0),
            ],
        )
        es.alloc(_clouds([("cf-0", "rep-fresh")]))
        si = es.insts()
        assert all(si[f"sr-{h}"].status == S_REQ for h in range(2))
        assert any(si[f"fr-{h}"].cloud_instance_id == "cf-0" for h in range(4))

        # 8. Healed pod on rep-1 (already bound 4/4) is never stolen by rep-2.
        em = self._env(
            "multirep_healed",
            [
                *_runs("r1-", 3, "c1-", "n1-", "req-r1"),
                _term_i("r1-3", "c1-3", "req-r1"),
                *_reqs("r2-", 4, "req-r2", ts=100),
            ],
        )
        em.alloc(
            _clouds(
                [
                    *((f"c1-{h}", "rep-1") for h in range(3)),
                    ("c2-0", "rep-2"),
                    ("c2-1", "rep-2"),
                    ("c1-healed", "rep-1"),
                ]
            )
        )
        mi = em.insts()
        assert {
            mi[f"r2-{h}"].cloud_instance_id
            for h in range(4)
            if mi[f"r2-{h}"].cloud_instance_id
        } == {"c2-0", "c2-1"}

        # 9. Raylet restart mid-boot preserves launch_request_id so cr-1 still binds.
        er = self._env(
            "raylet_restart_boot",
            [
                _run("rr-old", "cr-0", binary_to_hex(b"a" * 28), "req-rr"),
                _req("rr-1", "req-rr", ts=100),
            ],
        )
        Reconciler._handle_extra_cloud_instances_from_ray_nodes(
            er.im,
            [
                _node(b"a" * 28, "cr-0", status=NodeStatus.DEAD),
                _node(b"b" * 28, "cr-0"),
            ],
        )
        er.alloc(_clouds([("cr-0", "rep-rr"), ("cr-1", "rep-rr")]))
        ri = er.insts()
        restarted = next(
            i
            for i in ri.values()
            if i.cloud_instance_id == "cr-0" and i.instance_id != "rr-old"
        )
        assert (
            restarted.launch_request_id == "req-rr"
            and ri["rr-1"].cloud_instance_id == "cr-1"
        )

        # 10. ALLOCATION_TIMEOUT replica is non-fillable: drains immediately and occupies full size.
        et = self._env(
            "non_fillable_timeout",
            [
                _head(),
                *_runs("to-run-", 2, "cto-", "nto-", "req-to1"),
                _inst("to-fail-2", S_ALLOC_TO, cid="cto-2", lid="req-to1"),
                *_reqs("to-req-", 4, "req-to2"),
            ],
        )
        et.scale(
            _clouds(
                [(f"cto-{h}", "rep-to") for h in range(3)], head=("c-head", "head")
            ),
            cfg=cfg8,
            to_term=[_treq(f"to-run-{h}", nid=f"nto-{h}") for h in range(2)],
            to_launch=[_lreq("tpu", 4, "lto-1")],
        )
        assert et.events() == [("to-run-0", S_STOP_REQ), ("to-run-1", S_STOP_REQ)]

    def test_multihost_allocation_orphan_cleanup_and_unlabeled_fallback_guards(self):
        """Surplus REQUESTED rows fail immediately when their claimed replica is
        already full via ray-node adoption, and Step 3 unlabeled fallback never
        steals from claimed labeled batches or LaunchNodeError batches."""
        e = self._env(
            "orphan_adopted_cleanup",
            [
                _alloc_i("a-0", "ca-0", "lid-a"),
                _run("a-adopted", "ca-1", "na-1"),
                _req("a-orphan", "lid-a", ts=10),
                _alloc_i("b-0", "cb-0", "lid-b"),
                _req("b-wait", "lid-b", ts=20),
            ],
            max_w=4,
            rep=2,
        )
        e.alloc(_clouds([("ca-0", "rep-a"), ("ca-1", "rep-a"), ("cb-0", "rep-b")]))
        assert (
            e.insts()["a-orphan"].status == S_ALLOC_FAIL
            and e.insts()["b-wait"].status == S_REQ
        )

        eu = self._env(
            "unlabeled_fallback_guards",
            [
                _alloc_i("c-0", "cc-0", "lid-claimed"),
                _req("c-1", "lid-claimed", ts=10),
                *_reqs("e-", 2, "lid-err", ts=20),
                *_reqs("f-", 2, "lid-free", ts=30),
            ],
            max_w=8,
            rep=2,
        )
        eu.alloc(
            _clouds([("cc-0", "rep-c"), ("u-0", None)]),
            [_lerr("lid-err", "tpu", 2)],
        )
        ui = eu.insts()
        assert ui["c-1"].status == S_REQ
        assert ui["e-0"].status == S_ALLOC_FAIL and ui["e-1"].status == S_ALLOC_FAIL
        assert {ui["f-0"].cloud_instance_id, ui["f-1"].cloud_instance_id} == {"u-0", ""}

    def test_multihost_replica_id_persistence_and_per_replica_accounting(self):
        # 1. Per-replica lid preserves vanished-pod accounting & GC retention while open.
        e1 = self._env(
            "persist_rid",
            [
                *_reqs("r1-", 2, "lid-a", ts=10),
                _term_i("done-0", "c-done", "lid-done", times=[(S_TERM, 1)]),
            ],
            max_w=4,
            rep=2,
        )
        e1.alloc(_clouds([("c1-0", "rep-1")]))
        Reconciler._handle_cloud_instance_terminated(e1.im, {})
        Reconciler._gc_terminated_instances(
            e1.im, InstanceReconcileConfig(terminated_instance_gc_retention_s=0), []
        )
        assert e1.insts()["r1-0"].status == S_TERM and "done-0" not in e1.insts()
        e1.alloc(_clouds([("c1-1", "rep-1")]))
        assert e1.insts()["r1-1"].cloud_instance_id == "c1-1"

        # 2. Healed pod on booting rep-1 (already bound 2/2) is never stolen by rep-2.
        e2 = self._env(
            "boot_heal",
            [
                _alloc_i("r1-0", "c1-0", "lid-r1"),
                _term_i("r1-1", "c1-1", "lid-r1"),
                *_reqs("r2-", 2, "lid-r2", ts=20),
            ],
            max_w=4,
            rep=2,
        )
        e2.alloc(
            _clouds([("c1-0", "rep-1"), ("c1-healed", "rep-1"), ("c2-0", "rep-2")])
        )
        assert (
            e2.insts()["r2-0"].cloud_instance_id == "c2-0"
            and e2.insts()["r2-1"].status == S_REQ
        )

        # 3. Vanished rep-a1 and non-fillable rep-a2 never corrupt other batches.
        e3 = self._env(
            "multi_vanished",
            [
                _term_i("a1-0", "ca1-0", "lid-a1"),
                _term_i("a1-1", "ca1-1", "lid-a1"),
                _inst("a2-0", S_ALLOC_TO, cid="ca2-0", lid="lid-a2"),
                _run("a3-0", "ca3-0", "na30", "lid-a3"),
                _req("a3-1", "lid-a3", ts=10),
                *_reqs("b-", 2, "lid-b", ts=20),
            ],
            max_w=8,
            rep=2,
        )
        e3.alloc(
            _clouds(
                [
                    ("ca2-0", "rep-a2"),
                    ("ca3-0", "rep-a3"),
                    ("ca3-1", "rep-a3"),
                    ("cb-0", "rep-b"),
                ]
            )
        )
        assert (
            e3.insts()["a3-1"].cloud_instance_id == "ca3-1"
            and e3.insts()["b-0"].cloud_instance_id == "cb-0"
        )

        # 4. Evicted rep-1 drains immediately and occupies full slot without stealing r2.
        e6 = self._env(
            "evicted_drain_and_cap",
            [
                _head(),
                _run("r1-0", "c1-0", "n10", "lid-r1"),
                _term_i("r1-1", "c1-1", "lid-r1"),
                *_reqs("r2-", 2, "lid-r2"),
            ],
            max_w=4,
            rep=2,
        )
        e6.scale(
            _clouds([("c1-0", "rep-1")], head=("c-head", "head")),
            to_term=[_treq("r1-0", nid="n10")],
            to_launch=[_lreq("tpu", 2, "l1")],
        )
        assert e6.events() == [("r1-0", S_STOP_REQ)]

        # 6. Historical torn-down replica in GC window never blocks reusing rep-0.
        hist_td = [(S_ALLOC, 1), (S_TERMING, 2), (S_TERM, 3)]
        er = self._env(
            "reuse_replica_id",
            [
                _term_i("old-0", "cold-0", "lid-old", times=hist_td),
                _term_i("old-1", "cold-1", "lid-old", times=hist_td),
                *_reqs("new-", 2, "lid-new", ts=100),
            ],
            max_w=4,
            rep=2,
        )
        er.alloc(_clouds([("cnew-0", "rep-0")]))
        er.alloc(_clouds([("cnew-0", "rep-0"), ("cnew-1", "rep-0")]))
        assert (
            er.insts()["new-0"].cloud_instance_id,
            er.insts()["new-1"].cloud_instance_id,
        ) == ("cnew-0", "cnew-1")

        # 7. Mid-boot preemption of 1 pod while another stays live still binds remaining 2.
        ep = self._env(
            "mid_boot_preempt", _reqs("p-new-", 4, "lid-p", ts=10), max_w=8, rep=4
        )
        ep.alloc(_clouds([("cpnew-0", "rep-0"), ("cpnew-1", "rep-0")]))
        Reconciler._handle_cloud_instance_terminated(
            ep.im, _clouds([("cpnew-0", "rep-0")])
        )
        ep.alloc(
            _clouds([("cpnew-0", "rep-0"), ("cpnew-2", "rep-0"), ("cpnew-3", "rep-0")])
        )
        assert {ep.insts()[f"p-new-{h}"].cloud_instance_id for h in range(4)} == {
            f"cpnew-{h}" for h in range(4)
        }

    def test_multihost_vanished_mid_boot_reattach_and_teardown_cleanup(self):
        # 8. Sole allocated pod evicted mid-boot: occupancy clamp, fresh priority, staggered reattach.
        van = [(S_ALLOC, 100), (S_TERM, 105)]
        e = self._env(
            "vanished_mid_boot_reattach",
            [
                _head(),
                _term_i("d-new-0", "cdnew-0", "lid-d", times=van),
                *_reqs("d-new-", range(1, 4), "lid-d", ts=90),
                *_reqs("fresh-", 4, "lid-fresh", ts=200),
            ],
            max_w=8,
            rep=4,
        )
        e.scale(
            _clouds([], head=("c-head", "head")), to_launch=[_lreq("tpu", 4, "extra")]
        )
        assert e.sub.events == []
        e.alloc(_clouds([("cfresh-0", "rep-fresh")]))
        e.alloc(
            _clouds(
                [
                    *((f"cfresh-{h}", "rep-fresh") for h in range(4)),
                    ("cdnew-1", "rep-0"),
                ]
            )
        )
        e.alloc(
            _clouds(
                [
                    *((f"cfresh-{h}", "rep-fresh") for h in range(4)),
                    *((f"cdnew-{h}", "rep-0") for h in range(1, 4)),
                ]
            )
        )
        assert {e.insts()[f"d-new-{h}"].cloud_instance_id for h in range(4)} == {
            f"cdnew-{h}" for h in range(4)
        }
        assert {e.insts()[f"fresh-{h}"].cloud_instance_id for h in range(4)} == {
            f"cfresh-{h}" for h in range(4)
        }

        # Same-tick simultaneous arrival routes 4-pod rep-sf and 3-pod rep-sd cleanly.
        es = self._env(
            "vanished_same_tick",
            [
                _term_i("sd-0", "csd-0", "lid-sd", times=van),
                *_reqs("sd-", range(1, 4), "lid-sd", ts=90),
                *_reqs("sf-", 4, "lid-sf", ts=200),
            ],
            max_w=8,
            rep=4,
        )
        es.alloc(
            _clouds(
                [
                    *((f"csf-{h}", "rep-sf") for h in range(4)),
                    *((f"csd-{h}", "rep-sd") for h in range(1, 4)),
                ]
            )
        )
        assert {es.insts()[f"sf-{h}"].cloud_instance_id for h in range(4)} == {
            f"csf-{h}" for h in range(4)
        }
        assert {es.insts()[f"sd-{h}"].cloud_instance_id for h in range(4)} == {
            f"csd-{h}" for h in range(4)
        }

        # 9. Torn-down partial batch fails unallocated REQUESTED -> ALLOCATION_FAILED.
        unsol = [(S_RUN, 1), (S_STOPPED, 2)]
        et = self._env(
            "teardown_sibling_cleanup",
            [
                _stop_i("a-stop", "ca-0", "lid-td", times=unsol),
                _req("a-req", "lid-td"),
                _stop_i("u-stop", "cu-0", times=unsol),
                _alloc_i("u-alloc", "cu-1", "lid-untag"),
                _req("u-req", "lid-untag"),
                _inst("b-drain", S_STOP_REQ, cid="cb-0", nid="nb-0", lid="lid-drain"),
                _req("b-req", "lid-drain"),
            ],
            max_w=12,
            rep=4,
        )
        et.terminate(
            _clouds(
                [
                    ("ca-0", "rep-td"),
                    ("cu-0", "rep-untag"),
                    ("cu-1", "rep-untag"),
                    ("cb-0", "rep-drain"),
                ]
            )
        )
        ti = et.insts()
        assert {
            k: ti[k].status
            for k in ("a-stop", "a-req", "u-stop", "u-alloc", "u-req", "b-req")
        } == {
            "a-stop": S_TERMING,
            "a-req": S_ALLOC_FAIL,
            "u-stop": S_TERMING,
            "u-alloc": S_TERMING,
            "u-req": S_ALLOC_FAIL,
            "b-req": S_REQ,
        }

    def test_multihost_atomic_request_timeout_fails_batch_together(self):
        """Multi-worker REQUESTED batches wait until all remaining REQUESTED rows
        time out, then fail atomically to ALLOCATION_FAILED instead of requeuing
        to QUEUED, while single-host REQUESTED rows still requeue to QUEUED."""
        now_ns = time.time_ns()
        exp_ns = (
            now_ns - (InstanceReconcileConfig().request_status_timeout_s + 60) * s_to_ns
        )
        fresh_ns = now_ns - 5 * s_to_ns
        e = self._env(
            "atomic_timeout",
            [
                *_reqs("s-", 2, "lid-split", ts=exp_ns, step=0),
                *_reqs("s-", range(2, 4), "lid-split", ts=fresh_ns, step=0),
                _alloc_i("e-0", "ce-0", "lid-expired"),
                _alloc_i("e-1", "ce-1", "lid-expired"),
                *_reqs("e-", range(2, 4), "lid-expired", ts=exp_ns, step=0),
                _req("c-0", "lid-cpu", "cpu", ts=exp_ns),
            ],
            extra_nts={"cpu": _nt_cfg("cpu", 4)},
        )
        Reconciler._handle_stuck_instances(
            e.im,
            e.cfg.get_instance_reconcile_config(),
            _logger=MagicMock(),
            replica_sizes={"tpu": 4},
        )
        insts = e.insts()
        assert all(insts[f"s-{h}"].status == S_REQ for h in range(4))
        assert (
            insts["e-2"].status == S_ALLOC_FAIL and insts["e-3"].status == S_ALLOC_FAIL
        )
        assert insts["c-0"].status == S_QUEUED

    def test_multihost_already_terminating_replica_sweeps_late_siblings(self):
        """A replica that already has a TERMINATING member immediately transitions
        late-arriving, RAY_STOP_REQUESTED, and solicited RAY_STOPPED siblings,
        while leaving other replicas intact."""
        now_ns = time.time_ns()
        sol_t = [(S_STOP_REQ, now_ns - 2 * s_to_ns), (S_STOPPED, now_ns - s_to_ns)]
        e = self._env(
            "sweep_term",
            [
                _inst("w-0", S_TERMING, cid="c-0"),
                _run("w-1", "c-1", "n-1"),
                _stop_i("w-2", "c-2", times=sol_t),
                _inst("w-3", S_STOP_REQ, cid="c-3", nid="n-3"),
                _run("b-0", "cb-0", "nb-0"),
                _stop_i("b-1", "cb-1", times=sol_t),
            ],
        )
        cloud = _clouds(
            [
                *((f"c-{h}", "rep-1") for h in range(4)),
                ("cb-0", "rep-2"),
                ("cb-1", "rep-2"),
            ]
        )
        e.terminate(cloud, rep_sizes={"tpu": 4})
        insts = e.insts()
        assert all(insts[f"w-{h}"].status == S_TERMING for h in range(4))
        assert insts["b-0"].status == S_RUN and insts["b-1"].status == S_STOPPED

    def test_multihost_reconciler_kuberay_end_to_end_lifecycle(self):
        """End-to-end Reconciler + KubeRayProvider + CloudInstanceUpdater lifecycle:
        per-replica UUID assignment, single-sync multi-replica launch, atomic
        REQUESTED timeout + idempotent relaunch, and same-tick pending-delete deferral."""
        env = self._kr_single("e2e_kuberay", "tpu", max_r=4, hosts=2, rep=True)

        # Tick 1: Launch 2 replicas -> 2 distinct per-replica UUIDs, 1 sync.
        cloud = env.provider.get_non_terminated()
        env.client.get_calls = 0
        env.tick(to_launch=[_lreq("tpu", 4, "l-2rep")], cloud=cloud)
        reqs = [i for i in env.insts().values() if i.instance_type == "tpu"]
        lids = {i.launch_request_id for i in reqs}
        assert len(reqs) == 4 and len(lids) == 2
        assert all(i.status == S_REQ and i.launch_request_id for i in reqs)
        assert all(sum(i.launch_request_id == lid for i in reqs) == 2 for lid in lids)
        assert env.client.get_calls == 2 and env.wg()["replicas"] == 2
        assert env.provider.poll_errors() == []

        # Tick 2: rep-0 boots; unclaimed 2nd replica times out and relaunches cleanly.
        env.add_pods(env.pod("r0-0", "tpu", "rep-0"), env.pod("r0-1", "tpu", "rep-0"))
        env.tick()
        unclaimed = env.by_status(S_REQ, "tpu")
        assert len(unclaimed) == 2
        env.expire_reqs(unclaimed)
        env.wg()["replicas"] = 1
        env.client.patch_calls.clear()
        env.tick(to_launch=[_lreq("tpu", 2, "l-retry")])
        insts = env.insts()
        assert all(insts[i.instance_id].status == S_ALLOC_FAIL for i in unclaimed)
        assert env.wg()["replicas"] == 2 and len(env.client.patch_calls) == 1

        # Tick 3: Same-tick terminate of rep-0 defers new QUEUED launch cleanly.
        r0 = [i for i in insts.values() if i.cloud_instance_id in {"r0-0", "r0-1"}]
        outdated = TerminationRequest.Cause.OUTDATED
        env.tick(
            to_term=[_treq(i.instance_id, "tpu", i.status, cause=outdated) for i in r0],
            to_launch=[_lreq("tpu", 2, "l-new")],
        )
        assert (
            _count(env.store, S_QUEUED, "tpu") == 2 and not env.provider.poll_errors()
        )

    def test_kuberay_legacy_multihost_timeout_does_not_inflate_replicas(self):
        """A legacy multi-host group (numOfHosts=4, no replica_config) keeps
        spec.replicas=1 across repeated REQUESTED timeouts without inflating."""
        env = self._kr_single("e2e_legacy_timeout", "tpu", max_r=4, hosts=4)
        env.tick(to_launch=[_lreq("tpu", 4, "l-1")])
        assert env.wg()["replicas"] == 1
        for _ in range(2):
            reqs = env.by_status(S_REQ, "tpu")
            assert len(reqs) == 4
            env.expire_reqs(reqs)
            env.tick()
            assert env.wg()["replicas"] == 1

    def test_kuberay_unlabeled_multihost_idle_scaledown_converges(self):
        """Unlabeled multi-host pods (no replica-name label) converge to
        spec.replicas=0 even when RAY_STOPPED arrives across multiple ticks."""
        env = self._kr_single("e2e_unlabeled_sd", "tpu", 1, max_r=2, hosts=4, rep=True)
        env.add_pods(*(env.pod(f"u-{h}", "tpu") for h in range(4)))
        sol = _stopped_times(time.time_ns(), solicited=True)
        self._add_instances(
            env.store,
            [
                *(_stop_i(f"w-{h}", f"u-{h}", times=sol) for h in range(3)),
                _inst("w-3", S_STOPPING, cid="u-3"),
            ],
        )
        env.tick()
        assert env.wg()["replicas"] == 0

        env.rm_pods(lambda n: n in {"u-0", "u-1", "u-2"})
        env.wg()["scaleStrategy"] = {"workersToDelete": []}
        _, ver = env.store.get_instances()
        env.store.batch_upsert_instances([_stop_i("w-3", "u-3", times=sol)], ver)
        env.tick()
        assert env.wg()["replicas"] == 0
        assert env.wg()["scaleStrategy"]["workersToDelete"] == ["u-3"]

    def test_kuberay_single_host_in_step_multi_tick_lifecycle(self):
        """Real KubeRayProvider + Reconciler single-host multi-tick lifecycle:
        consecutive launches before pods appear, REQUESTED timeout retry,
        terminate with launch in flight, and externally created pod adoption."""
        env = self._kr_single("e2e_single_host", "cpu", max_r=5, res={"CPU": 2})
        for rep in (1, 2):
            env.tick(to_launch=[_lreq("cpu", 1, f"l-{rep}")])
            assert env.wg()["replicas"] == rep

        reqs = env.by_status(S_REQ, "cpu")
        ret_id, ret_lid = reqs[1].instance_id, reqs[1].launch_request_id
        env.expire_reqs([reqs[1]])
        env.tick()
        insts = env.insts()
        assert (
            insts[ret_id].status == S_REQ and insts[ret_id].launch_request_id == ret_lid
        )
        assert env.wg()["replicas"] == 2

        env.add_pods(env.pod("cpu-0", "cpu"))
        env.tick()
        assert env.wg()["replicas"] == 2

        cpu0 = next(i for i in env.insts().values() if i.cloud_instance_id == "cpu-0")
        env.tick(
            to_term=[
                _treq(
                    cpu0.instance_id,
                    "cpu",
                    cpu0.status,
                    cause=TerminationRequest.Cause.OUTDATED,
                )
            ],
            to_launch=[_lreq("cpu", 1, "l-after-del")],
        )
        assert env.wg()["replicas"] == 1 and not env.provider.poll_errors()
        assert _count(env.store, S_QUEUED, "cpu") >= 1

        env.rm_pods(
            lambda n: n == "cpu-0",
            add=[env.pod("cpu-1", "cpu"), env.pod("cpu-ext", "cpu")],
        )
        env.wg()["scaleStrategy"] = {"workersToDelete": []}
        env.tick()
        assert {"cpu-1", "cpu-ext"} <= {
            i.cloud_instance_id for i in env.by_status(S_ALLOC, "cpu")
        }
        assert env.wg()["replicas"] == 3 and not env.provider.poll_errors()

    def test_kuberay_pod_loss_recreates_new_replica_end_to_end(self):
        """Matches kuberay#5526 pod-loss behavior: when a mid-boot replica loses
        a pod, KubeRay deletes the entire replica and creates a fresh replica with
        a new replica name and pod names; Ray recovers via the vanished-batch path."""
        env = self._kr_single("e2e_kuberay_5526", "tpu", max_r=4, hosts=2, rep=True)
        env.tick(to_launch=[_lreq("tpu", 2, "l-1")])
        assert env.wg()["replicas"] == 1
        env.add_pods(env.pod("r0-0", "tpu", "rep-0"))
        env.tick()
        env.rm_pods(lambda n: n == "r0-0")
        env.tick()
        env.add_pods(env.pod("r1-0", "tpu", "rep-1"), env.pod("r1-1", "tpu", "rep-1"))
        env.tick()
        assert {i.cloud_instance_id for i in env.by_status(S_ALLOC, "tpu")} == {
            "r1-0",
            "r1-1",
        }
        assert _count(env.store, S_REQ, "tpu") == 0
        assert env.wg()["replicas"] == 1 and not env.provider.poll_errors()

    @pytest.mark.parametrize("replica_id", ["rep-0", None])
    @pytest.mark.parametrize(
        "teardown_mode",
        ["ray_stopped", "same_tick_draining", "post_delete_skipped_tick"],
    )
    def test_kuberay_raylet_restart_preserves_launch_request_id_and_cleans_siblings(
        self, replica_id, teardown_mode
    ):
        """Mid-boot raylet restarts preserve launch_request_id on the restarted
        IM row so any subsequent teardown atomically fails sibling REQUESTED
        rows and lets a clean replacement launch without phantom unclaimed slots."""
        env = self._kr_single(
            f"e2e_restart_lid_{replica_id}_{teardown_mode}",
            "tpu",
            max_r=1,
            hosts=4,
            rep=True,
        )
        recorded_unclaimed = []
        orig_apply = env.provider._apply_reconcile_step_context

        def _spy_apply(ctx):
            recorded_unclaimed.append(
                {nt: dict(lids) for nt, lids in ctx.unclaimed_replicas_by_lid.items()}
            )
            return orig_apply(ctx)

        env.provider._apply_reconcile_step_context = _spy_apply

        # Tick 1: Launch 1 multi-host replica (4 workers sharing lid1).
        env.tick(to_launch=[_lreq("tpu", 4, "l-1")])
        lid1 = env.by_status(S_REQ, "tpu")[0].launch_request_id
        assert lid1 and env.wg()["replicas"] == 1

        # Tick 2: Pod p0 joins Ray; 3 siblings stay REQUESTED.
        env.add_pods(env.pod("p0", "tpu", replica_id))
        rns = [bytes([ord("a") + i]) * 28 for i in range(4)]
        env.tick(rs=env.rs(_node(rns[0], "p0")))
        orig_row_id = next(
            i.instance_id for i in env.insts().values() if i.cloud_instance_id == "p0"
        )

        if teardown_mode == "same_tick_draining":
            env.tick(
                rs=env.rs(
                    _node(rns[0], "p0", status=NodeStatus.DEAD),
                    _node(rns[1], "p0", status=NodeStatus.DRAINING),
                )
            )
            insts = env.insts()
            assert insts[orig_row_id].status == S_TERM
            dr = next(
                i
                for i in insts.values()
                if i.cloud_instance_id == "p0" and i.instance_id != orig_row_id
            )
            assert dr.status == S_STOPPING and dr.launch_request_id == lid1
            assert (
                sum(
                    i.launch_request_id == lid1 and i.status == S_ALLOC_FAIL
                    for i in insts.values()
                )
                == 3
            )
            assert not env.provider.poll_errors()
            return

        # 3x consecutive mid-boot raylet restarts keep launch_request_id == lid1.
        for r_idx in range(1, 4):
            st_nodes = [
                _node(
                    rns[j],
                    "p0",
                    status=NodeStatus.RUNNING if j == r_idx else NodeStatus.DEAD,
                )
                for j in range(r_idx + 1)
            ]
            env.tick(rs=env.rs(*st_nodes))
        insts, ver = env.store.get_instances()
        assert insts[orig_row_id].status == S_TERM
        restarted = next(i for i in env.by_status(S_RUN) if i.cloud_instance_id == "p0")
        assert restarted.launch_request_id == lid1

        if teardown_mode == "ray_stopped":
            env.tick(
                rs=env.rs(
                    *(_node(rns[j], "p0", status=NodeStatus.DEAD) for j in range(4))
                )
            )
        else:
            prior = [
                (h.instance_status, h.timestamp_ns) for h in restarted.status_history
            ]
            now_ns = max(time.time_ns(), prior[-1][1] + 1)
            upd = _inst(
                restarted.instance_id,
                S_TERMING,
                cid="p0",
                lid=lid1,
                nid=restarted.node_id,
                times=[*prior, (S_TERMING, now_ns)],
            )
            ok, _ = env.store.batch_upsert_instances(
                [upd], expected_storage_version=ver
            )
            assert ok
        env.rm_pods(lambda n: n == "p0")
        env.wg()["replicas"] = 0

        # Replacement tick: siblings fail cleanly and fresh 4-worker replica launches.
        env.tick(to_launch=[_lreq("tpu", 4, "l-2")])
        insts = env.insts()
        assert insts[restarted.instance_id].status == S_TERM
        assert (
            sum(
                i.launch_request_id == lid1 and i.status == S_ALLOC_FAIL
                for i in insts.values()
            )
            == 3
        )
        view = MultiHostReplicaView.build(
            list(insts.values()), env.provider.get_non_terminated(), {"tpu": 4}
        )
        assert (
            view.vanished_cids_by_lid == {}
            and recorded_unclaimed[-1].get("tpu", {}) == {}
        )
        fresh = env.by_status(S_REQ, "tpu")
        assert len(fresh) == 4 and {i.launch_request_id for i in fresh} != {lid1}
        assert env.wg()["replicas"] == 1 and not env.provider.poll_errors()

    def test_raylet_restart_head_isolation_and_non_teardown_view_invariants(self):
        """Negative counter-cases: head raylet adoption does not inherit worker
        launch_request_id, and RAY_STOP_REQUESTED / external pod loss / shadowed
        RAY_STOPPED do not falsely mark a launch batch torn down."""
        e = self._env(
            "restart_head_isolation",
            [_run("w0", "p-head", binary_to_hex(b"a" * 28), "lid-worker", "head")],
        )
        head_rn = _node(
            b"b" * 28, "p-head", "head", res={"node:__internal_head__": 1.0}
        )
        Reconciler._handle_extra_cloud_instances_from_ray_nodes(e.im, [head_rn])
        adopted = next(i for i in e.insts().values() if i.instance_id != "w0")
        assert adopted.node_kind == NodeKind.HEAD and adopted.launch_request_id == ""

        view_live = MultiHostReplicaView.build(
            [
                _inst("r-stop-req", S_STOP_REQ, cid="p0", lid="lid-1"),
                _stop_i("r-shadowed", "p0", "lid-1"),
                _req("r-req", "lid-1"),
            ],
            _clouds([("p0", "rep-0")]),
            {"tpu": 4},
        )
        assert ("tpu", "lid-1") not in view_live.torn_down_lids

        ext_t = [(S_ALLOC, 100), (S_RUN, 110), (S_TERM, 120)]
        view_ext = MultiHostReplicaView.build(
            [_term_i("r-ext", "p0", "lid-1", times=ext_t), _req("r-req", "lid-1")],
            {},
            {"tpu": 4},
        )
        assert ("tpu", "lid-1") not in view_ext.torn_down_lids
        assert view_ext.vanished_cids_by_lid == {("tpu", "lid-1"): {"p0"}}

    def test_gc_retains_open_batch_terminal_rows_with_cross_nt_isolation(self):
        """GC retains expired terminal tagged rows for an open (node_type,
        launch_request_id) batch, collects unrelated and cross-node-type rows,
        and deletes retained rows once the batch closes."""
        now_ns = time.time_ns()
        exp_ns = now_ns - 60 * s_to_ns
        gc_cfg = InstanceReconcileConfig(
            terminated_instance_gc_retention_s=10, request_status_timeout_s=600
        )
        td_t = [(S_ALLOC, exp_ns - 10), (S_TERMING, exp_ns - 5), (S_TERM, exp_ns)]
        e = self._env(
            "gc_open_batch_cross_nt",
            [
                _req("b-req", "shared-lid", "tpu-b", ts=now_ns - 5 * s_to_ns),
                _term_i("b-term-td", "p1", "shared-lid", "tpu-b", times=td_t),
                _term_i(
                    "a-term", "p0", "shared-lid", "tpu-a", times=[(S_TERM, exp_ns)]
                ),
                _term_i(
                    "done-0", "p-done", "lid-done", "tpu-b", times=[(S_TERM, exp_ns)]
                ),
            ],
        )
        Reconciler._gc_terminated_instances(e.im, gc_cfg, [])
        insts, ver = e.store.get_instances()
        assert "b-term-td" in insts and "a-term" not in insts and "done-0" not in insts

        view = MultiHostReplicaView.build(list(insts.values()), {}, {"tpu-b": 4})
        assert (
            "tpu-b",
            "shared-lid",
        ) in view.torn_down_lids and view.vanished_cids_by_lid == {}

        closed = _inst(
            "b-req",
            S_ALLOC_FAIL,
            "tpu-b",
            lid="shared-lid",
            times=[(S_REQ, now_ns - 5 * s_to_ns), (S_ALLOC_FAIL, now_ns)],
        )
        ok, _ = e.store.batch_upsert_instances([closed], expected_storage_version=ver)
        assert ok
        Reconciler._gc_terminated_instances(e.im, gc_cfg, [])
        assert "b-term-td" not in e.insts()

    def test_multihost_reused_cid_preserves_vanished_slot_across_node_types(self):
        """When p0 from (tpu-a, rep-1, lid-1) vanishes and another node type
        owns p0, rep-1 keeps p0 in rep_bound_cids_by_lid so owed_batch_slots
        stays exact and lid-1 never claims rep-2."""
        rows = [
            _term_i("r1-0", "p0", "lid-1", "tpu-a"),
            _run("r1-1", "p1", lid="lid-1", nt="tpu-a"),
            _run("r2-0", "p0", lid="lid-2", nt="tpu-b"),
        ]
        cloud = _clouds([("p0", "tpu-b", "rep-2"), ("p1", "tpu-a", "rep-1")])
        view = MultiHostReplicaView.build(rows, cloud, {"tpu-a": 4, "tpu-b": 4})
        assert view.rep_bound_cids_by_lid[(("tpu-a", "rep-1"), "lid-1")] == {"p0", "p1"}
        assert view.owed_batch_slots("tpu-a", "rep-1", "lid-1", 4) == 2
        assert view.claimed_reps_by_lid[("tpu-a", "lid-1")] == {"rep-1"}
        assert (
            view.rep_lids[("tpu-b", "rep-2")] == {"lid-2"}
            and ("tpu-a", "rep-2") not in view.rep_lids
        )

    def test_multihost_reused_cid_live_row_cross_node_type_isolation(self):
        """Cross-node-type live and teardown rows referencing a cloud_instance_id
        now owned by another node type must not attach to the foreign replica,
        suppress teardown propagation, or terminate the other node type's pod."""
        cloud_b = _clouds([("p0", "tpu-b", "rep-0")])
        rsizes = {"tpu-a": 2, "tpu-b": 2}
        rb_live = _run(
            "rb-live",
            "p0",
            lid="lid-b",
            nt="tpu-b",
            times=[(S_ALLOC, 200), (S_RUN, 210)],
        )

        ra_stale = _run(
            "ra-stale",
            "p0",
            lid="lid-a",
            nt="tpu-a",
            times=[(S_ALLOC, 100), (S_RUN, 110)],
        )
        v1 = MultiHostReplicaView.build([ra_stale, rb_live], cloud_b, rsizes)
        assert ("tpu-a", "rep-0") not in v1.rep_lids and (
            "tpu-a",
            "lid-a",
        ) not in v1.claimed_reps_by_lid
        assert v1.rep_lids[("tpu-b", "rep-0")] == {"lid-b"} and v1.claimed_reps_by_lid[
            ("tpu-b", "lid-b")
        ] == {"rep-0"}

        ra_td = _inst(
            "ra-stale-td",
            S_TERMING,
            "tpu-a",
            cid="p0",
            lid="lid-a",
            times=[(S_ALLOC, 100), (S_TERMING, 120)],
        )
        v2 = MultiHostReplicaView.build([ra_td, rb_live], cloud_b, rsizes)
        assert ("tpu-a", "rep-0") not in v2.rep_lids and (
            "tpu-a",
            "lid-a",
        ) not in v2.claimed_reps_by_lid
        assert ("tpu-a", "lid-a") in v2.torn_down_lids and (
            "tpu-b",
            "lid-b",
        ) not in v2.torn_down_lids
        assert v2.rep_lids[("tpu-b", "rep-0")] == {"lid-b"}

        ra_stop = _stop_i(
            "ra-stopped",
            "p0",
            "lid-a",
            "tpu-a",
            times=[(S_ALLOC, 100), (S_STOPPED, 120)],
        )
        ra_req = _req("ra-req", "lid-a", "tpu-a", ts=90)
        v3 = MultiHostReplicaView.build([ra_stop, ra_req, rb_live], cloud_b, rsizes)
        assert ("tpu-a", "lid-a") in v3.torn_down_lids and (
            "tpu-b",
            "lid-b",
        ) not in v3.torn_down_lids
        assert "p0" in v3.active_cids and v3.rep_lids[("tpu-b", "rep-0")] == {"lid-b"}

        mock_prov = MagicMock()
        cfg = _mk_cfg(
            {"tpu-a": _nt_cfg("tpu-a", 4, 2), "tpu-b": _nt_cfg("tpu-b", 4, 2)}
        )
        e = self._env(
            "reused_cid_cross_nt_ray_stopped",
            [ra_stop, ra_req, rb_live],
            subs=[CloudInstanceUpdater(mock_prov)],
        )
        e.terminate(cloud_b, cfg=cfg)
        insts = e.insts()
        assert (
            insts["ra-stopped"].status,
            insts["ra-req"].status,
            insts["rb-live"].status,
        ) == (S_TERM, S_ALLOC_FAIL, S_RUN)
        assert all(ev.new_instance_status != S_TERMING for ev in e.sub.events)
        mock_prov.terminate.assert_not_called()

    def test_multihost_reused_cid_replica_key_and_partial_term_cross_nt_isolation(self):
        """Verify get_replica_key rejects cross-node-type and HEAD cloud
        instances and _filter_partial_replica_terminations scopes cid sets by
        node type."""
        rsizes = {"tpu-a": 2, "tpu-b": 2}
        a_inst = _run("a-inst", "p0", nt="tpu-a")
        assert get_replica_key(a_inst, _clouds([("p0", "tpu-a", "rep-0")]), rsizes) == (
            "tpu-a",
            "rep-0",
        )
        assert (
            get_replica_key(a_inst, _clouds([("p0", "tpu-b", "rep-0")]), rsizes) is None
        )

        head_cloud = {"p0": _cloud("p0", "tpu-a", "rep-0", kind=NodeKind.HEAD)}
        assert get_replica_key(a_inst, head_cloud, rsizes) is None
        hv = MultiHostReplicaView.build(
            [
                _term_i(
                    "a-term",
                    "p0",
                    "lid-1",
                    "tpu-a",
                    times=[(S_ALLOC, 100), (S_TERM, 120)],
                ),
                _req("a-req", "lid-1", "tpu-a", ts=90),
            ],
            head_cloud,
            rsizes,
        )
        assert (
            hv.vanished_cids_by_lid[("tpu-a", "lid-1")] == {"p0"}
            and ("tpu-a", "rep-0") not in hv.rep_assigned_cids
        )

        cfg = _mk_cfg(
            {"tpu-a": _nt_cfg("tpu-a", 4, 2), "tpu-b": _nt_cfg("tpu-b", 4, 2)}
        )
        e = self._env(
            "reused_cid_rep_key_sweep",
            [
                _inst("a-stale", S_TERMING, "tpu-a", cid="p0"),
                _run("pa0", "pa0", nt="tpu-a"),
                _run("pa1", "pa1", nt="tpu-a"),
                _run("b-live", "p0", nt="tpu-b"),
            ],
        )
        e.terminate(
            _clouds(
                [
                    ("p0", "tpu-b", "rep-0"),
                    ("pa0", "tpu-a", "rep-0"),
                    ("pa1", "tpu-a", "rep-0"),
                ]
            ),
            cfg=cfg,
        )
        assert {e.insts()[k].status for k in ("pa0", "pa1", "b-live")} == {S_RUN}

        rep_a = _clouds([("p0", "tpu-a", "rep-a"), ("p1", "tpu-a", "rep-a")])
        a0, a1 = _run("a0", "p0", nt="tpu-a"), _run("a1", "p1", nt="tpu-a")
        b_run = _run("b-stale", "p1", nt="tpu-b")
        b_term = _inst("b-term", S_TERMING, "tpu-b", cid="p1")
        r_a0, r_a1, r_b = (
            _treq("a0", "tpu-a"),
            _treq("a1", "tpu-a"),
            _treq("b-stale", "tpu-b"),
        )

        im_a = [a0, a1, b_run]
        assert [
            r.instance_id
            for r in Reconciler._filter_partial_replica_terminations(
                [r_a0, r_b], im_a, {i.instance_id: i for i in im_a}, rep_a, rsizes
            )
        ] == ["b-stale"]
        im_b = [a0, b_term]
        assert (
            Reconciler._filter_partial_replica_terminations(
                [r_a0], im_b, {i.instance_id: i for i in im_b}, rep_a, rsizes
            )
            == []
        )
        assert {
            r.instance_id
            for r in Reconciler._filter_partial_replica_terminations(
                [r_a0, r_a1], [a0, a1], {"a0": a0, "a1": a1}, rep_a, rsizes
            )
        } == {"a0", "a1"}

    def test_replica_view_cache_invalidates_on_im_update(self):
        """Reconciler reuses one replica view per unchanged IM version within a
        tick and invalidates immediately after teardown updates."""
        prov = MagicMock()
        base_cloud = _clouds([("p0", "rep-0"), ("p1", "rep-0")], head=("h0", "head"))
        prov.get_non_terminated.return_value = base_cloud
        prov.poll_errors.return_value = []
        e = self._env(
            "replica_view_cache_test",
            [
                _head("head-0", cid="h0", nid=binary_to_hex(b"h0")),
                _run("w0", "p0", binary_to_hex(b"n0"), "lid-0"),
                _run("w1", "p1", binary_to_hex(b"n1"), "lid-0"),
            ],
            max_w=6,
            rep=2,
            subs=[CloudInstanceUpdater(prov)],
        )
        rs = _crs(
            _node(b"h0", "h0", nt=""),
            _node(b"n0", "p0", nt=""),
            _node(b"n1", "p1", nt=""),
        )
        mon, calls = CloudResourceMonitor(), [0]
        orig_build = MultiHostReplicaView.build

        def _counting_build(*args, **kwargs):
            calls[0] += 1
            return orig_build(*args, **kwargs)

        with mock.patch.object(
            MultiHostReplicaView, "build", side_effect=_counting_build
        ):
            self.run_tick(
                e.im,
                e.cfg,
                cloud_provider=prov,
                ray_state=rs,
                cloud_instances=base_cloud,
                cloud_resource_monitor=mon,
            )
            assert calls[0] == 1

            e.add([_stop_i("s0", "p2", "lid-td"), _req("s1", "lid-td")])
            prov.update_reconcile_step.reset_mock()
            self.run_tick(
                e.im,
                e.cfg,
                cloud_provider=prov,
                ray_state=rs,
                cloud_instances={**base_cloud, "p2": _cloud("p2", "tpu", "rep-td")},
                cloud_resource_monitor=mon,
            )
            last_ctx = prov.update_reconcile_step.call_args.args[0]
            assert "lid-td" not in last_ctx.unclaimed_replicas_by_lid["tpu"]
            assert (e.insts()["s0"].status, e.insts()["s1"].status) == (
                S_TERMING,
                S_ALLOC_FAIL,
            )

    @pytest.mark.parametrize(
        "unlabeled_live,max_workers,requested_count,expected_queued",
        [
            (3, 12, 5, 5),
            (3, 12, 4, 1),
            (3, 12, 1, 1),
            (3, 8, 9, 5),
            (2, 12, 1, 0),
            (2, 12, 6, 6),
        ],
    )
    def test_unlabeled_gap_launch_preserves_additional_whole_replica(
        self, unlabeled_live, max_workers, requested_count, expected_queued
    ):
        """When an unlabeled multi-host group has a sub-replica gap, requesting
        gap + k * size workers must queue all requested aligned workers without
        dropping a full replica."""
        rows = [
            _head(nid=binary_to_hex(b"h" * 28)),
            *(
                _run(f"u-{i}", f"cu-{i}", _nid_hex(f"n{i}"))
                for i in range(unlabeled_live)
            ),
        ]
        e = self._env(
            f"unlabeled_gap_{unlabeled_live}_{max_workers}_{requested_count}",
            rows,
            max_w=max_workers,
            rep=4,
        )
        cloud = _clouds(
            [(f"cu-{i}", None) for i in range(unlabeled_live)], head=("c-head", "head")
        )
        e.scale(cloud, to_launch=[_lreq("tpu", requested_count, "l-gap")])
        assert _count(e.store, S_QUEUED, "tpu") == expected_queued

    def test_worker_replica_id_and_replica_view_domain_methods(self):
        """Verify get_worker_replica_id guards and MultiHostReplicaView
        domain mutation/query helpers."""
        w_inst = _run("w0", "p0", nt="tpu-a")
        h_inst = _head("h0", "tpu-a", "p0")
        m_cloud = _cloud("p0", "tpu-a", "rep-0")
        assert get_worker_replica_id(w_inst, m_cloud) == "rep-0"
        for inst, ci in (
            (h_inst, m_cloud),
            (w_inst, _cloud("p0", "tpu-b", "rep-0")),
            (w_inst, _cloud("p0", "tpu-a", "rep-0", kind=NodeKind.HEAD)),
            (w_inst, _cloud("p0", "tpu-a", None)),
            (None, m_cloud),
            (w_inst, None),
        ):
            assert get_worker_replica_id(inst, ci) is None

        view = MultiHostReplicaView()
        for attr in (
            "rep_assigned_cids",
            "rep_lids",
            "rep_bound_cids_by_lid",
            "rep_occupying",
            "claimed_reps_by_lid",
            "requested_by_lid",
            "vanished_cids_by_lid",
        ):
            assert type(getattr(view, attr)) is dict
        assert view.owed_batch_slots("tpu-a", "rep-missing", "lid-missing", 4) == 0
        assert not view.has_pending_backfill_for_replica("tpu-a", "rep-missing", 4)
        assert not view.is_partial_vanished_batch("tpu-a", "lid-missing", 4)
        assert not view.is_surplus_batch("tpu-a", "lid-missing", 4)
        assert view.rep_lids == {} and view.requested_by_lid == {}

        view.requested_by_lid[("tpu-a", "lid-1")] = 2
        view.vanished_cids_by_lid[("tpu-a", "lid-1")] = {"p-old"}
        assert view.is_partial_vanished_batch("tpu-a", "lid-1", size=4)
        assert not view.is_surplus_batch("tpu-a", "lid-1", size=4)
        assert view.unclaimed_replicas_by_lid({"tpu-a": 4}) == {"tpu-a": {}}

        view.requested_by_lid[("tpu-a", "lid-1")] = 3
        assert view.unclaimed_replicas_by_lid({"tpu-a": 4}) == {"tpu-a": {"lid-1": 1}}

        view.consume_requested_slot("tpu-a", "lid-1")
        assert view.requested_by_lid[("tpu-a", "lid-1")] == 2
        view.claim_replica_slot("tpu-a", "rep-1", "lid-1", "p-live")
        assert ("tpu-a", "rep-1") in view.rep_assigned_cids
        assert view.rep_bound_cids_by_lid[(("tpu-a", "rep-1"), "lid-1")] == {
            "p-old",
            "p-live",
        }
        assert not view.is_partial_vanished_batch("tpu-a", "lid-1", size=4)
        assert view.has_pending_backfill_for_replica("tpu-a", "rep-1", size=4)
        assert not view.is_surplus_batch("tpu-a", "lid-1", size=4)

        view.claim_replica_slot("tpu-a", "rep-1", "lid-1", "p-live-2")
        view.claim_replica_slot("tpu-a", "rep-1", "lid-1", "p-live-3")
        assert not view.has_pending_backfill_for_replica("tpu-a", "rep-1", size=4)
        assert view.is_surplus_batch("tpu-a", "lid-1", size=4)
        for _ in range(3):
            view.consume_requested_slot("tpu-a", "lid-1")
        assert view.requested_by_lid[("tpu-a", "lid-1")] == 0

    def test_replica_view_pop_candidate_uncovered_slots_and_unlabeled_gap(self):
        """Direct unit tests for pop_matching_candidate, uncovered_replica_slots_by_type,
        and unlabeled_backfill_gap."""
        view = MultiHostReplicaView(
            requested_by_lid={("tpu", "lid-a"): 4, ("tpu", "lid-b"): 2},
            rep_occupying={("tpu", "rep-deg"): 3},
            rep_assigned_cids={("tpu", "rep-deg"): {"p0", "p1", "p2"}},
            unlabeled_occupying_cids={"tpu-u": {f"u-{i}" for i in range(11)}},
        )
        assert view.uncovered_replica_slots_by_type({"tpu": 4}) == {"tpu": 1}
        assert view.unlabeled_backfill_gap("tpu-u", 4) == 1
        assert view.unlabeled_backfill_gap("tpu-u", 4, extra_queued=1) == 0
        assert view.unlabeled_backfill_gap("tpu", 4) == 0

        cands = [_cloud("c0", "tpu", "rep-new"), _cloud("c1", "tpu", "rep-new")]
        assert view.pop_matching_candidate("tpu", "lid-b", 4, cands) is None
        popped = view.pop_matching_candidate("tpu", "lid-a", 4, cands)
        assert popped is not None and popped.cloud_instance_id == "c1"
        assert ("tpu", "rep-new") in view.rep_assigned_cids and view.requested_by_lid[
            ("tpu", "lid-a")
        ] == 3

    def test_legacy_multihost_unaligned_demand_no_failed_row_churn(self):
        """Repeating unaligned demand (5 tasks on numOfHosts=4 without replica_config)
        with real ResourceDemandScheduler produces 0 ALLOCATION_FAILED rows across
        300 ticks."""
        env = self._kr_single("tg1_r1", "tpu", max_r=4, hosts=4)
        sched, wnodes = ResourceDemandScheduler(), []

        def state():
            return env.rs(
                *wnodes, pending=[_pending({"CPU": 4}, max(0, 5 - len(wnodes)))]
            )

        env.tick(sched=sched, rs=state())
        for i in range(4):
            env.add_pods(env.pod(f"tpu-{i}", "tpu", "rep-0"))
            wnodes.append(
                _node(
                    _nid(f"w{i}", b"\0"), f"tpu-{i}", res={"CPU": 4}, avail={"CPU": 0}
                )
            )
        for _ in range(299):
            env.tick(sched=sched, rs=state())
        assert env.wg()["replicas"] == 1
        assert _status_counts(env.store, "tpu") == {"RAY_RUNNING": 4, "REQUESTED": 1}

    def test_single_host_in_step_not_older_than_and_genuine_delete(self):
        """Reconciler tick forwards NotOlderThan on in-step pod LIST and shrinks
        observed count when operator deletions advance resourceVersion."""
        env = self._kr_single("tg2_r2", "cpu", 5, max_r=10, hosts=1)
        env.add_pods(*(env.pod(f"cpu-{i}", "cpu") for i in range(5)), rv="10")
        env.tick()

        real_get, seen_paths = env.client.get, []

        def spy_get(path):
            if "pods" in path:
                seen_paths.append(path)
            return real_get(path)

        env.client.get = spy_get
        env.client.patch_calls.clear()
        env.tick(to_launch=[_lreq("cpu", 1, "l-6")])
        env.client.get = real_get
        assert any(
            "resourceVersion=10&resourceVersionMatch=NotOlderThan" in p
            for p in seen_paths
        )
        assert env.wg()["replicas"] == 6 and len(env.client.patch_calls) == 1

        env.add_pods(env.pod("cpu-5", "cpu"), rv="11")
        env.tick()
        lists = {"n": 0}

        def genuine_del_get(path):
            out = real_get(path)
            if "pods" in path:
                lists["n"] += 1
                if lists["n"] > 1:
                    return {
                        "metadata": {"resourceVersion": "12"},
                        "items": [
                            p for p in out["items"] if p["metadata"]["name"] != "cpu-5"
                        ],
                    }
            return out

        env.client.get = genuine_del_get
        env.client.patch_calls.clear()
        env.tick(to_launch=[_lreq("cpu", 1, "l-refill")])
        env.client.get = real_get
        assert env.wg()["replicas"] == 6 and env.client.patch_calls == []

    def test_invalid_num_of_hosts_terminate_fails_closed_across_ticks(self):
        """Worker group with explicit numOfHosts=0 rejects termination without
        patching workersToDelete across repeated reconcile ticks."""
        env = self._kr_single("tg3_r3", "cpu", 2, max_r=5, hosts=0)
        env.add_pods(env.pod("cpu-a", "cpu"), env.pod("cpu-b", "cpu"))
        live_b = _node(b"b" * 28, "cpu-b", "cpu")
        env.tick(rs=env.rs(_node(b"a" * 28, "cpu-a", "cpu", NodeStatus.DEAD), live_b))
        assert env.client.patch_calls == []
        for _ in range(15):
            env.tick(rs=env.rs(live_b))
        assert env.client.patch_calls == [] and env.wg()["replicas"] == 2
        st = {
            i.cloud_instance_id: i.status
            for i in env.insts().values()
            if i.instance_type == "cpu"
        }
        assert (
            st["cpu-a"] in (S_TERMING, Instance.TERMINATION_FAILED)
            and st["cpu-b"] == S_RUN
        )

    def test_pending_delete_provider_error_defers_launch_and_exits_step(self):
        """Transient API failure in get_node_types_with_pending_deletes logs a warning,
        defers QUEUED launches, completes GC/metrics/state, and exits reconcile_step
        cleanly."""
        env = self._kr_single(
            "tg4_r4", "cpu", 1, max_r=10, hosts=1, pods=[_pod("cpu-0", "cpu")]
        )
        self._add_instances(
            env.store, [_term_i("expired-term", nt="cpu", times=[(S_TERM, 1)])]
        )
        env.tick()
        self._add_instances(
            env.store, [_term_i("expired-term-2", nt="cpu", times=[(S_TERM, 1)])]
        )
        real_get, gets = env.client.get, {"n": 0}

        def flaky_get(path):
            gets["n"] += 1
            if gets["n"] == 3:
                raise RuntimeError("transient apiserver error")
            return real_get(path)

        env.client.get = flaky_get
        mock_log, metrics = MagicMock(), MagicMock()
        state = env.tick(
            to_launch=[_lreq("cpu", 1, "l-1")], metrics=metrics, log=mock_log
        )
        env.client.get = real_get
        assert env.provider._active_step is None and mock_log.warning.called
        assert metrics.report_instances.called and state.autoscaler_state_version > 0
        assert "expired-term-2" not in env.insts()
        assert _status_counts(env.store, "cpu") == {"ALLOCATED": 1, "QUEUED": 1}

        env.tick()
        assert _status_counts(env.store, "cpu") == {"ALLOCATED": 1, "REQUESTED": 1}

        boom = MagicMock()
        boom.schedule.side_effect = RuntimeError("scheduler boom")
        with pytest.raises(RuntimeError, match="scheduler boom"):
            env.tick(sched=boom)
        assert env.provider._active_step is None

    def test_real_scheduler_multihost_and_partial_queued_cancellation(self):
        """Real ResourceDemandScheduler scales KubeRay multi-host groups up and down
        cleanly, and partial QUEUED cancellation with internal replica_config rounds
        remaining QUEUED rows to whole replicas."""
        env = self._kr_single(
            "tg5_real_sched", "tpu", 2, min_r=1, max_r=3, hosts=4, idle_s=10.0
        )
        env.add_pods(
            *(env.pod(f"r0-{i}", "tpu", "rep-0") for i in range(4)),
            *(env.pod(f"r1-{i}", "tpu", "rep-1") for i in range(4)),
        )
        env.cfg._configs["idle_timeout_s"] = 10.0
        order = [(r, h) for h in range(4) for r in ("0", "1")]
        idle_ns = [
            _node(
                _nid(f"n{idx}", b"\0"),
                f"r{r}-{h}",
                status=NodeStatus.IDLE,
                res={"CPU": 4},
                avail={"CPU": 4},
                idle_ms=(20 + idx) * 1000,
            )
            for idx, (r, h) in enumerate(order)
        ]
        env.tick(sched=ResourceDemandScheduler(), rs=env.rs(*idle_ns))
        assert _count(env.store, S_STOP_REQ, "tpu") == 4

        env2 = self._kr_single("tg5_partial_queued", "tpu", max_r=3, hosts=4, rep=True)
        env2.cfg._configs.update(upscaling_speed=0.0, max_concurrent_launches=10)
        env2.tick(to_launch=[_lreq("tpu", 12, "l-12")])
        qids = sorted(i.instance_id for i in env2.by_status(S_QUEUED))
        assert len(qids) == 8
        cap_cause = TerminationRequest.Cause.MAX_NUM_NODE_PER_TYPE
        env2.tick(
            to_term=[_treq(q, "tpu", S_QUEUED, cause=cap_cause) for q in qids[:2]]
        )
        assert env2.wg()["replicas"] == 2 and _count(env2.store, S_QUEUED) == 0

        env2.tick(to_launch=[_lreq("tpu", 4, "l-rep3")])
        assert env2.wg()["replicas"] == 2 and _count(env2.store, S_QUEUED) == 4
        env2.add_pods(*(env2.pod(f"r0-{i}", "tpu", "rep-0") for i in range(4)), rv="2")
        env2.tick()
        assert env2.wg()["replicas"] == 3

    @pytest.mark.parametrize("request_count", [4, 1])
    def test_unlabeled_pods_with_replica_config_refills_single_pod_loss(
        self, request_count
    ):
        """Losing one unlabeled pod at maxReplicas (11/12) or below maxReplicas (7/8)
        refills back to the exact target without flooring to 0 or overshooting."""
        env = self._kr_single(
            f"tg6_r6_{request_count}", "tpu", 3, max_r=3, hosts=4, rep=True
        )
        env.add_pods(*(env.pod(f"u-{i}", "tpu") for i in range(12)))
        env.tick()
        known = set(env.provider.get_non_terminated())
        ctx = ReconcileStepContext(
            known_cloud_instance_ids=known, unclaimed_replicas_by_lid={"tpu": {}}
        )
        with env.provider.reconcile_step(ctx):
            env.provider.terminate(["u-0"], "t-u0")
        assert env.wg()["replicas"] == 2
        env.rm_pods(lambda n: n == "u-0")
        env.tick(to_launch=[_lreq("tpu", request_count, "l-refill")])
        assert env.wg()["replicas"] == 3
        env.add_pods(env.pod("u-12", "tpu"))
        env.tick()
        assert _status_counts(env.store, "tpu") == {"TERMINATED": 1, "ALLOCATED": 12}

        env_sub = self._kr_single(
            f"tg6_sub_{request_count}", "tpu", 1, max_r=3, hosts=4, rep=True
        )
        env_sub.add_pods(*(env_sub.pod(f"u-{i}", "tpu") for i in range(7)))
        env_sub.tick()
        env_sub.tick(to_launch=[_lreq("tpu", request_count, "l-sub")])
        assert env_sub.wg()["replicas"] == 2 and _count(env_sub.store, S_REQ) == 1

    def test_autoscaler_restart_mid_flight_converges(self):
        """Restarting the autoscaler against labeled pods with (a) an in-flight
        replica, (b) pending workersToDelete, and (c) a held/degraded replica
        converges cleanly without replica inflation."""
        env = self._kr_single("tg7_init", "tpu", 2, max_r=3, hosts=4, rep=True)
        env.add_pods(
            *(env.pod(f"r0-{i}", "tpu", "rep-0") for i in range(4)),
            env.pod("r1-0", "tpu", "rep-1"),
            env.pod("r1-1", "tpu", "rep-1"),
        )

        # (a) Restart with rep-1 mid-flight (2/4): scales 2 -> 3 (not 4).
        pa, sa, ima = env.fresh_autoscaler("tg7_a")
        self.run_tick(ima, env.cfg, cloud_provider=pa, ray_state=env.head_state)
        self.run_tick(
            ima,
            env.cfg,
            scheduler=MockScheduler([_lreq("tpu", 4, "l-3")]),
            cloud_provider=pa,
            ray_state=env.head_state,
        )
        assert env.wg()["replicas"] == 3
        env.add_pods(
            env.pod("r1-2", "tpu", "rep-1"),
            env.pod("r1-3", "tpu", "rep-1"),
            *(env.pod(f"r2-{i}", "tpu", "rep-2") for i in range(4)),
        )
        self.run_tick(ima, env.cfg, cloud_provider=pa, ray_state=env.head_state)
        assert _count(sa, S_ALLOC, "tpu") == 12

        # (b) Restart while workersToDelete has rep-2 pending delete.
        env.rm_pods(lambda n: n.startswith("r1-"), rv="15")
        env.wg()["replicas"] = 1
        env.wg()["scaleStrategy"] = {"workersToDelete": [f"r2-{i}" for i in range(4)]}
        pb, sb, imb = env.fresh_autoscaler("tg7_b")
        self.run_tick(imb, env.cfg, cloud_provider=pb, ray_state=env.head_state)
        self.run_tick(
            imb,
            env.cfg,
            scheduler=MockScheduler([_lreq("tpu", 4, "l-wait")]),
            cloud_provider=pb,
            ray_state=env.head_state,
        )
        assert _count(sb, S_QUEUED) == 4 and env.wg()["replicas"] == 1
        env.rm_pods(lambda n: n.startswith("r2-"), rv="20")
        self.run_tick(imb, env.cfg, cloud_provider=pb, ray_state=env.head_state)
        assert env.wg()["replicas"] == 2 and env.wg()["scaleStrategy"] == {
            "workersToDelete": []
        }

        # (c) Restart with 1 dead raylet on rep-1 triggers atomic sibling sweep.
        env.add_pods(*(env.pod(f"r1-{i}", "tpu", "rep-1") for i in range(4)), rv="25")
        env.wg()["replicas"] = 2
        pc, _, imc = env.fresh_autoscaler("tg7_c")
        rns_c = [
            *(_node(_nid(f"r0n{i}", b"\0"), f"r0-{i}") for i in range(4)),
            *(
                _node(
                    _nid(f"r1n{i}", b"\0"),
                    f"r1-{i}",
                    status=NodeStatus.DEAD if i == 0 else NodeStatus.RUNNING,
                )
                for i in range(4)
            ),
        ]
        self.run_tick(imc, env.cfg, cloud_provider=pc, ray_state=env.rs(*rns_c))
        assert env.wg()["replicas"] == 1
        assert sorted(env.wg()["scaleStrategy"]["workersToDelete"]) == [
            f"r1-{i}" for i in range(4)
        ]

    def test_real_scheduler_lowered_max_with_ray_stopping_replica(self):
        """Lowering max_worker_nodes while a multi-host replica is in RAY_STOPPING
        causes ResourceDemandScheduler to emit TerminationRequests for the draining
        nodes; Reconciler skips them without aborting the tick."""
        env = self._kr_single("tg8_mh", "tpu", 1, max_r=1, hosts=4, rep=True)
        env.add_pods(*(env.pod(f"r0-{i}", "tpu", "rep-0") for i in range(4)))
        dr = env.rs(
            *(
                _node(
                    _nid(f"d{i}", b"\0"),
                    f"r0-{i}",
                    status=NodeStatus.DRAINING,
                    res={"CPU": 4},
                    avail={"CPU": 4},
                )
                for i in range(4)
            )
        )
        env.tick(rs=dr)
        env.cfg._configs["node_type_configs"]["tpu"] = _nt_cfg("tpu", 0, 4)
        env.tick(sched=ResourceDemandScheduler(), rs=dr)
        assert [i.status for i in env.insts().values() if i.instance_type == "tpu"] == [
            S_STOPPING
        ] * 4

    def test_invalid_replica_config_raises_before_entering_step(self):
        """When AutoscalingConfig.get_node_type_configs raises ValueError on a
        non-multiple max_workers, Reconciler.reconcile fails fast before mutating IM
        state or leaving the provider in reconcile_step."""
        bad_cfg = AutoscalingConfig(
            configs={
                "cluster_name": "test",
                "max_workers": 8,
                "provider": {"type": "aws", "disable_launch_config_check": True},
                "head_node_type": "head",
                "available_node_types": {
                    "head": {"node_config": {}, "resources": {"CPU": 0}},
                    "tpu": {
                        "node_config": {},
                        "resources": {"CPU": 4},
                        "min_workers": 0,
                        "max_workers": 6,
                    },
                },
            },
            skip_content_hash=True,
        )
        bad_cfg._configs["available_node_types"]["tpu"]["replica_config"] = {
            "workers_per_replica": 4
        }
        env = self._kuberay_env("tg10_bad_cfg", [], {})
        ver_before = env.store.get_instances()[1]
        with pytest.raises(ValueError, match=r"max_worker_nodes \(6\)"):
            self.run_tick(
                env.im, bad_cfg, cloud_provider=env.provider, ray_state=env.head_state
            )
        assert (
            env.store.get_instances()[1] == ver_before
            and env.provider._active_step is None
        )

    @pytest.mark.parametrize("labeled", [True, False])
    def test_seeded_operator_model_multitick_convergence(self, labeled):
        """Seeded multi-tick simulation against a realistic KubeRay operator model
        (incomplete labeled replica cleanup, whole-replica delete, terminating pods
        with deletionTimestamp, unlabeled per-pod reconcile + pod loss at maxReplicas,
        transient API errors, drain rejections, and autoscaler restarts)."""
        cfg = _mk_cfg(
            {
                "headgroup": _nt_cfg("headgroup", 1, res={"CPU": 0}),
                "tpu": _nt_cfg("tpu", 12, 4),
            },
            max_num_worker_nodes=12,
            upscaling_speed=10.0,
        )
        for seed in range(12):
            rng, now_s = random.Random(1000 + seed), [100_000.0]
            cr = get_basic_ray_cr()
            cr["spec"]["workerGroupSpecs"] = [_wg("tpu", 0, max_r=3, hosts=4)]
            sim = _OperatorSimClient(cr, labeled=labeled)
            stub = _KubeRayE2EEnv(cr, {}, sim, None, cfg, None, None, None)

            def make_as(tag):
                dsub = _DrainSub()
                p, s, m = stub.fresh_autoscaler(
                    tag, [dsub], head_ts_ns=int(now_s[0] * 1e9)
                )
                return p, s, dsub, m

            prov, store, dsub, im = make_as(f"sim-{labeled}-{seed}")
            raylets, nid_seq, demand_reps = {}, [0], 3
            with mock.patch("time.time_ns", side_effect=lambda: int(now_s[0] * 1e9)):
                for step in range(45):
                    fault = step < 25
                    now_s[0] += 15.0 if fault else 40.0
                    if fault and step % 8 == 0:
                        demand_reps = rng.choice([1, 2, 3])
                    elif step == 25:
                        demand_reps = 3 if seed % 2 == 0 else 2
                    if fault:
                        live = [n for n, info in sim.pods.items() if info["del"] == 0]
                        if live and rng.random() < 0.2:
                            v = rng.choice(live)
                            sim.pods.pop(v, None)
                            raylets.pop(v, None)
                            sim.rv += 1
                        if rng.random() < 0.08:
                            prov, store, dsub, im = make_as(
                                f"sim-{labeled}-{seed}-r{step}"
                            )

                    sim.step_operator()
                    for p in list(raylets):
                        if p not in sim.pods or sim.pods[p]["del"] > 0:
                            raylets.pop(p, None)
                    for p, info in sim.pods.items():
                        if info["del"] == 0 and p not in raylets:
                            nid_seq[0] += 1
                            raylets[p] = {
                                "nid": _nid(f"n{nid_seq[0]}", b"\0"),
                                "st": NodeStatus.RUNNING,
                            }

                    stop_errs, cur = [], store.get_instances()[0]
                    while dsub.ids:
                        iid = dsub.ids.pop(0)
                        inst = cur.get(iid)
                        if inst and inst.cloud_instance_id in raylets:
                            if fault and rng.random() < 0.25:
                                stop_errs.append(RayStopError(im_instance_id=iid))
                            else:
                                raylets[inst.cloud_instance_id]["st"] = NodeStatus.DEAD

                    cloud = prov.get_non_terminated()
                    if fault and rng.random() < 0.1:
                        sim.inject_err = True

                    def _sched(req, _want=demand_reps * 4, _cloud=cloud):
                        active = [
                            ai.im_instance
                            for ai in req.current_instances
                            if ai.im_instance.instance_type == "tpu"
                            and (
                                InstanceUtil.is_ray_running_reachable(
                                    ai.im_instance.status
                                )
                                or ai.im_instance.status == S_STOPPING
                            )
                        ]
                        to_l, to_t = [], []
                        if len(active) < _want:
                            to_l.append(
                                _lreq("tpu", ((_want - len(active) + 3) // 4) * 4, "l")
                            )
                        elif len(active) > _want:
                            excess = len(active) - _want
                            if labeled:
                                by_r = defaultdict(list)
                                for i in active:
                                    rk = get_replica_key(i, _cloud, {"tpu": 4})
                                    if rk and i.status == S_RUN:
                                        by_r[rk[1]].append(i)
                                for _, r_insts in sorted(by_r.items()):
                                    if excess >= 4 and len(r_insts) == 4:
                                        excess -= 4
                                        to_t.extend(
                                            _treq(i.instance_id, "tpu", i.status)
                                            for i in r_insts
                                        )
                            else:
                                to_t.extend(
                                    _treq(i.instance_id, "tpu", i.status)
                                    for i in [i for i in active if i.status == S_RUN][
                                        :excess
                                    ]
                                )
                        return SchedulingReply(to_launch=to_l, to_terminate=to_t)

                    sched = MagicMock()
                    sched.schedule.side_effect = _sched
                    rs = _crs(
                        _node(b"h" * 28, "head-0", "headgroup"),
                        *(
                            _node(r["nid"], p, "tpu", r["st"])
                            for p, r in sorted(raylets.items())
                        ),
                    )
                    self.run_tick(
                        im,
                        cfg,
                        scheduler=sched,
                        cloud_provider=prov,
                        ray_state=rs,
                        cloud_instances=cloud,
                        cloud_provider_errors=prov.poll_errors(),
                        ray_stop_errors=stop_errs,
                    )
                    sim.inject_err = False
                    assert prov._active_step is None

            assert _count(store, S_RUN, "tpu") == demand_reps * 4

    @pytest.mark.parametrize("mode", ["dead_raylet", "alloc_timeout"])
    def test_min_replicas_operator_refill_satisfies_deferred_queued_replacement(
        self, mode
    ):
        """When the autoscaler deletes a worker at minReplicas=1 and the KubeRay
        operator refills it via the minReplicas floor, adopting the refill cancels
        the deferred QUEUED replacement instead of launching a 2nd worker."""
        env = self._kuberay_env(
            f"min1-{mode}",
            [_wg("cpu", 1, min_r=1, max_r=4)],
            {"cpu": _nt_cfg("cpu", 4, min_w=1)},
            initial_pods=[_pod("cpu-a", "cpu")],
        )
        sched = ResourceDemandScheduler(None)

        def _tick(statuses):
            nodes = [
                *env.head_state.node_states,
                *(
                    _node(nm, nm, "cpu", st, res={"CPU": 4}, avail={"CPU": 4})
                    for nm, st in statuses.items()
                ),
            ]
            env.tick(sched=sched, rs=_crs(*nodes))
            return env.wg()["replicas"], env.wg().get("scaleStrategy", {}).get(
                "workersToDelete"
            )

        if mode == "dead_raylet":
            assert _tick({"cpu-a": NodeStatus.RUNNING}) == (1, None)
            assert _tick({"cpu-a": NodeStatus.DEAD}) == (1, ["cpu-a"])
        else:
            assert _tick({}) == (1, None)
            insts, ver = env.store.get_instances()
            a = next(i for i in insts.values() if i.cloud_instance_id == "cpu-a")
            exp_ns = (
                time.time_ns()
                - (
                    env.cfg.get_instance_reconcile_config().allocate_status_timeout_s
                    + 60
                )
                * s_to_ns
            )
            del a.status_history[:]
            a.status_history.add(instance_status=S_ALLOC, timestamp_ns=exp_ns)
            env.store.batch_upsert_instances([a], expected_storage_version=ver)
            assert _tick({}) == (1, ["cpu-a"])

        env.rm_pods(lambda n: n == "cpu-a", add=[env.pod("cpu-b", "cpu")])
        env.wg()["scaleStrategy"] = {"workersToDelete": []}
        assert _tick({"cpu-b": NodeStatus.RUNNING}) == (1, [])
        assert _tick({"cpu-b": NodeStatus.RUNNING}) == (1, [])
        non_term = [
            i
            for i in env.store.get_instances()[0].values()
            if i.instance_type == "cpu" and i.status != S_TERM
        ]
        assert len(non_term) == 1 and non_term[0].cloud_instance_id == "cpu-b"

    def test_terminating_keyless_worker_never_sweeps_other_keyless_workers(self):
        """Terminating a worker with replica_key None never sweeps unrelated keyless
        workers into TERMINATING."""
        env = self._kuberay_env(
            "keyless-sweep",
            [_wg("cpu", 2, max_r=4), _wg("tpu", 0, max_r=2, hosts=2)],
            {"cpu": _nt_cfg("cpu", 4), "tpu": _nt_cfg("tpu", 4, 2, res={"TPU": 4})},
            initial_pods=[_pod("cpu-0", "cpu"), _pod("cpu-1", "cpu")],
        )
        env.tick()
        insts, ver = env.store.get_instances()
        c0 = next(i for i in insts.values() if i.cloud_instance_id == "cpu-0")
        c0.status = S_STOPPED
        c0.status_history.add(instance_status=S_STOPPED, timestamp_ns=100)
        env.store.batch_upsert_instances([c0], expected_storage_version=ver)
        env.tick()
        assert env.wg(0)["scaleStrategy"]["workersToDelete"] == ["cpu-0"]
        assert (
            next(
                i
                for i in env.store.get_instances()[0].values()
                if i.cloud_instance_id == "cpu-1"
            ).status
            == S_ALLOC
        )

    def test_pending_delete_deferral_stays_scoped_per_node_type(self):
        """A pending workersToDelete entry on one worker group defers only that
        group's QUEUED launches while allowing other groups to launch immediately."""
        env = self._kuberay_env(
            "per-type-defer",
            [_wg("cpu", 1, max_r=4, wtd=["cpu-0"]), _wg("gpu", 0, max_r=4)],
            {"cpu": _nt_cfg("cpu", 4), "gpu": _nt_cfg("gpu", 4, res={"GPU": 1})},
            initial_pods=[_pod("cpu-0", "cpu")],
        )
        env.tick(to_launch=[_lreq("cpu", 1, "l-cpu"), _lreq("gpu", 1, "l-gpu")])
        assert env.wg(0)["replicas"] == 1 and env.wg(1)["replicas"] == 1
        assert {
            (i.instance_type, i.status)
            for i in env.store.get_instances()[0].values()
            if i.node_kind != NodeKind.HEAD and not i.cloud_instance_id
        } == {("cpu", S_QUEUED), ("gpu", S_REQ)}

    def test_terminate_skips_vanished_pod_and_labeled_non_replica_config_group(self):
        """Provider terminate inside reconcile_step skips already-vanished pods cleanly,
        and replica-labeled pods on a group without replica_config keep replica_key None,
        single-host allocation matching, and accurate single-host in-flight/surviving counts."""
        env = self._kuberay_env(
            "legacy-lbl",
            [
                _wg("tpu-legacy", 2, max_r=4, hosts=2),
                _wg("tpu-mh", 0, max_r=4, hosts=2),
            ],
            {
                "tpu-legacy": _nt_cfg("tpu-legacy", 8, res={"TPU": 4}),
                "tpu-mh": _nt_cfg("tpu-mh", 8, 2, res={"TPU": 4}),
            },
            initial_pods=[
                _pod(f"leg-{i}", "tpu-legacy", f"leg-r{i // 2}") for i in range(4)
            ],
        )
        cloud = env.provider.get_non_terminated()
        assert (
            get_replica_key(
                _run("im-leg-0", "leg-0", nt="tpu-legacy"), cloud, {"tpu-mh": 2}
            )
            is None
        )

        with env.provider.reconcile_step(
            ReconcileStepContext(known_cloud_instance_ids=set(cloud))
        ):
            env.provider.terminate(["leg-0", "leg-1", "vanished-pod"], "t-leg")
        assert env.provider.poll_errors() == [] and env.wg(0)["replicas"] == 1
        assert sorted(env.wg(0)["scaleStrategy"]["workersToDelete"]) == [
            "leg-0",
            "leg-1",
        ]

        env.rm_pods(
            lambda n: n in {"leg-0", "leg-1"},
            add=[
                env.pod("leg-4", "tpu-legacy", "leg-r2"),
                env.pod("leg-5", "tpu-legacy", "leg-r2"),
            ],
        )
        env.wg(0)["scaleStrategy"], env.wg(0)["replicas"] = {"workersToDelete": []}, 2
        with env.provider.reconcile_step(
            ReconcileStepContext(
                known_cloud_instance_ids={"head-0", "leg-2", "leg-3"},
                single_host_in_flight={"tpu-legacy": {"prior-leg": 2}},
            )
        ):
            env.provider.launch({"tpu-legacy": 2}, "next-leg")
        assert env.wg(0)["replicas"] == 3

        _, ver = env.store.get_instances()
        env.store.batch_upsert_instances(
            [
                _req("req-leg-a", "lid-partial", "tpu-legacy", 10),
                _req("req-leg-b", "lid-partial", "tpu-legacy", 11),
            ],
            expected_storage_version=ver,
        )
        Reconciler._handle_cloud_instance_allocation(
            env.im,
            _clouds([("leg-p0", "tpu-legacy", "leg-rp")]),
            [_lerr("lid-partial", "tpu-legacy", 1, 20, "cap")],
            autoscaling_config=env.cfg,
        )
        insts = env.store.get_instances()[0]
        assert {insts["req-leg-a"].status, insts["req-leg-b"].status} == {
            S_ALLOC,
            S_ALLOC_FAIL,
        }

    def test_seeded_min_replicas_raylet_death_and_operator_outage_convergence(self):
        """Seeded multi-tick simulation with minReplicas >= 1, injected raylet deaths,
        and temporary KubeRay operator outages converges back to exact minReplicas
        without surplus pods or stuck QUEUED/REQUESTED rows."""
        cpu4 = {"CPU": 4}
        for seed in range(15):
            rng = random.Random(7000 + seed)
            min_rep = rng.choice([1, 2])
            env = self._kr_single(
                f"min-chaos-{seed}", "cpu", min_rep, min_r=min_rep, max_r=6, idle_s=15.0
            )
            env.cfg._configs["idle_timeout_s"] = 15.0
            sched, pod_seq, dead, idle, outage = (
                ResourceDemandScheduler(None),
                0,
                set(),
                Counter(),
                -1,
            )

            def _worker_pods():
                return [
                    p
                    for p in env.pods["items"]
                    if p["metadata"]["labels"].get("ray.io/node-type") == "worker"
                ]

            def _op_step(tick_idx):
                nonlocal pod_seq
                if tick_idx < outage:
                    return
                wg = env.wg()
                wtd = set(wg.get("scaleStrategy", {}).get("workersToDelete") or [])
                if wtd:
                    env.rm_pods(lambda n: n in wtd)
                    for nm in wtd:
                        dead.discard(nm)
                        idle.pop(nm, None)
                live_w = _worker_pods()
                target = max(wg.get("replicas") or 0, wg.get("minReplicas") or 0)
                while len(live_w) < target:
                    pod_seq += 1
                    p_obj = env.pod(f"cpu-{pod_seq}", "cpu")
                    env.pods["items"].append(p_obj)
                    live_w.append(p_obj)
                env.pods["metadata"]["resourceVersion"] = str(10 + tick_idx)

            for t in range(45):
                if t in (5, 14) and rng.random() < 0.7:
                    outage = t + rng.randint(1, 3)
                _op_step(t)
                names = [p["metadata"]["name"] for p in _worker_pods()]
                if t in (3, 10, 18) and names:
                    dead.add(rng.choice(names))
                demand = 0 if seed < 5 else (rng.choice([0, 2, 3]) if t < 20 else 0)
                nodes, rem = [], demand
                for nm in names:
                    if nm in dead:
                        nodes.append(
                            _node(nm, nm, "cpu", NodeStatus.DEAD, res=cpu4, avail=cpu4)
                        )
                    elif rem > 0:
                        rem -= 1
                        idle[nm] = 0
                        nodes.append(
                            _node(
                                nm,
                                nm,
                                "cpu",
                                NodeStatus.RUNNING,
                                res=cpu4,
                                avail={"CPU": 0},
                            )
                        )
                    else:
                        idle[nm] += 1
                        nodes.append(
                            _node(
                                nm,
                                nm,
                                "cpu",
                                NodeStatus.IDLE,
                                res=cpu4,
                                avail=cpu4,
                                idle_ms=idle[nm] * 5000,
                            )
                        )
                reqs = [_pending(cpu4, demand)] if demand > 0 else []
                env.tick(sched=sched, rs=env.rs(*nodes, pending=reqs))
                for inst in env.insts().values():
                    if inst.status == S_STOP_REQ and inst.cloud_instance_id:
                        dead.add(inst.cloud_instance_id)
                if seed < 5:
                    assert env.wg()["replicas"] == min_rep

            _op_step(45)
            assert env.wg()["replicas"] == min_rep and len(_worker_pods()) == min_rep
            assert (
                _count(env.store, S_QUEUED, "cpu") == 0
                and _count(env.store, S_REQ, "cpu") == 0
            )

    def test_staggered_multihost_refill_unlabeled_gap_and_adoption_counter_cases(self):
        """Verifies sub-replica QUEUED alignment across staggered 2+2 multi-host
        operator refills with concurrent demand and unlabeled operator refills closing
        unlabeled_backfill_gap, plus minReplicas==0, stale DEAD ray_node, and mid-loop
        _from_ray_nodes adoption counter-cases."""
        tpu_res = {"CPU": 4, "TPU": 4}
        env = self._kr_single(
            "staggered-mh-refill",
            "tpu",
            1,
            min_r=1,
            max_r=3,
            hosts=4,
            rep=True,
            res=tpu_res,
        )
        sched = ResourceDemandScheduler()

        def _tick(names, demand_w=0, dead=frozenset()):
            nodes = [
                _node(
                    nm,
                    nm,
                    "tpu",
                    NodeStatus.DEAD if nm in dead else NodeStatus.RUNNING,
                    res=tpu_res,
                    avail={"CPU": 4, "TPU": 4 if nm in dead else 0},
                )
                for nm in names
            ]
            reqs = [_pending({"TPU": 4}, demand_w)] if demand_w > 0 else []
            env.tick(sched=sched, rs=env.rs(*nodes, pending=reqs))

        # 1. Staggered 2+2 replacement refill with concurrent demand scales to maxReplicas=3.
        env.add_pods(*(env.pod(f"r0-{i}", "tpu", "rep-0") for i in range(4)), rv="2")
        _tick([f"r0-{i}" for i in range(4)])
        _tick([f"r0-{i}" for i in range(4)], dead={"r0-0"})
        for _ in range(3):
            _tick(
                [f"r0-{k}" for k in range(1, 4)], dead={f"r0-{k}" for k in range(1, 4)}
            )
        assert set(env.wg()["scaleStrategy"]["workersToDelete"]) == {
            f"r0-{i}" for i in range(4)
        }

        env.rm_pods(
            lambda n: n.startswith("r0-"),
            add=[env.pod("r1-0", "tpu", "rep-1"), env.pod("r1-1", "tpu", "rep-1")],
            rv="3",
        )
        _tick(["r1-0", "r1-1"], demand_w=8)
        env.add_pods(
            env.pod("r1-2", "tpu", "rep-1"),
            env.pod("r1-3", "tpu", "rep-1"),
            *(env.pod(f"r2-{i}", "tpu", "rep-2") for i in range(4)),
            rv="4",
        )
        all_r1_r2 = [f"r1-{i}" for i in range(4)] + [f"r2-{i}" for i in range(4)]
        _tick(all_r1_r2, demand_w=8)
        assert _count(env.store, S_QUEUED, "tpu") == 0
        _tick(all_r1_r2, demand_w=12)
        assert env.wg()["replicas"] == 3

        # 2. Unlabeled refill closing unlabeled_backfill_gap cancels stranded 1-pod QUEUED.
        eu = self._kr_single(
            "unlabeled-gap-refill",
            "tpu-u",
            1,
            max_r=2,
            hosts=4,
            rep=True,
            res=tpu_res,
            wtd=["u-del"],
        )
        self._add_instances(eu.store, [_inst("i-del", S_TERMING, "tpu-u", cid="u-del")])
        eu.add_pods(
            eu.pod("u-del", "tpu-u"),
            *(eu.pod(f"u-{i}", "tpu-u") for i in range(3)),
            rv="2",
        )
        eu.tick(to_launch=[_lreq("tpu-u", 4, "bf-req")])
        assert _count(eu.store, S_QUEUED, "tpu-u") == 1

        eu.wg()["scaleStrategy"] = {"workersToDelete": []}
        eu.rm_pods(lambda n: n == "u-del", add=[eu.pod("u-3", "tpu-u")], rv="3")
        eu.tick(to_launch=[_lreq("tpu-u", 4, "bf-req")])
        assert eu.wg()["replicas"] == 2 and _count(eu.store, S_QUEUED, "tpu-u") == 0

        # 3. Counter-cases: minReplicas==0, stale DEAD ray_node, and _from_ray_nodes refill.
        cpu4 = {"CPU": 4}
        for min_rep_cc, exp_reps in ((0, 2), (1, 2)):
            ec = self._kr_single(
                f"cc-min{min_rep_cc}", "cpu", min_rep_cc, min_r=min_rep_cc, max_r=4
            )
            q_cnt = 1 if min_rep_cc == 0 else 2
            self._add_instances(
                ec.store,
                [
                    _inst(f"q-{i}", S_QUEUED, "cpu", times=[(S_QUEUED, 100 + i)])
                    for i in range(q_cnt)
                ],
            )
            stale_dead = _node(
                "stale-dead", "ghost-pod", "cpu", NodeStatus.DEAD, res=cpu4, avail=cpu4
            )
            Reconciler._handle_extra_cloud_instances(
                ec.im,
                ec.provider.get_non_terminated(),
                [*ec.head_state.node_states, stale_dead],
                autoscaling_config=ec.cfg,
            )
            assert _count(ec.store, S_QUEUED) == q_cnt

            ec.add_pods(ec.pod("cpu-refill", "cpu"), rv="2")
            ec.wg()["replicas"] = 1
            refill_rn = _node(
                "cpu-refill", "cpu-refill", "cpu", NodeStatus.IDLE, res=cpu4, avail=cpu4
            )
            ec.tick(sched=sched, rs=ec.rs(refill_rn, pending=[_pending(cpu4, 2)]))
            assert ec.wg()["replicas"] == exp_reps
            canceled = sum(
                v.instance_id.startswith("q-") and v.status == S_TERM
                for v in ec.insts().values()
            )
            assert canceled == (0 if min_rep_cc == 0 else 1)

    def test_multihost_ray_stop_requested_atomic_sweep_and_occupancy_dedup(self):
        """Verify:
        1. Atomic multi-worker TERMINATING sweep transitions RAY_STOP_REQUESTED
           siblings in the same tick when a sibling crashes unsolicited, so a
           subsequent RayStopError cannot revert them to RAY_RUNNING.
        2. Mid-boot teardown excludes REQUESTED rows in view.torn_down_lids from
           active_by_type, and raylet restarts on a draining pod deduplicate
           rep_occupying and active_by_type by cloud_instance_id."""
        tpu_cfg = self._replica_nt_cfg("tpu", max_w=8, workers_per_replica=4)
        now_ns = time.time_ns()

        # 1. R3: i-1..i-3 RAY_STOP_REQUESTED sweep atomically when i-0 crashes.
        es = self._env(
            "r3_sweep",
            [
                _run(
                    "i-0",
                    "p-0",
                    _nid_hex("r-0"),
                    "lid-0",
                    times=[(S_ALLOC, now_ns - 10), (S_RUN, now_ns - 5)],
                ),
                *(
                    _inst(
                        f"i-{k}",
                        S_STOP_REQ,
                        cid=f"p-{k}",
                        nid=_nid_hex(f"r-{k}"),
                        lid="lid-0",
                        times=[
                            (S_ALLOC, now_ns - 10),
                            (S_RUN, now_ns - 6),
                            (S_STOP_REQ, now_ns - 2),
                        ],
                    )
                    for k in (1, 2, 3)
                ),
            ],
        )
        cloud_s = _clouds([(f"p-{k}", "rep-0") for k in range(4)])
        ray_s = _crs(
            *(_node(f"r-{k}", f"p-{k}", status=NodeStatus.IDLE) for k in (1, 2, 3))
        )
        cfg_s = _mk_cfg({"tpu": tpu_cfg})
        self.run_tick(es.im, cfg_s, cloud_instances=cloud_s, ray_state=ray_s)
        assert {i.instance_id: i.status for i in es.insts().values()} == {
            f"i-{k}": S_TERMING for k in range(4)
        }
        self.run_tick(
            es.im,
            cfg_s,
            cloud_instances=cloud_s,
            ray_state=ray_s,
            ray_stop_errors=[RayStopError(f"i-{k}") for k in (1, 2, 3)],
        )
        assert {i.instance_id: i.status for i in es.insts().values()} == {
            f"i-{k}": S_TERMING for k in range(4)
        }

        # 2a. R4 (mid-boot teardown): torn_down_lids REQUESTED rows excluded from active_by_type.
        head_im, head_rn = _head("h-0", nid=_nid_hex("r-head")), _node(
            "r-head", "c-head", "head"
        )
        em = self._env(
            "r4_midboot",
            [
                head_im,
                _alloc_i(
                    "i-fail", "p-0", "lid-td", times=[(S_ALLOC, now_ns - 600 * s_to_ns)]
                ),
                _alloc_i("i-alloc", "p-1", "lid-td", times=[(S_ALLOC, now_ns - 4)]),
                *_reqs("i-req-", range(2, 4), "lid-td"),
            ],
        )
        cfg_m = _mk_cfg(
            {"tpu": tpu_cfg},
            max_num_worker_nodes=8,
            upscaling_speed=10.0,
            instance_reconcile_config=InstanceReconcileConfig(
                allocate_status_timeout_s=10
            ),
        )
        self.run_tick(
            em.im,
            cfg_m,
            scheduler=MockScheduler(to_launch=[_lreq("tpu", 4, "l-new")]),
            cloud_instances=_clouds(
                [("p-0", "r0"), ("p-1", "r0")], head=("c-head", "head")
            ),
            ray_state=_crs(head_rn),
        )
        assert _count(em.store, S_REQ) == 4
        assert (em.insts()["i-req-2"].status, em.insts()["i-req-3"].status) == (
            S_ALLOC_FAIL,
            S_ALLOC_FAIL,
        )

        # 2b. R4 (raylet restart on draining pod): deduplicates rep_occupying & active_by_type.
        rows_d = [
            head_im,
            _inst(
                "i-old-stop", S_STOPPING, cid="p-0", nid=_nid_hex("r-old"), lid="lid-r0"
            ),
            _run("i-new-run", "p-0", _nid_hex("r-0")),
            *(
                _run(f"i-{k}", f"p-{k}", _nid_hex(f"r-{k}"), "lid-r0")
                for k in (1, 2, 3)
            ),
        ]
        ed = self._env("r4_dedup", rows_d)
        cloud_d = {"c-head": _cloud("c-head", "head", kind=NodeKind.HEAD), **cloud_s}
        assert (
            MultiHostReplicaView.build(rows_d, cloud_d, {"tpu": 4}).rep_occupying[
                ("tpu", "rep-0")
            ]
            == 4
        )
        ray_d = _crs(
            head_rn,
            _node("r-old", "p-0", status=NodeStatus.DRAINING),
            *(_node(f"r-{k}", f"p-{k}") for k in range(4)),
        )
        self.run_tick(
            ed.im,
            _mk_cfg({"tpu": tpu_cfg}, max_num_worker_nodes=8, upscaling_speed=10.0),
            scheduler=MockScheduler(to_launch=[_lreq("tpu", 4, "l-second")]),
            cloud_instances=cloud_d,
            ray_state=ray_d,
        )
        assert _count(ed.store, S_REQ) == 4

    def test_multihost_real_scheduler_r1_r2_end_to_end_seams(self):
        """Drive unmocked Reconciler.reconcile + ResourceDemandScheduler +
        KubeRayProvider across multiple ticks for shared single-host timeout retry
        (R1) and live CR minReplicas + replicas update (R2)."""
        sched = ResourceDemandScheduler()
        res_a, res_b = {"CPU": 2, "A": 1}, {"CPU": 2, "B": 1}

        # 1. R1: 3-tick single-host shared launch_request_id timeout retry.
        env1 = self._kuberay_env(
            "r1_e2e",
            [_wg("sh-a", 0, max_r=10), _wg("sh-b", 0, max_r=10)],
            {
                "sh-a": _nt_cfg("sh-a", 10, res=res_a),
                "sh-b": _nt_cfg("sh-b", 10, res=res_b),
            },
        )
        env1.cfg._configs["instance_reconcile_config"] = InstanceReconcileConfig(
            request_status_timeout_s=10, max_num_retry_request_to_allocate=3
        )
        env1.tick(
            sched=sched, rs=env1.rs(pending=[_pending(res_a, 2), _pending(res_b, 3)])
        )
        assert env1.wg(0)["replicas"] == 2 and env1.wg(1)["replicas"] == 3

        env1.add_pods(
            env1.pod("sh-a-0", "sh-a"),
            *(env1.pod(f"sh-b-{k}", "sh-b") for k in range(3)),
            rv="2",
        )
        live_rns = [
            _node("sh-a-0", "sh-a-0", "sh-a", res=res_a, avail={}),
            *(
                _node(f"sh-b-{k}", f"sh-b-{k}", "sh-b", res=res_b, avail={})
                for k in range(3)
            ),
        ]
        env1.tick(sched=sched, rs=env1.rs(*live_rns, pending=[_pending(res_a, 1)]))
        stuck = env1.by_status(S_REQ, "sh-a")
        assert len(stuck) == 1
        stuck[0].status_history[-1].timestamp_ns -= 20 * s_to_ns
        env1.store.upsert_instance(stuck[0])

        env1.tick(
            sched=sched,
            rs=env1.rs(*live_rns, pending=[_pending(res_a, 2), _pending(res_b, 1)]),
        )
        assert env1.wg(0)["replicas"] == 3 and env1.wg(1)["replicas"] == 4

        # 2. R2: Live CR update raising minReplicas=2 and replicas=2 together.
        env2 = self._kr_single(
            "r2_e2e",
            "tpu",
            max_r=10,
            hosts=4,
            rep=True,
            res={"CPU": 4, "TPU": 4},
            max_w=8,
        )
        env2.tick(sched=sched)
        env2.wg()["minReplicas"], env2.wg()["replicas"] = 2, 2
        env2.cfg._configs["node_type_configs"]["tpu"].min_worker_nodes = 8
        env2.tick(sched=sched)
        assert env2.wg()["replicas"] == 2

    def test_scale_cluster_forwards_cloud_instance_replica_id(self):
        """Reconciler._scale_cluster forwards CloudInstance.replica_id in memory
        onto AutoscalerInstance.cloud_instance_replica_id and normalizes invalid
        or foreign entries to None."""
        spy = _SpyScheduler(delegate=False)
        run_nid = _nid("run-rep")
        rows = [
            _alloc_i("i-rep", "c-rep"),
            _run("i-rep-run", "c-rep-run", binary_to_hex(run_nid)),
            _alloc_i("i-norep", "c-norep"),
            _alloc_i("i-emptyrep", "c-emptyrep"),
            _alloc_i("i-missing", "c-missing"),
            _req("i-requested"),
            _alloc_i("i-foreign-nt", "c-foreign-nt"),
            _alloc_i("i-head-cloud", "c-head-cloud"),
        ]
        env = self._env(
            "fwd_rep_id", rows, extra_cfg={"disable_launch_config_check": 1}
        )
        cloud = {
            **_clouds(
                [
                    ("c-rep", "rep-0"),
                    ("c-rep-run", "rep-1"),
                    ("c-norep", None),
                    ("c-emptyrep", ""),
                    ("c-foreign-nt", "other-type", "rep-x"),
                    ("", "bogus"),
                ]
            ),
            "c-head-cloud": _cloud(
                "c-head-cloud", "tpu", "rep-head", kind=NodeKind.HEAD
            ),
        }
        ray_state = _crs(_node(run_nid, nt=""))
        for cloud_instances in (cloud, None):
            env.scale(cloud_instances, sched=spy, rs=ray_state)
        by_id = {
            inst.im_instance.instance_id: inst
            for inst in spy.seen_requests[0].current_instances
        }
        assert {
            iid: (by_id[iid].cloud_instance_id, by_id[iid].cloud_instance_replica_id)
            for iid in by_id
        } == {
            "i-rep": ("c-rep", "rep-0"),
            "i-rep-run": ("c-rep-run", "rep-1"),
            "i-norep": ("c-norep", None),
            "i-emptyrep": ("c-emptyrep", None),
            "i-missing": ("c-missing", None),
            "i-requested": (None, None),
            "i-foreign-nt": ("c-foreign-nt", None),
            "i-head-cloud": ("c-head-cloud", None),
        }
        assert by_id["i-rep-run"].ray_node is not None
        assert len(spy.seen_requests[1].current_instances) == 8 and all(
            inst.cloud_instance_replica_id is None
            for inst in spy.seen_requests[1].current_instances
        )

    def test_multitick_unlabeled_multihost_reconcile_seam_active_to_idle(self):
        """Multi-tick Reconciler.reconcile + ResourceDemandScheduler seam: running
        pods without provider replica IDs stay ungrouped (even when sharing a
        launch_request_id), scaling down idle nodes individually while keeping
        busy nodes up and aligning backfill demand through the reconciler."""
        worker_keys = ("b0", "b1", "i0", "i1")
        tpu_res = {"CPU": 4.0, "TPU": 4.0}
        cloud = _clouds(
            [(f"pod-{k}", None) for k in worker_keys], head=("head-pod", "head")
        )
        head_node = _node("head", "head-pod", nt="")
        provider = _noop_provider()
        scheduler = ResourceDemandScheduler()
        env = self._env(
            "multitick_unlabeled_seam",
            [
                _head("head", "head", "head-pod", _nid_hex("head")),
                _alloc_i("b0", "pod-b0", "lid-busy"),
                _alloc_i("b1", "pod-b1", "lid-busy"),
                _alloc_i("i0", "pod-i0", "lid-idle"),
                _alloc_i("i1", "pod-i1", "lid-idle"),
            ],
            extra_nts={
                "head": _nt_cfg("head", 1, res={"CPU": 0}),
                "tpu": NodeTypeConfig(
                    name="tpu",
                    min_worker_nodes=0,
                    max_worker_nodes=4,
                    idle_timeout_s=10.0,
                    resources={"CPU": 4, "TPU": 4},
                    replica_config=WorkerReplicaConfig(
                        2, _TPU_SLICE_LABEL, _TPU_WORKER_ID_LABEL
                    ),
                ),
            },
            extra_cfg={"max_num_nodes": 5, "idle_timeout_s": 10.0},
            subs=[CloudInstanceUpdater(provider)],
        )

        def _worker_node(key: str, *, busy: bool = False, idle_ms: int = 0):
            return _node(
                key,
                f"pod-{key}",
                "tpu",
                NodeStatus.RUNNING if busy else NodeStatus.IDLE,
                res=tpu_res,
                avail={"CPU": 4.0, "TPU": 0.0 if busy else 4.0},
                idle_ms=idle_ms,
            )

        def _tick(ray_state, cloud_instances):
            self.run_tick(
                env.im,
                env.cfg,
                scheduler=scheduler,
                cloud_provider=provider,
                ray_state=ray_state,
                cloud_instances=cloud_instances,
            )

        _tick(
            _crs(
                head_node,
                _worker_node("b0", busy=True),
                _worker_node("b1", idle_ms=20_000),
                _worker_node("i0", idle_ms=20_000),
                _worker_node("i1", idle_ms=20_000),
            ),
            cloud,
        )
        assert {k: env.insts()[k].status for k in worker_keys} == {
            "b0": S_RUN,
            "b1": S_STOP_REQ,
            "i0": S_STOP_REQ,
            "i1": S_STOP_REQ,
        }
        provider.launch_many.assert_not_called()

        remaining_cloud = {
            cid: ci
            for cid, ci in cloud.items()
            if cid not in {"pod-b1", "pod-i0", "pod-i1"}
        }
        _tick(
            _crs(
                head_node,
                _worker_node("b0"),
                pending=[_pending({"TPU": 4}, 3)],
            ),
            remaining_cloud,
        )
        assert {env.insts()[k].status for k in ("b1", "i0", "i1")} == {S_TERM}
        assert _count(env.store, S_REQ, "tpu") == 1
        provider.launch_many.assert_called_once()
        assert (
            sum(shape["tpu"] for shape in provider.launch_many.call_args[0][0].values())
            == 1
        )

    def test_multihost_healed_labeled_replica_reconciler_seam(self):
        """End-to-end Reconciler + KubeRayProvider + Scheduler seam: a healed labeled
        replica retaining a 24h TERMINATED sibling stays schedulable for a 4-host
        STRICT_PACK gang at max=4 and scales down cleanly once idle."""
        sk, wk = "ray.io/tpu-slice-name", "ray.io/tpu-worker-id"
        tpu_cfg = NodeTypeConfig(
            name="tpu",
            resources={"CPU": 8, "TPU": 4},
            min_worker_nodes=0,
            max_worker_nodes=4,
            idle_timeout_s=1.0,
            replica_config=WorkerReplicaConfig(4, sk, wk),
        )
        live = ["h-0", "h-1", "h-2", "h-healed"]
        env = self._kuberay_env(
            "healed-terminal-sibling",
            [_wg("tpu", 1, min_r=0, max_r=1, hosts=4)],
            {"tpu": tpu_cfg},
            max_w=4,
            initial_pods=[_pod(nm, "tpu", "rep-h") for nm in live],
        )
        env.cfg._configs["idle_timeout_s"] = 1.0
        dead = _term_i(
            "h-dead",
            cid="h-dead-pod",
            lid="L0",
            times=[(S_RUN, 100), (S_TERMING, 150), (S_TERM, 200)],
        )
        self._add_instances(
            env.store,
            [
                dead,
                *(
                    _run(
                        nm, nm, nm.encode().ljust(28, b"0").hex(), "L0" if i < 3 else ""
                    )
                    for i, nm in enumerate(live)
                ),
            ],
        )
        sched = ResourceDemandScheduler()

        def _rs(idle_ms: int = 0):
            return ClusterResourceState(
                node_states=list(env.head_state.node_states)
                + [
                    NodeState(
                        node_id=nm.encode().ljust(28, b"0"),
                        instance_id=nm,
                        ray_node_type_name="tpu",
                        status=NodeStatus.IDLE if idle_ms else NodeStatus.RUNNING,
                        idle_duration_ms=idle_ms,
                        total_resources={"CPU": 8.0, "TPU": 4.0},
                        available_resources={"CPU": 8.0, "TPU": 4.0},
                        labels={sk: "sh-0", wk: str(i)},
                    )
                    for i, nm in enumerate(live)
                ]
            )

        busy_rs = _rs()
        bs = busy_rs.pending_gang_resource_requests.add().bundle_selectors.add()
        for _ in range(4):
            bs.resource_requests.add().CopyFrom(ResourceRequestUtil.make({"TPU": 4.0}))
        bs.locality_requirement.locality_constraint.label_name = sk
        bs.locality_requirement.locality_constraint.placement_strategy = (
            PlacementStrategy.STRICT_PACK
        )
        res = env.tick(sched=sched, rs=busy_rs)
        assert res.infeasible_gang_resource_requests == [] and env.wg()["replicas"] == 1

        env.tick(sched=sched, rs=_rs(idle_ms=5_000))
        assert all(env.insts()[nm].status == S_STOP_REQ for nm in live)

    def test_extra_cloud_instance_adoption_counts_labeled_multihost_replicas(self):
        """Labeled multi-host adoption cancels min-worker QUEUED rows in replica units."""
        cfg = _mk_cfg(
            {
                "head": _nt_cfg("head", 0, res={"CPU": 2}),
                "tpu": _nt_cfg("tpu", 16, 4, min_w=4, res={"CPU": 4, "TPU": 4}),
            },
            provider=Provider.KUBERAY,
            head_node_type="head",
        )
        e = self._env("l3_02_adoption", [_inst(f"qm-{h}", S_QUEUED) for h in range(4)])
        Reconciler._handle_extra_cloud_instances(
            e.im, self._replica_cloud({"rep-0": range(3)}), [], autoscaling_config=cfg
        )
        assert [e.insts()[f"qm-{h}"].status for h in range(4)] == [S_TERM] * 4

        e.add([_inst(f"qd-{h}", S_QUEUED) for h in range(4)])
        Reconciler._handle_extra_cloud_instances(
            e.im, self._replica_cloud({"rep-0": range(4)}), [], autoscaling_config=cfg
        )
        assert [e.insts()[f"qd-{h}"].status for h in range(4)] == [S_QUEUED] * 4

    @pytest.mark.parametrize("degrade_mode", ["deleting", "failed"])
    def test_multihost_degraded_replica_end_to_end_preserves_inplace_replacement(
        self, degrade_mode
    ):
        """E2E S7a: when one pod of a 4-host replica is deleting or Failed while
        siblings remain Running, Reconciler + ResourceDemandScheduler + KubeRayProvider
        neither overshoots CR.replicas to 2 nor sweeps surviving siblings into
        workersToDelete / CR.replicas=0, and resumes normal scaling once replaced."""
        res_tpu = {"CPU": 4, "TPU": 4}
        env = self._kr_single(
            f"s7a_e2e_{degrade_mode}",
            "tpu",
            replicas=1,
            max_r=4,
            hosts=4,
            rep=True,
            res=res_tpu,
            max_w=16,
        )
        sched = ResourceDemandScheduler()
        env.add_pods(*(env.pod(f"r0-{h}", "tpu", "rep-0") for h in range(4)), rv="2")
        r0_nodes = [
            _node(_nid(f"n0-{h}", b"\0"), f"r0-{h}", "tpu", res=res_tpu, avail={})
            for h in range(4)
        ]
        env.tick(sched=sched, rs=env.rs(*r0_nodes))
        assert env.wg()["replicas"] == 1
        assert _count(env.store, S_RUN, "tpu") == 4

        # Degrade pod r0-3 via deletionTimestamp or Failed phase while its raylet dies.
        # Pending demand for a 4-host job triggers a replacement launch request; S7a
        # must absorb it without bumping CR.replicas to 2 or touching workersToDelete.
        degraded_pod = env.pod(
            "r0-3",
            "tpu",
            "rep-0",
            deleting=(degrade_mode == "deleting"),
            phase=("Failed" if degrade_mode == "failed" else None),
        )
        env.rm_pods(lambda n: n == "r0-3", add=[degraded_pod], rv="3")
        surviving_nodes = r0_nodes[:3]
        for _ in range(2):
            env.tick(
                sched=sched,
                rs=env.rs(*surviving_nodes, pending=[_pending(res_tpu, 4)]),
            )
            assert _count(env.store, S_REQ, "tpu") == 4
            assert env.wg()["replicas"] == 1
            assert env.wg().get("scaleStrategy", {}).get("workersToDelete", []) == []
            live_cids = {i.cloud_instance_id for i in env.by_status(S_RUN, "tpu")}
            assert live_cids == {"r0-0", "r0-1", "r0-2"}

        # KubeRay replaces rep-0 atomically in place with healthy rep-1.
        env.rm_pods(
            lambda n: n.startswith("r0-"),
            add=[env.pod(f"r1-{h}", "tpu", "rep-1") for h in range(4)],
            rv="4",
        )
        r1_nodes = [
            _node(_nid(f"n1-{h}", b"\0"), f"r1-{h}", "tpu", res=res_tpu, avail={})
            for h in range(4)
        ]
        env.tick(sched=sched, rs=env.rs(*r1_nodes))
        assert env.wg()["replicas"] == 1
        assert env.wg().get("scaleStrategy", {}).get("workersToDelete", []) == []
        assert {i.cloud_instance_id for i in env.by_status(S_RUN, "tpu")} == {
            f"r1-{h}" for h in range(4)
        }

        # Negative counter-case: once healthy, genuine demand for a 2nd slice scales 1 -> 2.
        env.tick(
            sched=sched,
            rs=env.rs(*r1_nodes, pending=[_pending(res_tpu, 4)]),
        )
        assert env.wg()["replicas"] == 2
        assert not env.provider.poll_errors()

    def test_stale_over_max_replicas_clamps_downward_on_idle_tick(self):
        """Downward clamp: when spec.replicas > maxReplicas after KubeRay self-evicted
        excess pods so live observed replicas <= maxReplicas (0 launches, 0 terms),
        Autoscaler V2 clamps spec.replicas down to maxReplicas without touching
        workersToDelete; preserves all negative counter-cases."""
        res_tpu = {"CPU": 4, "TPU": 4}
        sched = ResourceDemandScheduler()

        # 1. Positive (multi-host): spec.replicas=2, maxReplicas=1, 1 healthy slice (4 pods).
        env = self._kr_single(
            "clamp_mh_idle",
            "tpu",
            replicas=2,
            max_r=1,
            hosts=4,
            rep=True,
            res=res_tpu,
            max_w=4,
            pods=[_pod(f"r0-{h}", "tpu", "rep-0") for h in range(4)],
        )
        r0_nodes = [
            _node(_nid(f"n0-{h}", b"\0"), f"r0-{h}", "tpu", res=res_tpu, avail={})
            for h in range(4)
        ]
        env.tick(sched=sched, rs=env.rs(*r0_nodes))
        assert env.wg()["replicas"] == 1
        assert env.wg().get("scaleStrategy", {}).get("workersToDelete", []) == []
        assert env.provider._external_unmaterialized["tpu"] == 0
        assert len(env.client.patch_calls) == 1
        assert env.client.patch_calls[0] == [
            {
                "op": "test",
                "path": "/metadata/resourceVersion",
                "value": "123456",
            },
            {
                "op": "replace",
                "path": "/spec/workerGroupSpecs/0/replicas",
                "value": 1,
            },
        ]

        # Negative (d): subsequent idle tick with cur_replicas <= maxReplicas is a zero-op.
        env.tick(sched=sched, rs=env.rs(*r0_nodes))
        assert len(env.client.patch_calls) == 1
        assert env.wg()["replicas"] == 1

        # 2. Positive (single-host): spec.replicas=3, maxReplicas=1, 1 live pod -> 1.
        env_sh = self._kr_single(
            "clamp_sh_idle",
            "cpu",
            replicas=3,
            max_r=1,
            hosts=1,
            res={"CPU": 2},
            max_w=1,
            pods=[_pod("c-0", "cpu")],
        )
        c0_node = _node(_nid("nc-0", b"\0"), "c-0", "cpu", res={"CPU": 2}, avail={})
        env_sh.tick(sched=sched, rs=env_sh.rs(c0_node))
        assert env_sh.wg()["replicas"] == 1
        assert env_sh.wg().get("scaleStrategy", {}).get("workersToDelete", []) == []
        assert len(env_sh.client.patch_calls) == 1

        # 3. Negative (a): live healthy replicas STILL exceed maxReplicas (2 slices vs
        # maxReplicas=1) -> must NOT blindly clamp spec.replicas before Ray drains.
        env_live = self._kr_single(
            "clamp_neg_live",
            "tpu",
            replicas=2,
            max_r=1,
            hosts=4,
            rep=True,
            res=res_tpu,
            max_w=4,
            pods=[
                *(_pod(f"a-{h}", "tpu", "rep-a") for h in range(4)),
                *(_pod(f"b-{h}", "tpu", "rep-b") for h in range(4)),
            ],
        )
        ab_nodes = [
            _node(_nid(f"na-{h}", b"\0"), f"a-{h}", "tpu", res=res_tpu, avail={})
            for h in range(4)
        ] + [
            _node(_nid(f"nb-{h}", b"\0"), f"b-{h}", "tpu", res=res_tpu, avail={})
            for h in range(4)
        ]
        env_live.tick(sched=sched, rs=env_live.rs(*ab_nodes))
        assert env_live.wg()["replicas"] == 2
        assert env_live.client.patch_calls == []
        assert _count(env_live.store, S_STOP_REQ, "tpu") == 4

        # 4. Negative (b): maxReplicas unset (None) -> no clamp, 0 patches.
        wg_unbounded = _wg("tpu", replicas=2, min_r=0, max_r=4, hosts=4)
        wg_unbounded.pop("maxReplicas")
        env_none = self._kuberay_env(
            "clamp_neg_none",
            [wg_unbounded],
            {"tpu": _nt_cfg("tpu", 16, 4, res=res_tpu)},
            max_w=16,
            initial_pods=[_pod(f"u-{h}", "tpu", "rep-u") for h in range(4)],
        )
        u_nodes = [
            _node(_nid(f"nu-{h}", b"\0"), f"u-{h}", "tpu", res=res_tpu, avail={})
            for h in range(4)
        ]
        env_none.tick(sched=sched, rs=env_none.rs(*u_nodes))
        assert env_none.wg()["replicas"] == 2
        assert env_none.client.patch_calls == []

        # 5. Negative (c): non-empty workersToDelete -> do not race pending deletes.
        env_wtd = self._kr_single(
            "clamp_neg_wtd",
            "tpu",
            replicas=2,
            max_r=1,
            hosts=4,
            rep=True,
            res=res_tpu,
            max_w=4,
            wtd=["r1-0", "r1-1", "r1-2", "r1-3"],
            pods=[_pod(f"r0-{h}", "tpu", "rep-0") for h in range(4)],
        )
        env_wtd.tick(sched=sched, rs=env_wtd.rs(*r0_nodes))
        assert env_wtd.wg()["replicas"] == 2
        assert env_wtd.client.patch_calls == []

        # 6. Negative (e): READ_ONLY provider does not patch CR.
        env_ro = self._kr_single(
            "clamp_neg_ro",
            "tpu",
            replicas=2,
            max_r=1,
            hosts=4,
            rep=True,
            res=res_tpu,
            max_w=4,
            pods=[_pod(f"r0-{h}", "tpu", "rep-0") for h in range(4)],
        )
        env_ro.cfg._configs["provider"] = Provider.READ_ONLY
        env_ro.tick(sched=sched, rs=env_ro.rs(*r0_nodes))
        assert env_ro.wg()["replicas"] == 2
        assert env_ro.client.patch_calls == []

    def test_healed_replica_retained_terminated_sibling_not_non_fillable(self):
        """A healed replica with a retained TERMINATED sibling from a torn-down batch
        must not stay poisoned in non_fillable_reps, while owed_batch_slots still
        returns 0 for torn_down_lids and active teardown still marks non_fillable."""
        cloud = _clouds(
            [(f"p-{h}", "rep-0") for h in range(3)] + [("p-3-new", "rep-0")]
        )
        dead_row = _term_i(
            "w-dead",
            cid="p-3-old",
            lid="lid-0",
            times=[(S_ALLOC, 1), (S_TERMING, 2), (S_TERM, 3)],
        )
        rows = [
            *(_run(f"w-{h}", f"p-{h}", lid="lid-0") for h in range(3)),
            dead_row,
            _run("w-new", "p-3-new", lid="lid-1"),
        ]
        view = MultiHostReplicaView.build(rows, cloud, {"tpu": 4})
        assert ("tpu", "lid-0") in view.torn_down_lids
        assert ("tpu", "rep-0") not in view.non_fillable_reps
        assert view.owed_batch_slots("tpu", "rep-0", "lid-0", 4) == 0

        # With only 2 live + 1 dead = 3 bound (< size=4), owed_batch_slots must
        # still return 0 strictly because ("tpu", "lid-0") is in torn_down_lids.
        partial_view = MultiHostReplicaView.build(
            [rows[0], rows[1], dead_row],
            {"p-0": cloud["p-0"], "p-1": cloud["p-1"]},
            {"tpu": 4},
        )
        assert ("tpu", "lid-0") in partial_view.torn_down_lids
        assert ("tpu", "rep-0") not in partial_view.non_fillable_reps
        assert len(partial_view.rep_bound_cids_by_lid[(("tpu", "rep-0"), "lid-0")]) == 3
        assert partial_view.owed_batch_slots("tpu", "rep-0", "lid-0", 4) == 0

        # Negative counter-case: active live teardown still marks replica non-fillable.
        draining_rows = rows[:3] + [_inst("w-term", S_TERMING, "tpu", cid="p-3-new")]
        draining_view = MultiHostReplicaView.build(draining_rows, cloud, {"tpu": 4})
        assert ("tpu", "rep-0") in draining_view.non_fillable_reps

    def test_kuberay_cr_full_stack_scale_up_and_allocation_seam(self, monkeypatch):
        """Full-stack KubeRay CR to scheduler scale-up and allocation seam across TPU
        multi-host, dynamic-slicing, single-host, and domainless GPU groups."""
        acfg, node_types = _derive_multihost_cr_config()
        monkeypatch.setenv("AUTOSCALER_MAX_CONCURRENT_LAUNCHES", "10")
        p_type = ResourceRequestUtil.PlacementConstraintType
        pod_key = "ray.io/tpu-pod-type"
        gangs = [
            _tpu_gang_request(
                (p_type.ANTI_AFFINITY, "_pg_v6", ""),
                [
                    [(pod_key, ["v6e-16"]), (_TPU_WORKER_ID_LABEL, [str(w)])]
                    for w in range(4)
                ],
            ),
            _tpu_gang_request(
                (p_type.ANTI_AFFINITY, "_pg_v7", ""),
                [
                    [(pod_key, ["v7x-16"]), (_TPU_WORKER_ID_LABEL, [str(w)])]
                    for w in range(2)
                ],
            ),
            _tpu_gang_request(
                (p_type.AFFINITY, "sh", ""),
                [
                    [
                        ("ray.io/tpu-topology", ["2x2"]),
                        ("ray.io/accelerator-type", ["TPU-V6E"]),
                        (_TPU_WORKER_ID_LABEL, ["0"]),
                    ]
                ],
            ),
        ]
        tasks = [_pending({_V6E_16_HEAD: 1}, 2), _pending({"GPU": 8}, 1)]
        storage = InstanceStorage(cluster_id="seam_up", storage=InMemoryStorage())
        self._add_instances(storage, [_head("h0", "headgroup", "hpod", _nid_hex("h0"))])
        im = InstanceManager(storage, instance_status_update_subscribers=[])
        cloud = {"hpod": _cloud("hpod", "headgroup", kind=NodeKind.HEAD)}
        provider, spy = _noop_provider(), _SpyScheduler()
        ray_state = _crs(_node("h0", "hpod", "headgroup"), pending=tasks, gangs=gangs)
        rep_seq = defaultdict(int)

        def _allocate_requested() -> None:
            batches = defaultdict(list)
            for inst in sorted(
                storage.get_instances()[0].values(), key=lambda x: x.instance_id
            ):
                if inst.status == S_REQ:
                    batches[(inst.instance_type, inst.launch_request_id)].append(inst)
            for (nt, lid), group in sorted(batches.items()):
                rep_size = node_types[nt].workers_per_replica
                for start in range(0, len(group), rep_size):
                    rep_id = f"{nt}-rep-{rep_seq[nt]}"
                    rep_seq[nt] += 1
                    for offset in range(len(group[start : start + rep_size])):
                        cid = f"{rep_id}-p{offset}"
                        cloud[cid] = CloudInstance(
                            cid, nt, NodeKind.WORKER, True, lid or None, rep_id
                        )

        self.run_tick(
            im,
            acfg,
            scheduler=spy,
            cloud_provider=provider,
            ray_state=ray_state,
            cloud_instances=cloud,
        )
        assert _cr_worker_counts(storage, S_REQ) == {"v6e-16": 8, "tpu7x-ds": 2}
        assert _cr_worker_counts(storage, S_QUEUED) == {"gpu-lws": 4, "v6e-4": 1}
        v6_lids = Counter(
            inst.launch_request_id
            for inst in storage.get_instances()[0].values()
            if inst.instance_type == "v6e-16" and inst.status == S_REQ
        )
        assert v6_lids and all(lid and cnt % 4 == 0 for lid, cnt in v6_lids.items())

        for expected_allocated, expected_requested in (
            ({"v6e-16": 8, "tpu7x-ds": 2}, {"gpu-lws": 4, "v6e-4": 1}),
            ({"v6e-16": 8, "tpu7x-ds": 2, "gpu-lws": 4, "v6e-4": 1}, {}),
        ):
            _allocate_requested()
            self.run_tick(
                im,
                acfg,
                scheduler=spy,
                cloud_provider=provider,
                ray_state=ray_state,
                cloud_instances=cloud,
            )
            assert _cr_worker_counts(storage, S_ALLOC) == expected_allocated
            assert _cr_worker_counts(storage, S_REQ) == expected_requested
            assert _cr_worker_counts(storage, S_QUEUED) == {}
            seen = [
                inst
                for inst in spy.seen_requests[-1].current_instances
                if inst.im_instance
                and inst.im_instance.status == S_ALLOC
                and inst.im_instance.node_kind == NodeKind.WORKER
            ]
            assert len(seen) == sum(expected_allocated.values())
            assert all(
                inst.cloud_instance_replica_id
                and inst.cloud_instance_replica_id
                == cloud[inst.cloud_instance_id].replica_id
                for inst in seen
            )

    def test_kuberay_cr_full_stack_whole_replica_idle_scaledown_seam(self):
        """Full-stack KubeRay CR to scheduler idle scale-down protects a 1-of-4 busy
        multi-host TPU slice and stops idle TPU and domainless GPU replicas whole."""
        acfg, node_types = _derive_multihost_cr_config()
        instances = [_head("h0", "headgroup", "hpod", _nid_hex("h0"))]
        cloud = {"hpod": _cloud("hpod", "headgroup", kind=NodeKind.HEAD)}
        node_states = [_node("h0", "hpod", "headgroup")]
        replica_specs = [
            ("v6e-16", "v6e-16-rep-0", "vs-0", {3}),
            ("v6e-16", "v6e-16-rep-1", "vs-1", set()),
            ("tpu7x-ds", "tpu7x-ds-rep-0", "ds-0", {0, 1}),
            ("v6e-4", "v6e-4-rep-0", "v4-0", {0}),
            ("gpu-lws", "gpu-lws-rep-0", None, set()),
        ]
        for nt, rep_id, slice_name, busy_wids in replica_specs:
            nt_cfg = node_types[nt]
            head_res = set(nt_cfg.replica_config.head_resources)
            for wid in range(nt_cfg.workers_per_replica):
                cid = f"{rep_id}-w{wid}"
                busy = wid in busy_wids
                res = {
                    k: float(v)
                    for k, v in nt_cfg.resources.items()
                    if wid == 0 or k not in head_res
                }
                labels = (
                    {
                        **nt_cfg.labels,
                        _TPU_SLICE_LABEL: slice_name,
                        _TPU_WORKER_ID_LABEL: str(wid),
                    }
                    if slice_name is not None
                    else {}
                )
                instances.append(_run(cid, cid, _nid_hex(cid), nt=nt))
                cloud[cid] = _cloud(cid, nt, rep_id)
                node_states.append(
                    _node(
                        cid,
                        cid,
                        nt,
                        NodeStatus.RUNNING if busy else NodeStatus.IDLE,
                        res=res,
                        avail={**res, "TPU": 0.0} if busy else res,
                        idle_ms=0 if busy else 600_000,
                        labels=labels,
                    )
                )

        storage = InstanceStorage(cluster_id="seam_idle", storage=InMemoryStorage())
        self._add_instances(storage, instances)
        im = InstanceManager(storage, instance_status_update_subscribers=[])
        self.run_tick(
            im,
            acfg,
            scheduler=ResourceDemandScheduler(),
            cloud_provider=_noop_provider(),
            ray_state=_crs(*node_states),
            cloud_instances=cloud,
        )
        expected_stopped = {f"v6e-16-rep-1-w{w}" for w in range(4)} | {
            f"gpu-lws-rep-0-w{w}" for w in range(4)
        }
        insts, _ = storage.get_instances()
        assert {
            inst.cloud_instance_id
            for inst in insts.values()
            if inst.status == S_STOP_REQ
        } == expected_stopped
        assert _cr_worker_counts(storage, S_RUN) == {
            "v6e-16": 4,
            "tpu7x-ds": 2,
            "v6e-4": 1,
        }

    def test_reconcile_torn_down_requested_rows_launch_replacement_on_tick_one(self):
        """When one ALLOCATED host hits ALLOCATION_TIMEOUT mid-tick while its 3
        REQUESTED siblings remain, Reconciler.reconcile() drops the torn REQUESTED
        rows via replica_view.torn_down_lids and launches the replacement replica
        into REQUESTED on tick 1 at a 1-replica cap."""
        provider = _noop_provider()
        head_node = _node("head", "c-head", nt="")
        env = self._env(
            "reconcile_torn_down_lids",
            [
                _head("head", "head", "c-head", _nid_hex("head")),
                _inst(
                    "td-0", S_ALLOC, cid="c-td-0", lid="lid-td", times=[(S_ALLOC, 1)]
                ),
                *_reqs("td-req-", 3, "lid-td"),
            ],
            extra_nts={
                "head": _nt_cfg("head", 1, res={"CPU": 0}),
                "tpu": _nt_cfg("tpu", 4, 4, res={"CPU": 4, "TPU": 4}),
            },
            subs=[CloudInstanceUpdater(provider)],
        )
        self.run_tick(
            env.im,
            env.cfg,
            scheduler=ResourceDemandScheduler(),
            cloud_provider=provider,
            ray_state=_crs(head_node, pending=[_pending({"TPU": 4}, 1)]),
            cloud_instances=_clouds([("c-td-0", None)], head=("c-head", "head")),
        )
        insts = env.insts()
        assert insts["td-0"].status == Instance.TERMINATING
        assert all(insts[f"td-req-{i}"].status == S_ALLOC_FAIL for i in range(3))
        replacement = [
            i
            for i in insts.values()
            if i.instance_type == "tpu"
            and i.status == S_REQ
            and i.launch_request_id != "lid-td"
        ]
        assert len(replacement) == 4

    def test_reconcile_raylet_restart_dual_alive_preserves_busy_slice_at_cap(self):
        """End-to-end Reconciler.reconcile() seam: an in-place worker raylet
        restart on pod-0 while the old raylet is still ALIVE in GCS must not
        evict a busy 4-pod slice at max_workers=4, and must clean up the stale
        row without terminating pod-0 once the old raylet turns DEAD."""
        provider = _noop_provider()
        res = {"CPU": 8, "TPU": 4}
        busy = {"CPU": 0, "TPU": 0}
        head_node = _node("head", "c-head", nt="")
        workers_im = [
            _run(f"w-{i}", f"c-{i}", _nid_hex(f"r-{i}"), lid="lid-0") for i in range(4)
        ]
        env = self._env(
            "reconcile_raylet_restart_dual_alive",
            [_head("head", "head", "c-head", _nid_hex("head")), *workers_im],
            extra_nts={
                "head": _nt_cfg("head", 1, res={"CPU": 0}),
                "tpu": _nt_cfg("tpu", 4, 4, res=res),
            },
        )
        cloud = _clouds(
            [(f"c-{i}", "rep-0") for i in range(4)], head=("c-head", "head")
        )
        # Tick 1: dual-ALIVE window on c-0 (old busy raylet r-0 + restarted r-0-new).
        tick1_nodes = [
            head_node,
            *(_node(f"r-{i}", f"c-{i}", res=res, avail=busy) for i in range(4)),
            _node("r-0-new", "c-0", res=res, avail=res),
        ]
        self.run_tick(
            env.im,
            env.cfg,
            scheduler=ResourceDemandScheduler(),
            cloud_provider=provider,
            ray_state=_crs(*tick1_nodes),
            cloud_instances=cloud,
        )
        insts_t1 = env.insts()
        tpu_t1 = [i for i in insts_t1.values() if i.instance_type == "tpu"]
        assert len(tpu_t1) == 5
        assert all(i.status == S_RUN for i in tpu_t1)

        # Tick 2: old raylet r-0 turns DEAD in GCS -> stale row terminates without
        # touching c-0 or any sibling; all 4 physical pods stay RAY_RUNNING.
        tick2_nodes = [
            head_node,
            _node("r-0", "c-0", status=NodeStatus.DEAD, res=res, avail=busy),
            *(_node(f"r-{i}", f"c-{i}", res=res, avail=busy) for i in range(1, 4)),
            _node("r-0-new", "c-0", res=res, avail=busy),
        ]
        self.run_tick(
            env.im,
            env.cfg,
            scheduler=ResourceDemandScheduler(),
            cloud_provider=provider,
            ray_state=_crs(*tick2_nodes),
            cloud_instances=cloud,
        )
        insts_t2 = env.insts()
        assert insts_t2["w-0"].status == S_TERM
        running_cids = {
            i.cloud_instance_id
            for i in insts_t2.values()
            if i.instance_type == "tpu" and i.status == S_RUN
        }
        assert running_cids == {f"c-{i}" for i in range(4)}
        assert not any(
            i.status in (S_STOP_REQ, S_STOPPING, S_TERMING)
            for i in insts_t2.values()
            if i.instance_type == "tpu"
        )

    def test_unlabeled_backfill_gap_counts_vanished_midboot_batch_slots(self):
        """An unclaimed vanished mid-boot batch occupies its full req + vanished
        slots, so unlabeled_backfill_gap must not be distorted by vanished pods."""
        view = MultiHostReplicaView.build(
            [
                _run("u-0", "cu-0", _nid_hex("nu-0")),
                _run("u-1", "cu-1", _nid_hex("nu-1")),
                _term_i(
                    "v-0",
                    "cv-0",
                    "lid-van",
                    times=[(S_ALLOC, 100), (S_TERM, 110)],
                ),
                *_reqs("r-", 3, "lid-van"),
            ],
            _clouds([("cu-0", None), ("cu-1", None)]),
            {"tpu": 4},
        )
        assert view.vanished_cids_by_lid == {("tpu", "lid-van"): {"cv-0"}}
        assert view.uncovered_replica_slots_by_type({"tpu": 4}) == {"tpu": 1}
        assert view.unlabeled_backfill_gap("tpu", 4) == 2

        # Negative counter-case: torn-down batch drops both REQUESTED and vanished slots.
        view_td = MultiHostReplicaView.build(
            [
                _run("u-0", "cu-0", _nid_hex("nu-0")),
                _run("u-1", "cu-1", _nid_hex("nu-1")),
                _term_i(
                    "v-0",
                    "cv-0",
                    "lid-td",
                    times=[(S_ALLOC, 100), (S_TERMING, 105), (S_TERM, 110)],
                ),
                *_reqs("r-", 3, "lid-td"),
            ],
            _clouds([("cu-0", None), ("cu-1", None)]),
            {"tpu": 4},
        )
        assert view_td.uncovered_replica_slots_by_type({"tpu": 4}) == {}
        assert view_td.unlabeled_backfill_gap("tpu", 4) == 2

    @pytest.mark.parametrize("mode", ["min1_no_demand", "min0_demand"])
    def test_kuberay_vanished_midboot_batch_does_not_overshoot_replicas(self, mode):
        """Full Reconciler + ResourceDemandScheduler + KubeRayProvider E2E:
        losing a booting pod under either minReplicas=1 (zero demand) or
        minReplicas=0 (4-worker demand) keeps CR replicas=1 instead of 2."""
        sched = ResourceDemandScheduler()
        min_r = 1 if mode == "min1_no_demand" else 0
        env = self._kr_single(
            f"e2e_vanished_{mode}",
            "tpu",
            replicas=0,
            min_r=min_r,
            max_r=2,
            hosts=4,
            rep=True,
            max_w=8,
        )
        rs = (
            env.rs(pending=[_pending({"CPU": 4}, 4)])
            if mode == "min0_demand"
            else env.rs()
        )
        env.tick(sched=sched, rs=rs)
        assert env.wg()["replicas"] == 1
        env.add_pods(env.pod("r0-0", "tpu", "rep-0"), rv="2")
        env.tick(sched=sched, rs=rs)
        env.rm_pods(lambda n: n == "r0-0", rv="3")
        env.tick(sched=sched, rs=rs)
        assert env.wg()["replicas"] == 1
        assert _count(env.store, S_REQ, "tpu") == 3
        assert _count(env.store, S_QUEUED, "tpu") == 0

    def test_kuberay_vanished_midboot_batch_enforces_global_cap(self):
        """Global max_workers=4 (max_num_nodes=5): 1 vanished + 3 REQUESTED tpu
        slots plus 1 QUEUED cpu cancels cpu-q instead of launching 5 workers."""
        env2 = self._kuberay_env(
            "e2e_vanished_global",
            [
                _wg("tpu", replicas=1, max_r=1, hosts=4),
                _wg("cpu", replicas=0, max_r=2),
            ],
            {
                "tpu": _nt_cfg("tpu", 4, 4, res={"CPU": 4}),
                "cpu": _nt_cfg("cpu", 2, res={"CPU": 4}),
            },
            max_w=4,
        )
        now_ns = time.time_ns()
        self._add_instances(
            env2.store,
            [
                _term_i(
                    "tpu-van",
                    "r0-0",
                    "lid-1",
                    times=[
                        (S_QUEUED, now_ns),
                        (S_REQ, now_ns),
                        (S_ALLOC, now_ns),
                        (S_TERM, now_ns),
                    ],
                ),
                *(_req(f"tpu-req-{i}", "lid-1", ts=now_ns) for i in range(3)),
                _inst("cpu-q", S_QUEUED, "cpu", times=[(S_QUEUED, now_ns)]),
            ],
        )
        env2.tick(
            sched=ResourceDemandScheduler(),
            rs=env2.rs(pending=[_pending({"CPU": 1}, 1)]),
        )
        assert env2.insts()["cpu-q"].status == S_TERM
        assert env2.wg(0)["replicas"] == 1
        assert env2.wg(1)["replicas"] == 0

    def test_reconcile_unlabeled_raylet_restart_does_not_preempt_labeled_draining_replica(
        self,
    ):
        """Full Reconciler.reconcile seam: an unlabeled pod restarting its raylet
        while its stale row is RAY_STOP_REQUESTED must not preempt a labeled
        draining replica under per-type max_worker_nodes cap."""
        provider = _noop_provider()
        res = {"CPU": 4}
        head_node = _node("head", "c-head", nt="")
        now_ns = time.time_ns()
        env = self._env(
            "reconcile_unlabeled_restart_tier1",
            [
                _head("head", "head", "c-head", _nid_hex("head")),
                _run("lab-0", "lab-pod-0", _nid_hex("n-lab0")),
                _inst(
                    "lab-1",
                    S_STOPPED,
                    cid="lab-pod-1",
                    nid=_nid_hex("n-lab1"),
                    times=[(S_RUN, now_ns), (S_STOP_REQ, now_ns), (S_STOPPED, now_ns)],
                ),
                _inst(
                    "unl-old",
                    S_STOP_REQ,
                    cid="unl-pod-0",
                    nid=_nid_hex("n-unl-old"),
                    times=[(S_RUN, now_ns), (S_STOP_REQ, now_ns)],
                ),
            ],
            extra_nts={
                "head": _nt_cfg("head", 1, res={"CPU": 0}),
                "tpu": _nt_cfg("tpu", 4, 4, res=res),
            },
        )
        cloud = _clouds(
            [
                ("lab-pod-0", "rep-L"),
                ("lab-pod-1", "rep-L"),
                ("unl-pod-0", None),
            ],
            head=("c-head", "head"),
        )
        rs = _crs(
            head_node,
            _node("n-lab0", "lab-pod-0", res=res, avail={"CPU": 0}),
            _node("n-lab1", "lab-pod-1", status=NodeStatus.DEAD, res=res, avail=res),
            _node("n-unl-old", "unl-pod-0", res=res, avail=res),
            _node("n-unl-new", "unl-pod-0", res=res, avail={"CPU": 2}),
        )
        self.run_tick(
            env.im,
            env.cfg,
            scheduler=ResourceDemandScheduler(),
            cloud_provider=provider,
            ray_state=rs,
            cloud_instances=cloud,
        )
        insts = env.insts()
        unl_new = next(i for i in insts.values() if i.node_id == _nid_hex("n-unl-new"))
        assert insts["lab-0"].status == S_STOP_REQ
        assert unl_new.status == S_RUN

    def test_cloud_absent_booting_multihost_pod_not_resurrected_no_double_count(self):
        """A booting multi-host pod (ALLOCATED, node_id='') that vanishes from
        cloud_instances while GCS still reports its raylet RUNNING must not be
        resurrected as an unlabeled RAY_RUNNING ghost, must not emit a false
        unlabeled warning, and must not double-count or cancel QUEUED replicas."""
        nt = "mh2_ghost_no_double_count"
        reset_log_once(f"multihost_missing_provider_replica_id:{nt}")
        provider = _noop_provider()
        res = {"CPU": 4}
        head_node = _node("head", "c-head", nt="")
        now_ns = time.time_ns()
        env = self._env(
            "reconcile_ghost_no_double_count",
            [
                _head("head", "head", "c-head", _nid_hex("head")),
                _run("i-p0", "pod-0", _nid_hex("n-p0"), lid="lid-1", nt=nt),
                _inst(
                    "i-p1",
                    S_ALLOC,
                    nt=nt,
                    cid="pod-1",
                    lid="lid-1",
                    times=[(S_ALLOC, now_ns)],
                ),
                _inst("q-0", S_QUEUED, nt=nt, times=[(S_QUEUED, now_ns)]),
                _inst("q-1", S_QUEUED, nt=nt, times=[(S_QUEUED, now_ns)]),
            ],
            extra_nts={
                "head": _nt_cfg("head", 1, res={"CPU": 0}),
                nt: _nt_cfg(nt, 4, 2, res=res),
            },
            extra_cfg={"max_num_worker_nodes": 4},
            subs=[CloudInstanceUpdater(provider)],
        )
        cloud = {
            "c-head": CloudInstance("c-head", "head", NodeKind.HEAD, True),
            "pod-0": CloudInstance(
                "pod-0", nt, NodeKind.WORKER, True, replica_id="rep-1"
            ),
        }
        rs = _crs(
            head_node,
            _node("n-p0", "pod-0", nt=nt, res=res, avail={"CPU": 0}),
            _node("n-p1", "pod-1", nt=nt, res=res, avail={"CPU": 0}),
            pending=[_pending({"CPU": 3}, 1)],
        )
        with mock.patch(
            "ray.autoscaler.v2._replica_grouper.logger.warning"
        ) as mock_warn:
            state = self.run_tick(
                env.im,
                env.cfg,
                scheduler=ResourceDemandScheduler(),
                cloud_provider=provider,
                ray_state=rs,
                cloud_instances=cloud,
            )
        insts = env.insts()
        assert insts["i-p1"].status == S_TERM
        assert not any(
            i.cloud_instance_id == "pod-1" and i.status != S_TERM
            for i in insts.values()
        )
        assert insts["q-0"].status == S_REQ and insts["q-1"].status == S_REQ
        assert list(state.infeasible_resource_requests) == []
        assert mock_warn.call_count == 0

    @pytest.mark.parametrize(
        "mode", ["single_terminated", "dual_terminated", "sub5s_never_seen"]
    )
    def test_cloud_absent_multihost_ghost_does_not_evict_replacement_slice(self, mode):
        """Cloud-absent multi-host raylets (single booting pod loss, dual booting
        pod loss, or sub-5s create-register-delete race never seen by IM) must
        not resurrect and evict a healthy ALLOCATED replacement slice at cap."""
        provider = _noop_provider()
        res = {"CPU": 4}
        head_node = _node("head", "c-head", nt="")
        now_ns = time.time_ns()
        init_rows = [
            _head("head", "head", "c-head", _nid_hex("head")),
            _inst(
                "i-new-0",
                S_ALLOC,
                cid="pod-new-0",
                lid="lid-new",
                times=[(S_ALLOC, now_ns)],
            ),
            _inst(
                "i-new-1",
                S_ALLOC,
                cid="pod-new-1",
                lid="lid-new",
                times=[(S_ALLOC, now_ns)],
            ),
        ]
        ghost_nodes = []
        if mode == "single_terminated":
            init_rows.append(
                _inst(
                    "i-old-0",
                    S_ALLOC,
                    cid="pod-old-0",
                    lid="lid-old",
                    times=[(S_ALLOC, now_ns)],
                )
            )
            ghost_nodes.append(_node("n-old-0", "pod-old-0", res=res, avail=res))
        elif mode == "dual_terminated":
            for k in (0, 1):
                init_rows.append(
                    _inst(
                        f"i-old-{k}",
                        S_ALLOC,
                        cid=f"pod-old-{k}",
                        lid="lid-old",
                        times=[(S_ALLOC, now_ns)],
                    )
                )
                ghost_nodes.append(
                    _node(f"n-old-{k}", f"pod-old-{k}", res=res, avail=res)
                )
        else:
            ghost_nodes.append(_node("n-never", "pod-never-seen", res=res, avail=res))

        env = self._env(
            f"reconcile_ghost_no_evict_{mode}",
            init_rows,
            extra_nts={
                "head": _nt_cfg("head", 1, res={"CPU": 0}),
                "tpu": _nt_cfg("tpu", 2, 2, res=res),
            },
            extra_cfg={"max_num_worker_nodes": 2},
        )
        cloud = _clouds(
            [("pod-new-0", "rep-new"), ("pod-new-1", "rep-new")],
            head=("c-head", "head"),
        )
        self.run_tick(
            env.im,
            env.cfg,
            scheduler=ResourceDemandScheduler(),
            cloud_provider=provider,
            ray_state=_crs(head_node, *ghost_nodes),
            cloud_instances=cloud,
        )
        insts = env.insts()
        assert insts["i-new-0"].status == S_ALLOC
        assert insts["i-new-1"].status == S_ALLOC
        ghost_cids = {gn.instance_id for gn in ghost_nodes}
        assert not any(
            i.cloud_instance_id in ghost_cids and i.status != S_TERM
            for i in insts.values()
        )

    def test_cloud_absent_multihost_informer_lag_recovers_on_next_tick(self):
        """When a multi-host raylet registers 1 tick before K8s lists the pod,
        tick 1 skips cloud-absent adoption and tick 2 binds cleanly to REQUESTED."""
        provider = _noop_provider()
        res = {"CPU": 4}
        head_node = _node("head", "c-head", nt="")
        head_cloud = {"c-head": CloudInstance("c-head", "head", NodeKind.HEAD, True)}
        now_ns = time.time_ns()
        e_lag = self._env(
            "multihost_informer_lag",
            [
                _head("head", "head", "c-head", _nid_hex("head")),
                _req("r-0", "lid-1", ts=now_ns),
                _req("r-1", "lid-1", ts=now_ns),
            ],
            extra_nts={
                "head": _nt_cfg("head", 1, res={"CPU": 0}),
                "tpu": _nt_cfg("tpu", 2, 2, res=res),
            },
        )
        rn0 = _node("n-lag0", "lag-pod-0", res=res, avail=res)
        self.run_tick(
            e_lag.im,
            e_lag.cfg,
            scheduler=ResourceDemandScheduler(),
            cloud_provider=provider,
            ray_state=_crs(head_node, rn0),
            cloud_instances=head_cloud,
        )
        assert _count(e_lag.store, S_REQ, "tpu") == 2
        assert _count(e_lag.store, S_RUN, "tpu") == 0

        self.run_tick(
            e_lag.im,
            e_lag.cfg,
            scheduler=ResourceDemandScheduler(),
            cloud_provider=provider,
            ray_state=_crs(head_node, rn0),
            cloud_instances=_clouds(
                [("lag-pod-0", "rep-lag")], head=("c-head", "head")
            ),
        )
        lag_insts = e_lag.insts()
        assert lag_insts["r-0"].status == S_RUN
        assert lag_insts["r-0"].cloud_instance_id == "lag-pod-0"
        assert lag_insts["r-0"].launch_request_id == "lid-1"
        assert lag_insts["r-1"].status == S_REQ

    def test_cloud_absent_single_host_adoption_unchanged(self):
        """Cloud-absent single-host workers keep upstream adoption parity even
        when multi-worker types exist in the same cluster."""
        provider = _noop_provider()
        res = {"CPU": 4}
        head_node = _node("head", "c-head", nt="")
        head_cloud = {"c-head": CloudInstance("c-head", "head", NodeKind.HEAD, True)}
        e_oob = self._env(
            "single_host_oob_parity",
            [_head("head", "head", "c-head", _nid_hex("head"))],
            extra_nts={
                "head": _nt_cfg("head", 1, res={"CPU": 0}),
                "cpu": _nt_cfg("cpu", 2, res=res),
            },
        )
        self.run_tick(
            e_oob.im,
            e_oob.cfg,
            scheduler=ResourceDemandScheduler(),
            cloud_provider=provider,
            ray_state=_crs(
                head_node,
                _node("n-oob", "cpu-oob", nt="cpu", res=res, avail=res),
            ),
            cloud_instances=head_cloud,
        )
        assert any(
            i.cloud_instance_id == "cpu-oob" and i.status == S_RUN
            for i in e_oob.insts().values()
        )

    def test_ray_status_transition_asserts_for_cloud_present_and_single_host_missing_im(
        self,
    ):
        """_handle_ray_status_transition still fails loudly when a cloud-present
        multi-worker raylet or any single-host raylet is missing from IM."""
        res = {"CPU": 4}
        e_bug = self._env(
            "cloud_present_and_sh_missing_im",
            [_head("head", "head", "c-head", _nid_hex("head"))],
            extra_nts={
                "head": _nt_cfg("head", 1, res={"CPU": 0}),
                "tpu": _nt_cfg("tpu", 2, 2, res=res),
                "cpu": _nt_cfg("cpu", 2, res=res),
            },
        )
        with pytest.raises(AssertionError, match="has no matching instance"):
            Reconciler._handle_ray_status_transition(
                e_bug.im,
                [_node("n-missing", "live-pod-0", res=res, avail=res)],
                e_bug.cfg,
                non_terminated_cloud_instances=_clouds(
                    [("live-pod-0", "rep-live")], head=("c-head", "head")
                ),
            )
        with pytest.raises(AssertionError, match="has no matching instance"):
            Reconciler._handle_ray_status_transition(
                e_bug.im,
                [_node("n-sh-missing", "cpu-missing", nt="cpu", res=res, avail=res)],
                e_bug.cfg,
                non_terminated_cloud_instances={},
            )

    def test_cloud_instance_terminated_transitions_all_duplicate_cid_rows(self):
        """When a pod carries multiple non-terminal IM rows on the same
        cloud_instance_id (e.g. dual-ALIVE raylet restart), disappearing from
        cloud_instances transitions ALL rows to TERMINATED in one tick."""
        e = self._env(
            "dup_cid_terminate_all",
            [
                _run("r-old", "pod-0", _nid_hex("n-old"), lid="lid-0"),
                _run("r-new", "pod-0", _nid_hex("n-new"), lid="lid-0"),
                _run("r-live", "pod-1", _nid_hex("n-live"), lid="lid-0"),
            ],
        )
        Reconciler._handle_cloud_instance_terminated(
            e.im, _clouds([("pod-1", "rep-0")])
        )
        insts = e.insts()
        assert insts["r-old"].status == S_TERM
        assert insts["r-new"].status == S_TERM
        assert insts["r-live"].status == S_RUN

    def test_cloud_instance_termination_errors_transition_all_duplicate_cid_rows(self):
        """When multiple TERMINATING rows share one cloud_instance_id, a
        TerminateNodeError transitions ALL of them to TERMINATION_FAILED."""
        now_ns = time.time_ns()
        e_err = self._env(
            "dup_cid_term_err_all",
            [
                _inst("t-old", S_TERMING, cid="pod-0", times=[(S_TERMING, now_ns)]),
                _inst("t-new", S_TERMING, cid="pod-0", times=[(S_TERMING, now_ns)]),
                _inst("t-other", S_TERMING, cid="pod-1", times=[(S_TERMING, now_ns)]),
            ],
        )
        Reconciler._handle_cloud_instance_termination_errors(
            e_err.im,
            [
                TerminateNodeError(
                    cloud_instance_id="pod-0",
                    request_id="req-t",
                    timestamp_ns=now_ns,
                    details="422 conflict",
                )
            ],
        )
        err_insts = e_err.insts()
        assert err_insts["t-old"].status == Instance.TERMINATION_FAILED
        assert err_insts["t-new"].status == Instance.TERMINATION_FAILED
        assert err_insts["t-other"].status == S_TERMING

    def test_kuberay_cr_accelerator_type_resource_constraints_and_single_host_seam(
        self,
    ):
        """Verify KubeRay CR derivation enables accelerator_type scheduling seams.

        Checks parallel multi-slice scale-up via cluster resource constraints,
        single-host TPU scale-from-zero without head resources, and infeasibility
        for mismatched generations or explicit zero overrides.
        """
        ray_cr = get_basic_ray_cr()
        ray_cr["metadata"]["namespace"] = "default"
        ray_cr["spec"]["headGroupSpec"]["rayStartParams"] = {"num-cpus": "0"}
        base = ray_cr["spec"]["workerGroupSpecs"][0]
        v5e_group = _cr_worker_group(
            base,
            "v5e-16",
            4,
            2,
            _TPU_4CHIP_LIMITS,
            {_GKE_TPU_ACCEL: "tpu-v5-lite-podslice", _GKE_TPU_TOPO: "4x4"},
        )
        v6e_single = _cr_worker_group(
            base,
            "v6e-4",
            1,
            2,
            _TPU_4CHIP_LIMITS,
            {_GKE_TPU_ACCEL: "tpu-v6e-slice", _GKE_TPU_TOPO: "2x2"},
        )
        v4_disabled = _cr_worker_group(
            base,
            "v4-disabled",
            2,
            1,
            _TPU_4CHIP_LIMITS,
            {_GKE_TPU_ACCEL: "tpu-v4-podslice", _GKE_TPU_TOPO: "2x2x2"},
        )
        v4_disabled["resources"] = {"TPU": "4", "accelerator_type:TPU-V4": "0"}
        ray_cr["spec"]["workerGroupSpecs"] = [v5e_group, v6e_single, v4_disabled]

        acfg = AutoscalingConfig(
            _derive_autoscaling_config_from_ray_cr(ray_cr), skip_content_hash=True
        )
        node_types = acfg.get_node_type_configs()
        assert node_types["v5e-16"].resources["accelerator_type:TPU-V5LITEPOD"] == 1
        assert node_types["v5e-16"].replica_config is not None
        assert node_types["v5e-16"].replica_config.head_resources == (
            "TPU-v5litepod-16-head",
        )
        assert node_types["v6e-4"].resources["accelerator_type:TPU-V6E"] == 1
        assert node_types["v4-disabled"].resources["accelerator_type:TPU-V4"] == 0

        scheduler = ResourceDemandScheduler()

        def _schedule(*, constraints=(), gangs=()):
            return scheduler.schedule(
                SchedulingRequest(
                    node_type_configs=node_types,
                    cluster_resource_constraints=list(constraints),
                    gang_resource_requests=list(gangs),
                    idle_timeout_s=60.0,
                    disable_launch_config_check=True,
                )
            )

        # 1. Parallel multi-slice 0 -> 2 scale-up from cluster_resource_constraints.
        multi_slice_reply = _schedule(
            constraints=[
                ClusterResourceConstraint(
                    resource_requests=[
                        _pending(
                            {
                                "CPU": 1,
                                "TPU": 4,
                                "accelerator_type:TPU-V5LITEPOD": 0.001,
                            },
                            8,
                        )
                    ]
                )
            ]
        )
        assert not multi_slice_reply.infeasible_cluster_resource_constraints
        assert {r.instance_type: r.count for r in multi_slice_reply.to_launch} == {
            "v5e-16": 8
        }

        # 2. Single-host TPU scale-from-zero (0 -> 1) without TPU-*-head resource.
        single_host_reply = _schedule(
            gangs=[
                GangResourceRequest(
                    requests=[
                        ResourceRequestUtil.make(
                            {"CPU": 1, "TPU": 4, "accelerator_type:TPU-V6E": 0.001}
                        )
                    ]
                )
            ]
        )
        assert not single_host_reply.infeasible_gang_resource_requests
        assert {r.instance_type: r.count for r in single_host_reply.to_launch} == {
            "v6e-4": 1
        }

        # 3. Negative counter-cases: mismatched TPU generation and explicit 0 override.
        for accel_key in ("accelerator_type:TPU-V5P", "accelerator_type:TPU-V4"):
            infeasible_reply = _schedule(
                constraints=[
                    ClusterResourceConstraint(
                        resource_requests=[
                            _pending({"CPU": 1, "TPU": 4, accel_key: 0.001}, 1)
                        ]
                    )
                ]
            )
            assert len(infeasible_reply.infeasible_cluster_resource_constraints) == 1
            assert infeasible_reply.to_launch == []


if __name__ == "__main__":
    if os.environ.get("PARALLEL_CI"):
        sys.exit(pytest.main(["-n", "auto", "--boxed", "-vs", __file__]))
    else:
        sys.exit(pytest.main(["-sv", __file__]))
