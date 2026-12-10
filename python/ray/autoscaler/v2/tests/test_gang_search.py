# coding: utf-8
"""Unit and multi-tick tests for STRICT_PACK locality gang scheduling,
pinned-domain protection, and runtime_label_keys / KubeRay labelRefs."""

import copy
import logging
import os
import sys
from typing import Any, Dict, List, Optional, Sequence, Set, Tuple
from unittest.mock import patch

import pytest

from ray.autoscaler.v2._gang_search import (
    _TRIAL_SIBLING_KEY,
    _GangSearch,
    _has_domain_spare_capacity,
    _pinned_gang_specs,
    _try_schedule_gang,
)
from ray.autoscaler.v2.event_logger import AutoscalerEventLogger
from ray.autoscaler.v2.instance_manager.config import (
    AutoscalingConfig,
    NodeTypeConfig,
    WorkerReplicaConfig,
)
from ray.autoscaler.v2.instance_manager.instance_manager import InstanceManager
from ray.autoscaler.v2.instance_manager.instance_storage import InstanceStorage
from ray.autoscaler.v2.instance_manager.node_provider import CloudInstance
from ray.autoscaler.v2.instance_manager.reconciler import Reconciler
from ray.autoscaler.v2.instance_manager.replica_view import (
    _ACTIVE_CID_STATUSES,
    TERMINAL_INSTANCE_STATUSES,
    MultiHostReplicaView,
)
from ray.autoscaler.v2.instance_manager.storage import InMemoryStorage
from ray.autoscaler.v2.instance_manager.subscribers.cloud_resource_monitor import (
    CloudResourceMonitor,
)
from ray.autoscaler.v2.scheduler import (
    ResourceDemandScheduler,
    ResourceRequestSource,
    SchedulingNode,
    SchedulingReply,
    SchedulingRequest,
)
from ray.autoscaler.v2.schema import (
    AutoscalerInstance,
    IPPRGroupSpec,
    IPPRSpecs,
    IPPRStatus,
    NodeType,
)
from ray.autoscaler.v2.tests.util import MockEventLogger, make_autoscaler_instance
from ray.autoscaler.v2.utils import ResourceRequestUtil
from ray.core.generated.autoscaler_pb2 import (
    BundleSelector,
    ClusterResourceState,
    GangResourceRequest,
    LocalityConstraint,
    LocalityRequirement,
    NodeState,
    NodeStatus,
    ResourceRequestByCount,
)
from ray.core.generated.common_pb2 import (
    LabelSelector,
    LabelSelectorConstraint,
    LabelSelectorOperator,
    PlacementStrategy,
)
from ray.core.generated.instance_manager_pb2 import (
    Instance,
    NodeKind,
    TerminationRequest,
)

logger = logging.getLogger(__name__)
event_logger = AutoscalerEventLogger(MockEventLogger(logger))

_IN = LabelSelectorOperator.LABEL_OPERATOR_IN
_NOT_IN = LabelSelectorOperator.LABEL_OPERATOR_NOT_IN
_ANTI = ResourceRequestUtil.PlacementConstraintType.ANTI_AFFINITY
_AFF = ResourceRequestUtil.PlacementConstraintType.AFFINITY
_SLICE, _WID = "ray.io/tpu-slice-name", "ray.io/tpu-worker-id"
_POD, _ACC = "ray.io/tpu-pod-type", "ray.io/accelerator-type"
_TOPO, _GDOM = "ray.io/tpu-topology", "ray.io/gpu-domain"
_H16, _RK, _CK = "TPU-v6e-16-head", "ray.io/rack", "ray.io/gpu-clique"
_C4, _C8 = {"CPU": 4}, {"CPU": 8}
_T4, _T8 = {"CPU": 4, "TPU": 4}, {"CPU": 8, "TPU": 4}
_G4R, _G8R, _CG4 = {"CPU": 8, "GPU": 4}, {"CPU": 8, "GPU": 8}, {"CPU": 4, "GPU": 4}
_mk_req = ResourceRequestUtil.make
TPU_LABELS = {_ACC: "TPU-V6E", _TOPO: "4x4", _POD: "v6e-16"}
GPU_LABELS = {_ACC: "GB200"}
_TOPO_CHIPS = {"4x4": 16, "2x4": 8, "2x2": 4, "2x2x2": 8}
_HEAD_RES = {"CPU": 4, "TPU": 4, _H16: 1}


def _pinned_locality_domains(gangs: List[GangResourceRequest]) -> Dict[str, Set[str]]:
    return ResourceDemandScheduler.ScheduleContext(
        nodes=[],
        node_type_configs={},
        cloud_resource_availabilities={},
        recoverable_resource_availabilities={},
        disable_launch_config_check=True,
        pinned_gang_specs=_pinned_gang_specs(gangs),
    ).get_pinned_domains()


def _try_sched_gang(ctx, gang):
    return _try_schedule_gang(
        ctx, gang, try_schedule_fn=ResourceDemandScheduler._try_schedule
    )


def _synthetic_replica_view(
    node_type_configs: Dict[NodeType, NodeTypeConfig],
    instances: Sequence[AutoscalerInstance],
) -> Optional[MultiHostReplicaView]:
    replica_sizes = {
        nt: cfg.workers_per_replica
        for nt, cfg in node_type_configs.items()
        if cfg.workers_per_replica > 1
    }
    if not replica_sizes or not instances:
        return None
    active_nt_cids = {
        (inst.im_instance.instance_type, inst.im_instance.cloud_instance_id)
        for inst in instances
        if inst.im_instance is not None
        and inst.im_instance.node_kind != NodeKind.HEAD
        and inst.im_instance.instance_type in replica_sizes
        and inst.im_instance.cloud_instance_id
        and inst.im_instance.status in _ACTIVE_CID_STATUSES
    }
    active_nt_rids = {
        (inst.im_instance.instance_type, inst.cloud_instance_replica_id)
        for inst in instances
        if inst.im_instance is not None
        and inst.im_instance.node_kind != NodeKind.HEAD
        and inst.im_instance.instance_type in replica_sizes
        and inst.im_instance.status not in TERMINAL_INSTANCE_STATUSES
        and inst.cloud_instance_replica_id
    }
    im_instances = []
    cloud_instances = {}
    for inst in instances:
        im = inst.im_instance
        if im is None:
            continue
        im_instances.append(im)
        cid = inst.cloud_instance_id or im.cloud_instance_id
        if (
            not cid
            or im.node_kind == NodeKind.HEAD
            or im.instance_type not in replica_sizes
        ):
            continue
        prov_rid = inst.cloud_instance_replica_id or None
        if im.status not in TERMINAL_INSTANCE_STATUSES or (
            prov_rid is not None
            and (im.instance_type, prov_rid) in active_nt_rids
            and (im.instance_type, cid) not in active_nt_cids
        ):
            existing = cloud_instances.get(cid)
            if (
                existing is None
                or im.status not in TERMINAL_INSTANCE_STATUSES
                or (existing.replica_id is None and prov_rid is not None)
            ):
                cloud_instances[cid] = CloudInstance(
                    cloud_instance_id=cid,
                    node_type=im.instance_type,
                    node_kind=im.node_kind,
                    is_running=True,
                    replica_id=prov_rid,
                )
    return MultiHostReplicaView.build(im_instances, cloud_instances, replica_sizes)


def _launch_and_terminate(
    reply: SchedulingReply,
) -> Tuple[Dict[NodeType, int], List[Tuple]]:
    actual_to_launch = {req.instance_type: req.count for req in reply.to_launch}
    actual_to_terminate = [
        (req.instance_id, req.ray_node_id, req.cause) for req in reply.to_terminate
    ]
    return actual_to_launch, actual_to_terminate


def _spread_reqs(res, count, pg_key, *, label_selectors=None):
    return [
        _mk_req(res, [(_ANTI, pg_key, "")], label_selectors=label_selectors)
        for _ in range(count)
    ]


def _run_node(
    nt, iid, total, labels, used=None, idle_ms=0, rep=None, lid=None, cid=None
):
    used, nid = used or {}, iid.encode()
    cid = cid or f"cloud-{iid}"
    im = Instance(
        instance_type=nt,
        status=Instance.RAY_RUNNING,
        instance_id=iid,
        node_id=nid,
        cloud_instance_id=cid,
        launch_request_id=lid or "",
    )
    avail = {k: v - used.get(k, 0) for k, v in total.items()}
    st = NodeStatus.IDLE if idle_ms and not used else NodeStatus.RUNNING
    rn = NodeState(
        node_id=nid,
        ray_node_type_name=nt,
        total_resources=total,
        available_resources=avail,
        labels=labels,
        status=st,
        idle_duration_ms=idle_ms,
    )
    inst = make_autoscaler_instance(im_instance=im, ray_node=rn, cloud_instance_id=cid)
    inst.cloud_instance_replica_id = rep
    return inst


def _pending_node(nt, iid, status=Instance.REQUESTED, rep=None, lid=None, cid=None):
    cid = cid if cid is not None else (f"cloud-{iid}" if rep else None)
    im = Instance(
        instance_type=nt,
        status=status,
        instance_id=iid,
        cloud_instance_id=cid or "",
        launch_request_id=lid or "",
    )
    inst = make_autoscaler_instance(im_instance=im, cloud_instance_id=cid)
    inst.cloud_instance_replica_id = rep
    return inst


def _resource_request(res, count=1, sel=None):
    return ResourceRequestByCount(
        request=_mk_req(res, label_selectors=sel), count=count
    )


_SCHED_KEY_MAP = {
    "gangs": "gang_resource_requests",
    "reqs": "resource_requests",
    "crc": "cluster_resource_constraints",
    "max_nodes": "max_num_nodes",
    "idle_s": "idle_timeout_s",
    "pending_idle_s": "pending_idle_timeout_s",
    "avail": "cloud_resource_availabilities",
    "ippr_specs": "ippr_specs",
    "ippr_statuses": "ippr_statuses",
}


def _sched(cfgs, insts=None, *, sched=None, unneeded=None, **kw) -> SchedulingReply:
    s, cur = sched or ResourceDemandScheduler(event_logger), insts or []
    if unneeded is not None:
        if isinstance(unneeded, int):
            unneeded = {next(iter(cfgs)): [0.0] * unneeded}
        s._pending_unneeded_since_s = {k: list(v) for k, v in unneeded.items()}
    rkw = {_SCHED_KEY_MAP[k]: v for k, v in kw.items() if v is not None}
    rv = _synthetic_replica_view(cfgs, cur)
    return s.schedule(
        SchedulingRequest(
            disable_launch_config_check=True,
            node_type_configs=cfgs,
            current_instances=cur,
            replica_view=rv,
            **rkw,
        )
    )


def _schedule_gangs(cfgs, gangs, insts=None, avail=None):
    rep = _sched(cfgs, insts, gangs=gangs, avail=avail)
    return _launch_and_terminate(rep)[0], len(rep.infeasible_gang_resource_requests)


def _mk_ctx(cfgs, insts, gangs=None, max_num_nodes=None):
    req = SchedulingRequest(
        disable_launch_config_check=True,
        node_type_configs=cfgs,
        current_instances=insts,
        gang_resource_requests=gangs or [],
        max_num_nodes=max_num_nodes,
        replica_view=_synthetic_replica_view(cfgs, insts),
    )
    return ResourceDemandScheduler.ScheduleContext.from_schedule_request(req)


def _replica_node_type(
    name,
    res,
    *,
    size=None,
    min_w=0,
    max_w=8,
    dom=None,
    wid=None,
    heads=(),
    labels=None,
    rt_keys=None,
    idle_s=None,
    prio=0,
    hash_="",
):
    has_rc = size is not None or dom is not None or wid is not None or heads
    rc = WorkerReplicaConfig(size or 1, dom, wid, tuple(heads)) if has_rc else None
    rt = tuple(k for k in (dom, wid) if k) if rt_keys is None else tuple(rt_keys)
    return NodeTypeConfig(
        name=name,
        resources=dict(res),
        labels=dict(labels or {}),
        min_worker_nodes=min_w,
        max_worker_nodes=max_w,
        idle_timeout_s=idle_s,
        priority=prio,
        launch_config_hash=hash_,
        replica_config=rc,
        runtime_label_keys=rt,
    )


def _ippr_spec(min_cpu=4, max_cpu=8, min_mem=0, max_mem=0, timeout=60):
    return IPPRGroupSpec(min_cpu, max_cpu, min_mem, max_mem, timeout)


def _head_inst(
    nt="head", iid="head-0", cpu=2.0, *, hash_="", cid=None, status=NodeStatus.IDLE
):
    nid, cid = iid.encode().ljust(28, b"\x00"), cid or f"cloud-{iid}"
    im = Instance(
        instance_id=iid,
        instance_type=nt,
        status=Instance.RAY_RUNNING,
        node_kind=NodeKind.HEAD,
        node_id=nid.hex(),
        cloud_instance_id=cid,
        launch_config_hash=hash_,
    )
    rn = NodeState(
        node_id=nid,
        instance_id=cid,
        ray_node_type_name=nt,
        total_resources={"CPU": cpu},
        available_resources={"CPU": cpu},
        status=status,
    )
    return make_autoscaler_instance(im_instance=im, ray_node=rn, cloud_instance_id=cid)


def _status_row(nt, iid, status, *, rep=None, lid="", cid=None, history=()):
    cid = cid or f"cloud-{iid}"
    im = Instance(
        instance_id=iid,
        instance_type=nt,
        status=status,
        cloud_instance_id=cid,
        launch_request_id=lid,
        node_kind=NodeKind.WORKER,
    )
    for st, ts in history:
        im.status_history.add(instance_status=st, timestamp_ns=ts)
    return AutoscalerInstance(
        im_instance=im, cloud_instance_id=cid, cloud_instance_replica_id=rep
    )


def _tpu_host(iid, s, w=0, used=None, idle_ms=0, head=False, rep=None, **extra):
    res, lbl = {**_T4, **({_H16: 1} if head else {}), **extra}, {
        **TPU_LABELS,
        _SLICE: s,
        _WID: str(w),
    }
    return _run_node("tpu_4x4", iid, res, lbl, used, idle_ms, rep=rep)


def _tpu_slice(
    p, sl, *, wids=(0, 1, 2, 3), used=None, idle_ms=0, rep=None, lid=None, head0=False
):
    out = []
    for w in wids:
        ai = _tpu_host(
            f"{p}-{w}", sl, w, used, idle_ms, head=(head0 and w == 0), rep=rep
        )
        if lid:
            ai.im_instance.launch_request_id = lid
        out.append(ai)
    return out


def _pending_batch(nt, prefix, n, status=Instance.ALLOCATED, *, rep=None, lid=None):
    return [
        _pending_node(nt, f"{prefix}-{i}", status, rep=rep, lid=lid) for i in range(n)
    ]


def _tids(rep: SchedulingReply) -> List[str]:
    return sorted(t.instance_id for t in rep.to_terminate)


def _check(
    cfgs,
    insts=None,
    *,
    launch=None,
    term=None,
    cause=None,
    inf_g=None,
    inf_r=None,
    inf_c=None,
    pending_idle_s=None,
    unneeded=None,
    ippr=None,
    **kw,
):
    if pending_idle_s is not None:
        kw["pending_idle_s"] = pending_idle_s
    if unneeded is not None:
        kw["unneeded"] = unneeded
    if ippr is not None:
        kw["ippr_specs"], kw["ippr_statuses"] = ippr
    rep = _sched(cfgs, insts, **kw)
    got_l, got_t = _launch_and_terminate(rep)
    if launch is not None:
        assert got_l == launch
    if term is not None:
        assert (
            len(got_t) == term if isinstance(term, int) else _tids(rep) == sorted(term)
        )
    if cause is not None:
        assert rep.to_terminate and all(t.cause == cause for t in rep.to_terminate)
    if inf_g is not None:
        assert len(rep.infeasible_gang_resource_requests) == inf_g
    if inf_r is not None:
        assert len(rep.infeasible_resource_requests) == inf_r
    if inf_c is not None:
        assert len(rep.infeasible_cluster_resource_constraints) == inf_c
    return rep


def _tpu_nt(name="tpu", sz=4, mx=8, mn=0, res=_T8, head=None, **kw):
    r, hs = {**res, **({head: 1} if head else {})}, (head,) if head else ()
    nt = _replica_node_type(
        name, r, size=sz, min_w=mn, max_w=mx, dom=_SLICE, wid=_WID, heads=hs, **kw
    )
    return {name: nt}


def _slice_hosts(
    nt, p, sl, ws=(0, 1, 2, 3), res=_T8, used=None, idle=0, rep=None, lid="", extra=None
):
    out = []
    for w in ws:
        lbl = {_SLICE: sl, _WID: str(w), **(extra or {})}
        out.append(_run_node(nt, f"{p}-{w}", res, lbl, used, idle, rep=rep, lid=lid))
    return out


def _ok(cfgs, insts=None, **kw):
    return _check(cfgs, insts, launch={}, term=[], inf_g=0, **kw)


def _seam_ns(nt, cid, res, lbls, busy_keys=(), idle_ms=0, nid=None):
    st = NodeStatus.RUNNING if busy_keys else NodeStatus.IDLE
    avail = {**res, **{k: 0.0 for k in busy_keys}}
    return NodeState(
        node_id=nid or cid.encode().ljust(28, b"\x00"),
        instance_id=cid,
        ray_node_type_name=nt,
        status=st,
        idle_duration_ms=0 if busy_keys else idle_ms,
        total_resources=res,
        available_resources=avail,
        labels=lbls,
    )


class _SpyScheduler(ResourceDemandScheduler):
    def __init__(self):
        super().__init__()
        self.seen_requests: List[SchedulingRequest] = []

    def schedule(self, request: SchedulingRequest) -> SchedulingReply:
        self.seen_requests.append(request)
        return super().schedule(request)


def _seam_wg(base, name, hosts, max_r, lim, sel=None, ann=None, label_refs=None):
    wg = copy.deepcopy(base)
    wg.update(
        groupName=name,
        replicas=0,
        minReplicas=0,
        maxReplicas=max_r,
        numOfHosts=hosts,
        rayStartParams={},
    )
    if label_refs is not None:
        wg["labelRefs"] = label_refs
    wg["template"].setdefault("metadata", {})["annotations"] = ann or {}
    wg["template"]["spec"]["nodeSelector"] = sel or {}
    wg["template"]["spec"]["containers"][0]["resources"] = {
        "limits": lim,
        "requests": lim,
    }
    return wg


def _seam_cr_acfg(build_wgs, name=None, head_labels=None):
    from ray.autoscaler._private.kuberay.autoscaling_config import (
        _derive_autoscaling_config_from_ray_cr,
    )
    from ray.tests.kuberay.test_autoscaling_config import get_basic_ray_cr

    cr = get_basic_ray_cr()
    cr["metadata"]["namespace"] = "default"
    if name:
        cr["metadata"]["name"] = name
    cr["spec"]["headGroupSpec"]["rayStartParams"] = {"num-cpus": "0"}
    if head_labels:
        cr["spec"]["headGroupSpec"]["labels"] = dict(head_labels)
    cr["spec"]["workerGroupSpecs"] = build_wgs(cr["spec"]["workerGroupSpecs"][0])
    acfg = AutoscalingConfig(
        _derive_autoscaling_config_from_ray_cr(cr), skip_content_hash=True
    )
    return cr, acfg, acfg.get_node_type_configs()


def _make_seam_im(cluster_id: str):
    storage = InstanceStorage(cluster_id=cluster_id, storage=InMemoryStorage())
    im = InstanceManager(
        instance_storage=storage, instance_status_update_subscribers=[]
    )
    hnid = b"h".ljust(28, b"\x00")
    hkw = dict(
        instance_id="h0",
        instance_type="headgroup",
        status=Instance.RAY_RUNNING,
        node_kind=NodeKind.HEAD,
        node_id=hnid.hex(),
        cloud_instance_id="hpod",
        version=0,
    )
    assert storage.batch_upsert_instances(
        [Instance(**hkw)], expected_storage_version=0
    )[0]
    hns = NodeState(
        node_id=hnid,
        instance_id="hpod",
        ray_node_type_name="headgroup",
        status=NodeStatus.RUNNING,
    )
    return storage, im, hns


def _seam_reconcile(im, scheduler, provider, acfg, cloud, ns_list, gangs=(), tasks=()):
    crs = ClusterResourceState(
        node_states=ns_list,
        pending_gang_resource_requests=list(gangs),
        pending_resource_requests=list(tasks),
    )
    Reconciler.reconcile(
        im, scheduler, provider, CloudResourceMonitor(), crs, cloud, acfg
    )


def _cnt_by_type(insts, st):
    from collections import Counter

    ts = [
        i.instance_type
        for i in insts.values()
        if i.node_kind != NodeKind.HEAD and i.status == st
    ]
    return dict(Counter(ts))


def _tpu_config(
    name="tpu_4x4",
    min_workers=0,
    max_workers=16,
    resources=None,
    labels=None,
    workers_per_replica=-1,
    priority=0,
):
    res, lbls = resources or _T4, TPU_LABELS if labels is None else labels
    if workers_per_replica == -1:
        topo, tpu_n = lbls.get(_TOPO), int(res.get("TPU", 0))
        ok = topo in _TOPO_CHIPS and tpu_n > 0
        workers_per_replica = max(1, _TOPO_CHIPS[topo] // tpu_n) if ok else None
    heads = tuple(
        sorted(k for k in res if k.startswith("TPU-") and k.endswith("-head"))
    )
    return _replica_node_type(
        name,
        res,
        size=workers_per_replica,
        min_w=min_workers,
        max_w=max_workers,
        dom=_SLICE if workers_per_replica is not None else None,
        wid=_WID if workers_per_replica is not None else None,
        heads=heads if workers_per_replica is not None else (),
        labels=lbls,
        rt_keys=(),
        prio=priority,
    )


TPU_CONFIGS, TPU_LAUNCH_4 = {"tpu_4x4": _tpu_config()}, {"tpu_4x4": 4}
TPU_SINGLE = _tpu_config(
    "tpu_single",
    0,
    4,
    {"CPU": 4, "TPU": 8},
    {_ACC: "TPU-V6E", _TOPO: "2x4", _POD: "v6e-8"},
)
_CPU_AND_TPU = {**TPU_CONFIGS, "cpu": _tpu_config("cpu", 0, 8, _C8, {})}


def _pending_tpu(iid, status=Instance.ALLOCATED, nt="tpu_4x4", rep=None):
    return _pending_node(nt, iid, status, rep=rep)


PENDING_TPU_SLICE = [_pending_tpu(f"p{w}") for w in range(4)]
TPU_MIN_4_CONFIG = {"tpu_4x4": _tpu_config(min_workers=4)}
TPU_MAX_4_CONFIG = {"tpu_4x4": _tpu_config(max_workers=4)}
TPU_SINGLE_CONFIG = {"tpu_single": TPU_SINGLE}


def _strict_pack_gang(
    label_name, reqs, *, loc_constraints=None, strategy=PlacementStrategy.STRICT_PACK
):
    cs = [
        LabelSelectorConstraint(label_key=k, operator=op, label_values=vs)
        for k, op, vs in (loc_constraints or [])
    ]
    lc = LocalityConstraint(label_name=label_name, placement_strategy=strategy)
    loc = LocalityRequirement(
        locality_constraint=lc, label_selector=LabelSelector(label_constraints=cs)
    )
    bs = BundleSelector(resource_requests=reqs, locality_requirement=loc)
    return GangResourceRequest(requests=reqs, bundle_selectors=[bs])


def _locality_gang(reqs, label=_SLICE, pinned=None, not_in=None):
    cs = ([(label, _IN, [pinned])] if pinned is not None else []) + (
        [(label, _NOT_IN, not_in)] if not_in else []
    )
    return _strict_pack_gang(label, reqs, loc_constraints=cs)


def _sp(label, res, n, pg="_pg", pin=None):
    cs = [(label, _IN, [pin])] if pin is not None else None
    return _strict_pack_gang(label, _spread_reqs(res, n, pg), loc_constraints=cs)


def _tpu_sel(w: int):
    return [(_TOPO, _IN, ["4x4"]), (_ACC, _IN, ["TPU-V6E"]), (_WID, _IN, [str(w)])]


def _make_locality_gang_request(bundles, bl, locality_label, pinned_domain=None):
    per_b = bl if isinstance(bl, list) else [bl] * len(bundles)
    reqs = [
        _mk_req(
            b, label_selectors=[[(k, _IN, [v]) for k, v in l.items()]] if l else None
        )
        for b, l in zip(bundles, per_b)
    ]
    return _locality_gang(reqs, locality_label, pinned=pinned_domain)


def _ippr_st(
    cid,
    spec,
    cur_cpu=4,
    cur_mem=0,
    des_cpu=None,
    des_mem=None,
    *,
    raylet_id="",
    inprog=False,
    failed=False,
):
    kw: Dict[str, Any] = dict(
        cloud_instance_id=cid,
        spec=spec,
        current_cpu=cur_cpu,
        current_memory=cur_mem,
        desired_cpu=cur_cpu if des_cpu is None else des_cpu,
        desired_memory=cur_mem if des_mem is None else des_mem,
    )
    if raylet_id:
        kw["raylet_id"] = raylet_id
    if inprog:
        kw.update(resizing_at=100.0, k8s_resize_status="inprogress")
    if failed:
        kw.update(last_failed_at=100.0, last_failed_reason="infeasible")
    return IPPRStatus(**kw)


def _inf(cfgs, insts=None, n=1, **kw):
    return _check(cfgs, insts, inf_g=n, **kw)


def _sched_vals(nodes, attr):
    return [
        getattr(n, attr)
        for n in nodes
        if n.get_sched_requests(ResourceRequestSource.PENDING_DEMAND)
    ]


def _two_tick(
    cfgs, i1, i2=None, *, t1=100.0, t2=220.0, idle_s=10.0, pending_idle_s=10.0, **kw
):
    sched, now_t = ResourceDemandScheduler(), [t1]
    kw.update(idle_s=idle_s, pending_idle_s=pending_idle_s, sched=sched)
    with patch(
        "ray.autoscaler.v2.scheduler.time.monotonic", side_effect=lambda: now_t[0]
    ):
        r1 = _sched(cfgs, i1, **kw)
        now_t[0] = t2
        r2 = _sched(cfgs, i1 if i2 is None else i2, **kw)
    return r1, r2, sched


def _k8s_pod(name: str, kind: str, nt: str, replica_name: Optional[str] = None):
    from ray.autoscaler._private.kuberay.node_provider import (
        KUBERAY_LABEL_KEY_KIND,
        KUBERAY_LABEL_KEY_TYPE,
    )
    from ray.autoscaler.v2.instance_manager.cloud_providers.kuberay.cloud_provider import (
        KUBERAY_LABEL_KEY_REPLICA_NAME,
    )

    lbl = {KUBERAY_LABEL_KEY_KIND: kind, KUBERAY_LABEL_KEY_TYPE: nt}
    if replica_name is not None:
        lbl[KUBERAY_LABEL_KEY_REPLICA_NAME] = replica_name
    cs = [{"name": "ray-worker", "ready": True, "state": {"running": {}}}]
    return {
        "metadata": {"name": name, "labels": lbl},
        "status": {"phase": "Running", "containerStatuses": cs},
    }


def _in_memory_k8s_client(cr: Dict[str, Any], pods: List[Dict[str, Any]]):
    from ray.autoscaler._private.kuberay.node_provider import IKubernetesHttpApiClient

    class _Client(IKubernetesHttpApiClient):
        def get(self, path: str) -> Dict[str, Any]:
            if "pods" in path:
                return {"metadata": {"resourceVersion": "1"}, "items": list(pods)}
            if "rayclusters" in path:
                return copy.deepcopy(cr)
            raise NotImplementedError(path)

        def patch(self, path: str, patches, content_type="application/json-patch+json"):
            for op in patches:
                p = op["path"].strip("/").split("/")
                if len(p) == 4 and p[1] == "workerGroupSpecs" and p[3] == "replicas":
                    cr["spec"]["workerGroupSpecs"][int(p[2])]["replicas"] = op["value"]
            return copy.deepcopy(cr)

        def delete(self, path: str) -> Dict[str, Any]:
            return {}

    return _Client()


_TPU_V6E4 = _tpu_config(
    "tpu_v6e4", 0, 4, labels={_ACC: "TPU-V6E", _TOPO: "2x2", _POD: "v6e-4"}
)

_TWO_HOST_CFGS = {
    "tpu_4x4": _tpu_config("tpu_4x4", 0, 8, priority=10),
    "tpu_2x4": _tpu_config("tpu_2x4", 0, 4, labels=TPU_SINGLE.labels),
}


def _tpu_gang(
    wids=(0, 1, 2, 3), bundle=None, pod_type="v6e-16", pinned=None, not_in=None
):
    reqs = []
    for w in wids:
        lbl = {
            **({_POD: pod_type} if pod_type else {}),
            **({_WID: str(w)} if w is not None else {}),
        }
        sel = [[(k, _IN, [v]) for k, v in lbl.items()]] if lbl else None
        reqs.append(_mk_req(bundle or {"CPU": 1, "TPU": 4}, label_selectors=sel))
    return _locality_gang(reqs, pinned=pinned, not_in=not_in)


def _booting_slice(idx: int, with_rep: bool = True):
    u, rep = {
        "CPU": 1,
        "object_store_memory": 100,
    }, f"slice-{idx}" if with_rep else None
    sl, kw = f"slice-{idx}", {"object_store_memory": 1000, "rep": rep}
    h0 = _tpu_host(f"s{idx}-0", sl, 0, u, **kw, **{sl: 1})
    return [
        h0,
        _tpu_host(f"s{idx}-1", sl, 1, u, **kw),
        _pending_tpu(f"s{idx}-p2", rep=rep),
        _pending_tpu(f"s{idx}-p3", rep=rep),
    ]


_DEG_B0 = [
    _tpu_host("s0-0", "slice-0", 0, {"TPU": 4}, rep="slice-0"),
    _tpu_host("s0-1", "slice-0", 1, rep="slice-0"),
]

_DEG_B1 = [
    _tpu_host("s1-0", "slice-1", 0, {"TPU": 4}, rep="slice-1"),
    _tpu_host("s1-1", "slice-1", 1, rep="slice-1"),
]

_DEG_B_IDLE = _DEG_B0 + [
    _tpu_host("s1-0", "slice-1", 0, {"CPU": 1}, rep="slice-1"),
    _tpu_host("s1-1", "slice-1", 1, {"CPU": 1}, rep="slice-1"),
    _pending_tpu("p0", rep="slice-1"),
    _pending_tpu("p1", rep="slice-1"),
]

_IDLE_S0 = [_tpu_host(f"s0-{w}", "slice-0", w) for w in range(4)]

_SH0 = _run_node(
    "tpu_single",
    "sh-0",
    {"CPU": 4, "TPU": 8},
    {**TPU_SINGLE.labels, _SLICE: "single-0", _WID: "0"},
)

_V40 = _run_node("tpu_v6e4", "v0", _T4, {**_TPU_V6E4.labels, _SLICE: "v4-0", _WID: "0"})

_PG_CPU = GangResourceRequest(requests=[_mk_req({"CPU": 2}, [(_AFF, "pg", "")])] * 2)

_B0, _B1, _G4 = _booting_slice(0), _booting_slice(1), _tpu_gang()

_S0_B0 = [
    _tpu_host(f"s0-{w}", "slice-0", w, {"TPU": 4} if w == 0 else None) for w in range(4)
]

_S0_1U = [
    _tpu_host(f"s0-{w}", "slice-0", w, {"TPU": 1} if w == 0 else None) for w in range(4)
]

_FRAG2 = [
    _tpu_host(f"s{s}-{w}", f"slice-{s}", w, {"TPU": 4} if w == 0 else None)
    for s in (0, 1)
    for w in range(4)
]

_P0_2 = [_pending_tpu(f"p{w}", rep="slice-0") for w in range(2)]

_PIN2_DEG = (
    _DEG_B0
    + _DEG_B1
    + _P0_2
    + [_pending_tpu(f"p{w}", rep="slice-1") for w in range(2, 4)]
)

_STAG_IDLE = (
    [_tpu_host("s1-0", "slice-1", 0, idle_ms=5000, rep="slice-1")]
    + [
        _tpu_host(f"s2-{w}", "slice-2", w, idle_ms=5000, rep="slice-2")
        for w in range(3)
    ]
    + [_pending_tpu(f"p{w}", rep="slice-1") for w in range(3)]
    + [_pending_tpu("p3", rep="slice-2")]
)

_G_CHIP = _tpu_gang([i // 4 for i in range(16)], {"TPU": 1})

_G_SUB8 = _tpu_gang([i // 2 for i in range(8)], {"TPU": 1})

_G_SUB2 = _tpu_gang([i // 2 for i in range(8)], {"CPU": 2, "TPU": 2})

_G_SH1 = _tpu_gang((None,), {"CPU": 1, "TPU": 8}, "v6e-8")

_G_SHP = _tpu_gang((None,), {"CPU": 1, "TPU": 8}, "v6e-8", "single-0")

_G_V4P = _tpu_gang((None,), _T4, "v6e-4", "v4-0")

_G_24P = [
    _tpu_gang((None,) * 4, {"TPU": 1}, None),
    _tpu_gang((None,) * 3, pod_type=None),
    _tpu_gang((None,) * 2, pod_type=None),
]

_C_MS = {"tpu_4x4": _tpu_config(min_workers=4), "tpu_single": TPU_SINGLE}

_C_TS = {**TPU_CONFIGS, "tpu_single": TPU_SINGLE}

_C_TV = {**TPU_CONFIGS, "tpu_v6e4": _TPU_V6E4}

_G_P0, _G_P23 = _tpu_gang((0,), pinned="slice-0"), _tpu_gang((2, 3), pinned="slice-0")

_G_P23_1 = _tpu_gang((2, 3), pinned="slice-1")

_G_NI0, _G_SH3 = _tpu_gang(not_in=["slice-0"]), _tpu_gang((None,) * 3, pod_type=None)

_G_C1, _G_W0 = _tpu_gang((None,) * 4, {"CPU": 1}, None), _tpu_gang(
    (0,) * 4, {"CPU": 1, "TPU": 1}
)

_D0_P1 = [_tpu_host("s0-0", "slice-0", 0), _pending_tpu("p1")]

_C0_CPU = [_run_node("cpu", "c0", _C8, {})]

_E_MS, _E_24 = {"tpu_4x4": 4, "tpu_single": 1}, {"tpu_2x4": 4, "tpu_4x4": 4}

_TPU_SLICE_CASES = [
    ("scale_zero_1", TPU_CONFIGS, [_G4], None, (TPU_LAUNCH_4, 0)),
    ("scale_zero_2", TPU_CONFIGS, [_G4] * 2, None, ({"tpu_4x4": 8}, 0)),
    ("staggered_1", TPU_CONFIGS, [_G4], _B0, ({}, 0)),
    ("staggered_2g_1s", TPU_CONFIGS, [_G4] * 2, _B0, (TPU_LAUNCH_4, 0)),
    ("staggered_2s", TPU_CONFIGS, [_G4] * 2, _B0 + _B1, ({}, 0)),
    (
        "pinned_extra_pend",
        TPU_CONFIGS,
        [_tpu_gang(pinned="slice-0")],
        _B0 + PENDING_TPU_SLICE[:2],
        ({}, 0),
    ),
    (
        "no_attach_complete",
        TPU_CONFIGS,
        [_G4] * 2,
        _S0_B0 + PENDING_TPU_SLICE,
        (TPU_LAUNCH_4, 0),
    ),
    (
        "per_chip_1_busy",
        TPU_CONFIGS,
        [_G_CHIP] * 2,
        _S0_1U + PENDING_TPU_SLICE,
        (TPU_LAUNCH_4, 0),
    ),
    ("subhost_8b_4w", TPU_CONFIGS, [_G_SUB8], None, (TPU_LAUNCH_4, 0)),
    ("subslice_2h", TPU_CONFIGS, [_tpu_gang((0, 1))], None, (TPU_LAUNCH_4, 0)),
    (
        "complementary_subslices",
        TPU_CONFIGS,
        [_tpu_gang((0, 1)), _tpu_gang((2, 3))],
        None,
        (TPU_LAUNCH_4, 0),
    ),
    ("reuse_min_workers", TPU_MIN_4_CONFIG, [_G4], None, (TPU_LAUNCH_4, 0)),
    ("max_workers_caps", TPU_MAX_4_CONFIG, [_G4] * 2, None, (TPU_LAUNCH_4, 1)),
    (
        "prefer_pending_over_deg_busy",
        TPU_CONFIGS,
        [_G4],
        _DEG_B0 + PENDING_TPU_SLICE,
        ({}, 0),
    ),
    ("prefer_boot_idle_over_deg_busy", TPU_CONFIGS, [_G4], _DEG_B_IDLE, ({}, 0)),
    ("oob_wid", TPU_CONFIGS, [_tpu_gang(range(5)), _G4], None, (TPU_LAUNCH_4, 1)),
    ("dup_wid_infeasible", TPU_CONFIGS, [_tpu_gang((0, 0))], _D0_P1, ({}, 1)),
    ("fragmented_slices", TPU_CONFIGS, [_G4], _FRAG2, (TPU_LAUNCH_4, 0)),
    ("pinned_deg_busy_infeasible", TPU_CONFIGS, [_G_P0], _DEG_B0[:1], ({}, 1)),
    ("pinned_deg_pairs_boot", TPU_CONFIGS, [_G_P23], _DEG_B0 + _P0_2, ({}, 0)),
    ("two_pinned_deg_slices", TPU_CONFIGS, [_G_P23, _G_P23_1], _PIN2_DEG, ({}, 0)),
    (
        "pinned_outranks_unpinned",
        TPU_CONFIGS,
        [_G4, _tpu_gang(pinned="slice-0")],
        _IDLE_S0,
        (TPU_LAUNCH_4, 0),
    ),
    ("min_workers_other_tpu", _C_MS, [_G_SH1], None, (_E_MS, 0)),
    (
        "pinned_other_type_no_regroup",
        _C_TS,
        [_G_SHP, _G4],
        [_SH0, *_DEG_B_IDLE],
        ({}, 0),
    ),
    ("single_host_3b_infeasible", TPU_SINGLE_CONFIG, [_G_SH3], None, ({}, 1)),
    ("no_cpu_for_tpu_slice", _CPU_AND_TPU, [_G_C1], _C0_CPU, (TPU_LAUNCH_4, 0)),
    (
        "slice_outranks_node_pack",
        _CPU_AND_TPU,
        [_PG_CPU, _G4],
        _IDLE_S0,
        ({"cpu": 1}, 0),
    ),
    ("no_leak_across_types", _C_TV, [_G_V4P, _G4], [_V40, *_DEG_B_IDLE], ({}, 0)),
    (
        "no_leak_across_gangs",
        TPU_CONFIGS,
        [_G_SUB2, _G4],
        _DEG_B_IDLE,
        (TPU_LAUNCH_4, 0),
    ),
    ("two_host_vs_four_host_pack", _TWO_HOST_CFGS, _G_24P, None, (_E_24, 0)),
    (
        "subhost_1_per_wid",
        TPU_CONFIGS,
        [_tpu_gang((0, 1, 2, 3), {"CPU": 1, "TPU": 1})],
        _B0,
        ({}, 0),
    ),
    ("subhost_4_on_w0_launches", TPU_CONFIGS, [_G_W0], _B0, (TPU_LAUNCH_4, 0)),
    ("not_in_launches_new", TPU_CONFIGS, [_G_NI0], _IDLE_S0, (TPU_LAUNCH_4, 0)),
    ("not_in_with_pinned", TPU_CONFIGS, [_G_NI0, _G_P23], _B0 + _B1, ({}, 0)),
    ("staggered_2_slices_idle_gt_0", TPU_CONFIGS, [_G4] * 2, _STAG_IDLE, ({}, 0)),
]


@pytest.mark.parametrize(
    "cfgs,gangs,insts,exp",
    [pytest.param(c, g, i, e, id=k) for k, c, g, i, e in _TPU_SLICE_CASES],
)
def test_gang_locality_requirement_tpu_slices(cfgs, gangs, insts, exp):
    """STRICT_PACK on ray.io/tpu-slice-name for multi-host TPU slices."""
    assert _schedule_gangs(cfgs, gangs, insts) == exp


def _gpu_config(name, rack=None, min_w=0, max_w=8, prio=0):
    lbl = {**GPU_LABELS, **({_GDOM: rack} if rack else {})}
    return _replica_node_type(
        name, _G4R, min_w=min_w, max_w=max_w, labels=lbl, prio=prio
    )


def _gpu_gang(n=2, pinned=None):
    return _make_locality_gang_request(
        [{"CPU": 1, "GPU": 4}] * n, GPU_LABELS, _GDOM, pinned
    )


def _gpu_node(nt, iid, rack=None, used=None):
    return _run_node(
        nt, iid, _G4R, {**GPU_LABELS, **({_GDOM: rack} if rack else {})}, used
    )


@pytest.mark.parametrize(
    "case",
    [
        "dyn_and_single_nt",
        "static_mixed_and_shared",
        "hetero_and_ippr",
        "fallback_tiers_and_pin",
    ],
)
def test_gang_locality_requirement_gpu_domains(case):
    """STRICT_PACK on ray.io/gpu-domain with dynamic and static per-rack domains."""
    dyn = {"gb200": _gpu_config("gb200")}
    racks = {"ra": _gpu_config("ra", "rack-a"), "rb": _gpu_config("rb", "rack-b")}
    half_g = _make_locality_gang_request([{"GPU": 2}] * 3, GPU_LABELS, _GDOM)
    if case == "dyn_and_single_nt":
        # Running labeled node proves gb200 emits _GDOM; unlabeled u0 is skipped.
        u0 = [_gpu_node("gb200", "r0", "rk-0", {"GPU": 4}), _gpu_node("gb200", "u0")]
        assert _schedule_gangs(dyn, [_gpu_gang(), _gpu_gang(1)], u0) == (
            {"gb200": 3},
            0,
        )
        frag = [
            _gpu_node("gb200", f"r{r}-{n}", f"rk-{r}", {"GPU": 4 * n})
            for r in (0, 1)
            for n in (0, 1)
        ]
        assert _schedule_gangs(dyn, [_gpu_gang()], frag) == ({"gb200": 2}, 0)
        assert _schedule_gangs(dyn, [half_g] * 2) == ({"gb200": 4}, 0)
        sp_od = {
            "sp": _gpu_config("sp", max_w=1, prio=10),
            "od": _gpu_config("od", max_w=4, prio=1),
        }
        assert _schedule_gangs(sp_od, [_gpu_gang()]) == ({"od": 2}, 0)
        xs = [_gpu_node("od", "o0", "rk-0"), _pending_node("od", "o1")]
        assert _schedule_gangs(sp_od, [_gpu_gang()], xs) == ({}, 0)
    elif case == "static_mixed_and_shared":
        rb0 = _gpu_node("rb", "rb0", "rack-b")
        assert _schedule_gangs(racks, [_gpu_gang()], [rb0]) == ({"rb": 1}, 0)
        g_ra = _make_locality_gang_request([{"CPU": 1, "GPU": 4}], {}, _GDOM, "rack-a")
        assert _schedule_gangs(racks, [g_ra], [rb0]) == ({"ra": 1}, 0)
        boot = [
            _gpu_node("gb200", "n0", "rk-0", {"CPU": 1}),
            _pending_node("gb200", "n1"),
        ]
        c_mix = {
            "gb200": _gpu_config("gb200"),
            "rb": _gpu_config("rb", "rack-b", min_w=1),
        }
        assert _schedule_gangs(c_mix, [_gpu_gang(), _gpu_gang(1, "rack-b")], boot) == (
            {"rb": 1},
            0,
        )
        assert _schedule_gangs(
            dyn, [_gpu_gang()] * 2, boot + [_pending_node("gb200", "n2")]
        ) == (
            {"gb200": 1},
            0,
        )
        for mx in (2, 4):
            assert _schedule_gangs(
                {"g": _gpu_config("g", min_w=2, max_w=mx)}, [_gpu_gang()]
            ) == ({"g": 2}, 0)
        sh = {"a": _gpu_config("a", "sh"), "b": _gpu_config("b", "sh")}
        sn = [
            _gpu_node("a", "a0", "sh"),
            _gpu_node("b", "b0", "sh"),
            _pending_node("a", "ap"),
            _pending_node("b", "bp"),
        ]
        assert _schedule_gangs(sh, [_gpu_gang(4, "sh")], sn) == ({}, 0)
    elif case == "hetero_and_ippr":
        het = {
            "g2": _replica_node_type(
                "g2", {"CPU": 8, "GPU": 2}, max_w=5, labels=GPU_LABELS, prio=10
            ),
            "g4": _replica_node_type("g4", _G4R, max_w=2, labels=GPU_LABELS, prio=5),
        }
        hg = [
            _make_locality_gang_request([{"CPU": 2, "GPU": 2}] * n, GPU_LABELS, _GDOM)
            for n in (2, 3, 4)
        ]
        assert _schedule_gangs(het, hg) == ({"g2": 5, "g4": 2}, 0)
        p_het = [_pending_node("g2", f"a{i}") for i in range(5)] + [
            _pending_node("g4", f"b{i}") for i in range(2)
        ]
        assert _schedule_gangs(het, hg, p_het) == ({}, 0)
        spec = _ippr_spec(8, 16, 1000, 2000)
        ps = [
            _status_row("gb200", f"p{i}", Instance.ALLOCATED, cid=f"pod-{i}")
            for i in (0, 1)
        ]
        sts = {f"pod-{i}": _ippr_st(f"pod-{i}", spec, 8, 1000) for i in (0, 1)}
        ipk = dict(ippr_specs=IPPRSpecs(groups={"gb200": spec}), ippr_statuses=sts)
        _check(dyn, ps, gangs=[half_g] * 2, launch={"gb200": 2}, inf_g=0, **ipk)
    elif case == "fallback_tiers_and_pin":
        bad = _gpu_gang(pinned="rack-a")
        lc = bad.bundle_selectors[
            0
        ].locality_requirement.label_selector.label_constraints
        lc.append(
            LabelSelectorConstraint(
                label_key=_GDOM, operator=_IN, label_values=["rack-b"]
            )
        )
        assert _schedule_gangs(racks, [bad], [_gpu_node("rb", "rb0", "rack-b")]) == (
            {},
            1,
        )
        z_sel = [[("zone", _IN, ["ca"])], [("zone", _IN, ["tx"])]]
        cg = _locality_gang([_mk_req({"GPU": 4}, label_selectors=z_sel)] * 2, _GDOM)
        l_tx, l_ca = {"zone": "tx", _GDOM: "ra"}, {"zone": "ca", _GDOM: "rz"}
        zr = {
            "tx": _replica_node_type("tx", {"GPU": 4}, max_w=4, labels=l_tx, prio=10),
            "ca": _replica_node_type("ca", {"GPU": 4}, max_w=4, labels=l_ca),
        }
        tx_r = [
            _run_node("tx", f"t{i}", {"GPU": 4}, l_tx, idle_ms=90_000) for i in (0, 1)
        ]
        ca_r = [_run_node("ca", f"c{i}", {"GPU": 4}, l_ca) for i in (0, 1)]
        _check(zr, tx_r + ca_r[:1], gangs=[cg], idle_s=60.0, launch={}, term=[])
        _check(zr, tx_r + ca_r, gangs=[cg], idle_s=60.0, term=["t0", "t1"])
    else:
        raise AssertionError(f"Unhandled case: {case}")


@pytest.mark.skipif(sys.platform == "win32", reason="KubeRay config skipped on Windows")
@pytest.mark.parametrize("num_of_hosts", [2, 1])
def test_kuberay_cr_label_refs_and_kuberay_provider_seam(num_of_hosts):
    """End-to-end unmocked seam for multi-host and single-host RayCluster CR with
    labelRefs -> KubeRayProvider -> Reconciler -> ResourceDemandScheduler."""
    from collections import Counter
    from unittest.mock import MagicMock

    from ray.autoscaler._private.kuberay.node_provider import (
        KUBERAY_KIND_HEAD,
        KUBERAY_KIND_WORKER,
    )
    from ray.autoscaler.v2.instance_manager.cloud_providers.kuberay.cloud_provider import (
        KubeRayProvider,
    )

    h = num_of_hosts
    fp = "metadata.labels['nvidia.com/gpu.clique']"
    lrefs = [{"name": _CK, "valueFrom": {"nodeRef": {"fieldPath": fp}}}]
    lim = {"cpu": "8", "memory": "16Gi", "nvidia.com/gpu": "4"}
    cr, acfg, nts = _seam_cr_acfg(
        lambda b: [
            _seam_wg(b, "gpu-clique", h, 3 if h == 2 else 4, lim, label_refs=lrefs),
            _seam_wg(b, "cpu", 1, 4, {"cpu": "8", "memory": "16Gi"}),
        ],
        name=f"clique-h{h}",
    )
    exp_rc = WorkerReplicaConfig(2) if h == 2 else None
    assert nts["gpu-clique"].replica_config == exp_rc
    assert nts["gpu-clique"].runtime_label_keys == (_CK,)
    assert not nts["cpu"].runtime_label_keys
    pods = [_k8s_pod("hpod", KUBERAY_KIND_HEAD, "headgroup")]
    pcfg = {"namespace": "default", "head_node_type": "headgroup"}
    k8s = _in_memory_k8s_client(cr, pods)
    prov = KubeRayProvider(
        cluster_name=cr["metadata"]["name"],
        provider_config=pcfg,
        gcs_client=MagicMock(),
        k8s_api_client=k8s,
    )
    storage, im, hns = _make_seam_im(f"seam-h{h}")
    spy = _SpyScheduler()
    res = {"CPU": 8.0, "GPU": 4.0, "memory": float(16 * 1024**3)}
    lbl = {_CK: "clique-0"}

    def _ns(cid, busy, idle=0):
        bk = ("CPU", "GPU") if busy else ()
        return _seam_ns("gpu-clique", cid, res, lbl, bk, idle)

    def _rec(c_map, ns_list, gs=()):
        _seam_reconcile(im, spy, prov, acfg, c_map, ns_list, gs)
        return storage.get_instances()[0]

    pgs = ("pg0", "pg1") if h == 2 else ("pg0",)
    g0 = [_sp(_CK, {"CPU": 8.0}, 2, f"_pg_{k}") for k in pgs]
    i1 = _rec(prov.get_non_terminated(), [hns], g0)
    assert _cnt_by_type(i1, Instance.REQUESTED) == {"gpu-clique": 4 if h == 2 else 2}
    if h == 2:
        for r in range(2):
            for w in range(2):
                p = _k8s_pod(
                    f"gc-r{r}-w{w}",
                    KUBERAY_KIND_WORKER,
                    "gpu-clique",
                    f"clique-rep-{r}",
                )
                pods.append(p)
        c2 = prov.get_non_terminated()
        for r in range(2):
            for w in range(2):
                assert c2[f"gc-r{r}-w{w}"].replica_id == f"clique-rep-{r}"
        ns2 = [hns, _ns("gc-r0-w0", True), _ns("gc-r0-w1", False, 600_000)]
        ns2 += [_ns("gc-r1-w0", False, 600_000), _ns("gc-r1-w1", False, 600_000)]
        i_end = _rec(c2, ns2)
        exp_stop, exp_run = {"gc-r1-w0", "gc-r1-w1"}, {"gc-r0-w0", "gc-r0-w1"}
    else:
        pods += [_k8s_pod(c, KUBERAY_KIND_WORKER, "gpu-clique") for c in ("g0", "g1")]
        c2 = prov.get_non_terminated()
        g1 = [_sp(_CK, {"CPU": 8.0}, 1, "_pg_pg1")]
        i_mid = _rec(c2, [hns, _ns("g0", True), _ns("g1", False)], g1)
        assert Counter(
            i.status for i in i_mid.values() if i.node_kind != NodeKind.HEAD
        ) == {Instance.RAY_RUNNING: 2}
        i_end = _rec(c2, [hns, _ns("g0", True), _ns("g1", False, 600_000)])
        exp_stop, exp_run = {"g1"}, {"g0"}
    assert {
        i.cloud_instance_id
        for i in i_end.values()
        if i.status == Instance.RAY_STOP_REQUESTED
    } == exp_stop
    got_run = {
        i.cloud_instance_id
        for i in i_end.values()
        if i.node_kind != NodeKind.HEAD and i.status == Instance.RAY_RUNNING
    }
    assert got_run == exp_run


def test_labeled_locality_gang_tight_max_num_nodes_with_booting_replica():
    """Labeled multi-host locality gang respects tight max_num_nodes without
    double-counting missing replica slots."""
    cfgs = {
        "head": _replica_node_type("head", _C4, max_w=1),
        "gpu": _replica_node_type("gpu", _G4R, size=4, max_w=8),
    }
    head = _head_inst("head", "head", cpu=4.0, cid="pod-head")
    half_b = _pending_batch("gpu", "p", 2, rep="rep-0", lid="L0")
    boot_full = half_b + _pending_batch("gpu", "r-req", 2, Instance.REQUESTED, lid="L0")
    half_busy = [
        _run_node("gpu", f"r-{i}", _G4R, {}, _G4R, rep="rep-0") for i in (0, 1)
    ]
    d_stop = _status_row(
        "gpu", "d-stop", Instance.RAY_STOPPING, rep="rep-0", cid="pod-d-stop"
    )
    half_drain = [_run_node("gpu", f"d-{i}", _G4R, {}, rep="rep-0") for i in (0, 1)] + [
        d_stop
    ]
    gang = [_sp(_GDOM, _CG4, 4, "_pg")]
    for mx in (8, 9):
        assert (
            _ok(cfgs, [head] + boot_full, gangs=gang, max_nodes=mx).cluster_resources[
                "CPU"
            ]
            == 36.0
        )
    for workers in (half_busy + half_b, half_busy, half_drain):
        xs = [head] + workers
        _check(cfgs, xs, gangs=gang, max_nodes=8, launch={}, term=[], inf_g=1)
        _check(cfgs, xs, gangs=gang, max_nodes=9, launch={"gpu": 4}, term=[], inf_g=0)


def test_unlabeled_scale_from_zero_runtime_label_keys_and_single_host_tpu():
    """Unlabeled gang scale-from-zero filters to node types declaring the
    locality label, falls back when none declares, and handles single-host TPU
    cleanly."""
    cfgs_a = {
        "cpu": _replica_node_type("cpu", _C8, max_w=8, prio=100),
        "gpu-rack": _replica_node_type(
            "gpu-rack", _G4R, max_w=8, prio=1, rt_keys=(_RK,)
        ),
    }
    _check(
        cfgs_a,
        [],
        gangs=[_sp(_RK, _C4, 2, "_pg_rack")],
        launch={"gpu-rack": 2},
        term=[],
    )
    c_leg = {"cpu-a": _replica_node_type("cpu-a", _C8, max_w=4)}
    _check(
        c_leg,
        [],
        gangs=[_sp("custom/zone", _C4, 2, "_pg_leg")],
        launch={"cpu-a": 2},
        term=[],
    )
    l4 = {_ACC: "TPU-V6E", _TOPO: "2x2", _POD: "v6e-4"}
    cfgs_c = {
        "cpu": _replica_node_type("cpu", _C8, max_w=4, prio=50),
        **_tpu_nt("v6e-4", 1, 4, res=_T4, head="TPU-v6e-4-head", labels=l4),
    }
    g_sh = [_strict_pack_gang(_SLICE, [_mk_req({"CPU": 2})])]
    _check(cfgs_c, [], gangs=g_sh, launch={"v6e-4": 1}, term=[])


def test_unused_sibling_trial_locality_label_cleanup():
    """schedule_in_domain pops the trial locality label from unused unlabeled
    pending siblings while preserving other labels, retaining the domain label
    on the used sibling, and clearing `_TRIAL_SIBLING_KEY` on all nodes."""
    cfgs = {
        "gpu": _replica_node_type(
            "gpu", _G4R, max_w=4, labels={"keep": "v"}, rt_keys=(_CK,)
        ),
    }
    insts = [
        _run_node("gpu", "g-0", _G4R, {_CK: "clique-0", "keep": "v"}),
        _pending_node("gpu", "gp-1", Instance.ALLOCATED),
        _pending_node("gpu", "gp-2", Instance.ALLOCATED),
    ]
    g2 = _sp(_CK, _CG4, 2, "_pg_sib_cleanup")
    ctx = _mk_ctx(cfgs, insts, gangs=[g2])
    upd, inf = _try_sched_gang(ctx, g2)
    assert not inf and all(_TRIAL_SIBLING_KEY not in n.labels for n in upd)
    used_pending = [
        n
        for n in upd
        if n.im_instance_id in {"gp-1", "gp-2"}
        and n.get_sched_requests(ResourceRequestSource.PENDING_DEMAND)
    ]
    unused_pending = [
        n
        for n in upd
        if n.im_instance_id in {"gp-1", "gp-2"}
        and not n.get_sched_requests(ResourceRequestSource.PENDING_DEMAND)
    ]
    assert len(used_pending) == 1 and len(unused_pending) == 1
    assert used_pending[0].labels.get(_CK) == "clique-0"
    assert _CK not in unused_pending[0].labels
    assert unused_pending[0].labels.get("keep") == "v"


def test_pinned_locality_domains_intersection_and_not_in():
    """_pinned_locality_domains intersects finite/co-finite filters across bundles
    and fallback tiers, handling NOT_IN and contradictions."""
    cfgs = {"gpu": _replica_node_type("gpu", _T4, max_w=12, rt_keys=(_SLICE, _WID))}
    # Each domain s0/s1/s2 has one busy node (w=0) and one expired idle node (w=1).
    # Gangs require 3 nodes (infeasible -> pinned idle protection keeps only s1's
    # expired node alive while s0 and s2 scale down).
    slices = [
        node
        for s in ("s0", "s1", "s2")
        for node in (
            _run_node("gpu", f"{s}-0", _T4, {_SLICE: s, _WID: "0"}, used={"TPU": 4}),
            _run_node("gpu", f"{s}-1", _T4, {_SLICE: s, _WID: "1"}, idle_ms=60_000),
        )
    ]
    b = {"CPU": 1, "TPU": 4}

    def _r(sels):
        return _mk_req(b, label_selectors=sels)

    g_inter = _strict_pack_gang(
        _SLICE,
        [
            _r([[(_SLICE, _IN, ["s0", "s1"])]]),
            _r([[(_SLICE, _IN, ["s1", "s2"])]]),
            _r([[(_WID, _IN, ["2"])]]),
        ],
    )
    ni_sel = [[(_SLICE, _IN, ["s0", "s1"]), (_SLICE, _NOT_IN, ["s0"])]]
    g_ni = _strict_pack_gang(_SLICE, [_r(ni_sel), _r([[(_WID, _IN, ["2"])]])])
    exp_term = ["s0-1", "s2-1"]
    for g in (g_inter, g_ni):
        assert _pinned_locality_domains([g]) == {_SLICE: {"s1"}}
        _check(cfgs, slices, gangs=[g], idle_s=10, term=exp_term, inf_g=1)
    g_c1 = _strict_pack_gang(
        _SLICE, [_r([[(_SLICE, _IN, ["s0"])]]), _r([[(_SLICE, _IN, ["s1"])]])]
    )
    g_c2 = _strict_pack_gang(
        _SLICE, [_r([[(_SLICE, _IN, ["s0"]), (_SLICE, _NOT_IN, ["s0"])]])]
    )
    g_cf = _strict_pack_gang(
        _SLICE, [_r([[(_SLICE, _IN, ["s0"])], [(_SLICE, _NOT_IN, ["s0"])]])]
    )
    for g in (g_c1, g_c2, g_cf):
        assert _pinned_locality_domains([g]) == {}
    _check(
        cfgs, slices, gangs=[g_c1], idle_s=10, term=["s0-1", "s1-1", "s2-1"], inf_g=1
    )


def test_float_tolerance_and_domain_ranking_edge_cases():
    """Verify 1e-9 float tie-break tolerance, 100%-running preference,
    RAY_STOP_REQUESTED exclusion, pinned max-worker protection, and non-STRICT_PACK fallback."""
    cfgs = {"gpu": _replica_node_type("gpu", _G4R, max_w=8)}
    da = _run_node(
        "gpu", "ga-0", _G4R, {"rack": "a", "k1": "t3", "k2": "t3", "k3": "t3"}
    )
    db = _run_node(
        "gpu", "gb-0", _G4R, {"rack": "b", "k1": "t1", "k2": "t1", "k3": "t1"}
    )
    c1g1 = {"CPU": 1, "GPU": 1}

    def _ks(k, n):
        return _mk_req(
            c1g1, label_selectors=[[(k, _IN, [f"t{t}"])] for t in range(1, n + 1)]
        )

    g_b4 = _strict_pack_gang("rack", [_ks(f"k{i}", 3) for i in (1, 2, 3)])
    ta = _run_node("gpu", "ta", _G4R, {"rack": "a", "k1": "t3", "k2": "t2", "k3": "t6"})
    tb = _run_node("gpu", "tb", _G4R, {"rack": "b", "k1": "t2", "k2": "t3", "k3": "t6"})
    g_tol = _strict_pack_gang("rack", [_ks("k1", 3), _ks("k2", 3), _ks("k3", 6)])
    for pair, g, exp in (((da, db), g_b4, "gb-0"), ((ta, tb), g_tol, "ta")):
        for order in (list(pair), list(reversed(pair))):
            upd, inf = _try_sched_gang(_mk_ctx(cfgs, order, gangs=[g]), g)
            assert not inf and _sched_vals(upd, "im_instance_id") == [exp]
    half_b = _tpu_slice("a", "slice-a", wids=(0, 1), rep="slice-a") + _pending_batch(
        "tpu_4x4", "a-p", 2, rep="slice-a"
    )
    full_r = _tpu_slice("b", "slice-b", rep="slice-b")
    c12 = {"tpu_4x4": _tpu_config(max_workers=12)}
    upd2, inf2 = _try_sched_gang(_mk_ctx(c12, half_b + full_r, gangs=[_G4]), _G4)
    assert not inf2 and {
        n.labels.get(_SLICE)
        for n in upd2
        if n.get_sched_requests(ResourceRequestSource.PENDING_DEMAND)
    } == {"slice-b"}
    sr = _run_node("gpu", "sr-0", _G4R, {"rack": "r-stopping"}, idle_ms=1)
    sr.im_instance.status = Instance.RAY_STOP_REQUESTED
    g_r1 = [_strict_pack_gang("rack", [_mk_req(_CG4)])]
    _check(cfgs, [sr], gangs=g_r1, launch={"gpu": 1}, term=[])
    n_pin = _run_node("gpu", "g-pin", _G4R, {"rack": "rack-pin"}, idle_ms=90_000)
    n_free = _run_node("gpu", "g-free", _G4R, {"rack": "rack-free"}, idle_ms=10_000)
    g_p = _strict_pack_gang(
        "rack", [_mk_req(_CG4)] * 2, loc_constraints=[("rack", _IN, ["rack-pin"])]
    )
    c1 = {"gpu": _replica_node_type("gpu", _G4R, max_w=1)}
    _check(c1, [n_pin, n_free], gangs=[g_p], launch={}, term=["g-free"])
    g_fb = [
        _strict_pack_gang("", [_mk_req(_CG4)]),
        _strict_pack_gang("rack", [_mk_req(_CG4)], strategy=PlacementStrategy.PACK),
    ]
    _check(cfgs, [], gangs=g_fb, launch={"gpu": 2}, term=[], inf_g=0)


def test_locality_gang_prefilter_implicit_and_ippr_dedup():
    """Verify gang domain prefilter implicit resources, IPPR in-place and in-progress
    resizes, and resize-down capacity."""
    from ray._raylet import IMPLICIT_RESOURCE_PREFIX

    imp_k, gb = f"{IMPLICIT_RESOURCE_PREFIX}custom_implicit", 1024**3
    res4 = {"CPU": 4, "TPU": 4, "memory": 4 * gb}
    cfgs = _tpu_nt("tpu_4x4", 4, 16, res=res4, labels=TPU_LABELS)

    def _mk_g(extra=None, cpus=(1, 1, 1, 1)):
        ex = extra or {}
        reqs = [
            _mk_req({"CPU": c, "TPU": 4, **ex}, label_selectors=[_tpu_sel(h)])
            for h, c in enumerate(cpus)
        ]
        return _locality_gang(reqs, _SLICE)

    idle = _tpu_slice("a", "slice-a", rep="rep-a")
    alloc = _pending_batch("tpu_4x4", "p", 4, rep="rep-0")
    _check(cfgs, [], gangs=[_mk_g({imp_k: 1.0})], launch=TPU_LAUNCH_4, term=[])
    for ex in (idle, alloc):
        for v in (1.0, 0.5):
            _ok(cfgs, ex, gangs=[_mk_g({imp_k: v})])
    _inf(cfgs, idle, gangs=[_mk_g({imp_k: 2.0})])
    tpu_sp = _ippr_spec(4, 8, 4 * gb, 8 * gb)
    specs = IPPRSpecs(groups={"tpu_4x4": tpu_sp})
    ip_in = _slice_hosts(
        "tpu_4x4", "a", "slice-a", range(4), res4, rep="rep-a", extra=TPU_LABELS
    )
    g6_tpu = [_mk_g(cpus=(6, 6, 6, 6))]

    def _mk_st(p="a", c=4, m=4 * gb, dc=None, dm=None, **kw):
        return {
            f"cloud-{p}-{i}": _ippr_st(f"cloud-{p}-{i}", tpu_sp, c, m, dc, dm, **kw)
            for i in range(4)
        }

    def _ip_res(r):
        return sorted((s.cloud_instance_id, s.desired_cpu) for s in r.to_ippr)

    r_up = _check(cfgs, ip_in, gangs=g6_tpu, ippr=(specs, _mk_st()), inf_g=0)
    assert _ip_res(r_up) == [(f"cloud-a-{i}", 8) for i in range(4)]
    g_mx = [_mk_g(cpus=(6, 6, 1, 1))]
    r_mx = _check(cfgs, ip_in, gangs=g_mx, ippr=(specs, _mk_st()), inf_g=0)
    assert _ip_res(r_mx) == [("cloud-a-0", 8), ("cloud-a-1", 8)]
    st_p = _mk_st(dc=6, dm=4 * gb, inprog=True)
    for i in range(4):
        st_p[f"cloud-a-{i}"].raylet_id = f"a-{i}"
    _ok(cfgs, ip_in, gangs=g6_tpu, ippr=(specs, st_p))
    pa, pb = _pending_batch("tpu_4x4", "pa", 4, rep="rep-a"), _pending_batch(
        "tpu_4x4", "pb", 4, rep="rep-b"
    )
    ded_st = {**_mk_st("pa", failed=True), **_mk_st("pb")}
    cfgs8 = _tpu_nt("tpu_4x4", 4, 8, res=res4, labels=TPU_LABELS)
    _ok(cfgs8, pa + pb, gangs=g6_tpu, ippr=(specs, ded_st))
    g_sp, g_res = _ippr_spec(4, 8, 4 * gb, 8 * gb), {
        "CPU": 4,
        "GPU": 4,
        "memory": 4 * gb,
    }
    g_cfgs = {"gpu": _replica_node_type("gpu", g_res, max_w=2, rt_keys=("clique",))}
    g_gs = [
        _locality_gang([_mk_req({"CPU": c, "GPU": 2})], "clique") for c in (1, 1, 5)
    ]
    g_st = {
        "cloud-g0": _ippr_st("cloud-g0", g_sp, 4, 4 * gb, raylet_id="rg0", failed=True),
        "cloud-g1": _ippr_st("cloud-g1", g_sp, 4, 4 * gb, raylet_id="rg1"),
    }
    g_in = [
        _pending_node("gpu", "g0", Instance.ALLOCATED, rep="rg0"),
        _pending_node("gpu", "g1", Instance.ALLOCATED, rep="rg1"),
    ]
    g_spcs = IPPRSpecs(groups={"gpu": g_sp})
    gr = _sched(g_cfgs, g_in, gangs=g_gs, ippr_specs=g_spcs, ippr_statuses=g_st)
    assert _ip_res(gr) == [("cloud-g1", 8)]
    w_sp = _ippr_spec(2, 8, 2048, 8192, 300)
    w_specs, w2r = IPPRSpecs(groups={"w": w_sp}), {"CPU": 2, "memory": 2048}
    w_cfgs = {
        "w": _replica_node_type("w", w2r, max_w=2, rt_keys=(_RK,)),
        "big": _replica_node_type(
            "big", {"CPU": 8, "memory": 8192}, max_w=1, rt_keys=(_RK,)
        ),
    }
    d1_ip = _ippr_st("cloud-d1", w_sp, 2, 2048, 8, 8192, raylet_id="r1", inprog=True)
    assert d1_ip.is_in_progress() and not d1_ip.can_resize_up()
    d1 = _run_node("w", "d1", w2r, {_RK: "rack-0"}, used={"CPU": 2})
    g_w2 = [_sp(_RK, _C4, 2, "_pg_ippr")]
    _ok(
        w_cfgs,
        [d1, _pending_node("big", "sib1", Instance.ALLOCATED)],
        gangs=g_w2,
        ippr=(w_specs, {"cloud-d1": d1_ip}),
    )
    n0, n1 = _pending_batch("w", "n0", 2, rep="rep-0"), _pending_batch(
        "w", "n1", 2, rep="rep-1"
    )
    w_c4 = {"w": _replica_node_type("w", w2r, size=2, max_w=4, dom=_RK)}
    ord_st = {}
    for i in (0, 1):
        ord_st[f"cloud-n0-{i}"] = _ippr_st(
            f"cloud-n0-{i}", w_sp, 2, 2048, raylet_id=f"r0{i}", failed=True
        )
        ord_st[f"cloud-n1-{i}"] = _ippr_st(
            f"cloud-n1-{i}", w_sp, 2, 2048, 8, 8192, raylet_id=f"r1{i}", inprog=True
        )
    g6 = [_sp(_RK, {"CPU": 6}, 2, "_pg_ippr6")]
    for order in (n0 + n1, n1 + n0):
        _ok(w_c4, order, gangs=g6, ippr=(w_specs, ord_st))
    r8m = {"CPU": 8, "memory": 8192}
    sn_dn = SchedulingNode.new(
        _run_node("w", "d-down", r8m, {_RK: "rack-0"}, {"CPU": 2}), w_cfgs, True
    )
    sn_dn.ippr_status = _ippr_st(
        "cloud-d-down", w_sp, 8, 8192, 2, 2048, raylet_id="rd", inprog=True
    )
    assert not _has_domain_spare_capacity(
        [sn_dn], _spread_reqs({"CPU": 1}, 1, "_pg_down")
    )


def test_locality_gang_bundle_label_domain_pruning_and_fallback(monkeypatch):
    """Verify bundle-level locality-label pins/exclusions prune unrelated domains
    without over-pruning multi-tier fallbacks that retain an unpinned tier."""
    cfgs = {"tpu_4x4": _tpu_config(max_workers=12)}
    slices = _tpu_slice("a", "slice-a", rep="rep-a") + _tpu_slice(
        "b", "slice-b", rep="rep-b"
    )

    def _pbg(sel_fn, pinned=None):
        reqs = [
            _mk_req({"CPU": 1, "TPU": 4}, label_selectors=sel_fn(h)) for h in range(4)
        ]
        return _locality_gang(reqs, _SLICE, pinned=pinned)

    ev: List[str] = []
    orig = _GangSearch.schedule_in_domain

    def _spy(self, *a, **kw):
        ev.append(a[3] if len(a) > 3 else kw["domain_val"])
        return orig(self, *a, **kw)

    monkeypatch.setattr(_GangSearch, "schedule_in_domain", _spy)
    g_b = _pbg(lambda h: [_tpu_sel(h) + [(_SLICE, _IN, ["slice-b"])]])
    _ok(cfgs, slices, gangs=[g_b])
    assert ev == ["slice-b"]
    ev.clear()
    g_z = _pbg(lambda h: [_tpu_sel(h) + [(_SLICE, _IN, ["slice-z"])]])
    _inf(cfgs, slices, gangs=[g_z])
    assert ev == []
    ev.clear()
    g_fb = _pbg(lambda h: [_tpu_sel(h) + [(_SLICE, _IN, ["slice-z"])], _tpu_sel(h)])
    _check(cfgs, slices[:4], gangs=[g_fb], inf_g=0)
    assert "slice-a" in ev
    ev.clear()
    g_ex = _pbg(
        lambda h: [_tpu_sel(h) + [(_SLICE, _NOT_IN, ["slice-a"])]], pinned="slice-a"
    )
    _inf(cfgs, slices, gangs=[g_ex])
    assert ev == []


def test_try_schedule_gang_read_only_nodes_and_backfill_cache():
    """Verify _try_schedule_gang never mutates ScheduleContext nodes and
    ScheduleContext caches missing replica slots across init/update/restricted_to."""
    cfgs = {"tpu_4x4": _tpu_config(max_workers=8)}
    part = _tpu_slice("a", "slice-a", wids=(0, 1, 2), rep="rep-a")
    ctx = _mk_ctx(cfgs, part, max_num_nodes=8)
    assert ctx.get_missing_replica_slots_for_max() == {"tpu_4x4": 1}
    assert ctx.get_headroom() == 4

    def _snap(ns):
        return [
            (
                n.im_instance_id,
                dict(n.labels),
                {k: dict(v) for k, v in n.available_resources_for_sched.items()},
                n.status,
            )
            for n in ns
        ]

    before = _snap(ctx.peek_nodes())
    upd, inf = _try_sched_gang(ctx, _tpu_gang())
    assert not inf and _snap(ctx.peek_nodes()) == before
    _, inf2 = _try_sched_gang(ctx, _tpu_gang(pinned="slice-none"))
    assert len(inf2) == 4 and _snap(ctx.peek_nodes()) == before
    sub = ctx.restricted_to(ctx.peek_nodes()[:2], node_type_available=TPU_LAUNCH_4)
    assert sub.get_missing_replica_slots_for_max() == {"tpu_4x4": 1}
    assert sub.get_node_type_available() == TPU_LAUNCH_4 and sub.get_headroom() == 4
    ctx.update(upd)
    assert ctx.get_missing_replica_slots_for_max() == {"tpu_4x4": 1}
    assert ctx.get_headroom() == 0
    full_c = _mk_ctx(
        cfgs, part + [_tpu_host("a-3", "slice-a", 3, rep="rep-a")], max_num_nodes=8
    )
    assert (
        full_c.get_missing_replica_slots_for_max() == {} and full_c.get_headroom() == 4
    )


def test_gang_prefilters_oracle_and_host_count_safety():
    """Verify gang prefilters match unprefiltered oracle across randomized multi-slice,
    label-tier, and IPPR cases, skip fragmented slices by host count, and never dedup
    domains referenced by locality_label selectors."""
    import random
    from contextlib import ExitStack

    import ray.autoscaler.v2._gang_search as gs_mod

    rng, l_v7x = random.Random(42), {_TOPO: "2x2x2", _ACC: "TPU-V7X"}
    g_r = {"CPU": 4, "GPU": 2}
    cfgs = {
        "tpu_4x4": _tpu_config(max_workers=40),
        **_tpu_nt("tpu_2x2x2", 2, 16, head="TPU-v7x-8-head", labels=l_v7x),
        "gpu_ippr": _replica_node_type(
            "gpu_ippr", g_r, max_w=8, labels={"rack": "r-ippr"}
        ),
    }

    def _run_mode(insts, gangs, use_pf, ip_sp=None, ip_st=None):
        trials, orig_try = [0], ResourceDemandScheduler._try_schedule

        def _spy_try(*a, **kw):
            trials[0] += 1
            return orig_try(*a, **kw)

        cms = [
            patch.object(
                ResourceDemandScheduler, "_try_schedule", staticmethod(_spy_try)
            )
        ]
        if not use_pf:

            def _always_fit(*_a, **_kw):
                return True

            cms.append(
                patch.object(gs_mod, "_domain_fits_resource_totals", _always_fit)
            )
        with ExitStack() as st:
            for cm in cms:
                st.enter_context(cm)
            rep = _sched(
                cfgs, insts, gangs=gangs, ippr_specs=ip_sp, ippr_statuses=ip_st
            )
        l = {r.instance_type: r.count for r in rep.to_launch}
        return l, _tids(rep), len(rep.infeasible_gang_resource_requests), trials[0]

    many = []
    for s in range(6):
        u = {"TPU": 4} if s < 4 else None
        many += _tpu_slice(f"s{s}", f"slice-{s}", used=u, rep=f"slice-{s}")
    for p in range(4):
        many += _pending_batch("tpu_4x4", f"p{p}", 4, lid=f"lid-p{p}")
    s_v7x = [[(_TOPO, _IN, ["2x2x2"])]]
    v7x_g = _strict_pack_gang(
        _SLICE, [_mk_req({"CPU": 2, "TPU": 4}, label_selectors=s_v7x)] * 2
    )
    s_tier = [[(_TOPO, _IN, ["2x2x2"])], [(_TOPO, _IN, ["4x4"])]]
    tier_g = _strict_pack_gang(
        _SLICE, [_mk_req({"CPU": 1, "TPU": 4}, label_selectors=s_tier)] * 2
    )
    ip_g = _strict_pack_gang(
        "rack", [_mk_req({"CPU": 8, "GPU": 1}), _mk_req({"CPU": 4, "GPU": 1})]
    )
    heavy = [_G4, _tpu_gang((0, 1)), _tpu_gang((2, 3)), v7x_g]
    opt, orc = _run_mode(many, heavy, True), _run_mode(many, heavy, False)
    assert opt[:3] == orc[:3] and opt[3] < orc[3]
    ip_sp = _ippr_spec(4.0, 16.0)
    ip_specs = IPPRSpecs(groups={"gpu_ippr": ip_sp})
    pool = [_G4, _tpu_gang((0, 1)), _tpu_gang((2, 3)), tier_g, v7x_g, ip_g]
    for t in range(40):
        insts, ip_st = [], {}
        for s in range(rng.randint(0, 4)):
            for w in range(4):
                ut, uc = (4 if rng.random() < 0.4 else 0), rng.choice([0, 2, 4])
                u = {"TPU": ut, "CPU": uc} if (ut or uc) else None
                insts.append(
                    _tpu_host(f"t{t}-s{s}-{w}", f"slice-{s}", w, u, rep=f"slice-{s}")
                )
        for p in range(rng.randint(0, 3)):
            insts += _pending_batch("tpu_4x4", f"t{t}-p{p}", 4, lid=f"lid-{t}-{p}")
        if rng.random() < 0.5:
            gid = f"t{t}-g0"
            insts.append(
                _run_node("gpu_ippr", gid, g_r, {"rack": "r-ippr"}, {"CPU": 2})
            )
            ip_st[f"cloud-{gid}"] = _ippr_st(f"cloud-{gid}", ip_sp, 4.0)
        gs = [rng.choice(pool) for _ in range(rng.randint(1, 5))]
        r1 = _run_mode(insts, gs, True, ip_specs, ip_st)[:3]
        assert r1 == _run_mode(insts, gs, False, ip_specs, ip_st)[:3]
    r16, frag = {"CPU": 16, "TPU": 4}, []
    for s in range(8):
        frag += _slice_hosts("tpu", f"s{s}", f"slice-{s}", (0, 1, 2), r16)
        frag += _slice_hosts("tpu", f"s{s}", f"slice-{s}", (3,), r16, used={"CPU": 16})
    orig_try, calls = ResourceDemandScheduler._try_schedule, [0]

    def _spy_cnt(ctx, reqs, *a, **kw):
        calls[0] += bool(reqs)
        return orig_try(ctx, reqs, *a, **kw)

    c32 = {"tpu": _tpu_config("tpu", workers_per_replica=4, max_workers=32)}
    with patch.object(ResourceDemandScheduler, "_try_schedule", staticmethod(_spy_cnt)):
        _inf(c32, frag, gangs=[_sp(_SLICE, {"CPU": 10}, 4, "_pg_f4")])
    assert calls[0] == 0
    sel_c = {"w": _replica_node_type("w", _C4, max_w=2, rt_keys=(_SLICE, "tier"))}
    w2 = [
        _run_node(
            "w", f"w{i}", _C4, {_SLICE: f"slice-{i}", "tier": "ok"}, idle_ms=60_000
        )
        for i in (0, 1)
    ]
    s_ni = [[(_SLICE, _NOT_IN, ["slice-0"])]]
    s_fb2 = [[(_SLICE, _IN, ["slice-1"])], [("tier", _IN, ["ok"])]]
    for sel in (s_ni, s_fb2):
        g = _strict_pack_gang(_SLICE, [_mk_req({"CPU": 2}, label_selectors=sel)])
        _check(sel_c, w2, gangs=[g], idle_s=10.0, inf_g=0, term=["w0"])


def test_single_host_pinned_domain_idle_protection():
    """Single-host idle workers inside a pinned runtime domain stay protected while
    siblings are busy or warm, and scale down once all domain workers expire."""
    cfgs = {"gpu-sh": _replica_node_type("gpu-sh", _G4R, max_w=6, rt_keys=(_CK,))}
    pin2 = [_sp(_CK, _CG4, 2, "_pg_sh_pin", "c0")]
    pin3 = [_sp(_CK, _CG4, 3, "_pg_sh_pin3", "c0")]

    def _g(iid, dom, used=None, idle=60_000):
        return _run_node("gpu-sh", iid, _G4R, {_CK: dom}, used=used, idle_ms=idle)

    xs1 = [_g("g0", "c0", {"GPU": 4}, 0), _g("g1", "c0"), _g("g2", "c1")]
    _check(cfgs, xs1, gangs=pin2, idle_s=10.0, term=["g2"])
    _check(
        cfgs,
        [_g("g0", "c0", idle=2_000), _g("g1", "c0")],
        gangs=pin2,
        idle_s=10.0,
        term=[],
    )
    _check(
        cfgs,
        [_g("g0", "c0"), _g("g1", "c0")],
        gangs=pin3,
        idle_s=10.0,
        term=["g0", "g1"],
    )
    excl = {
        "tpu-sh": _replica_node_type(
            "tpu-sh", _T8, size=1, max_w=6, dom=_SLICE, rt_keys=(_SLICE, _RK)
        )
    }

    def _t(iid, sl, r, used=None, idle=60_000):
        return _run_node(
            "tpu-sh", iid, _T8, {_SLICE: sl, _RK: r}, used=used, idle_ms=idle
        )

    t0 = _t("t0", "s0", "rack-0", {"TPU": 4}, 0)
    g_rk = [_sp(_RK, _T4, 2, "_pg_rack_pin", "rack-0")]
    xs_r = [t0, _t("t1", "s1", "rack-0"), _t("t2", "s2", "rack-1")]
    _check(excl, xs_r, gangs=g_rk, idle_s=10.0, term=["t2"])
    g_sl = [_sp(_SLICE, _T4, 2, "_pg_slice_pin", "s0")]
    _check(excl, [t0, _t("t1", "s1", "rack-0")], gangs=g_sl, idle_s=10.0, term=["t1"])
    _check(excl, [t0, _t("t1", "s0", "rack-0")], gangs=g_sl, idle_s=10.0, term=[])


def test_schedule_in_domain_joint_fallback_tier_retry():
    """Joint domain_nodes + siblings retry recovers gang placement when an earlier
    fallback-tier bundle consumed a restricted zone node needed by a stricter bundle."""
    cfgs = {
        "gpu-large": _replica_node_type(
            "gpu-large", _G4R, max_w=2, rt_keys=(_CK, "zone"), prio=0
        ),
        "gpu-small": _replica_node_type(
            "gpu-small", _CG4, max_w=2, rt_keys=(_CK, "zone"), prio=10
        ),
    }
    sib0 = _pending_node("gpu-small", "sib0", Instance.ALLOCATED)
    b1 = _mk_req(
        _CG4, label_selectors=[[("zone", _IN, ["zone-a"]), ("extra", _IN, ["x"])], []]
    )
    b2 = _mk_req(_G4R, label_selectors=[[("zone", _IN, ["zone-a"])]])
    gang = _locality_gang([b1, b2], _CK)
    n_a = _run_node("gpu-large", "n0", _G4R, {_CK: "c0", "zone": "zone-a"})
    n_b = _run_node("gpu-large", "n0", _G4R, {_CK: "c0", "zone": "zone-b"})
    _ok(cfgs, [n_a, sib0], gangs=[gang])
    _inf(cfgs, [n_b, sib0], gangs=[gang])


def test_multihost_domain_group_propagates_orthogonal_runtime_labels():
    """Multi-host groups with non-null domain_label_key propagate uniform orthogonal
    runtime_label_keys onto booting siblings, skipping conflicting or partial labels."""
    cfgs = _tpu_nt("accel", 2, 8, res=_T4, rt_keys=(_RK, _SLICE))
    l0 = {_SLICE: "d0", _RK: "rack-0", _WID: "0"}
    l1a = {_SLICE: "d1", _RK: "rack-1", _WID: "0"}
    l1b = {_SLICE: "d1", _RK: "rack-1", _WID: "1"}
    insts = [
        _run_node("accel", "w0", _T4, l0, {"TPU": 4}, rep="rep-1"),
        _pending_node("accel", "w1", Instance.ALLOCATED, rep="rep-1"),
        _run_node("accel", "w2", _T4, l1a, rep="rep-2"),
        _run_node("accel", "w3", _T4, l1b, {"TPU": 4}, rep="rep-2"),
    ]
    _inf(cfgs, insts, gangs=[_sp(_RK, _T4, 2, "_pg_r1", "rack-1")])
    _ok(cfgs, insts, gangs=[_sp(_RK, _T4, 1, "_pg_r0", "rack-0")])
    plain_r0 = _resource_request(_T4, sel=[[(_RK, _IN, ["rack-0"])]])
    _check(cfgs, insts, reqs=[plain_r0], launch={}, term=[], inf_r=0)
    cfgs4 = {
        "accel": _replica_node_type(
            "accel", _T4, size=4, max_w=4, dom=_SLICE, rt_keys=(_RK, _SLICE)
        )
    }
    for c1_lbls, rep in (
        ({_SLICE: "d0", _RK: "rack-1"}, "rep-c"),
        ({_SLICE: "d0"}, "rep-m"),
    ):
        c0 = _run_node(
            "accel", "c0", _T4, {_SLICE: "d0", _RK: "rack-0"}, {"TPU": 4}, rep=rep
        )
        c1 = _run_node("accel", "c1", _T4, c1_lbls, {"TPU": 4}, rep=rep)
        _check(
            cfgs4,
            [c0, c1, *_pending_batch("accel", "c", 2, rep=rep)],
            reqs=[plain_r0],
            inf_r=1,
        )


def test_flat_unattributed_nodes_active_pinned_domain_protection():
    """Unattributed multi-worker nodes in flat honor active_pinned_domains while a
    sibling keeps the domain alive, and scale down cleanly once fully idle."""
    cfgs = {
        "sh": _replica_node_type("sh", _C4, max_w=1, labels={_RK: "rack-0"}),
        "mw": _replica_node_type(
            "mw", _C4, size=2, max_w=2, dom=_SLICE, labels={_RK: "rack-0"}
        ),
    }
    g4 = _sp(_RK, _C4, 4, "_pg_flat_pin", "rack-0")
    sh_b = _run_node("sh", "sh0", _C4, {_RK: "rack-0"}, _C4)
    sh_i = _run_node("sh", "sh0", _C4, {_RK: "rack-0"}, idle_ms=60_000)
    mw = [
        _run_node("mw", f"mw{i}", _C4, {_RK: "rack-0"}, idle_ms=60_000) for i in (0, 1)
    ]
    _check(cfgs, [sh_b, *mw], gangs=[g4], idle_s=10.0, term=[], inf_g=1)
    _check(cfgs, [sh_i, *mw], gangs=[g4], idle_s=10.0, term=["mw0", "mw1", "sh0"])
    _check(cfgs, [sh_i, mw[0]], gangs=[g4], idle_s=10.0, term=["mw0", "sh0"], inf_g=1)


def test_pinned_domain_pending_idle_symmetry_and_multihost_scaleup():
    """All-idle pinned domains with expired pending + running nodes scale down cleanly,
    while active multi-worker TO_LAUNCH and QUEUED replicas protect co-located idle nodes."""
    cfgs = {
        "sh": _replica_node_type("sh", _C4, max_w=2, labels={_RK: "rack-0"}),
        "mw": _replica_node_type(
            "mw", _CG4, size=2, max_w=2, dom=_SLICE, labels={_RK: "rack-0"}
        ),
    }
    g_inf = _sp(_RK, _C4, 5, "_pg_inf5", "rack-0")
    g_gpu = _sp(_RK, _CG4, 2, "_pg_gpu2", "rack-0")
    sh_al = _pending_node("sh", "sh0", Instance.ALLOCATED)
    sh_id = _run_node("sh", "sh0", _C4, {_RK: "rack-0"}, idle_ms=60_000)
    rk0 = {_RK: "rack-0"}
    mw_id = _slice_hosts("mw", "mw", "s0", (0, 1), _CG4, idle=60_000, extra=rk0)
    mw_bu = _slice_hosts("mw", "mw", "s0", (0, 1), _CG4, used={"GPU": 4}, extra=rk0)
    r1, r2, _ = _two_tick(cfgs, [sh_al, *mw_id], gangs=[g_inf])
    assert not r1.to_terminate and _tids(r2) == ["mw-0", "mw-1", "sh0"]
    sh_fr = _pending_node("sh", "sh_fresh", Instance.ALLOCATED)
    rb1, rb2, s_busy = _two_tick(
        cfgs, [sh_al, *mw_bu], [sh_al, sh_fr, *mw_bu], gangs=[g_inf]
    )
    assert not rb1.to_terminate and not rb2.to_terminate
    assert "sh" not in s_busy._pending_unneeded_since_s
    _check(cfgs, [sh_id], gangs=[g_gpu, g_inf], idle_s=10.0, launch={"mw": 2}, term=[])
    mw_q = _pending_batch("mw", "q", 2, Instance.QUEUED)
    _check(cfgs, [sh_id, *mw_q], gangs=[g_gpu, g_inf], idle_s=10.0, launch={}, term=[])
    rq1, rq2, _ = _two_tick(cfgs, [sh_id, *mw_q], gangs=[g_inf])
    assert not rq1.to_terminate and _tids(rq2) == ["q-0", "q-1", "sh0"]


def test_exclusive_boot_batch_rejects_oversized_gang():
    """On an exclusive 2-host group, 1 unlabeled running + 3 installing nodes on a
    shared launch ID split into two 2-host synthetic slices and reject a 3-host gang."""
    insts = [_run_node("tpu2", "u0", _T4, {}, lid="lid-shared")] + _pending_batch(
        "tpu2", "p", 3, Instance.RAY_INSTALLING, lid="lid-shared"
    )
    _inf(_tpu_nt("tpu2", 2, 4, res=_T4), insts, gangs=[_sp(_SLICE, _T4, 3, "_pg_ex3")])


def test_gang_search_schedule_in_domain_prefers_running_on_label_score_tie():
    """In a mixed dynamic domain (1 running + 1 booting sibling), prefer the running
    sibling on equal fallback label score even when the booting sibling scores higher
    on resource utilization, while still picking the booting sibling when it achieves
    a strictly higher label score."""
    cfgs = _tpu_nt("tpu", sz=2, mx=4, res={"CPU": 8, "TPU": 4}, head="TPU-head")
    # Worker 0 is running (3 resource types including TPU-head -> lower avg_util for
    # CPU-only demand); worker 1 is booting ALLOCATED (2 resource types -> higher
    # avg_util in try_schedule_fn(domain_nodes)).
    run_w0 = _run_node(
        "tpu",
        "r-0",
        {"CPU": 8, "TPU": 4, "TPU-head": 1},
        {_SLICE: "slice-0", _WID: "0"},
        rep="prov-0",
    )
    boot_w1 = _pending_node("tpu", "b-1", Instance.ALLOCATED, rep="prov-0")
    need_full_w1 = [_resource_request({"CPU": 8}, 1, sel=[[(_WID, _IN, ["1"])]])]

    # Equal fallback score (ls_dom == ls_run == 0.0 < max_ls == 1.0): line
    # `ls_dom <= run_fit[1] + _LABEL_SCORE_TOL` keeps the gang on running r-0,
    # leaving booting b-1 with all 8 CPUs free for `need_full_w1` (no extra launch).
    tie_gang = _strict_pack_gang(
        _SLICE,
        [_mk_req({"CPU": 2}, label_selectors=[[(_WID, _IN, ["9"])], []])],
    )
    _check(
        cfgs,
        [run_w0, boot_w1],
        gangs=[tie_gang],
        reqs=need_full_w1,
        launch={},
        term=[],
        inf_g=0,
        inf_r=0,
    )

    # Negative counter-case: booting b-1 matches primary selector (wid=1, ls_dom=1.0
    # > ls_run=0.0), so the gang places on b-1 and `need_full_w1` launches a new slice.
    prefer_boot_gang = _strict_pack_gang(
        _SLICE,
        [_mk_req({"CPU": 2}, label_selectors=[[(_WID, _IN, ["1"])], []])],
    )
    _check(
        cfgs,
        [run_w0, boot_w1],
        gangs=[prefer_boot_gang],
        reqs=need_full_w1,
        launch={"tpu": 2},
        term=[],
        inf_g=0,
        inf_r=0,
    )


def test_gang_pending_sibling_selection_deterministic_across_equal_rank_types():
    """Equal-rank unlabeled pending node types must preserve config order when
    collected as gang siblings regardless of `PYTHONHASHSEED`."""
    cfgs = {
        name: _replica_node_type(name, _G4R, max_w=4, rt_keys=(_CK,))
        for name in ("gpu-x", "gpu-a", "gpu-b", "gpu-c", "gpu-d")
    }
    insts = [
        _run_node("gpu-x", "run-x", _G4R, {_CK: "c0"}, used={"CPU": 4, "GPU": 0}),
        _pending_node("gpu-a", "pend-a", Instance.ALLOCATED),
        _pending_node("gpu-b", "pend-b", Instance.ALLOCATED),
        _pending_node("gpu-c", "pend-c", Instance.ALLOCATED),
        _pending_node("gpu-d", "pend-d", Instance.ALLOCATED),
    ]
    gang = _sp(_CK, _CG4, 2, "_pg_det_sib")
    ctx = _mk_ctx(cfgs, insts, gangs=[gang])
    nodes, infeasible = _try_sched_gang(ctx, gang)
    assert not infeasible
    used_pending = [
        n.im_instance_id
        for n in nodes
        if n.get_sched_requests(ResourceRequestSource.PENDING_DEMAND)
        and not n.is_running
    ]
    assert used_pending == ["pend-a"]


def test_locality_gang_pinned_contradictory_staggered_and_anti_affinity_dedup():
    """Pinned rescheduling, impossible/contradictory pins, staggered subslice/cross-gang
    tiers, NOT_IN domain exclusion, and active anti-affinity deduplication."""
    # 1. Pinned rescheduling keeps idle siblings alive while a replacement worker boots,
    # and lets an all-idle degraded slice with no active or booting peer scale down.
    sibs = _tpu_slice("r0", "rep-0", wids=(1, 2, 3), idle_ms=90_000, rep="rep-0")
    rw0 = _tpu_gang((0,), pinned="rep-0")
    _check(
        TPU_CONFIGS,
        sibs + [_pending_tpu("p0", Instance.ALLOCATED, rep="rep-0")],
        gangs=[rw0],
        idle_s=60.0,
        term=[],
    )
    _check(
        TPU_CONFIGS,
        sibs,
        gangs=[rw0],
        idle_s=60.0,
        term=["r0-1", "r0-2", "r0-3"],
        inf_g=1,
    )
    xs = (
        [_pending_tpu(f"q{i}", Instance.QUEUED) for i in range(4)]
        + sibs
        + [_pending_tpu("p0", rep="rep-0")]
    )
    _ok(
        TPU_CONFIGS,
        xs,
        gangs=[rw0, _tpu_gang((0, 1))],
        idle_s=60.0,
        pending_idle_s=30.0,
        unneeded=2,
    )

    # 2. Impossible pins cannot protect an idle slice; contradictory pins yield empty.
    sf = _tpu_slice("sf", "s-full", idle_ms=90_000)
    sf_ids = [f"sf-{w}" for w in range(4)]
    imp2 = GangResourceRequest(
        requests=[_mk_req({"TPU": 999}, label_selectors=[[(_SLICE, _IN, ["s-full"])]])]
    )
    for imp in (_locality_gang([_mk_req({"TPU": 999})], pinned="s-full"), imp2):
        _check(TPU_CONFIGS, sf, gangs=[imp], idle_s=60.0, inf_g=1, term=sf_ids)
    r_sx = _mk_req({"TPU": 4}, label_selectors=[[(_SLICE, _IN, ["s-x"])]])
    assert _pinned_locality_domains([_locality_gang([r_sx], not_in=["s-x"])]) == {}

    # 3. Staggered subslices and cross-gang priority tiers.
    u_map = ((0, (0, 1, 2)), (1, (1, 2)), (2, (1, 2, 3)))
    stag = []
    for s, ws in u_map:
        for w in ws:
            u = {"TPU": 4} if (s, w) not in ((0, 2), (2, 3)) else None
            stag.append(
                _tpu_host(
                    f"s{s}-{w}", f"slice-{s}", w, u, head=w == 0, rep=f"slice-{s}"
                )
            )
    stag += [_pending_tpu("p0", rep="slice-0"), _pending_tpu("p1", rep="slice-1")]
    stag += [_pending_tpu("p2", rep="slice-1"), _pending_tpu("p3", rep="slice-2")]
    g3, c12 = [_tpu_gang((None, None))] * 3, {"tpu_4x4": _tpu_config(max_workers=12)}
    assert _schedule_gangs(c12, g3, stag) == ({}, 0)
    assert _schedule_gangs(TPU_CONFIGS, g3, stag) == ({}, 0)
    w01 = [
        _tpu_host(f"s{s}-{w}", f"slice-{s}", w, {"TPU": 4}, head=w == 0)
        for s in (0, 1)
        for w in (0, 1)
    ]
    assert _schedule_gangs(
        TPU_CONFIGS, [_tpu_gang((0, 1))], w01 + PENDING_TPU_SLICE
    ) == (
        {},
        0,
    )
    sels = [
        [(_WID, _NOT_IN, ["0"])],
        [("zone", _IN, ["none"])],
        [(_ACC, _IN, ["TPU-V6E"])],
    ]
    sp_ni = GangResourceRequest(
        requests=[_mk_req({"TPU": 1}, [(_ANTI, "g1", "1")], sels)] * 5
    )
    lc_sel = [[(_WID, _IN, ["0"]), ("zone", _IN, [z])] for z in ("ca", "tx")]
    lc = _locality_gang([_mk_req({"TPU": 2}, label_selectors=lc_sel)])
    l_ca, l_tx = {**TPU_LABELS, "zone": "ca"}, {**TPU_LABELS, "zone": "tx"}
    tx_ca = {
        "ca": _tpu_config("ca", max_workers=8, labels=l_ca, priority=10),
        "tx": _tpu_config("tx", labels=l_tx),
    }
    p_txca = [_pending_node(nt, f"{nt}-{i}") for nt in ("tx", "ca") for i in range(4)]
    ctx = _mk_ctx(tx_ca, p_txca, [sp_ni, lc])
    assert not ResourceDemandScheduler._sched_gang_resource_requests(ctx, [sp_ni, lc])
    got = [
        n.node_type
        for n in ctx.get_nodes()
        if any(
            r.resources_bundle.get("TPU") == 2
            for r in n.get_sched_requests(ResourceRequestSource.PENDING_DEMAND)
        )
    ]
    assert got == ["ca"]

    # 4. NOT_IN domain exclusion avoids s-idle and pinned s-A preserves head bijection.
    hcfg = {"tpu_4x4": _tpu_config(resources=_HEAD_RES)}
    s3 = _tpu_slice("si", "s-idle", wids=(1, 2, 3))
    s3 += _tpu_slice("sb", "s-busy", wids=(0, 1, 3), used={"TPU": 4}, head0=True)
    s3 += [_pending_tpu(f"a{i}") for i in range(5)] + [
        _pending_tpu(f"q{i}", Instance.QUEUED) for i in range(4)
    ]
    nodes, inf = _try_sched_gang(_mk_ctx(hcfg, s3), _tpu_gang(not_in=["s-idle"]))
    assert (
        not inf and _sched_vals(nodes, "im_instance_status") == [Instance.ALLOCATED] * 4
    )
    bs = [_T4] + [{"CPU": 2, "TPU": 4}] * 3
    sa_g = _make_locality_gang_request(bs, {_POD: "v6e-16"}, _SLICE, "s-A")
    sa_i = [_tpu_host("sa-0", "s-A", 0, {"CPU": 2}, head=True, rep="s-A")]
    sa_i += _tpu_slice("sa", "s-A", wids=(1, 2), rep="s-A")
    sa_i += _tpu_slice("sb", "s-B", wids=(1, 2, 3), rep="s-B")
    sa_i += [
        _pending_tpu("pi", Instance.RAY_INSTALLING, rep="s-A"),
        _pending_tpu("pr", Instance.REQUESTED, rep="s-B"),
    ]
    gs_sa = [GangResourceRequest(requests=[_mk_req({"TPU": 4})]), sa_g]
    rep = _check(
        hcfg,
        sa_i,
        gangs=gs_sa,
        reqs=[_resource_request({_H16: 1}, 2)],
        inf_g=0,
        inf_r=0,
    )
    assert rep.cluster_resources[_H16] == 2.0

    # 5. Active anti-affinity dedup prevents two locality gangs from stacking on a tagged slice.
    l_tg = {_SLICE: "s-tg", _WID: "0", "_pg_resched1": ""}
    tagged = [_run_node("tpu", "tg-0", _T8, l_tg, rep="R_tg")]
    tagged += _slice_hosts("tpu", "tg", "s-tg", (1, 2, 3), rep="R_tg")
    gs_aa = [_sp(_SLICE, {"TPU": 4}, 4, k) for k in ("_pg_resched1", "_pg_resched2")]
    _check(_tpu_nt("tpu", 4, 4), tagged, gangs=gs_aa, launch={}, term=[], inf_g=1)


def test_locality_gang_deduplicates_dual_alive_raylet_restart_rows():
    """Dual-ALIVE raylet restart rows sharing a cloud_instance_id on multi-worker
    pods must not inflate dynamic or static locality domain capacity, and busy
    rows must be preferred conservatively over idle duplicate rows."""
    # 1. Dynamic TPU slice (4 pods + 1 dual-ALIVE dup = 5 rows): 5-bundle gang
    # must stay infeasible; 4-bundle gang fits on 4 distinct pods with 0 launches.
    tpu_cfgs = {"tpu_4x4": _tpu_config(max_workers=8)}
    slice4 = [
        _run_node(
            "tpu_4x4",
            f"s0-{w}",
            _T4,
            {**TPU_LABELS, _SLICE: "slice-0", _WID: str(w)},
            rep="rep-0",
            cid=f"pod-{w}",
        )
        for w in range(4)
    ]
    dup_free = _run_node(
        "tpu_4x4",
        "s0-0-dup",
        _T4,
        {**TPU_LABELS, _SLICE: "slice-0", _WID: "0"},
        rep="rep-0",
        cid="pod-0",
    )
    g5_pin = _sp(_SLICE, {"TPU": 4}, 5, pin="slice-0")
    _check(tpu_cfgs, slice4 + [dup_free], gangs=[g5_pin], launch={}, term=[], inf_g=1)

    g4_pin = _sp(_SLICE, {"TPU": 4}, 4, pin="slice-0")
    ctx4 = _mk_ctx(tpu_cfgs, slice4 + [dup_free], [g4_pin])
    upd4, inf4 = _try_sched_gang(ctx4, g4_pin)
    assert not inf4 and len(upd4) == 5
    sched_cids = [
        n.cloud_instance_id
        for n in upd4
        if n.get_sched_requests(ResourceRequestSource.PENDING_DEMAND)
    ]
    assert len(sched_cids) == 4 and len(set(sched_cids)) == 4

    # 2. Conservative tie-break: when pod-0 has both a free and a busy RAY_RUNNING
    # row, the busy row wins so a 4-bundle gang cannot double-book pod-0.
    dup_busy = _run_node(
        "tpu_4x4",
        "s0-0-busy",
        _T4,
        {**TPU_LABELS, _SLICE: "slice-0", _WID: "0"},
        used={"TPU": 4, "CPU": 4},
        rep="rep-0",
        cid="pod-0",
    )
    _check(
        {"tpu_4x4": _tpu_config(max_workers=4)},
        slice4 + [dup_busy],
        gangs=[g4_pin],
        launch={},
        term=[],
        inf_g=1,
    )

    # 3. Static-domain multi-worker slice (4 pods + 1 dup = 5 rows): 5-bundle gang
    # must stay infeasible; 4-bundle gang fits on 4 distinct pods and preserves the
    # skipped duplicate row untouched.
    static_cfgs = {
        "gpu_s": _replica_node_type(
            "gpu_s", _G4R, size=4, max_w=4, labels={_CK: "clique-0"}
        )
    }
    gpu4 = [
        _run_node(
            "gpu_s", f"g-{w}", _G4R, {_CK: "clique-0"}, rep="rep-g", cid=f"gpod-{w}"
        )
        for w in range(4)
    ]
    gpu_dup = _run_node(
        "gpu_s", "g-0-dup", _G4R, {_CK: "clique-0"}, rep="rep-g", cid="gpod-0"
    )
    _check(
        static_cfgs,
        gpu4 + [gpu_dup],
        gangs=[_sp(_CK, {"GPU": 4}, 5)],
        launch={},
        term=[],
        inf_g=1,
    )
    ctx_s = _mk_ctx(static_cfgs, gpu4 + [gpu_dup], [_sp(_CK, {"GPU": 4}, 4)])
    upd_s, inf_s = _try_sched_gang(ctx_s, _sp(_CK, {"GPU": 4}, 4))
    assert not inf_s and len(upd_s) == 5
    s_cids = [
        n.cloud_instance_id
        for n in upd_s
        if n.get_sched_requests(ResourceRequestSource.PENDING_DEMAND)
    ]
    assert len(s_cids) == 4 and len(set(s_cids)) == 4


def test_static_domain_gang_excludes_leaving_and_live_pod_not_shadowed_by_stop_requested():
    """Static-domain locality gangs must exclude RAY_STOP_REQUESTED nodes, and a
    RAY_STOP_REQUESTED row sharing cloud_instance_id with a live RAY_RUNNING row
    must neither shadow the live pod nor inflate domain capacity."""
    # 1. Single-host static domain: RAY_STOP_REQUESTED node is never scheduled onto.
    sh_cfgs = {
        "gpu_sh": _replica_node_type("gpu_sh", _G4R, max_w=1, labels={_CK: "c0"})
    }
    sr_sh = _status_row("gpu_sh", "sh-sr", Instance.RAY_STOP_REQUESTED, cid="sh-pod-0")
    _check(
        sh_cfgs, [sr_sh], gangs=[_sp(_CK, {"GPU": 4}, 1)], launch={}, term=[], inf_g=1
    )

    # 2. Multi-worker static domain: RAY_STOP_REQUESTED placed BEFORE live RAY_RUNNING
    # on pod-0 must not shadow pod-0 (2-bundle fits) nor act as a 3rd pod (3-bundle fails).
    mw_cfgs = {
        "gpu_mw": _replica_node_type(
            "gpu_mw", _G4R, size=2, max_w=2, labels={_CK: "c0"}
        )
    }
    sr_mw = _status_row(
        "gpu_mw", "mw-0-sr", Instance.RAY_STOP_REQUESTED, cid="mw-pod-0"
    )
    live_mw = [
        _run_node("gpu_mw", f"mw-{w}", _G4R, {_CK: "c0"}, cid=f"mw-pod-{w}")
        for w in range(2)
    ]
    _check(
        mw_cfgs,
        [sr_mw, *live_mw],
        gangs=[_sp(_CK, {"GPU": 4}, 2)],
        launch={},
        term=[],
        inf_g=0,
    )
    _check(
        mw_cfgs,
        [sr_mw, *live_mw],
        gangs=[_sp(_CK, {"GPU": 4}, 3)],
        launch={},
        term=[],
        inf_g=1,
    )


def test_pinned_domain_idle_protection_deduplicates_dual_alive_slots():
    """Dual-ALIVE rows sharing one cloud_instance_id must not self-protect each
    other as distinct active peers in a pinned domain, while a distinct active
    peer pod protects expired siblings."""
    cfgs = {"gpu-sh": _replica_node_type("gpu-sh", _G4R, max_w=4, rt_keys=(_CK,))}
    g_inf = _sp(_CK, _G4R, 4, pin="c0")
    # Same cloud_instance_id ("pod-0"): one active row + one expired row must
    # share one unit key and NOT self-protect the expired row.
    pod0_active = _run_node(
        "gpu-sh", "g0-new", _G4R, {_CK: "c0"}, used={"GPU": 4}, cid="pod-0"
    )
    pod0_expired = _run_node(
        "gpu-sh", "g0-old", _G4R, {_CK: "c0"}, idle_ms=60_000, cid="pod-0"
    )
    _check(
        cfgs,
        [pod0_active, pod0_expired],
        gangs=[g_inf],
        idle_s=10.0,
        term=["g0-old"],
        inf_g=1,
    )
    # Distinct cloud_instance_id ("pod-1") active peer protects expired "pod-0".
    pod1_active = _run_node(
        "gpu-sh", "g1-act", _G4R, {_CK: "c0"}, used={"GPU": 4}, cid="pod-1"
    )
    _check(
        cfgs, [pod1_active, pod0_expired], gangs=[g_inf], idle_s=10.0, term=[], inf_g=1
    )


@pytest.mark.parametrize("with_siblings", [False, True])
def test_schedule_in_domain_preserves_run_fit_fallback(with_siblings):
    """When running nodes alone satisfy the gang (run_fit with sub-maximal score)
    and retrying across full domain fails greedily (with or without pending
    siblings that yield no label-score gain), schedule_in_domain must fall back
    to run_fit without consuming pending siblings."""
    cfgs = {"gpu": _replica_node_type("gpu", _G4R, max_w=4, rt_keys=(_CK, "tier"))}
    insts = [
        _run_node("gpu", "r0", _G4R, {_CK: "c0", "tier": "fallback"}),
        _pending_node("gpu", "p0", Instance.ALLOCATED, cid="pod-p0"),
    ]
    if with_siblings:
        insts.append(_pending_node("gpu", "sib0", Instance.ALLOCATED, cid="pod-sib0"))
    ctx = _mk_ctx(cfgs, insts)
    nodes = ctx.peek_nodes()
    nodes[1].labels[_CK] = "c0"
    nodes[1].labels["tier"] = "preferred"

    # Multi-selector request: tier="preferred" (score 1.0) > tier="fallback" (score 0.5).
    req = _mk_req(
        {"GPU": 4},
        label_selectors=[
            [("tier", _IN, ["preferred"])],
            [("tier", _IN, ["fallback"])],
        ],
    )
    calls = []

    def _non_monotonic_try_schedule(sub_ctx, reqs, source):
        sub_nodes = sub_ctx.get_nodes()
        calls.append(len(sub_nodes))
        if len(sub_nodes) == 2:
            # Fail on domain_nodes ([r0, p0]) to trigger fallback / sibling retry.
            return sub_nodes, list(reqs)
        if len(sub_nodes) == 3:
            # Succeed on sib0 with fallback tier (no label score gain over run_fit).
            out = copy.deepcopy(sub_nodes)
            out[2].labels["tier"] = "fallback"
            out[2].try_schedule(reqs, source)
            return out, []
        return ResourceDemandScheduler._try_schedule(sub_ctx, reqs, source)

    sibs = [nodes[2]] if with_siblings else []
    search = _GangSearch(
        gang_ctx=ctx,
        all_nodes=nodes,
        skipped_static_nodes=[],
        requests=[req],
        locality_label=_CK,
        max_bundles_per_node=1,
        max_label_score=1.0,
        domains={"c0": nodes[:2]},
        static_domains=set(),
        exclusive_domain_type_set=set(),
        unlabeled_candidate_types=["gpu"] if with_siblings else [],
        unlabeled_pending_by_type={"gpu": sibs} if with_siblings else {},
        node_type_available=ctx.get_node_type_available(),
        node_type_configs=cfgs,
        availabilities={},
        recoverable={},
        headroom=ctx.get_headroom(),
        try_schedule_fn=_non_monotonic_try_schedule,
        worker_node_types=["gpu"],
    )
    res = search.schedule_in_domain(nodes[:2], nodes[:2], sibs, "c0", prior_score=0.0)
    assert calls == ([1, 2, 3] if with_siblings else [1, 2])
    assert res is not None
    sched_nodes, replaced = res
    assert len(replaced) == 2
    assert any(
        n.im_instance_id == "r0"
        and n.get_sched_requests(ResourceRequestSource.PENDING_DEMAND)
        for n in sched_nodes
    )


def test_unlabeled_pending_excludes_head_and_pinned_draining_cap_shrink_protection():
    """Unlabeled pending HEAD nodes must not be pulled into locality gang sibling
    pools, and pinned draining slices stay protected behind unpinned booting slices
    on per-type max_worker shrink."""
    # 1. Unlabeled ALLOCATED HEAD node with GPU resources is excluded from unlabeled pools
    # even when declaring_types is empty (legacy non-KubeRay config).
    cfgs = {
        "head": _replica_node_type("head", _G4R, max_w=0, rt_keys=()),
        "gpu": _replica_node_type("gpu", _G4R, max_w=2, rt_keys=()),
    }
    head_alloc = AutoscalerInstance(
        im_instance=Instance(
            instance_id="head-alloc",
            instance_type="head",
            status=Instance.ALLOCATED,
            node_kind=NodeKind.HEAD,
            cloud_instance_id="cloud-head-alloc",
        ),
        cloud_instance_id="cloud-head-alloc",
    )
    gpu_run = _run_node("gpu", "g0", _G4R, {_CK: "c0"})
    g2 = _sp(_CK, {"GPU": 4}, 2, pin="c0")
    _check(cfgs, [head_alloc, gpu_run], gangs=[g2], launch={}, term=[], inf_g=1)

    # 2. Cap shrink: pinned draining slice stays in Tier 1 ahead of healthy booting slice.
    tpu_cfgs = {"tpu": _tpu_config("tpu", max_workers=4)}
    drain_sr = [
        _status_row(
            "tpu",
            f"sr-{w}",
            Instance.RAY_STOP_REQUESTED if w == 0 else Instance.ALLOCATED,
            rep="slice-sr",
            lid="lid-sr",
        )
        for w in range(4)
    ]
    drain_sr[1] = _run_node(
        "tpu",
        "sr-1",
        _T4,
        {**TPU_LABELS, _SLICE: "slice-sr", _WID: "1"},
        rep="slice-sr",
        lid="lid-sr",
    )
    al4 = [
        _pending_node("tpu", f"al-{w}", Instance.ALLOCATED, lid="lid-al")
        for w in range(4)
    ]
    _check(
        tpu_cfgs,
        drain_sr + al4,
        gangs=[_sp(_SLICE, _T4, 4, pin="slice-sr")],
        launch={},
        term=[f"sr-{w}" for w in range(4)],
        cause=TerminationRequest.Cause.MAX_NUM_NODE_PER_TYPE,
        inf_g=1,
    )


def test_pinned_draining_replica_does_not_evict_healthy_or_busy_pods_at_cap():
    """A pinned draining replica finishes draining in Tier 1 while healthy
    ALLOCATED and busy RAY_RUNNING pods survive cap enforcement."""
    tpu_cfgs = {"tpu": _tpu_config("tpu", max_workers=8)}

    # Pinned draining 4-host replica with 2 present pods (missing_slots = 2):
    # 1 RAY_STOP_REQUESTED + 1 live RAY_RUNNING sibling -> under max_nodes=6,
    # base_real = 2 + 4 = 6 <= 6 while base_real + missing_slots = 8 > 6.
    pinned_drain = [
        _status_row(
            "tpu", "sr-0", Instance.RAY_STOP_REQUESTED, rep="rep-pin", lid="lid-pin"
        ),
        _run_node(
            "tpu",
            "sr-1",
            _T4,
            {**TPU_LABELS, _SLICE: "slice-pin", _WID: "1"},
            rep="rep-pin",
            lid="lid-pin",
        ),
    ]
    pin_gang = [_sp(_SLICE, _T4, 4, pin="slice-pin")]

    # Case A: pinned_drain finishes draining while 4 healthy ALLOCATED pods survive.
    healthy_alloc = [
        _pending_node("tpu", f"al-{w}", Instance.ALLOCATED, lid="lid-al")
        for w in range(4)
    ]
    _check(
        tpu_cfgs,
        pinned_drain + healthy_alloc,
        gangs=pin_gang,
        max_nodes=6,
        launch={},
        term=["sr-0", "sr-1"],
        cause=TerminationRequest.Cause.MAX_NUM_NODES,
        inf_g=1,
    )

    # Case B: pinned_drain finishes draining while busy RAY_RUNNING TPU pods survive.
    busy_tpu = _tpu_slice("b", "slice-busy", used={"TPU": 4, "CPU": 4}, rep="rep-busy")
    for inst in busy_tpu:
        inst.im_instance.instance_type = "tpu"
    _check(
        tpu_cfgs,
        pinned_drain + busy_tpu,
        gangs=pin_gang,
        max_nodes=6,
        launch={},
        term=["sr-0", "sr-1"],
        cause=TerminationRequest.Cause.MAX_NUM_NODES,
        inf_g=1,
    )
    deg_busy = _tpu_slice(
        "d", "slice-deg", wids=(0, 1), used={"TPU": 4, "CPU": 4}, rep="rep-deg"
    )
    for inst in deg_busy:
        inst.im_instance.instance_type = "tpu"
    _check(
        tpu_cfgs,
        pinned_drain + deg_busy + busy_tpu,
        gangs=pin_gang,
        max_nodes=8,
        launch={},
        term=["sr-0", "sr-1"],
        cause=TerminationRequest.Cause.MAX_NUM_NODE_PER_TYPE,
        inf_g=1,
    )


def test_head_only_static_label_does_not_block_scale_from_zero_or_staggered_boot():
    """Head-only node types with static locality labels must not pollute
    static_domains or declaring_types, and static domains with live dynamic
    nodes must still try 0-launch pending-sibling pairing."""
    zone = "topology.kubernetes.io/zone"
    # Mode 1: headgroup carries static zone label (max_worker_nodes=0), dynamic
    # GPU worker group has no static zone label -> gang must scale GPU from zero.
    cfgs_m1 = {
        "head": _replica_node_type("head", _C4, max_w=0, labels={zone: "us-a"}),
        "gpu": _replica_node_type("gpu", _G4R, max_w=4, rt_keys=()),
    }
    head_run = _head_inst("head", "h-0", cpu=4.0)
    head_run.ray_node.labels[zone] = "us-a"
    _check(
        cfgs_m1,
        [head_run],
        gangs=[_sp(zone, {"GPU": 4}, 2, "_pg_z1")],
        launch={"gpu": 2},
        term=[],
        inf_g=0,
    )

    # Mode 2: static CPU worker group in zone "us-a" + dynamic GPU worker group
    # in staggered boot (1 running GPU pod in "us-a" + 1 unlabeled ALLOCATED GPU pod).
    # Gang must pair with the booting GPU sibling with 0 launches (not over-launch).
    cfgs_m2 = {
        "cpu_z": _replica_node_type("cpu_z", _C4, max_w=4, labels={zone: "us-a"}),
        "gpu": _replica_node_type("gpu", _G4R, max_w=2, rt_keys=(zone,)),
    }
    g0 = _run_node("gpu", "g-0", _G4R, {zone: "us-a"})
    g1_boot = _pending_node("gpu", "g-1", Instance.ALLOCATED, cid="pod-g1")
    _check(
        cfgs_m2,
        [g0, g1_boot],
        gangs=[_sp(zone, {"GPU": 4}, 2, "_pg_z2")],
        launch={},
        term=[],
        inf_g=0,
    )


def test_pinned_rescheduling_gang_pairs_booting_replacement_when_survivors_full():
    """A pinned rescheduling gang whose surviving domain nodes are all full and
    carry the gang's anti-affinity tag must still pair with a booting unlabeled
    replacement sibling (protecting it from pending idle termination), while
    unpinned gangs still reject anti-affinity-blocked domains."""
    cfgs = {
        "gpu": _replica_node_type("gpu", _G4R, max_w=4, rt_keys=(_CK,)),
    }
    # 3 surviving full nodes in clique-0, all carrying anti-affinity tag _pg_r.
    survivors = [
        _run_node("gpu", f"g-{i}", _G4R, {_CK: "clique-0", "_pg_r": ""}, used=_G4R)
        for i in range(3)
    ]
    replacement = _pending_node("gpu", "g-rep", Instance.ALLOCATED, cid="pod-rep")
    # 1 missing bundle pinned to clique-0 with anti-affinity _pg_r.
    resched_gang = _sp(_CK, {"GPU": 4}, 1, pg="_pg_r", pin="clique-0")

    # Must schedule onto g-rep (inf_g=0) and NOT idle-terminate g-rep even if
    # pending_idle_timeout_s has elapsed on an unneeded counter!
    _check(
        cfgs,
        survivors + [replacement],
        gangs=[resched_gang],
        idle_s=10.0,
        pending_idle_s=10.0,
        launch={},
        term=[],
        inf_g=0,
    )
    r1, r2, sched = _two_tick(
        cfgs, survivors + [replacement], gangs=[resched_gang], pending_idle_s=10.0
    )
    assert not r1.to_terminate and not r2.to_terminate
    assert not r1.infeasible_gang_resource_requests
    assert "gpu" not in sched._pending_unneeded_since_s

    # Negative counter-case: _has_domain_spare_capacity respects anti-affinity
    # even when surviving nodes have free GPUs (unpinned gang won't bind to a
    # domain blocked by anti-affinity).
    free_blocked = [
        _run_node("gpu", f"fb-{i}", _G4R, {_CK: "clique-0", "_pg_r": ""})
        for i in range(3)
    ]
    ctx_fb = _mk_ctx(cfgs, free_blocked)
    assert not _has_domain_spare_capacity(
        ctx_fb.peek_nodes(), _spread_reqs({"GPU": 4}, 1, "_pg_r")
    )


def test_dedup_multihost_nodes_normalizes_heterogeneous_memory_and_accelerator_units():
    """Duplicate raylet-restart rows must not be ranked by raw sum of heterogeneous
    units (bytes of memory drowning out TPU/GPU usage)."""
    res_mem = {"CPU": 8, "TPU": 4, "memory": 100 * 1024**3}
    cfgs = {
        "tpu": _tpu_config(
            "tpu", workers_per_replica=2, max_workers=2, resources=res_mem
        )
    }
    # Pod-0 has TWO RAY_RUNNING rows:
    # - busy old raylet uses all 4 TPUs, has +1 KB more memory
    # - idle new raylet has 0 used TPUs, 1 KB less memory (smaller raw sum!)
    pod0_busy = _run_node(
        "tpu",
        "p0-busy",
        {"CPU": 8, "TPU": 4, "memory": 100 * 1024**3 + 1024},
        {**TPU_LABELS, _SLICE: "slice-0", _WID: "0"},
        used={"TPU": 4},
        rep="rep-0",
        cid="pod-0",
    )
    pod0_idle = _run_node(
        "tpu",
        "p0-idle",
        res_mem,
        {**TPU_LABELS, _SLICE: "slice-0", _WID: "0"},
        used={},
        rep="rep-0",
        cid="pod-0",
    )
    pod1 = _run_node(
        "tpu",
        "p1",
        res_mem,
        {**TPU_LABELS, _SLICE: "slice-0", _WID: "1"},
        used={},
        rep="rep-0",
        cid="pod-1",
    )
    # Conservative dedup must select pod0_busy, so a 2-bundle TPU gang cannot fit.
    _check(
        cfgs,
        [pod0_idle, pod0_busy, pod1],
        gangs=[_sp(_SLICE, {"TPU": 4}, 2, pin="slice-0")],
        launch={},
        term=[],
        inf_g=1,
    )


def test_pinned_gang_outranks_unpinned_multi_constraint_not_in_gang():
    """A pinned rescheduling gang (1 IN constraint) must be scheduled before an
    unpinned gang carrying multiple NOT_IN/attribute constraints."""
    cfgs = {
        "gpu": _replica_node_type(
            "gpu", _G4R, max_w=2, labels={"zone": "us-a"}, rt_keys=(_CK,)
        )
    }
    insts = [
        _run_node("gpu", f"g-{i}", _G4R, {_CK: "c0", "zone": "us-a"}) for i in range(2)
    ]
    pinned_g = _sp(_CK, {"GPU": 4}, 2, pg="_pg_pin", pin="c0")
    unpinned_multi = _strict_pack_gang(
        _CK,
        _spread_reqs({"GPU": 4}, 2, "_pg_unpin"),
        loc_constraints=[(_CK, _NOT_IN, ["c-bad"]), ("zone", _IN, ["us-a"])],
    )
    rep = _sched(cfgs, insts, gangs=[unpinned_multi, pinned_g])
    assert len(rep.infeasible_gang_resource_requests) == 1
    # The infeasible gang must be the unpinned multi-constraint gang, not pinned_g!
    inf_cs = (
        rep.infeasible_gang_resource_requests[0]
        .bundle_selectors[0]
        .locality_requirement.label_selector.label_constraints
    )
    assert any(c.operator == _NOT_IN for c in inf_cs)


@pytest.mark.skipif(sys.platform == "win32", reason="KubeRay config skipped on Windows")
def test_kuberay_headgroup_max_worker_nodes_1_and_to_terminate_static_worker():
    """Real KubeRay AutoscalingConfig sets headgroup.max_worker_nodes == 1;
    neither headgroup static labels nor TO_TERMINATE/leaving scaled-to-zero
    static workers may pollute static_domains, declaring_types, or domain_rank."""
    zone = "topology.kubernetes.io/zone"
    # Part A: Real KubeRay CR -> AutoscalingConfig (headgroup max_worker_nodes == 1)
    # with static zone label on headGroupSpec + dynamic GPU worker without labelRefs.
    lim_gpu = {"cpu": "8", "memory": "16Gi", "nvidia.com/gpu": "4"}
    _, _, nts = _seam_cr_acfg(
        lambda b: [_seam_wg(b, "gpu-dyn", 1, 4, lim_gpu)],
        name="head-static-zone",
        head_labels={zone: "us-a"},
    )
    assert nts["headgroup"].max_worker_nodes == 1
    assert nts["headgroup"].labels.get(zone) == "us-a"
    assert not nts["gpu-dyn"].runtime_label_keys

    head_run = _head_inst("headgroup", "h-0", cpu=0.0)
    head_run.ray_node.labels[zone] = "us-a"
    _check(
        nts,
        [head_run],
        gangs=[_sp(zone, {"GPU": 4}, 2, "_pg_kr_z")],
        launch={"gpu-dyn": 2},
        term=[],
        inf_g=0,
    )

    # Part B: Scaled-to-zero static worker group (max_worker_nodes=0) whose only
    # live pod is outdated (marked TO_TERMINATE before gang scheduling runs) must
    # not poison static_domains/declaring_types and block dynamic GPU scale-from-zero.
    cfgs_outdated = {
        "cpu_old": _replica_node_type(
            "cpu_old", _C4, max_w=0, labels={zone: "us-a"}, hash_="new-hash"
        ),
        "gpu_dyn": _replica_node_type("gpu_dyn", _G4R, max_w=4, rt_keys=()),
    }
    outdated_cpu = _run_node("cpu_old", "c-old", _C4, {zone: "us-a"})
    outdated_cpu.im_instance.launch_config_hash = "old-hash"
    rep_out = ResourceDemandScheduler(event_logger).schedule(
        SchedulingRequest(
            disable_launch_config_check=False,
            node_type_configs=cfgs_outdated,
            current_instances=[outdated_cpu],
            gang_resource_requests=[_sp(zone, {"GPU": 4}, 2, "_pg_outdated")],
        )
    )
    assert not rep_out.infeasible_gang_resource_requests
    assert _launch_and_terminate(rep_out)[0] == {"gpu_dyn": 2}
    assert _tids(rep_out) == ["c-old"]

    # Also verify a RAY_STOP_REQUESTED (is_leaving=True) pod on a scaled-to-zero
    # static worker group does not poison static_domains/declaring_types.
    leaving_cpu = _status_row(
        "cpu_old", "c-sr", Instance.RAY_STOP_REQUESTED, cid="pod-c-sr"
    )
    _check(
        cfgs_outdated,
        [leaving_cpu],
        gangs=[_sp(zone, {"GPU": 4}, 2, "_pg_leaving")],
        launch={"gpu_dyn": 2},
        term=["c-sr"],
        inf_g=0,
    )

    # Part C (Nit): Head-only static label with high priority must not skew
    # domain_rank tie-break between equal-priority worker domains ("us-a" vs "us-b").
    cfgs_rank = {
        "head": _replica_node_type(
            "head", _C4, max_w=1, labels={zone: "us-b"}, prio=100
        ),
        "gpu": _replica_node_type("gpu", _G4R, max_w=4, rt_keys=(zone,), prio=0),
    }
    head_b = _head_inst("head", "hb-0", cpu=4.0)
    head_b.ray_node.labels[zone] = "us-b"
    ga = _run_node("gpu", "ga-0", _G4R, {zone: "us-a"})
    gb = _run_node("gpu", "gb-0", _G4R, {zone: "us-b"})
    g1 = _sp(zone, {"GPU": 4}, 1, "_pg_rank")
    ctx_r = _mk_ctx(cfgs_rank, [head_b, ga, gb], [g1])
    upd_r, inf_r = _try_sched_gang(ctx_r, g1)
    assert not inf_r
    chosen = [
        n.im_instance_id
        for n in upd_r
        if n.get_sched_requests(ResourceRequestSource.PENDING_DEMAND)
    ]
    assert chosen == ["ga-0"]


def test_pinned_already_stop_requested_unit_evicts_before_healthy_nodes_at_cap():
    """A pinned unit whose members are already all RAY_STOP_REQUESTED (no live
    siblings left to drain) must stay in Tier 1 so cap enforcement does not
    kill healthy booting ALLOCATED replacements or healthy running workers."""
    # Part A: Single-host static-labeled RAY_STOP_REQUESTED vs healthy ALLOCATED
    # and idle RAY_RUNNING under max_num_nodes=1 with pinned gang on "c0".
    cfgs_a = {
        "gpu_a": _replica_node_type("gpu_a", _G4R, max_w=2, labels={_CK: "c0"}),
        "cpu_b": _replica_node_type("cpu_b", _C4, max_w=2),
    }
    sr_a = _status_row("gpu_a", "a-sr", Instance.RAY_STOP_REQUESTED, cid="pod-a-sr")
    pin_c0 = [_sp(_CK, {"GPU": 4}, 2, pin="c0")]
    for healthy in (
        _pending_node("cpu_b", "b-al", Instance.ALLOCATED, cid="pod-b-al"),
        _run_node("cpu_b", "b-run", _C4, {}, idle_ms=5_000),
    ):
        _check(
            cfgs_a,
            [sr_a, healthy],
            gangs=pin_c0,
            max_nodes=1,
            launch={},
            term=["a-sr"],
            cause=TerminationRequest.Cause.MAX_NUM_NODES,
            inf_g=1,
        )

    # Part B: Same-type static-labeled gpu_a RAY_STOP_REQUESTED vs healthy booting
    # ALLOCATED gpu_a replacement in the exact same pinned domain under max_w=1.
    cfgs_b = {"gpu_a": _replica_node_type("gpu_a", _G4R, max_w=1, labels={_CK: "c0"})}
    al_rep = _pending_node("gpu_a", "a-rep", Instance.ALLOCATED, cid="pod-a-rep")
    _check(
        cfgs_b,
        [sr_a, al_rep],
        gangs=pin_c0,
        launch={},
        term=["a-sr"],
        cause=TerminationRequest.Cause.MAX_NUM_NODE_PER_TYPE,
        inf_g=1,
    )


def test_cap_eviction_draining_pinned_replica_evicts_before_healthy_booting():
    """Leaving units (even pinned) must stay in Tier 1 ahead of healthy
    booting slices."""
    cfgs = _tpu_nt("tpu", sz=2, mx=2, res=_T4)
    drain_rep = [
        _status_row("tpu", "d-0", Instance.RAY_STOP_REQUESTED, rep="rep-d", cid="pd-0"),
        _run_node("tpu", "d-1", _T4, {_SLICE: "s-d", _WID: "1"}, rep="rep-d"),
    ]
    boot_rep = _pending_batch("tpu", "b", 2, Instance.ALLOCATED, rep="rep-b")
    _check(
        cfgs,
        drain_rep + boot_rep,
        gangs=[_sp(_SLICE, _T4, 2, pin="s-d")],
        launch={},
        term=["d-0", "d-1"],
        cause=TerminationRequest.Cause.MAX_NUM_NODE_PER_TYPE,
        inf_g=1,
    )


@pytest.mark.parametrize(
    "other_busy,expected_term",
    [(True, "p-al"), (False, "u-other")],
)
def test_cap_eviction_busy_unpinned_beats_pinned_booting_which_beats_idle_unpinned(
    other_busy, expected_term
):
    """Busy unpinned running outranks pinned booting, while pinned booting
    outranks idle unpinned running."""
    cfgs = {
        "gpu_a": _replica_node_type("gpu_a", _G4R, max_w=2, labels={_CK: "c0"}),
        "cpu_b": _replica_node_type("cpu_b", _C4, max_w=2),
    }
    pinned_al = _pending_node("gpu_a", "p-al", Instance.ALLOCATED, cid="cp-al")
    other = _run_node(
        "cpu_b",
        "u-other",
        _C4,
        {},
        used={"CPU": 2} if other_busy else None,
        idle_ms=0 if other_busy else 5_000,
    )
    _check(
        cfgs,
        [pinned_al, other],
        gangs=[_sp(_CK, {"GPU": 4}, 2, pin="c0")],
        max_nodes=1,
        launch={},
        term=[expected_term],
        cause=TerminationRequest.Cause.MAX_NUM_NODES,
        inf_g=1,
    )


def test_cap_eviction_incomplete_pinned_evicts_before_complete_unpinned_idle():
    """An incomplete pinned slice must evict before a complete healthy unpinned slice."""
    cfgs = _tpu_nt("tpu", sz=2, mx=2, res=_T4)
    pinned_incomplete = [
        _run_node("tpu", "p-0", _T4, {_SLICE: "s-pin", _WID: "0"}, rep="rep-p")
    ]
    healthy_idle = _slice_hosts(
        "tpu", "h", "s-ok", (0, 1), _T4, idle=60_000, rep="rep-h"
    )
    _check(
        cfgs,
        pinned_incomplete + healthy_idle,
        gangs=[_sp(_SLICE, _T4, 2, pin="s-pin")],
        launch={},
        term=["p-0"],
        cause=TerminationRequest.Cause.MAX_NUM_NODE_PER_TYPE,
        inf_g=1,
    )


@pytest.mark.parametrize(
    "case",
    ["idle_cpu_with_busy_gpu", "idle_gpu_with_busy_cpu", "all_idle_degraded_slice"],
)
def test_pinned_idle_protection_requires_bundle_fit_and_active_relevant_peer(case):
    """Pinned-domain idle protection must require bundle fit and an active
    relevant peer outside the candidate unit."""
    zone = "topology.kubernetes.io/zone"
    if case in ("idle_cpu_with_busy_gpu", "idle_gpu_with_busy_cpu"):
        cfgs = {
            "head": _replica_node_type("head", {"CPU": 0}, max_w=1),
            "gpu": _replica_node_type("gpu", _G4R, max_w=2, rt_keys=(zone,)),
            "cpu": _replica_node_type("cpu", _C4, max_w=2, rt_keys=(zone,)),
        }
        head = _head_inst("head", "h-0", cpu=0.0)
        pin_gpu = [_sp(zone, {"GPU": 4}, 2, pin="us-a")]
        if case == "idle_cpu_with_busy_gpu":
            insts = [
                head,
                _run_node("gpu", "g-0", _G4R, {zone: "us-a"}, used={"GPU": 4}),
                _run_node("cpu", "c-0", _C4, {zone: "us-a"}, idle_ms=60_000),
            ]
            expected = ["c-0"]
        else:
            insts = [
                head,
                _run_node("cpu", "c-1", _C4, {zone: "us-a"}, used={"CPU": 4}),
                _run_node("gpu", "g-1", _G4R, {zone: "us-a"}, idle_ms=60_000),
            ]
            expected = ["g-1"]
        _check(
            cfgs,
            insts,
            gangs=pin_gpu,
            max_nodes=3,
            idle_s=30,
            launch={},
            term=expected,
            cause=TerminationRequest.Cause.IDLE,
            inf_g=1,
        )
    else:
        cfgs_tpu = _tpu_nt("tpu", sz=2, mx=4, res=_T4)
        degraded = [
            _run_node(
                "tpu",
                "t-0",
                _T4,
                {_SLICE: "s-deg", _WID: "0"},
                idle_ms=60_000,
                rep="rep-deg",
            )
        ]
        _check(
            cfgs_tpu,
            degraded,
            gangs=[_sp(_SLICE, _T4, 2, pin="s-deg")],
            idle_s=30,
            launch={},
            term=["t-0"],
            cause=TerminationRequest.Cause.IDLE,
            inf_g=1,
        )


def test_schedule_in_domain_joint_sibling_search_achieves_optimal_label_score():
    """Sibling co-location must search domain_nodes + pending_siblings jointly
    so fallback-tier assignments on an earlier node do not hide a
    higher-scoring preferred-tier placement on pending siblings."""
    cfgs = {
        "slow": _replica_node_type(
            "slow", _G4R, max_w=1, labels={"tier": "slow"}, rt_keys=(_CK,)
        ),
        "fast_a": _replica_node_type(
            "fast_a", _G4R, max_w=1, labels={"tier": "fast"}, rt_keys=(_CK,)
        ),
        "fast_b": _replica_node_type(
            "fast_b", _G4R, max_w=1, labels={"tier": "fast"}, rt_keys=(_CK,)
        ),
    }
    slow_run = _run_node("slow", "s-0", _G4R, {"tier": "slow", _CK: "c1"})
    fast_a_al = _pending_node("fast_a", "fa-0", Instance.ALLOCATED, cid="cfa-0")
    fast_b_al = _pending_node("fast_b", "fb-0", Instance.ALLOCATED, cid="cfb-0")
    pref_sel = [[("tier", _IN, ["fast"])], []]
    b0 = _mk_req({"GPU": 4}, label_selectors=pref_sel)
    b1 = _mk_req({"GPU": 4}, label_selectors=pref_sel)
    gang = GangResourceRequest(
        bundle_selectors=[
            BundleSelector(
                resource_requests=[b0, b1],
                locality_requirement=LocalityRequirement(
                    locality_constraint=LocalityConstraint(
                        label_name=_CK, placement_strategy=PlacementStrategy.STRICT_PACK
                    )
                ),
            )
        ]
    )
    ctx = _mk_ctx(cfgs, [slow_run, fast_a_al, fast_b_al], [gang])
    upd, inf = _try_sched_gang(ctx, gang)
    assert not inf
    chosen = sorted(
        n.im_instance_id
        for n in upd
        if n.get_sched_requests(ResourceRequestSource.PENDING_DEMAND)
    )
    assert chosen == ["fa-0", "fb-0"]


def test_collect_pending_siblings_reuses_same_tick_min_workers_to_launch():
    """Unlabeled TO_LAUNCH nodes created earlier in the same tick by
    _enforce_min_workers_per_type must be eligible as pending siblings so a
    STRICT_PACK gang does not launch an extra redundant node."""
    cfgs = {
        "gpu": _replica_node_type("gpu", _G4R, min_w=2, max_w=4, rt_keys=(_CK,)),
    }
    run_0 = _run_node("gpu", "g-0", _G4R, {_CK: "c1"})
    gang = _sp(_CK, {"GPU": 4}, 2)
    _check(cfgs, [run_0], gangs=[gang], launch={"gpu": 1}, term=[], inf_g=0)


def test_empty_declaring_types_does_not_scale_storm_running_type_missing_label():
    """When no node type declares locality_label, a type with running workers
    that do not carry locality_label must not scale up endlessly."""
    cfgs = {"cpu": _replica_node_type("cpu", _C4, max_w=4)}
    run_0 = _run_node("cpu", "c-0", _C4, {})
    gang = _sp("missing_domain_key", {"CPU": 4}, 2)
    _check(cfgs, [run_0], gangs=[gang], launch={}, term=[], inf_g=1)


@pytest.mark.skipif(sys.platform == "win32", reason="KubeRay config skipped on Windows")
def test_headgroup_absent_does_not_poison_static_domains():
    """Real KubeRay headgroup (max_worker_nodes=1 with static zone) must not
    poison static_domains or launch headgroup when head is absent."""
    zone = "topology.kubernetes.io/zone"
    lim_gpu = {"cpu": "4", "memory": "4Gi", "nvidia.com/gpu": "4"}
    _, _, nts = _seam_cr_acfg(
        lambda b: [_seam_wg(b, "gpu-dyn", 1, 2, lim_gpu)],
        name="head-absent-static-zone",
        head_labels={zone: "us-a"},
    )
    assert nts["headgroup"].max_worker_nodes == 1
    assert nts["headgroup"].labels.get(zone) == "us-a"
    _check(
        nts,
        [],
        gangs=[_sp(zone, {"GPU": 4}, 2)],
        launch={"gpu-dyn": 2},
        term=[],
        inf_g=0,
    )


def test_pinned_sibling_pairing_includes_domain_types_outside_unlabeled_candidates():
    """Pinned sibling pairing must include domain_types even when another node
    type declared locality_label and excluded them from unlabeled_candidate_types."""
    cfgs = {
        "gpu_a": _replica_node_type("gpu_a", _G4R, max_w=2),
        "gpu_b": _replica_node_type("gpu_b", _G4R, max_w=2, rt_keys=(_CK,)),
    }
    full_a = _run_node("gpu_a", "a-0", _G4R, {_CK: "c1"}, used={"GPU": 4})
    boot_a = _pending_node("gpu_a", "a-1", Instance.ALLOCATED, cid="ca-1")
    _check(
        cfgs,
        [full_a, boot_a],
        gangs=[_sp(_CK, {"GPU": 4}, 1, pin="c1")],
        launch={},
        term=[],
        inf_g=0,
    )


if __name__ == "__main__":
    if os.environ.get("PARALLEL_CI"):
        sys.exit(pytest.main(["-n", "auto", "--boxed", "-vs", __file__]))
    else:
        sys.exit(pytest.main(["-sv", __file__]))
