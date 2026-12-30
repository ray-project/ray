# coding: utf-8
"""Unit and multi-tick tests for STRICT_PACK locality gang scheduling and
pinned-domain protection."""

import copy
import logging
import os
import sys
from typing import Any, Dict, List, Optional, Sequence, Set
from unittest.mock import patch

import pytest

from ray._raylet import IMPLICIT_RESOURCE_PREFIX
from ray.autoscaler.v2._gang_search import (
    _TRIAL_SIBLING_KEY,
    _gang_request_sort_key,
    _has_domain_spare_capacity,
    _max_bundles_per_node,
    _selector_key_filter,
    _try_schedule_bundle_selector,
)
from ray.autoscaler.v2._replica_grouper import build_termination_units
from ray.autoscaler.v2.event_logger import AutoscalerEventLogger
from ray.autoscaler.v2.instance_manager.config import (
    AutoscalingConfig,
    NodeTypeConfig,
    WorkerReplicaConfig,
)
from ray.autoscaler.v2.instance_manager.node_provider import CloudInstance
from ray.autoscaler.v2.instance_manager.replica_view import (
    _ACTIVE_CID_STATUSES,
    TERMINAL_INSTANCE_STATUSES,
    MultiHostReplicaView,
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
    SchedulingNodeStatus,
)
from ray.autoscaler.v2.tests.util import MockEventLogger, make_autoscaler_instance
from ray.autoscaler.v2.utils import ResourceRequestUtil
from ray.core.generated.autoscaler_pb2 import (
    BundleSelector,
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
_UNSPEC = LabelSelectorOperator.LABEL_OPERATOR_UNSPECIFIED
_ANTI = ResourceRequestUtil.PlacementConstraintType.ANTI_AFFINITY
_AFF = ResourceRequestUtil.PlacementConstraintType.AFFINITY
_PD = ResourceRequestSource.PENDING_DEMAND
_Q, _REQ, _ALLOC = Instance.QUEUED, Instance.REQUESTED, Instance.ALLOCATED
_INST, _RUN = Instance.RAY_INSTALLING, Instance.RAY_RUNNING
_SR, _STOP = Instance.RAY_STOP_REQUESTED, Instance.RAY_STOPPING
_TERMING, _TERM = Instance.TERMINATING, Instance.TERMINATED
_C_IDLE = TerminationRequest.Cause.IDLE
_C_MAXN = TerminationRequest.Cause.MAX_NUM_NODES
_C_MAXT = TerminationRequest.Cause.MAX_NUM_NODE_PER_TYPE
_SLICE, _WID = "ray.io/tpu-slice-name", "ray.io/tpu-worker-id"
_POD, _ACC = "ray.io/tpu-pod-type", "ray.io/accelerator-type"
_TOPO, _GDOM = "ray.io/tpu-topology", "ray.io/gpu-domain"
_ZONE, _H16 = "topology.kubernetes.io/zone", "TPU-v6e-16-head"
_RK, _CK = "ray.io/rack", "ray.io/gpu-clique"
_C4, _C8 = {"CPU": 4}, {"CPU": 8}
_T4, _T8 = {"CPU": 4, "TPU": 4}, {"CPU": 8, "TPU": 4}
_G4R, _CG4 = {"CPU": 8, "GPU": 4}, {"CPU": 4, "GPU": 4}
_GPU4, _TPU4, _T1 = {"GPU": 4}, {"TPU": 4}, {"TPU": 1}
_C1T1, _C1T4, _C1T8 = {"CPU": 1, "TPU": 1}, {"CPU": 1, "TPU": 4}, {"CPU": 1, "TPU": 8}
_S0, _S1 = "slice-0", "slice-1"
_mk_req = ResourceRequestUtil.make
TPU_LABELS = {_ACC: "TPU-V6E", _TOPO: "4x4", _POD: "v6e-16"}
GPU_LABELS = {_ACC: "GB200"}
_TOPO_CHIPS = {"4x4": 16, "2x4": 8, "2x2": 4, "2x2x2": 8}
_HEAD_RES = {"CPU": 4, "TPU": 4, _H16: 1}
_SCHED_KEY_MAP = {
    "gangs": "gang_resource_requests",
    "reqs": "resource_requests",
    "max_nodes": "max_num_nodes",
    "idle_s": "idle_timeout_s",
    "pending_idle_s": "pending_idle_timeout_s",
    "avail": "cloud_resource_availabilities",
    "recov": "recoverable_resource_availabilities",
}


def _req(res, sel=None):
    return _mk_req(res, label_selectors=[sel] if sel is not None else None)


def _pinned_domains(gangs: List[GangResourceRequest]) -> Dict[str, Set[str]]:
    return _mk_ctx({}, [], gangs).get_pinned_domains()


def _try_sched_gang(ctx, gang: GangResourceRequest):
    bs = (
        gang.bundle_selectors[0]
        if gang.bundle_selectors
        else BundleSelector(resource_requests=gang.requests)
    )
    return _try_schedule_bundle_selector(
        ctx, bs, try_schedule_fn=ResourceDemandScheduler._try_schedule
    )


def _synthetic_replica_view(
    cfgs: Dict[NodeType, NodeTypeConfig], insts: Sequence[AutoscalerInstance]
) -> Optional[MultiHostReplicaView]:
    rsizes = {
        nt: c.workers_per_replica for nt, c in cfgs.items() if c.workers_per_replica > 1
    }
    if not rsizes or not insts:
        return None
    ws = []
    act_cids, act_rids = set(), set()
    for i in insts:
        im = i.im_instance
        if not im or im.node_kind == NodeKind.HEAD or im.instance_type not in rsizes:
            continue
        ws.append((i, im))
        nt = im.instance_type
        if im.cloud_instance_id and im.status in _ACTIVE_CID_STATUSES:
            act_cids.add((nt, im.cloud_instance_id))
        if im.status not in TERMINAL_INSTANCE_STATUSES and i.cloud_instance_replica_id:
            act_rids.add((nt, i.cloud_instance_replica_id))
    cloud: Dict[str, CloudInstance] = {}
    for i, im in ws:
        cid = i.cloud_instance_id or im.cloud_instance_id
        if not cid:
            continue
        nt, rid = im.instance_type, i.cloud_instance_replica_id or None
        live = im.status not in TERMINAL_INSTANCE_STATUSES
        in_live = (
            rid is not None and (nt, rid) in act_rids and (nt, cid) not in act_cids
        )
        if live or in_live:
            ex = cloud.get(cid)
            if ex is None or live or (ex.replica_id is None and rid is not None):
                cloud[cid] = CloudInstance(cid, nt, im.node_kind, True, replica_id=rid)
    ims = [i.im_instance for i in insts if i.im_instance is not None]
    return MultiHostReplicaView.build(ims, cloud, rsizes)


def _tids(rep: SchedulingReply) -> List[str]:
    return sorted(t.instance_id for t in rep.to_terminate)


def _spread(res, count, pg_key, *, sel=None):
    return [
        _mk_req(res, [(_ANTI, pg_key, "")], label_selectors=sel) for _ in range(count)
    ]


def _run(
    nt,
    iid,
    total,
    labels=None,
    used=None,
    idle=0,
    rep=None,
    lid="",
    cid=None,
    h="",
    kind=NodeKind.WORKER,
):
    used, cid = used or {}, cid or f"cloud-{iid}"
    is_h = kind == NodeKind.HEAD
    nid = iid.encode().ljust(28, b"\x00") if is_h else iid.encode()
    im = Instance(
        instance_type=nt,
        status=_RUN,
        node_kind=kind,
        instance_id=iid,
        node_id=nid.hex() if is_h else nid,
        cloud_instance_id=cid,
        launch_request_id=lid or "",
        launch_config_hash=h,
    )
    avail = {k: v - used.get(k, 0) for k, v in total.items()}
    st = NodeStatus.IDLE if (is_h or (idle and not used)) else NodeStatus.RUNNING
    rn = NodeState(
        node_id=nid,
        instance_id=cid if is_h else "",
        ray_node_type_name=nt,
        total_resources=total,
        available_resources=avail,
        labels=labels or {},
        status=st,
        idle_duration_ms=idle,
    )
    inst = make_autoscaler_instance(im_instance=im, ray_node=rn, cloud_instance_id=cid)
    inst.cloud_instance_replica_id = rep
    return inst


def _head(nt="head", iid="head-0", cpu=2.0, *, cid=None, labels=None):
    return _run(nt, iid, {"CPU": cpu}, labels, cid=cid, kind=NodeKind.HEAD)


def _pend(
    nt, iid, st=_REQ, *, rep=None, lid="", cid=None, kind=NodeKind.WORKER, hist=()
):
    auto_cid = rep or hist or st in (_SR, _STOP, _TERM)
    cid = cid if cid is not None else (f"cloud-{iid}" if auto_cid else None)
    im = Instance(
        instance_id=iid,
        instance_type=nt,
        status=st,
        node_kind=kind,
        cloud_instance_id=cid or "",
        launch_request_id=lid or "",
    )
    for item in hist:
        hst, ts = item if isinstance(item, tuple) else (item, 0)
        im.status_history.add(instance_status=hst, timestamp_ns=ts)
    inst = make_autoscaler_instance(im_instance=im, cloud_instance_id=cid)
    inst.cloud_instance_replica_id = rep
    return inst


def _pbatch(nt, p, n, st=_ALLOC, *, rep=None, lid=""):
    return [_pend(nt, f"{p}-{i}", st, rep=rep, lid=lid) for i in range(n)]


def _rreq(res, count=1, sel=None):
    return ResourceRequestByCount(
        request=_mk_req(res, label_selectors=sel), count=count
    )


def _sched(
    cfgs, insts=None, *, sched=None, unneeded=None, disable_check=True, ippr=None, **kw
) -> SchedulingReply:
    s, cur = sched or ResourceDemandScheduler(event_logger), insts or []
    if unneeded is not None:
        if isinstance(unneeded, int):
            unneeded = {next(iter(cfgs)): [0.0] * unneeded}
        s._pending_unneeded_since_s = {k: list(v) for k, v in unneeded.items()}
    rkw = {_SCHED_KEY_MAP[k]: v for k, v in kw.items() if v is not None}
    if ippr is not None:
        rkw["ippr_specs"], rkw["ippr_statuses"] = ippr
    req = SchedulingRequest(
        disable_launch_config_check=disable_check,
        node_type_configs=cfgs,
        current_instances=cur,
        replica_view=_synthetic_replica_view(cfgs, cur),
        **rkw,
    )
    return s.schedule(req)


def _unmet_gangs(rep: SchedulingReply) -> List[GangResourceRequest]:
    """Gangs that weren't placed, whether max_workers is the reason or not."""
    return rep.infeasible_gang_resource_requests + rep.capped_gang_resource_requests


def _sg(cfgs, gangs, insts=None, avail=None):
    rep = _sched(cfgs, insts, gangs=gangs, avail=avail)
    lmap = {r.instance_type: r.count for r in rep.to_launch}
    return lmap, len(_unmet_gangs(rep))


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


def _nt(name, res, *, sz=None, mn=0, mx=8, dom=None, wid=None, heads=(), **kw):
    has_rc = sz is not None or dom is not None or wid is not None or heads
    rc = WorkerReplicaConfig(sz or 1, dom, wid, tuple(heads)) if has_rc else None
    return NodeTypeConfig(
        name=name,
        resources=dict(res),
        labels=dict(kw.get("labels") or {}),
        min_worker_nodes=mn,
        max_worker_nodes=mx,
        idle_timeout_s=kw.get("idle"),
        priority=kw.get("prio", 0),
        launch_config_hash=kw.get("h", ""),
        replica_config=rc,
        is_head_node_type=kw.get("head", False),
    )


def _ippr_spec(min_c=4, max_c=8, min_m=0, max_m=0, timeout=60):
    return IPPRGroupSpec(min_c, max_c, min_m, max_m, timeout)


def _ippr_st(
    cid, sp, c=4, m=0, dc=None, dm=None, *, rid="", inprog=False, failed=False
):
    ex: Dict[str, Any] = {"raylet_id": rid} if rid else {}
    if inprog:
        ex.update(resizing_at=100.0, k8s_resize_status="inprogress")
    if failed:
        ex.update(last_failed_at=100.0, last_failed_reason="infeasible")
    return IPPRStatus(
        cloud_instance_id=cid,
        spec=sp,
        current_cpu=c,
        current_memory=m,
        desired_cpu=c if dc is None else dc,
        desired_memory=m if dm is None else dm,
        **ex,
    )


def _tpu_nt(name="tpu", sz=4, mx=8, mn=0, res=_T8, head=None, **kw):
    r, hs = {**res, **({head: 1} if head else {})}, (head,) if head else ()
    return {
        name: _nt(name, r, sz=sz, mn=mn, mx=mx, dom=_SLICE, wid=_WID, heads=hs, **kw)
    }


def _tpu_cfg(name="tpu_4x4", mn=0, mx=16, res=None, labels=None, sz=-1, prio=0):
    res, lbl = res or _T4, TPU_LABELS if labels is None else labels
    if sz == -1:
        topo, n = lbl.get(_TOPO), int(res.get("TPU", 0))
        sz = max(1, _TOPO_CHIPS[topo] // n) if topo in _TOPO_CHIPS and n > 0 else None
    hs = tuple(sorted(k for k in res if k.startswith("TPU-") and k.endswith("-head")))
    dom, wid, hs = (_SLICE, _WID, hs) if sz is not None else (None, None, ())
    return _nt(
        name,
        res,
        sz=sz,
        mn=mn,
        mx=mx,
        dom=dom,
        wid=wid,
        heads=hs,
        labels=lbl,
        prio=prio,
    )


def _th(iid, s, w=0, used=None, idle=0, head=False, rep=None, lid="", **ex):
    res = {**_T4, **({_H16: 1} if head else {}), **ex}
    return _run(
        "tpu_4x4",
        iid,
        res,
        {**TPU_LABELS, _SLICE: s, _WID: str(w)},
        used,
        idle,
        rep,
        lid,
    )


def _tslice(p, sl, ws=(0, 1, 2, 3), used=None, idle=0, rep=None, lid="", head0=False):
    return [_th(f"{p}-{w}", sl, w, used, idle, head0 and w == 0, rep, lid) for w in ws]


def _slice(
    nt, p, sl, ws=(0, 1, 2, 3), res=_T8, used=None, idle=0, rep=None, lid="", ex=None
):
    ex = ex or {}
    return [
        _run(
            nt, f"{p}-{w}", res, {_SLICE: sl, _WID: str(w), **ex}, used, idle, rep, lid
        )
        for w in ws
    ]


def _pt(iid, st=_ALLOC, nt="tpu_4x4", rep=None):
    return _pend(nt, iid, st, rep=rep)


def _gang(label, reqs, cs=None, strategy=PlacementStrategy.STRICT_PACK):
    lcs = [
        LabelSelectorConstraint(label_key=k, operator=o, label_values=v)
        for k, o, v in (cs or [])
    ]
    lc = LocalityConstraint(label_name=label, placement_strategy=strategy)
    loc = LocalityRequirement(
        locality_constraint=lc, label_selector=LabelSelector(label_constraints=lcs)
    )
    bs = BundleSelector(resource_requests=reqs, locality_requirement=loc)
    return GangResourceRequest(requests=reqs, bundle_selectors=[bs])


def _lgang(reqs, label=_SLICE, pin=None, not_in=None):
    cs = ([(label, _IN, [pin])] if pin is not None else []) + (
        [(label, _NOT_IN, not_in)] if not_in else []
    )
    return _gang(label, reqs, cs)


def _sp(label, res, n, pg="_pg", pin=None):
    return _gang(
        label, _spread(res, n, pg), [(label, _IN, [pin])] if pin is not None else None
    )


def _tpu_sel(w: int):
    return [(_TOPO, _IN, ["4x4"]), (_ACC, _IN, ["TPU-V6E"]), (_WID, _IN, [str(w)])]


def _mgang(bundles, bl, label, pin=None):
    per_b = bl if isinstance(bl, list) else [bl] * len(bundles)
    reqs = [
        _req(b, [(k, _IN, [v]) for k, v in lb.items()] if lb else None)
        for b, lb in zip(bundles, per_b)
    ]
    return _lgang(reqs, label, pin=pin)


def _tg(wids=(0, 1, 2, 3), bundle=None, pod="v6e-16", pin=None, not_in=None):
    reqs = []
    for w in wids:
        lb = {
            **({_POD: pod} if pod else {}),
            **({_WID: str(w)} if w is not None else {}),
        }
        reqs.append(
            _req(
                bundle or _C1T4, [(k, _IN, [v]) for k, v in lb.items()] if lb else None
            )
        )
    return _lgang(reqs, pin=pin, not_in=not_in)


def _check(
    cfgs,
    insts=None,
    *,
    launch=None,
    term=None,
    cause=None,
    inf_g=None,
    inf_r=None,
    **kw,
):
    rep = _sched(cfgs, insts, **kw)
    if launch is not None:
        assert {r.instance_type: r.count for r in rep.to_launch} == launch
    if term is not None:
        assert (
            len(rep.to_terminate) == term
            if isinstance(term, int)
            else _tids(rep) == sorted(term)
        )
    if cause is not None:
        assert rep.to_terminate and all(t.cause == cause for t in rep.to_terminate)
    if inf_g is not None:
        assert len(_unmet_gangs(rep)) == inf_g
    if inf_r is not None:
        unmet = rep.infeasible_resource_requests + rep.capped_resource_requests
        assert len(unmet) == inf_r
    return rep


def _ok(cfgs, insts=None, gangs=None, **kw):
    return _check(cfgs, insts, gangs=gangs, launch={}, term=[], inf_g=0, **kw)


def _inf(cfgs, insts=None, gangs=None, n=1, **kw):
    return _check(cfgs, insts, gangs=gangs, inf_g=n, **kw)


def _inf0(cfgs, insts=None, gangs=None, n=1, **kw):
    return _check(cfgs, insts, gangs=gangs, launch={}, term=[], inf_g=n, **kw)


def _up(cfgs, insts, launch, gangs=None, **kw):
    return _check(cfgs, insts, gangs=gangs, launch=launch, term=[], inf_g=0, **kw)


def _evict(cfgs, insts, term, cause=None, gangs=None, *, inf_g=1, **kw):
    return _check(
        cfgs, insts, gangs=gangs, launch={}, term=term, cause=cause, inf_g=inf_g, **kw
    )


def _svals(nodes, attr):
    return [getattr(n, attr) for n in nodes if n.get_sched_requests(_PD)]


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


def _seam_cr_nts(
    name: str, wg_name: str, hosts: int, max_r: int, lim, head_labels=None
):
    from ray.autoscaler._private.kuberay.autoscaling_config import (
        _derive_autoscaling_config_from_ray_cr,
    )
    from ray.tests.kuberay.test_autoscaling_config import get_basic_ray_cr

    cr = get_basic_ray_cr()
    cr["metadata"].update(namespace="default", name=name)
    cr["spec"]["headGroupSpec"]["rayStartParams"] = {"num-cpus": "0"}
    if head_labels:
        cr["spec"]["headGroupSpec"]["labels"] = dict(head_labels)
    wg = copy.deepcopy(cr["spec"]["workerGroupSpecs"][0])
    wg.update(
        groupName=wg_name,
        replicas=0,
        minReplicas=0,
        maxReplicas=max_r,
        numOfHosts=hosts,
        rayStartParams={},
    )
    wg["template"].setdefault("metadata", {})["annotations"] = {}
    wg["template"]["spec"]["nodeSelector"] = {}
    wg["template"]["spec"]["containers"][0]["resources"] = {
        "limits": lim,
        "requests": lim,
    }
    cr["spec"]["workerGroupSpecs"] = [wg]
    return AutoscalingConfig(
        _derive_autoscaling_config_from_ray_cr(cr), skip_content_hash=True
    ).get_node_type_configs()


def _gc(name, rack=None, mn=0, mx=8, prio=0):
    return _nt(
        name,
        _G4R,
        mn=mn,
        mx=mx,
        labels={**GPU_LABELS, **({_GDOM: rack} if rack else {})},
        prio=prio,
    )


def _gg(n=2, pin=None):
    return _mgang([{"CPU": 1, "GPU": 4}] * n, GPU_LABELS, _GDOM, pin)


def _gn(nt, iid, rack=None, used=None):
    return _run(nt, iid, _G4R, {**GPU_LABELS, **({_GDOM: rack} if rack else {})}, used)


_TC, _L4 = {"tpu_4x4": _tpu_cfg()}, {"tpu_4x4": 4}
_L_SH, _L_V4 = {_ACC: "TPU-V6E", _TOPO: "2x4", _POD: "v6e-8"}, {
    _ACC: "TPU-V6E",
    _TOPO: "2x2",
    _POD: "v6e-4",
}
_T_SH = _tpu_cfg("tpu_single", 0, 4, {"CPU": 4, "TPU": 8}, _L_SH)
_T_V4 = _tpu_cfg("tpu_v6e4", 0, 4, labels=_L_V4)
_CPU_TPU = {**_TC, "cpu": _tpu_cfg("cpu", 0, 8, _C8, {})}
_P4, _G4 = [_pt(f"p{w}") for w in range(4)], _tg()


def _boot_sl(i: int):
    u, sl = {"CPU": 1, "object_store_memory": 100}, f"slice-{i}"
    kw = {"object_store_memory": 1000, "rep": sl}
    return [
        _th(f"s{i}-0", sl, 0, u, **kw, **{sl: 1}),
        _th(f"s{i}-1", sl, 1, u, **kw),
        _pt(f"s{i}-p2", rep=sl),
        _pt(f"s{i}-p3", rep=sl),
    ]


_B0, _B1 = _boot_sl(0), _boot_sl(1)
_DEG0 = [_th("s0-0", _S0, 0, _TPU4, rep=_S0), _th("s0-1", _S0, 1, rep=_S0)]
_DEG1 = [_th("s1-0", _S1, 0, _TPU4, rep=_S1), _th("s1-1", _S1, 1, rep=_S1)]
_DEG_IDLE = (
    _DEG0
    + [_th(f"s1-{w}", _S1, w, {"CPU": 1}, rep=_S1) for w in (0, 1)]
    + [_pt(f"p{w}", rep=_S1) for w in (0, 1)]
)
_IDLE0, _P02 = [_th(f"s0-{w}", _S0, w) for w in range(4)], [
    _pt(f"p{w}", rep=_S0) for w in range(2)
]
_P12 = [_pt(f"p{w}", rep=_S1) for w in (2, 3)]
_SH0 = _run(
    "tpu_single", "sh-0", {"CPU": 4, "TPU": 8}, {**_L_SH, _SLICE: "single-0", _WID: "0"}
)
_V40 = _run("tpu_v6e4", "v0", _T4, {**_L_V4, _SLICE: "v4-0", _WID: "0"})
_TWO_H = {
    "tpu_4x4": _tpu_cfg("tpu_4x4", 0, 8, prio=10),
    "tpu_2x4": _tpu_cfg("tpu_2x4", 0, 4, labels=_L_SH),
}
_S0_W0B = [_th(f"s0-{w}", _S0, w, _TPU4 if w == 0 else None) for w in range(4)]
_S0_1B = [_th(f"s0-{w}", _S0, w, _T1 if w == 0 else None) for w in range(4)]
_FRAG2 = [
    _th(f"s{s}-{w}", f"slice-{s}", w, _TPU4 if w == 0 else None)
    for s in (0, 1)
    for w in range(4)
]
_STAG_IDLE = (
    [_th("s1-0", _S1, 0, idle=5000, rep=_S1)]
    + [_th(f"s2-{w}", "slice-2", w, idle=5000, rep="slice-2") for w in range(3)]
    + [_pt(f"p{w}", rep=_S1) for w in range(3)]
    + [_pt("p3", rep="slice-2")]
)
_NPACK = GangResourceRequest(requests=[_mk_req({"CPU": 2}, [(_AFF, "pg", "")])] * 2)
_G_16C = _tg([i // 4 for i in range(16)], _T1)
_G_8B = _tg([i // 2 for i in range(8)], _T1)
_G_8M = _tg([i // 2 for i in range(8)], {"CPU": 2, "TPU": 2})
_G_2V4 = [
    _tg((None,) * 4, _T1, None),
    _tg((None,) * 3, pod=None),
    _tg((None,) * 2, pod=None),
]
_C_SH, _C_V4 = {**_TC, "tpu_single": _T_SH}, {**_TC, "tpu_v6e4": _T_V4}
_C_M4S = {"tpu_4x4": _tpu_cfg(mn=4), "tpu_single": _T_SH}
_DUP0 = [_th("s0-0", _S0, 0), _pt("p1")]
_G23 = [_tg((2, 3), pin=_S0), _tg((2, 3), pin=_S1)]
_D2P = _DEG0 + _DEG1 + _P02 + _P12
_G_SH, _G_SHP = _tg((None,), _C1T8, "v6e-8"), _tg((None,), _C1T8, "v6e-8", "single-0")
_G_V4P = _tg((None,), _T4, "v6e-4", "v4-0")
_SH_C, _C0 = {"tpu_single": _T_SH}, [_run("cpu", "c0", _C8)]
_L24, _G_NIP = {"tpu_2x4": 4, "tpu_4x4": 4}, [_tg(not_in=[_S0]), _tg((2, 3), pin=_S0)]

_TPU_SLICE_CASES = [
    ("scale_zero_1", _TC, [_G4], None, (_L4, 0)),
    ("scale_zero_2", _TC, [_G4] * 2, None, ({"tpu_4x4": 8}, 0)),
    ("staggered_1", _TC, [_G4], _B0, ({}, 0)),
    ("staggered_2g_1s", _TC, [_G4] * 2, _B0, (_L4, 0)),
    ("staggered_2s", _TC, [_G4] * 2, _B0 + _B1, ({}, 0)),
    ("pinned_extra_pend", _TC, [_tg(pin=_S0)], _B0 + _P4[:2], ({}, 0)),
    ("no_attach_complete", _TC, [_G4] * 2, _S0_W0B + _P4, (_L4, 0)),
    ("per_chip_1_busy", _TC, [_G_16C] * 2, _S0_1B + _P4, (_L4, 0)),
    ("subhost_8b_4w", _TC, [_G_8B], None, (_L4, 0)),
    ("subslice_2h", _TC, [_tg((0, 1))], None, (_L4, 0)),
    ("complementary_subslices", _TC, [_tg((0, 1)), _tg((2, 3))], None, (_L4, 0)),
    ("reuse_min_workers", {"tpu_4x4": _tpu_cfg(mn=4)}, [_G4], None, (_L4, 0)),
    ("max_workers_caps", {"tpu_4x4": _tpu_cfg(mx=4)}, [_G4] * 2, None, (_L4, 1)),
    ("prefer_pending_over_deg_busy", _TC, [_G4], _DEG0 + _P4, ({}, 0)),
    ("prefer_boot_idle_over_deg_busy", _TC, [_G4], _DEG_IDLE, ({}, 0)),
    ("oob_wid", _TC, [_tg(range(5)), _G4], None, (_L4, 1)),
    ("dup_wid_infeasible", _TC, [_tg((0, 0))], _DUP0, ({}, 1)),
    ("fragmented_slices", _TC, [_G4], _FRAG2, (_L4, 0)),
    ("pinned_deg_busy_infeasible", _TC, [_tg((0,), pin=_S0)], _DEG0[:1], ({}, 1)),
    ("pinned_deg_pairs_boot", _TC, [_tg((2, 3), pin=_S0)], _DEG0 + _P02, ({}, 0)),
    ("two_pinned_deg_slices", _TC, _G23, _D2P, ({}, 0)),
    ("pinned_outranks_unpinned", _TC, [_G4, _tg(pin=_S0)], _IDLE0, (_L4, 0)),
    (
        "min_workers_other_tpu",
        _C_M4S,
        [_G_SH],
        None,
        ({"tpu_4x4": 4, "tpu_single": 1}, 0),
    ),
    ("pinned_other_type_no_regroup", _C_SH, [_G_SHP, _G4], [_SH0, *_DEG_IDLE], ({}, 0)),
    ("single_host_3b_infeasible", _SH_C, [_tg((None,) * 3, pod=None)], None, ({}, 1)),
    (
        "no_cpu_for_tpu_slice",
        _CPU_TPU,
        [_tg((None,) * 4, {"CPU": 1}, None)],
        _C0,
        (_L4, 0),
    ),
    ("slice_outranks_node_pack", _CPU_TPU, [_NPACK, _G4], _IDLE0, ({"cpu": 1}, 0)),
    ("no_leak_across_types", _C_V4, [_G_V4P, _G4], [_V40, *_DEG_IDLE], ({}, 0)),
    ("no_leak_across_gangs", _TC, [_G_8M, _G4], _DEG_IDLE, (_L4, 0)),
    ("two_host_vs_four_host_pack", _TWO_H, _G_2V4, None, (_L24, 0)),
    ("subhost_1_per_wid", _TC, [_tg((0, 1, 2, 3), _C1T1)], _B0, ({}, 0)),
    ("subhost_4_on_w0_launches", _TC, [_tg((0,) * 4, _C1T1)], _B0, (_L4, 0)),
    ("not_in_launches_new", _TC, [_tg(not_in=[_S0])], _IDLE0, (_L4, 0)),
    ("not_in_with_pinned", _TC, _G_NIP, _B0 + _B1, ({}, 0)),
    ("staggered_2_slices_idle_gt_0", _TC, [_G4] * 2, _STAG_IDLE, ({}, 0)),
]


@pytest.mark.parametrize(
    "cfgs,gangs,insts,exp",
    [pytest.param(c, g, i, e, id=k) for k, c, g, i, e in _TPU_SLICE_CASES],
)
def test_gang_locality_requirement_tpu_slices(cfgs, gangs, insts, exp):
    """STRICT_PACK on ray.io/tpu-slice-name for multi-host TPU slices."""
    assert _sg(cfgs, gangs, insts) == exp


@pytest.mark.parametrize(
    "case",
    [
        "dyn_and_single_nt",
        "static_mixed_and_shared",
        "hetero_and_ippr",
        "pin_and_static",
    ],
)
def test_gang_locality_requirement_gpu_domains(case):
    """STRICT_PACK on ray.io/gpu-domain with dynamic and static per-rack domains."""
    dyn = {"gb200": _gc("gb200")}
    racks = {"ra": _gc("ra", "rack-a"), "rb": _gc("rb", "rack-b")}
    half_g = _mgang([{"GPU": 2}] * 3, GPU_LABELS, _GDOM)
    if case == "dyn_and_single_nt":
        u0 = [_gn("gb200", "r0", "rk-0", _GPU4), _gn("gb200", "u0")]
        assert _sg(dyn, [_gg(), _gg(1)], u0) == ({"gb200": 3}, 0)
        frag = [
            _gn("gb200", f"r{r}-{n}", f"rk-{r}", {"GPU": 4 * n})
            for r in (0, 1)
            for n in (0, 1)
        ]
        assert _sg(dyn, [_gg()], frag) == ({"gb200": 2}, 0)
        assert _sg(dyn, [half_g] * 2) == ({"gb200": 4}, 0)
        sp_od = {"sp": _gc("sp", mx=1, prio=10), "od": _gc("od", mx=4, prio=1)}
        assert _sg(sp_od, [_gg()]) == ({"od": 2}, 0)
        assert _sg(sp_od, [_gg()], [_gn("od", "o0", "rk-0"), _pend("od", "o1")]) == (
            {},
            0,
        )
    elif case == "static_mixed_and_shared":
        rb0 = _gn("rb", "rb0", "rack-b")
        assert _sg(racks, [_gg()], [rb0]) == ({"rb": 1}, 0)
        assert _sg(
            racks, [_mgang([{"CPU": 1, "GPU": 4}], {}, _GDOM, "rack-a")], [rb0]
        ) == ({"ra": 1}, 0)
        boot = [_gn("gb200", "n0", "rk-0", {"CPU": 1}), _pend("gb200", "n1")]
        c_mix = {"gb200": _gc("gb200"), "rb": _gc("rb", "rack-b", mn=1)}
        assert _sg(c_mix, [_gg(), _gg(1, "rack-b")], boot) == ({"rb": 1}, 0)
        assert _sg(dyn, [_gg()] * 2, boot + [_pend("gb200", "n2")]) == ({"gb200": 1}, 0)
        for mx in (2, 4):
            assert _sg({"g": _gc("g", mn=2, mx=mx)}, [_gg()]) == ({"g": 2}, 0)
        sh = {"a": _gc("a", "sh"), "b": _gc("b", "sh")}
        sn = [
            _gn("a", "a0", "sh"),
            _gn("b", "b0", "sh"),
            _pend("a", "ap"),
            _pend("b", "bp"),
        ]
        assert _sg(sh, [_gg(4, "sh")], sn) == ({}, 0)
    elif case == "hetero_and_ippr":
        het = {
            "g2": _nt("g2", {"CPU": 8, "GPU": 2}, mx=5, labels=GPU_LABELS, prio=10),
            "g4": _nt("g4", _G4R, mx=2, labels=GPU_LABELS, prio=5),
        }
        hg = [_mgang([{"CPU": 2, "GPU": 2}] * n, GPU_LABELS, _GDOM) for n in (2, 3, 4)]
        assert _sg(het, hg) == ({"g2": 5, "g4": 2}, 0)
        p_het = [_pend("g2", f"a{i}") for i in range(5)] + [
            _pend("g4", f"b{i}") for i in range(2)
        ]
        assert _sg(het, hg, p_het) == ({}, 0)
        sp = _ippr_spec(8, 16, 1000, 2000)
        ps = [_pend("gb200", f"p{i}", _ALLOC, cid=f"pod-{i}") for i in (0, 1)]
        sts = {f"pod-{i}": _ippr_st(f"pod-{i}", sp, 8, 1000) for i in (0, 1)}
        ip = (IPPRSpecs({"gb200": sp}), sts)
        _check(dyn, ps, gangs=[half_g] * 2, launch={"gb200": 2}, inf_g=0, ippr=ip)
    elif case == "pin_and_static":
        bad = _gg(pin="rack-a")
        lcs = bad.bundle_selectors[
            0
        ].locality_requirement.label_selector.label_constraints
        lcs.append(
            LabelSelectorConstraint(
                label_key=_GDOM, operator=_IN, label_values=["rack-b"]
            )
        )
        assert _sg(racks, [bad], [_gn("rb", "rb0", "rack-b")]) == ({}, 1)
        cg = _lgang([_req(_GPU4, [("zone", _IN, ["ca"])])] * 2, _GDOM)
        l_tx, l_ca = {"zone": "tx", _GDOM: "ra"}, {"zone": "ca", _GDOM: "rz"}
        zr = {
            "tx": _nt("tx", _GPU4, mx=4, labels=l_tx, prio=10),
            "ca": _nt("ca", _GPU4, mx=4, labels=l_ca),
        }
        tx_r = [_run("tx", f"t{i}", _GPU4, l_tx, idle=90_000) for i in (0, 1)]
        ca_r = [_run("ca", f"c{i}", _GPU4, l_ca) for i in (0, 1)]
        _check(
            zr,
            tx_r + ca_r[:1],
            gangs=[cg],
            idle_s=60.0,
            launch={"ca": 1},
            term=["t0", "t1"],
        )
        _check(zr, tx_r + ca_r, gangs=[cg], idle_s=60.0, term=["t0", "t1"])
    else:
        raise AssertionError(f"Unhandled case: {case}")


def test_labeled_locality_gang_tight_max_num_nodes_with_booting_replica():
    """Labeled multi-host locality gang respects tight max_num_nodes without
    double-counting missing replica slots."""
    cfgs = {
        "head": _nt("head", _C4, mx=1, head=True),
        "gpu": _nt("gpu", _G4R, sz=4, mx=8),
    }
    hd = _head("head", "head", cpu=4.0, cid="pod-head")
    half_b = _pbatch("gpu", "p", 2, rep="rep-0", lid="L0")
    boot_full = half_b + _pbatch("gpu", "r-req", 2, _REQ, lid="L0")
    half_busy = [_run("gpu", f"r-{i}", _G4R, {}, _G4R, rep="rep-0") for i in (0, 1)]
    d_stop = _pend("gpu", "d-stop", _STOP, rep="rep-0", cid="pod-d-stop")
    half_drain = [_run("gpu", f"d-{i}", _G4R, {}, rep="rep-0") for i in (0, 1)] + [
        d_stop
    ]
    gang = [_sp(_GDOM, _CG4, 4, "_pg")]
    for mx in (8, 9):
        assert (
            _ok(cfgs, [hd] + boot_full, gang, max_nodes=mx).cluster_resources["CPU"]
            == 36.0
        )
    for workers in (half_busy + half_b, half_busy, half_drain):
        xs = [hd] + workers
        _inf0(cfgs, xs, gang, max_nodes=8)
        _up(cfgs, xs, {"gpu": 4}, gang, max_nodes=9)


def test_unlabeled_scale_from_zero_fallback_and_single_host_tpu():
    """Unlabeled gang scale-from-zero falls back when no type declares the label
    and prefers single-host TPU types declaring domain_label_key."""
    c_leg, g_leg = {"cpu-a": _nt("cpu-a", _C8, mx=4)}, [
        _sp("custom/zone", _C4, 2, "_pg_leg")
    ]
    _up(c_leg, [], {"cpu-a": 2}, g_leg)
    cfgs = {
        "cpu": _nt("cpu", _C8, mx=4, prio=50),
        **_tpu_nt("v6e-4", 1, 4, res=_T4, head="TPU-v6e-4-head", labels=_L_V4),
    }
    _up(cfgs, [], {"v6e-4": 1}, [_gang(_SLICE, [_mk_req({"CPU": 2})])])


def test_unused_sibling_trial_locality_label_cleanup():
    """schedule_in_domain pops trial locality labels from unused unlabeled pending
    siblings while preserving static labels and clearing `_TRIAL_SIBLING_KEY`."""
    cfgs = {"gpu": _nt("gpu", _G4R, mx=4, labels={"keep": "v"})}
    insts = [
        _run("gpu", "g-0", _G4R, {_CK: "clique-0", "keep": "v"}),
        _pend("gpu", "gp-1", _ALLOC),
        _pend("gpu", "gp-2", _ALLOC),
    ]
    g2 = _sp(_CK, _CG4, 2, "_pg_sib_cleanup")
    upd, inf = _try_sched_gang(_mk_ctx(cfgs, insts, [g2]), g2)
    assert not inf and all(_TRIAL_SIBLING_KEY not in n.labels for n in upd)
    sibs = [n for n in upd if n.im_instance_id in {"gp-1", "gp-2"}]
    used = [n for n in sibs if n.get_sched_requests(_PD)]
    unused = [n for n in sibs if not n.get_sched_requests(_PD)]
    assert len(used) == 1 and len(unused) == 1 and used[0].labels.get(_CK) == "clique-0"
    assert _CK not in unused[0].labels and unused[0].labels.get("keep") == "v"


def test_pinned_locality_domains_intersection_not_in_and_unspecified():
    """_pinned_domains intersects IN/NOT_IN filters across bundles and rejects
    contradictions and LABEL_OPERATOR_UNSPECIFIED."""
    cfgs = {"gpu": _nt("gpu", _T4, mx=12)}
    slices = [
        n
        for s in ("s0", "s1", "s2")
        for n in (
            _run("gpu", f"{s}-0", _T4, {_SLICE: s, _WID: "0"}, _TPU4),
            _run("gpu", f"{s}-1", _T4, {_SLICE: s, _WID: "1"}, idle=60_000),
        )
    ]
    rw2 = _req(_C1T4, [(_WID, _IN, ["2"])])
    g_inter = _gang(
        _SLICE,
        [
            _req(_C1T4, [(_SLICE, _IN, ["s0", "s1"])]),
            _req(_C1T4, [(_SLICE, _IN, ["s1", "s2"])]),
            rw2,
        ],
    )
    g_ni = _gang(
        _SLICE,
        [_req(_C1T4, [(_SLICE, _IN, ["s0", "s1"]), (_SLICE, _NOT_IN, ["s0"])]), rw2],
    )
    for g in (g_inter, g_ni):
        assert _pinned_domains([g]) == {_SLICE: {"s1"}}
        _check(cfgs, slices, gangs=[g], idle_s=10, term=["s0-1", "s2-1"], inf_g=1)
    g_c1 = _gang(_SLICE, [_req(_C1T4, [(_SLICE, _IN, [s])]) for s in ("s0", "s1")])
    g_c2 = _gang(
        _SLICE, [_req(_C1T4, [(_SLICE, _IN, ["s0"]), (_SLICE, _NOT_IN, ["s0"])])]
    )
    sel_u = LabelSelector(
        label_constraints=[
            LabelSelectorConstraint(
                label_key=_SLICE, operator=_IN, label_values=["s0"]
            ),
            LabelSelectorConstraint(label_key="bad", operator=_UNSPEC, label_values=[]),
        ]
    )
    assert _selector_key_filter(sel_u, _SLICE) == (set(), set())
    req_u = _mk_req(_C1T4)
    req_u.label_selectors.append(sel_u)
    for g in (g_c1, g_c2, _gang(_SLICE, [req_u])):
        assert _pinned_domains([g]) == {}
    _check(
        cfgs, slices, gangs=[g_c1], idle_s=10, term=["s0-1", "s1-1", "s2-1"], inf_g=1
    )
    assert _max_bundles_per_node([_req(_C1T4, [(_SLICE, _IN, ["s0"])])]) == 1


def test_domain_ranking_running_preference_and_edge_cases():
    """Verify 100%-running preference, RAY_STOP_REQUESTED exclusion, pinned
    max-worker protection, and non-STRICT_PACK fallback."""
    cfgs = {"gpu": _nt("gpu", _G4R, mx=8)}
    hb = _tslice("a", "slice-a", (0, 1), rep="slice-a") + _pbatch(
        "tpu_4x4", "a-p", 2, rep="slice-a"
    )
    c12, fr = {"tpu_4x4": _tpu_cfg(mx=12)}, _tslice("b", "slice-b", rep="slice-b")
    upd2, inf2 = _try_sched_gang(_mk_ctx(c12, hb + fr, [_G4]), _G4)
    assert not inf2 and {
        n.labels.get(_SLICE) for n in upd2 if n.get_sched_requests(_PD)
    } == {"slice-b"}
    sr = _run("gpu", "sr-0", _G4R, {"rack": "r-stopping"}, idle=1)
    sr.im_instance.status = _SR
    _up(cfgs, [sr], {"gpu": 1}, [_gang("rack", [_mk_req(_CG4)])])
    xs = [
        _run("gpu", "g-pin", _G4R, {"rack": "rack-pin"}, idle=90_000),
        _run("gpu", "g-free", _G4R, {"rack": "rack-free"}, idle=10_000),
    ]
    g_p = [_gang("rack", [_mk_req(_CG4)] * 2, [("rack", _IN, ["rack-pin"])])]
    _check({"gpu": _nt("gpu", _G4R, mx=1)}, xs, gangs=g_p, launch={}, term=["g-free"])
    g_fb = [
        _gang("", [_mk_req(_CG4)]),
        _gang("rack", [_mk_req(_CG4)], strategy=PlacementStrategy.PACK),
    ]
    _up(cfgs, [], {"gpu": 2}, g_fb)


def test_locality_gang_prefilter_implicit_ippr_and_fragmentation():
    """Verify implicit resources, IPPR max/effective-available parity (F6),
    in-progress resize-up/down, fragmented-slice rejection, and NOT_IN exclusion."""
    imp_k, gb = f"{IMPLICIT_RESOURCE_PREFIX}custom_implicit", 1024**3
    res4 = {"CPU": 4, "TPU": 4, "memory": 4 * gb}
    cfgs = _tpu_nt("tpu_4x4", 4, 16, res=res4, labels=TPU_LABELS)

    def _mk_g(extra=None, cpus=(1, 1, 1, 1)):
        return _lgang(
            [
                _req({"CPU": c, "TPU": 4, **(extra or {})}, _tpu_sel(h))
                for h, c in enumerate(cpus)
            ]
        )

    idle, alloc = _tslice("a", "slice-a", rep="rep-a"), _pbatch(
        "tpu_4x4", "p", 4, rep="rep-0"
    )
    _up(cfgs, [], _L4, [_mk_g({imp_k: 1.0})])
    for ex in (idle, alloc):
        for v in (1.0, 0.5):
            _ok(cfgs, ex, [_mk_g({imp_k: v})])
    _inf(cfgs, idle, [_mk_g({imp_k: 2.0})])

    tpu_sp = _ippr_spec(4, 8, 4 * gb, 8 * gb)
    specs = IPPRSpecs(groups={"tpu_4x4": tpu_sp})
    ip_in = _slice(
        "tpu_4x4", "a", "slice-a", range(4), res4, rep="rep-a", ex=TPU_LABELS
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
    r_mx = _check(
        cfgs, ip_in, gangs=[_mk_g(cpus=(6, 6, 1, 1))], ippr=(specs, _mk_st()), inf_g=0
    )
    assert _ip_res(r_mx) == [("cloud-a-0", 8), ("cloud-a-1", 8)]
    st_p = _mk_st(dc=6, dm=4 * gb, inprog=True)
    for i in range(4):
        st_p[f"cloud-a-{i}"].raylet_id = f"a-{i}"
    _ok(cfgs, ip_in, g6_tpu, ippr=(specs, st_p))

    pa, pb = _pbatch("tpu_4x4", "pa", 4, rep="rep-a"), _pbatch(
        "tpu_4x4", "pb", 4, rep="rep-b"
    )
    c8 = _tpu_nt("tpu_4x4", 4, 8, res=res4, labels=TPU_LABELS)
    _ok(
        c8, pa + pb, g6_tpu, ippr=(specs, {**_mk_st("pa", failed=True), **_mk_st("pb")})
    )

    # F6: Shared SchedulingNode.get_ippr_max_resources() governs both resize-up and resize-down.
    w_sp = _ippr_spec(2, 8, 2048, 8192, 300)
    w2r, r8m = {"CPU": 2, "memory": 2048}, {"CPU": 8, "memory": 8192}
    w_cfgs = {"w": _nt("w", w2r, mx=2), "big": _nt("big", r8m, mx=1)}
    d1_ip = _ippr_st("cloud-d1", w_sp, 2, 2048, 8, 8192, rid="r1", inprog=True)
    xs_ip = [
        _run("w", "d1", w2r, {_RK: "rack-0"}, {"CPU": 2}),
        _pend("big", "sib1", _ALLOC),
    ]
    ip_w = (IPPRSpecs({"w": w_sp}), {"cloud-d1": d1_ip})
    _ok(w_cfgs, xs_ip, [_sp(_RK, _C4, 2, "_pg_ippr")], ippr=ip_w)
    dn = _run("w", "d-down", r8m, {_RK: "rack-0"}, {"CPU": 2})
    sn_dn = SchedulingNode.new(dn, w_cfgs, True)
    assert sn_dn is not None
    sn_dn.ippr_status = _ippr_st(
        "cloud-d-down", w_sp, 8, 8192, 2, 2048, rid="rd", inprog=True
    )
    assert sn_dn.get_ippr_max_resources()["CPU"] == 2.0
    assert not _has_domain_spare_capacity([sn_dn], _spread({"CPU": 1}, 1, "_pg_down"))

    # Fragmented slices fail cleanly; NOT_IN excludes slice-0 and lets w0 idle-terminate.
    r16 = {"CPU": 16, "TPU": 4}
    frag = [
        n
        for s in range(4)
        for n in (
            _slice("tpu", f"s{s}", f"slice-{s}", (0, 1, 2), r16)
            + _slice("tpu", f"s{s}", f"slice-{s}", (3,), r16, {"CPU": 16})
        )
    ]
    c16 = {"tpu": _tpu_cfg("tpu", sz=4, mx=16)}
    _inf(c16, frag, [_sp(_SLICE, {"CPU": 10}, 4, "_pg_f4")])
    w2 = [
        _run("w", f"w{i}", _C4, {_SLICE: f"slice-{i}", "tier": "ok"}, idle=60_000)
        for i in (0, 1)
    ]
    g_ni = [_gang(_SLICE, [_req({"CPU": 2}, [(_SLICE, _NOT_IN, [_S0])])])]
    _check(
        {"w": _nt("w", _C4, mx=2)}, w2, gangs=g_ni, idle_s=10.0, inf_g=0, term=["w0"]
    )


def test_locality_gang_bundle_label_domain_pruning():
    """Bundle-level locality pins and NOT_IN contradictions select only allowed
    domains (verified via observable placement and idle termination, no spies)."""
    cfgs = {"tpu_4x4": _tpu_cfg(mx=8)}
    sa, sb = _tslice("a", "slice-a", idle=60_000, rep="rep-a"), _tslice(
        "b", "slice-b", idle=60_000, rep="rep-b"
    )
    slices, a_ids, b_ids = (
        sa + sb,
        [f"a-{i}" for i in range(4)],
        [f"b-{i}" for i in range(4)],
    )

    def _pbg(extra, pin=None):
        return _lgang(
            [_req(_C1T4, _tpu_sel(h) + [extra]) for h in range(4)], _SLICE, pin
        )

    g_b = [_pbg((_SLICE, _IN, ["slice-b"]))]
    g_z = [_pbg((_SLICE, _IN, ["slice-z"]))]
    _evict(cfgs, slices, a_ids, gangs=g_b, idle_s=10.0, inf_g=0)
    _evict(cfgs, slices, a_ids + b_ids, gangs=g_z, idle_s=10.0)
    _inf0(cfgs, slices, [_pbg((_SLICE, _NOT_IN, ["slice-a"]), pin="slice-a")])


def test_try_schedule_gang_read_only_nodes_and_backfill_cache():
    """_try_schedule_bundle_selector never mutates ScheduleContext nodes and
    caches missing replica slots across init/update/restricted_to."""
    cfgs, part = {"tpu_4x4": _tpu_cfg(mx=8)}, _tslice(
        "a", "slice-a", (0, 1, 2), rep="rep-a"
    )

    def _eq(c, miss, hr):
        assert c.get_missing_replica_slots_for_max() == miss and c.get_headroom() == hr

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

    ctx = _mk_ctx(cfgs, part, max_num_nodes=8)
    _eq(ctx, {"tpu_4x4": 1}, 4)
    before = _snap(ctx.peek_nodes())
    upd, inf = _try_sched_gang(ctx, _tg())
    assert not inf and _snap(ctx.peek_nodes()) == before
    _, inf2 = _try_sched_gang(ctx, _tg(pin="slice-none"))
    assert len(inf2) == 4 and _snap(ctx.peek_nodes()) == before
    _eq(
        ctx.restricted_to(ctx.peek_nodes()[:2], node_type_available=_L4),
        {"tpu_4x4": 1},
        4,
    )
    ctx.update(upd)
    _eq(ctx, {"tpu_4x4": 1}, 0)
    _eq(
        _mk_ctx(cfgs, part + [_th("a-3", "slice-a", 3, rep="rep-a")], max_num_nodes=8),
        {},
        4,
    )


def test_single_host_pinned_domain_idle_protection():
    """Single-host idle workers inside a pinned runtime domain stay protected while
    siblings are busy or warm, and scale down once all domain workers expire."""
    cfgs = {"gpu-sh": _nt("gpu-sh", _G4R, mx=6)}
    pin2 = [_sp(_CK, _CG4, 2, "_pg_sh_pin", "c0")]
    pin3 = [_sp(_CK, _CG4, 3, "_pg_sh_pin3", "c0")]

    def _g(iid, dom, used=None, idle=60_000):
        return _run("gpu-sh", iid, _G4R, {_CK: dom}, used, idle)

    xs_b = [_g("g0", "c0", _GPU4, 0), _g("g1", "c0"), _g("g2", "c1")]
    _check(cfgs, xs_b, gangs=pin2, idle_s=10.0, term=["g2"])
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

    excl = {"tpu-sh": _nt("tpu-sh", _T8, sz=1, mx=6, dom=_SLICE)}

    def _t(iid, sl, r, used=None, idle=60_000):
        return _run("tpu-sh", iid, _T8, {_SLICE: sl, _RK: r}, used, idle)

    t0 = _t("t0", "s0", "rack-0", _TPU4, 0)
    g_rk = [_sp(_RK, _T4, 2, "_pg_rk", "rack-0")]
    g_sl = [_sp(_SLICE, _T4, 2, "_pg_sl", "s0")]
    xs_t = [t0, _t("t1", "s1", "rack-0"), _t("t2", "s2", "rack-1")]
    _check(excl, xs_t, gangs=g_rk, idle_s=10.0, term=["t2"])
    _check(excl, [t0, _t("t1", "s1", "rack-0")], gangs=g_sl, idle_s=10.0, term=["t1"])
    _check(excl, [t0, _t("t1", "s0", "rack-0")], gangs=g_sl, idle_s=10.0, term=[])


def test_p1_regressions_short_circuit_stockout_outdated_and_stuck_pending():
    """Regressions for P1-1 short-circuit, P1-2 stockout ranking, P1-3 outdated
    domain_label_key pod upgrade, and P1-4 stuck pending under default config."""
    g8 = {"GPU": 8}
    # P1-1: Gang 2 does not short-circuit onto booting domain-a over idle running domain-b.
    cfgs1 = {
        "ga": _nt("ga", g8, mx=2, labels={_CK: "a"}),
        "gb": _nt("gb", g8, mx=2, labels={_CK: "b"}),
    }
    g1, g2 = _gang(_CK, [_mk_req(_GPU4)], [(_CK, _IN, ["a"])]), _gang(
        _CK, [_mk_req(_GPU4)]
    )
    xs1 = [
        _run("ga", "a-run", g8, {_CK: "a"}, g8),
        _pend("ga", "a-pend", _ALLOC, cid="ca-pend"),
        _run("gb", "b-run", g8, {_CK: "b"}, idle=60_000),
    ]
    _check(cfgs1, xs1, gangs=[g1, g2], idle_s=30.0, term=[])

    # P1-2: Cloud stockout (recov=0.0) loses to healthy type; both healthy -> fewer launches wins.
    cfgs2 = {
        "big": _nt("big", g8, mx=4, prio=1),
        "small": _nt("small", _GPU4, mx=4, prio=10),
    }
    gang2 = [_gang(_CK, [_mk_req(_GPU4)] * 2)]
    _check(
        cfgs2, [], gangs=gang2, recov={"big": 0.0, "small": 1.0}, launch={"small": 2}
    )
    _check(cfgs2, [], gangs=gang2, recov={"big": 1.0, "small": 1.0}, launch={"big": 1})

    # P1-3: Outdated running pod without domain_label_key still launches replacement.
    cfgs3 = {"tpu": _nt("tpu", _T4, sz=1, mx=4, dom=_SLICE, h="new-hash")}
    g3, old = [_gang(_SLICE, [_mk_req(_TPU4)])], [
        _run("tpu", "old-0", _T4, h="old-hash")
    ]
    _check(
        cfgs3,
        old,
        gangs=g3,
        disable_check=False,
        launch={"tpu": 1},
        term=["old-0"],
        inf_g=0,
    )

    # P1-4: With pending_idle_timeout_s=None, unscheduled ALLOCATED pod does not protect expired running node.
    cfgs4 = {"gpu": _nt("gpu", _G4R, mx=4, labels={_RK: "rack-0"})}
    g4 = [_gang(_RK, [_mk_req(_GPU4)] * 3, [(_RK, _IN, ["rack-0"])])]
    xs4 = [
        _run("gpu", "g0", _G4R, {_RK: "rack-0"}, idle=3_600_000),
        _pend("gpu", "p1", _ALLOC, cid="cp1"),
    ]
    _check(cfgs4, xs4, gangs=g4, max_nodes=2, idle_s=60.0, term=["g0"])


@pytest.mark.parametrize("pending_idle_s", [None, 10.0])
def test_f1_active_peer_lifecycle_monotonicity(pending_idle_s):
    """F1: Unified active-peer rule is transition-monotonic across all 6 lifecycle
    states (QUEUED, TO_LAUNCH, REQUESTED, ALLOCATED, RAY_INSTALLING, RAY_RUNNING)
    under both pending_idle_timeout_s=None and 10.0 with zero REQUESTED->ALLOCATED cliff."""
    rk0, non_run = {_RK: "rack-0"}, (_Q, _REQ, _ALLOC, _INST)
    cfgs = {
        "sh": _nt("sh", _G4R, mx=2, labels=rk0),
        "peer": _nt("peer", _G4R, mx=2, labels=rk0),
    }
    g_inf, exp_sh = _sp(_RK, _CG4, 5, "_pg_f1_inf", "rack-0"), _run(
        "sh", "sh-exp", _G4R, rk0, idle=60_000
    )
    kw = dict(idle_s=10.0, pending_idle_s=pending_idle_s)

    for st in non_run:
        rep = _sched(
            cfgs, [exp_sh, _pend("peer", "p0", st, cid="cp0")], gangs=[g_inf], **kw
        )
        assert _tids(rep) == ["sh-exp"], f"Unexpected cliff at status={st}"

    g_fit = _gang(
        _RK, [_req(_CG4, [("role", _IN, ["peer"])])], [(_RK, _IN, ["rack-0"])]
    )
    c_role = {
        "sh": cfgs["sh"],
        "peer": _nt("peer", _G4R, mx=2, labels={**rk0, "role": "peer"}),
    }
    _check(c_role, [exp_sh], gangs=[g_fit, g_inf], launch={"peer": 1}, term=[], **kw)
    for st in non_run:
        xs = [exp_sh, _pend("peer", "p0", st, cid="cp0")]
        _check(c_role, xs, gangs=[g_fit, g_inf], launch={}, term=[], **kw)

    for peer in (
        _run("peer", "p-busy", _G4R, rk0, _GPU4),
        _run("peer", "p-warm", _G4R, rk0, idle=2_000),
    ):
        _check(cfgs, [exp_sh, peer], gangs=[g_inf], term=[], **kw)
    exp_p = _run("peer", "p-exp", _G4R, rk0, idle=60_000)
    _check(cfgs, [exp_sh, exp_p], gangs=[g_inf], term=["p-exp", "sh-exp"], **kw)


def test_f3_static_domain_running_first_zero_launch_gate_and_pinned_dedup():
    """F3: Static domains evaluate running-only nodes before mixed running+booting,
    skip launch-capable trials once a 0-launch placement exists, and preserve exact
    pinning when requests are already pinned or partially pinned."""
    rk0 = {_RK: "rack-0"}
    c_mix = {
        "low": _nt("low", _G4R, mx=2, labels=rk0, prio=1),
        "high": _nt("high", _G4R, mx=2, labels=rk0, prio=10),
    }
    xs_mix = [
        _run("low", "low-0", _G4R, rk0, idle=60_000),
        _pend("high", "high-0", _ALLOC, cid="ch-0"),
    ]
    _ok(c_mix, xs_mix, [_sp(_RK, _GPU4, 1, "_pg_f3_run")], idle_s=10.0)

    c_two = {
        "ra": _nt("ra", _G4R, mx=4, labels={_RK: "rack-a"}, prio=10),
        "rb": _nt("rb", _G4R, mx=4, labels={_RK: "rack-b"}, prio=1),
    }
    boot_b = [_pend("rb", f"rb-{i}", _ALLOC, cid=f"cb-{i}") for i in (0, 1)]
    _ok(c_two, boot_b, [_sp(_RK, _GPU4, 2, "_pg_f3_gate")])

    b0 = _mk_req(
        _GPU4, [(_ANTI, "_pg_part", "")], label_selectors=[[(_RK, _IN, ["rack-a"])]]
    )
    b1 = _mk_req(_GPU4, [(_ANTI, "_pg_part", "")])
    _up(
        c_two,
        [_run("rb", "rb-run", _G4R, {_RK: "rack-b"})],
        {"ra": 2},
        [_gang(_RK, [b0, b1])],
    )


def test_static_domain_can_launch_a_replica_with_a_matching_worker_index():
    cfgs = {
        "cpu": _nt("cpu", _C4, labels={_WID: "0"}),
        "tpu": _nt("tpu", _T4, sz=2, dom=_SLICE, wid=_WID),
    }
    # The TPU group only gets the matching label when its replica is built.
    _up(cfgs, [], {"tpu": 2}, [_sp(_WID, _T4, 1, pin="0")])


def test_static_domain_accounts_for_committed_siblings_in_other_domains():
    cfgs = {
        "fixed": _nt("fixed", _G4R, labels={_CK: "a"}),
        "multi": _nt("multi", _G4R, sz=2, mx=4, dom=_SLICE, wid=_WID),
    }
    insts = [
        _run(
            "multi",
            f"{rep}-{wid}",
            _G4R,
            {_CK: clique, _SLICE: rep, _WID: wid},
            rep=rep,
            used=_G4R if (rep, wid) == ("r1", "1") else None,
        )
        for rep in ("r0", "r1")
        for wid, clique in (("0", "a"), ("1", "b"))
    ]
    # Busy r1-1 in b makes r1-0 the preferred worker in a. That leaves r0-0
    # for the bundle pinned to r0, and the fixed group can launch the third.
    gang = _lgang(
        [
            _req(_GPU4, [(_WID, _IN, ["0"]), (_CK, _IN, ["a"])]),
            _req(_GPU4, [(_SLICE, _IN, ["r0"])]),
            _req(_GPU4),
        ],
        label=_CK,
        pin="a",
    )
    _up(cfgs, insts, {"fixed": 1}, [gang])


def test_static_domain_skips_unlaunchable_infeasible_trial():
    gpu = {"GPU": 8}
    cfgs = {nt: _nt(nt, gpu, mx=1, labels={_CK: nt}) for nt in ("a", "b")}
    insts = [_run(nt, f"{nt}0", gpu, {_CK: nt}) for nt in ("a", "b")]
    gang = _sp(_CK, gpu, 2)
    ctx = _mk_ctx(cfgs, insts, [gang])
    calls = 0
    orig = ResourceDemandScheduler._try_schedule

    def counting_try_schedule(*args, **kwargs):
        nonlocal calls
        calls += 1
        return orig(*args, **kwargs)

    _, inf = _try_schedule_bundle_selector(
        ctx, gang.bundle_selectors[0], try_schedule_fn=counting_try_schedule
    )
    assert inf and calls == 0

    cfgs["a"] = _nt("a", gpu, mx=2, labels={_CK: "a"})
    ctx_ok = _mk_ctx(cfgs, insts, [gang])
    _, inf_ok = _try_schedule_bundle_selector(
        ctx_ok, gang.bundle_selectors[0], try_schedule_fn=counting_try_schedule
    )
    assert not inf_ok and calls == 1


def test_static_domain_ranking_counts_a_skipped_duplicate_as_running():
    cfgs = {nt: _nt(nt, _G4R, mx=2, labels={_CK: nt}) for nt in ("a", "b")}
    cfgs["multi"] = _nt("multi", _G4R, sz=2, mx=2)
    insts = [
        _run("multi", "new", _G4R, {_CK: "c"}, used=_G4R, rep="r", cid="c0"),
        _run("multi", "old", _G4R, {_CK: "b"}, rep="r", cid="c0"),
        _run("multi", "sib", _G4R, {_CK: "c"}, used=_G4R, rep="r", cid="c1"),
    ]
    # The old raylet breaks the tie in favor of b but adds no capacity.
    _up(cfgs, insts, {"b": 1}, [_sp(_CK, _GPU4, 1)])


def test_static_domain_launch_keeps_draining_replica_rows():
    cfgs = {
        "fixed": _nt("fixed", _GPU4, mx=1, labels={_CK: "a"}),
        "multi": _nt("multi", _GPU4, sz=2, mx=2),
    }
    insts = [
        _pend("multi", "stopping", _SR, rep="r"),
        _run("multi", "sibling", _GPU4, {_CK: "a"}, rep="r"),
    ]
    gang = _sp(_CK, _GPU4, 1)
    nodes, inf = _try_sched_gang(_mk_ctx(cfgs, insts, [gang]), gang)
    assert not inf
    assert [n.node_type for n in nodes if n.get_sched_requests(_PD)] == ["fixed"]
    assert sorted(n.im_instance_id for n in nodes if n.is_leaving) == [
        "sibling",
        "stopping",
    ]


def test_static_domain_launch_breaks_ties_in_favor_of_running_nodes():
    labels = {_CK: "a"}
    cfgs = {"gpu": _nt("gpu", _GPU4, mx=3, labels=labels)}
    insts = [
        _pend("gpu", "boot", _ALLOC, cid="pod-boot"),
        _run("gpu", "run", _GPU4, labels),
    ]
    # All three bundles need separate nodes. The largest goes to the running
    # node even though the booting node comes first in the input.
    gang = _lgang([_req({"GPU": n}) for n in (4, 3, 3)], label=_CK)
    nodes, inf = _try_sched_gang(_mk_ctx(cfgs, insts, [gang]), gang)
    assert not inf
    assert {
        n.im_instance_id: [r.resources_bundle["GPU"] for r in n.get_sched_requests(_PD)]
        for n in nodes
    } == {"run": [4], "boot": [3], None: [3]}


def test_static_domain_launch_combines_single_and_multi_worker_types():
    labels = {_CK: "a"}
    cfgs = {
        "fixed": _nt("fixed", _GPU4, mx=2, labels=labels),
        "multi": _nt("multi", _GPU4, sz=2, mx=2),
    }
    insts = [
        _run("fixed", "single", _GPU4, labels),
        _run("multi", "m0", _GPU4, labels, rep="r"),
        _run("multi", "m1", _GPU4, labels, rep="r"),
    ]
    _up(cfgs, insts, {"fixed": 1}, [_sp(_CK, _GPU4, 4)])


def test_f5_contradictory_pinned_gang_does_not_outrank_valid_pinned_gang():
    """F5: `_gang_request_sort_key` treats contradictory pinned gangs (`allowed=set()`)
    as unpinned (`bool(allowed) == False`), matching `_pinned_gang_specs`."""
    valid_pin = _sp(_RK, _CG4, 1, "_pg_ok", pin="rack-0")
    req = _req(_CG4, [(_RK, _IN, ["rack-0"]), (_RK, _NOT_IN, ["rack-0"])])
    bad_pin = _gang(_RK, [req], [(_RK, _IN, ["rack-0"]), (_RK, _IN, ["rack-1"])])
    assert _gang_request_sort_key(valid_pin) > _gang_request_sort_key(bad_pin)
    assert _gang_request_sort_key(bad_pin)[0] is False


def test_f7_rank_key_prefers_fewer_new_pending_reqs_over_has_running():
    """F7: Among 0-launch placements, fewer new pending requests beats merely
    having an unrelated running node in the domain."""
    cfgs = {
        "da": _nt("da", _G4R, mx=4, labels={_RK: "a"}),
        "db": _nt("db", _G4R, mx=4, labels={_RK: "b"}),
    }
    xs = [
        _run("da", "a-full", _G4R, {_RK: "a"}, _GPU4),
        _pend("da", "a-p0", _ALLOC, cid="ca0"),
        _pend("da", "a-p1", _ALLOC, cid="ca1"),
        _run("db", "b-free", _G4R, {_RK: "b"}, idle=60_000),
        _pend("db", "b-p0", _ALLOC, cid="cb0"),
    ]
    _ok(cfgs, xs, [_sp(_RK, _GPU4, 2, "_pg_f7")], idle_s=10.0)


def test_flat_unattributed_nodes_active_pinned_domain_protection():
    """Unattributed multi-worker nodes honor active pinned protection while a
    sibling keeps the domain alive, and scale down cleanly once fully idle."""
    rk0 = {_RK: "rack-0"}
    cfgs = {
        "sh": _nt("sh", _C4, mx=1, labels=rk0),
        "mw": _nt("mw", _C4, sz=2, mx=2, dom=_SLICE, labels=rk0),
    }
    g4 = [_sp(_RK, _C4, 4, "_pg_flat_pin", "rack-0")]
    sh_b, sh_i = _run("sh", "sh0", _C4, rk0, _C4), _run(
        "sh", "sh0", _C4, rk0, idle=60_000
    )
    mw = [_run("mw", f"mw{i}", _C4, rk0, idle=60_000) for i in (0, 1)]
    _check(cfgs, [sh_b, *mw], gangs=g4, idle_s=10.0, term=[], inf_g=1)
    _check(cfgs, [sh_i, *mw], gangs=g4, idle_s=10.0, term=["mw0", "mw1", "sh0"])
    _check(cfgs, [sh_i, mw[0]], gangs=g4, idle_s=10.0, term=["mw0", "sh0"], inf_g=1)


def test_pinned_domain_pending_idle_symmetry_and_multihost_scaleup():
    """F1 unified behavior: unscheduled pending peers do not shield already-expired
    running nodes, while busy running, TO_LAUNCH, and scheduled QUEUED replicas do."""
    rk0 = {_RK: "rack-0"}
    cfgs = {
        "sh": _nt("sh", _C4, mx=2, labels=rk0),
        "mw": _nt("mw", _CG4, sz=2, mx=2, dom=_SLICE, labels=rk0),
    }
    g_inf, g_gpu = _sp(_RK, _C4, 5, "_pg_inf5", "rack-0"), _sp(
        _RK, _CG4, 2, "_pg_gpu2", "rack-0"
    )
    sh_al, sh_id = _pend("sh", "sh0", _ALLOC), _run("sh", "sh0", _C4, rk0, idle=60_000)
    mw_id = _slice("mw", "mw", "s0", (0, 1), _CG4, idle=60_000, ex=rk0)
    mw_bu = _slice("mw", "mw", "s0", (0, 1), _CG4, used=_GPU4, ex=rk0)

    r1, r2, _ = _two_tick(cfgs, [sh_al, *mw_id], [sh_al], gangs=[g_inf])
    assert _tids(r1) == ["mw-0", "mw-1"] and _tids(r2) == ["sh0"]

    sh_fr = _pend("sh", "sh_fresh", _ALLOC)
    rb1, rb2, s_busy = _two_tick(
        cfgs, [sh_al, *mw_bu], [sh_al, sh_fr, *mw_bu], gangs=[g_inf]
    )
    assert (
        not rb1.to_terminate
        and not rb2.to_terminate
        and "sh" not in s_busy._pending_unneeded_since_s
    )

    _check(cfgs, [sh_id], gangs=[g_gpu, g_inf], idle_s=10.0, launch={"mw": 2}, term=[])
    mw_q = _pbatch("mw", "q", 2, _Q)
    _check(cfgs, [sh_id, *mw_q], gangs=[g_gpu, g_inf], idle_s=10.0, launch={}, term=[])
    rq1, rq2, _ = _two_tick(cfgs, [sh_id, *mw_q], mw_q, gangs=[g_inf])
    assert _tids(rq1) == ["sh0"] and _tids(rq2) == ["q-0", "q-1"]


def test_exclusive_boot_batch_rejects_oversized_gang():
    """On an exclusive 2-host group, 1 unlabeled running + 3 installing nodes on a
    shared launch ID split into two 2-host synthetic slices and reject a 3-host gang."""
    xs = [_run("tpu2", "u0", _T4, lid="lid-shared")] + _pbatch(
        "tpu2", "p", 3, _INST, lid="lid-shared"
    )
    _inf(_tpu_nt("tpu2", 2, 4, res=_T4), xs, [_sp(_SLICE, _T4, 3, "_pg_ex3")])


def test_gang_search_schedule_in_domain_prefers_running_over_booting():
    """When a domain has both running and booting nodes and running nodes fit
    the gang, schedule_in_domain uses only running nodes."""
    cfgs = _tpu_nt("tpu", sz=4, mx=8, res=_T4)
    xs = _slice("tpu", "r", "s0", (0, 1), _T4, rep="rep-0") + [
        _pend("tpu", f"p{i}", _ALLOC, rep="rep-0") for i in (2, 3)
    ]
    gang = _sp(_SLICE, _T4, 2, "_pg_run_pref")
    upd, inf = _try_sched_gang(_mk_ctx(cfgs, xs, [gang]), gang)
    assert not inf and sorted(_svals(upd, "im_instance_id")) == ["r-0", "r-1"]


def test_unpinned_gang_cannot_pool_booting_nodes_under_a_busy_domain():
    gpu = {"GPU": 8}
    cfgs = {nt: _nt(nt, gpu, mx=2) for nt in ("gpu-a", "gpu-b")}
    insts = [
        _run("gpu-a", "busy", gpu, {_CK: "c0"}, used=gpu),
        _pend("gpu-a", "boot-a", _ALLOC, cid="pod-a"),
        _pend("gpu-b", "boot-b", _ALLOC, cid="pod-b"),
    ]
    # Neither booting node has a known clique. Only gpu-b can launch a sibling.
    _up(cfgs, insts, {"gpu-b": 1}, [_sp(_CK, gpu, 2)])


def test_gang_pending_sibling_selection_deterministic_across_equal_rank_types():
    """Equal-rank unlabeled pending node types preserve config order when
    collected as gang siblings regardless of PYTHONHASHSEED."""
    cfgs = {
        nm: _nt(nm, _G4R, mx=4) for nm in ("gpu-x", "gpu-a", "gpu-b", "gpu-c", "gpu-d")
    }
    xs = [_run("gpu-x", "run-x", _G4R, {_CK: "c0"}, {"CPU": 4, "GPU": 0})] + [
        _pend(f"gpu-{k}", f"pend-{k}", _ALLOC) for k in "abcd"
    ]
    gang = _sp(_CK, _CG4, 2, "_pg_det_sib")
    nodes, inf = _try_sched_gang(_mk_ctx(cfgs, xs, [gang]), gang)
    assert not inf
    assert [
        n.im_instance_id
        for n in nodes
        if n.get_sched_requests(_PD) and not n.is_running
    ] == ["pend-a"]


def test_locality_gang_pinned_contradictory_staggered_and_anti_affinity_dedup():
    """Pinned rescheduling, impossible/contradictory pins, staggered subslices,
    NOT_IN domain exclusion, head-resource bijection, and anti-affinity dedup."""
    sibs, rw0 = _tslice("r0", "rep-0", (1, 2, 3), idle=90_000, rep="rep-0"), _tg(
        (0,), pin="rep-0"
    )
    _check(
        _TC, sibs + [_pt("p0", _ALLOC, rep="rep-0")], gangs=[rw0], idle_s=60.0, term=[]
    )
    _check(_TC, sibs, gangs=[rw0], idle_s=60.0, term=["r0-1", "r0-2", "r0-3"], inf_g=1)
    xs = [_pt(f"q{i}", _Q) for i in range(4)] + sibs + [_pt("p0", rep="rep-0")]
    _ok(_TC, xs, [rw0, _tg((0, 1))], idle_s=60.0, pending_idle_s=30.0, unneeded=2)

    sf, sf_ids = _tslice("sf", "s-full", idle=90_000), [f"sf-{w}" for w in range(4)]
    imp2 = GangResourceRequest(
        requests=[_req({"TPU": 999}, [(_SLICE, _IN, ["s-full"])])]
    )
    for imp in (_lgang([_mk_req({"TPU": 999})], pin="s-full"), imp2):
        _check(_TC, sf, gangs=[imp], idle_s=60.0, inf_g=1, term=sf_ids)
    assert (
        _pinned_domains(
            [_lgang([_req(_TPU4, [(_SLICE, _IN, ["s-x"])])], not_in=["s-x"])]
        )
        == {}
    )

    stag = [
        _th(
            f"s{s}-{w}",
            f"slice-{s}",
            w,
            None if (s, w) in ((0, 2), (2, 3)) else _TPU4,
            head=w == 0,
            rep=f"slice-{s}",
        )
        for s, ws in ((0, (0, 1, 2)), (1, (1, 2)), (2, (1, 2, 3)))
        for w in ws
    ] + [
        _pt("p0", rep=_S0),
        _pt("p1", rep=_S1),
        _pt("p2", rep=_S1),
        _pt("p3", rep="slice-2"),
    ]
    g3 = [_tg((None, None))] * 3
    assert _sg({"tpu_4x4": _tpu_cfg(mx=12)}, g3, stag) == ({}, 0) and _sg(
        _TC, g3, stag
    ) == ({}, 0)

    hcfg = {"tpu_4x4": _tpu_cfg(res=_HEAD_RES)}
    s3 = (
        _tslice("si", "s-idle", (1, 2, 3))
        + _tslice("sb", "s-busy", (0, 1, 3), _TPU4, head0=True)
        + [_pt(f"a{i}") for i in range(5)]
        + [_pt(f"q{i}", _Q) for i in range(4)]
    )
    nodes, inf = _try_sched_gang(_mk_ctx(hcfg, s3), _tg(not_in=["s-idle"]))
    assert not inf and _svals(nodes, "im_instance_status") == [_ALLOC] * 4
    sa_g = _mgang([_T4] + [{"CPU": 2, "TPU": 4}] * 3, {_POD: "v6e-16"}, _SLICE, "s-A")
    sa_i = (
        [_th("sa-0", "s-A", 0, {"CPU": 2}, head=True, rep="s-A")]
        + _tslice("sa", "s-A", (1, 2), rep="s-A")
        + _tslice("sb", "s-B", (1, 2, 3), rep="s-B")
        + [_pt("pi", _INST, rep="s-A"), _pt("pr", _REQ, rep="s-B")]
    )
    gs = [GangResourceRequest(requests=[_mk_req(_TPU4)]), sa_g]
    rep = _check(hcfg, sa_i, gangs=gs, reqs=[_rreq({_H16: 1}, 2)], inf_g=0, inf_r=0)
    assert rep.cluster_resources[_H16] == 2.0

    tagged = [
        _run("tpu", "tg-0", _T8, {_SLICE: "s-tg", _WID: "0", "_pg_r1": ""}, rep="R_tg")
    ] + _slice("tpu", "tg", "s-tg", (1, 2, 3), rep="R_tg")
    _inf0(
        _tpu_nt("tpu", 4, 4),
        tagged,
        [_sp(_SLICE, _TPU4, 4, k) for k in ("_pg_r1", "_pg_r2")],
    )


def test_locality_gang_deduplicates_dual_alive_raylet_restart_rows():
    """Dual-ALIVE raylet restart rows sharing a cloud_instance_id on multi-worker
    replicas must not inflate capacity or miscount slots."""
    cfgs = _tpu_nt("tpu", sz=4, mx=4, res=_T4)

    def _n(iid, w, cid):
        return _run("tpu", iid, _T4, {_SLICE: "s0", _WID: str(w)}, rep="rep-0", cid=cid)

    dup3 = [
        _n("p0-a", 0, "pod-0"),
        _n("p0-b", 0, "pod-0"),
        _n("p1", 1, "pod-1"),
        _n("p2", 2, "pod-2"),
    ]
    _inf0(cfgs, dup3, [_sp(_SLICE, _T4, 4, "_pg_dup")])
    g4 = _sp(_SLICE, _T4, 4, "_pg_dup4")
    upd, inf = _try_sched_gang(_mk_ctx(cfgs, dup3 + [_n("p3", 3, "pod-3")], [g4]), g4)
    assert not inf
    s_cids = _svals(upd, "cloud_instance_id")
    assert len(s_cids) == 4 and len(set(s_cids)) == 4


def test_static_domain_gang_excludes_leaving_and_live_pod_not_shadowed_by_stop_requested():
    """Static-domain locality gangs exclude RAY_STOP_REQUESTED nodes, and a
    RAY_STOP_REQUESTED row sharing cloud_instance_id with a live RAY_RUNNING row
    neither shadows the live pod nor inflates domain capacity."""
    _inf0(
        {"gpu_sh": _nt("gpu_sh", _G4R, mx=1, labels={_CK: "c0"})},
        [_pend("gpu_sh", "sh-sr", _SR, cid="sh-pod-0")],
        [_sp(_CK, _GPU4, 1)],
    )
    mw_cfgs = {"gpu_mw": _nt("gpu_mw", _G4R, sz=2, mx=2, labels={_CK: "c0"})}
    xs = [_pend("gpu_mw", "mw-0-sr", _SR, cid="mw-pod-0")] + [
        _run("gpu_mw", f"mw-{w}", _G4R, {_CK: "c0"}, cid=f"mw-pod-{w}")
        for w in range(2)
    ]
    _ok(mw_cfgs, xs, [_sp(_CK, _GPU4, 2)])
    _inf0(mw_cfgs, xs, [_sp(_CK, _GPU4, 3)])


def test_pinned_domain_idle_protection_deduplicates_dual_alive_slots():
    """Dual-ALIVE rows sharing one cloud_instance_id do not self-protect each
    other, while a distinct active peer pod protects expired siblings."""
    cfgs, g_inf = {"gpu-sh": _nt("gpu-sh", _G4R, mx=4)}, [_sp(_CK, _G4R, 4, pin="c0")]
    p0_act = _run("gpu-sh", "g0-new", _G4R, {_CK: "c0"}, _GPU4, cid="pod-0")
    p0_exp = _run("gpu-sh", "g0-old", _G4R, {_CK: "c0"}, idle=60_000, cid="pod-0")
    p1_act = _run("gpu-sh", "g1-act", _G4R, {_CK: "c0"}, _GPU4, cid="pod-1")
    _check(cfgs, [p0_act, p0_exp], gangs=g_inf, idle_s=10.0, term=["g0-old"], inf_g=1)
    _check(cfgs, [p1_act, p0_exp], gangs=g_inf, idle_s=10.0, term=[], inf_g=1)


def test_pinned_idle_protection_matches_surviving_peers_across_per_bundle_worker_ids():
    """Partial-rescheduling pinned gangs match surviving peers by resource fit
    (covering both per-bundle worker IDs and heterogeneous role=ps/role=worker
    peers) while still enforcing exact bundle selectors on the protected candidate."""
    cfgs = {
        "tpu": _nt("tpu", _T4, mx=4),
        "cpu": _nt("cpu", _C4, mx=2),
    }

    def _n(i, role, used=None, idle=0):
        lb = {_SLICE: "s0", _WID: str(i), "role": role}
        return _run("tpu", f"h{i}", _T4, lb, used, idle)

    unplaced = [
        _req(_T4, [(_WID, _IN, [w]), ("role", _IN, ["worker"])]) for w in ("2", "3")
    ]
    gang = [_gang(_SLICE, unplaced, [(_SLICE, _IN, ["s0"])])]
    # Per-bundle worker IDs AND heterogeneous surviving peer (role=ps) protect idle worker h2.
    for peers in (
        [_n(0, "worker", _TPU4), _n(1, "worker", _TPU4)],
        [_n(0, "ps", _TPU4)],
    ):
        _inf0(cfgs, [*peers, _n(2, "worker", idle=60_000)], gang, idle_s=30.0)
    # Candidate h2 failing exact bundle selector (role=other) is NOT protected.
    _evict(
        cfgs,
        [_n(0, "ps", _TPU4), _n(2, "other", idle=60_000)],
        ["h2"],
        _C_IDLE,
        gang,
        idle_s=30.0,
    )
    # Active peer lacking TPU capacity (CPU-only) cannot protect TPU candidate h2.
    _evict(
        cfgs,
        [_run("cpu", "c0", _C4, {_SLICE: "s0"}, _C4), _n(2, "worker", idle=60_000)],
        ["h2"],
        _C_IDLE,
        gang,
        idle_s=30.0,
    )


def test_cap_eviction_busy_multihost_outranks_pinned_booting_with_mixed_idle_ms():
    """`build_termination_units` detects busy running replicas directly via node
    state rather than tuple-indexing `sort_key`."""

    def _sn(iid, st, rid, sl, avail, idle=0, ray_id=""):
        n = SchedulingNode(
            "tpu",
            _TPU4,
            {"TPU": avail},
            {_SLICE: sl},
            SchedulingNodeStatus.SCHEDULABLE,
            im_instance_id=iid,
            im_instance_status=st,
            ray_node_id=ray_id,
            idle_duration_ms=idle,
        )
        n.replica_id = rid
        return n

    busy = [
        _sn("m0", _RUN, "rep-busy", "s-busy", 4.0, 0, "r0"),
        _sn("m1", _RUN, "rep-busy", "s-busy", 0.0, 1, "r1"),
    ]
    pin = [
        _sn("p0", _ALLOC, "rep-pin", "s-pin", 4.0),
        _sn("p1", _ALLOC, "rep-pin", "s-pin", 4.0),
    ]
    fns = (
        ResourceDemandScheduler._sort_nodes_for_termination,
        lambda n: (n.im_instance_id,),
    )
    for fn in fns:
        units = build_termination_units(
            busy + pin, {"tpu": 2}, sort_key=fn, pinned_domains={_SLICE: {"s-pin"}}
        )
        assert [u[0].replica_id for u in units] == ["rep-pin", "rep-busy"]


def test_unlabeled_pending_excludes_head_and_pinned_draining_cap_shrink_protection():
    """Unlabeled pending HEAD nodes are excluded from gang sibling pools, and
    pinned draining slices stay in Tier 1 ahead of healthy booting slices."""
    cfgs = {"head": _nt("head", _G4R, mx=0, head=True), "gpu": _nt("gpu", _G4R, mx=2)}
    h_al = _pend(
        "head", "head-alloc", _ALLOC, cid="cloud-head-alloc", kind=NodeKind.HEAD
    )
    xs_h, g_c0 = [h_al, _run("gpu", "g0", _G4R, {_CK: "c0"})], [
        _sp(_CK, _GPU4, 2, pin="c0")
    ]
    _inf0(cfgs, xs_h, g_c0)

    tpu_cfgs, g_sr = {"tpu": _tpu_cfg("tpu", mx=4)}, [
        _sp(_SLICE, _T4, 4, pin="slice-sr")
    ]
    drain = [
        _pend("tpu", f"sr-{w}", _SR if w == 0 else _ALLOC, rep="slice-sr", lid="lid-sr")
        for w in range(4)
    ]
    l1 = {**TPU_LABELS, _SLICE: "slice-sr", _WID: "1"}
    drain[1] = _run("tpu", "sr-1", _T4, l1, rep="slice-sr", lid="lid-sr")
    al4 = _pbatch("tpu", "al", 4, _ALLOC, lid="lid-al")
    _evict(tpu_cfgs, drain + al4, [f"sr-{w}" for w in range(4)], _C_MAXT, g_sr)


def test_pinned_draining_replica_does_not_evict_healthy_or_busy_pods_at_cap():
    """A pinned draining replica finishes draining in Tier 1 while healthy
    ALLOCATED and busy RAY_RUNNING pods survive cap enforcement."""
    cfgs, pin_g = {"tpu": _tpu_cfg("tpu", mx=8)}, [_sp(_SLICE, _T4, 4, pin="slice-pin")]
    l1 = {**TPU_LABELS, _SLICE: "slice-pin", _WID: "1"}
    drain = [
        _pend("tpu", "sr-0", _SR, rep="rep-pin", lid="lid-pin"),
        _run("tpu", "sr-1", _T4, l1, rep="rep-pin", lid="lid-pin"),
    ]
    healthy = _pbatch("tpu", "al", 4, _ALLOC, lid="lid-al")
    busy = _slice(
        "tpu", "b", "slice-busy", range(4), _T4, _T4, rep="rep-busy", ex=TPU_LABELS
    )
    deg = _slice(
        "tpu", "d", "slice-deg", (0, 1), _T4, _T4, rep="rep-deg", ex=TPU_LABELS
    )
    for extra, mx, cause in (
        (healthy, 6, _C_MAXN),
        (busy, 6, _C_MAXN),
        (deg + busy, 8, _C_MAXT),
    ):
        _evict(cfgs, drain + extra, ["sr-0", "sr-1"], cause, pin_g, max_nodes=mx)


def test_head_only_static_label_does_not_block_scale_from_zero_or_staggered_boot():
    """Head-only node types with static locality labels do not pollute static_domains,
    and static domains with live dynamic nodes try 0-launch pending-sibling pairing."""
    z_a = {_ZONE: "us-a"}
    c1 = {
        "head": _nt("head", _C4, mx=0, labels=z_a, head=True),
        "gpu": _nt("gpu", _G4R, mx=4),
    }
    hd, g1 = [_head("head", "h-0", cpu=4.0, labels=z_a)], [
        _sp(_ZONE, _GPU4, 2, "_pg_z1")
    ]
    _up(c1, hd, {"gpu": 2}, g1)
    c2 = {"cpu_z": _nt("cpu_z", _C4, mx=4, labels=z_a), "gpu": _nt("gpu", _G4R, mx=2)}
    xs2 = [_run("gpu", "g-0", _G4R, z_a), _pend("gpu", "g-1", _ALLOC, cid="pod-g1")]
    _ok(c2, xs2, [_sp(_ZONE, _GPU4, 2, "_pg_z2")])


def test_pinned_rescheduling_gang_pairs_booting_replacement_when_survivors_full():
    """A pinned rescheduling gang whose surviving domain nodes are full and carry
    anti-affinity still pairs with a booting replacement sibling."""
    cfgs = {"gpu": _nt("gpu", _G4R, mx=4)}
    surv = [
        _run("gpu", f"g-{i}", _G4R, {_CK: "clique-0", "_pg_r": ""}, _G4R)
        for i in range(3)
    ]
    rep = _pend("gpu", "g-rep", _ALLOC, cid="pod-rep")
    g = [_sp(_CK, _GPU4, 1, "_pg_r", "clique-0")]
    r1, r2, sched = _two_tick(cfgs, surv + [rep], gangs=g, pending_idle_s=10.0)
    assert not r1.to_terminate and not r2.to_terminate and not _unmet_gangs(r1)
    assert "gpu" not in sched._pending_unneeded_since_s
    free_blk = [
        _run("gpu", f"fb-{i}", _G4R, {_CK: "clique-0", "_pg_r": ""}) for i in range(3)
    ]
    assert not _has_domain_spare_capacity(
        _mk_ctx(cfgs, free_blk).peek_nodes(), _spread(_GPU4, 1, "_pg_r")
    )


def test_dedup_multihost_nodes_normalizes_heterogeneous_memory_and_accelerator_units():
    """Duplicate raylet-restart rows (both busy) rank by normalized per-resource
    utilization rather than raw sums where memory bytes drown out accelerator usage."""
    res_m = {"CPU": 8, "TPU": 4, "memory": 100 * 1024**3}
    cfgs = {"tpu": _tpu_cfg("tpu", sz=2, mx=2, res=res_m)}
    l0, l1 = {**TPU_LABELS, _SLICE: _S0, _WID: "0"}, {
        **TPU_LABELS,
        _SLICE: _S0,
        _WID: "1",
    }
    rm2 = {**res_m, "memory": res_m["memory"] + 1024}
    # Both rows are busy: p0-light uses 1 CPU (4 TPUs free); p0-heavy uses all 4 TPUs
    # (0 TPUs free) with +1KB more memory -> norm_avail must pick p0-heavy.
    xs = [
        _run("tpu", "p0-light", res_m, l0, {"CPU": 1}, rep="rep-0", cid="pod-0"),
        _run("tpu", "p0-heavy", rm2, l0, _TPU4, rep="rep-0", cid="pod-0"),
        _run("tpu", "p1", res_m, l1, rep="rep-0", cid="pod-1"),
    ]
    _inf0(cfgs, xs, [_sp(_SLICE, _TPU4, 2, pin=_S0)])


def test_pinned_gang_outranks_unpinned_multi_constraint_not_in_gang():
    """A pinned rescheduling gang outranks an unpinned gang carrying multiple
    NOT_IN/attribute constraints."""
    cfgs = {"gpu": _nt("gpu", _G4R, mx=2, labels={"zone": "us-a"})}
    xs = [_run("gpu", f"g-{i}", _G4R, {_CK: "c0", "zone": "us-a"}) for i in range(2)]
    pinned_g = _sp(_CK, _GPU4, 2, "_pg_pin", "c0")
    unpin = _gang(
        _CK,
        _spread(_GPU4, 2, "_pg_unpin"),
        [(_CK, _NOT_IN, ["c-bad"]), ("zone", _IN, ["us-a"])],
    )
    rep = _sched(cfgs, xs, gangs=[unpin, pinned_g])
    assert len(rep.capped_gang_resource_requests) == 1
    inf_cs = (
        rep.capped_gang_resource_requests[0]
        .bundle_selectors[0]
        .locality_requirement.label_selector.label_constraints
    )
    assert any(c.operator == _NOT_IN for c in inf_cs)


@pytest.mark.skipif(sys.platform == "win32", reason="KubeRay config skipped on Windows")
def test_kuberay_headgroup_max_worker_nodes_1_and_to_terminate_static_worker():
    """Real KubeRay headgroup (max_worker_nodes=1, is_head_node_type=True) and
    TO_TERMINATE/leaving scaled-to-zero static workers do not poison static_domains
    or skew domain_rank."""
    z_a, z_b, l2 = {_ZONE: "us-a"}, {_ZONE: "us-b"}, {"gpu_dyn": 2}
    lim_gpu = {"cpu": "8", "memory": "16Gi", "nvidia.com/gpu": "4"}
    nts = _seam_cr_nts("head-static-zone", "gpu-dyn", 1, 4, lim_gpu, head_labels=z_a)
    hg = nts["headgroup"]
    assert hg.max_worker_nodes == 1 and hg.is_head_node_type is True
    for xs in ([_head("headgroup", "h-0", cpu=0.0, labels=z_a)], []):
        _up(nts, xs, {"gpu-dyn": 2}, [_sp(_ZONE, _GPU4, 2, "_pg_kr_z")])

    c_out = {
        "cpu_old": _nt("cpu_old", _C4, mx=0, labels=z_a, h="new-hash"),
        "gpu_dyn": _nt("gpu_dyn", _G4R, mx=4),
    }
    old, g_out = [_run("cpu_old", "c-old", _C4, z_a, h="old-hash")], [
        _sp(_ZONE, _GPU4, 2, "_pg_out")
    ]
    _check(
        c_out, old, gangs=g_out, disable_check=False, launch=l2, term=["c-old"], inf_g=0
    )
    sr, g_lv = [_pend("cpu_old", "c-sr", _SR, cid="pod-c-sr")], [
        _sp(_ZONE, _GPU4, 2, "_pg_lv")
    ]
    _check(c_out, sr, gangs=g_lv, launch=l2, term=["c-sr"], inf_g=0)

    c_r = {
        "head": _nt("head", _C4, mx=1, labels=z_b, prio=100, head=True),
        "gpu": _nt("gpu", _G4R, mx=4),
    }
    g1 = _sp(_ZONE, _GPU4, 1, "_pg_rank")
    xs_r = [
        _head("head", "hb-0", cpu=4.0, labels=z_b),
        _run("gpu", "ga-0", _G4R, z_a),
        _run("gpu", "gb-0", _G4R, z_b),
    ]
    upd_r, inf_r = _try_sched_gang(_mk_ctx(c_r, xs_r, [g1]), g1)
    assert not inf_r and _svals(upd_r, "im_instance_id") == ["ga-0"]


def test_cap_eviction_pinned_leaving_busy_incomplete_and_tier2_ordering():
    """Cap eviction tiers: Tier 1 pinned leaving evicts ahead of healthy nodes;
    Tier 2 incomplete booting evicts ahead of complete booting (except all-REQUESTED);
    Tier 3 busy unpinned > pinned booting > idle unpinned; incomplete pinned evicts
    before complete unpinned idle."""
    cfgs_a = {
        "gpu_a": _nt("gpu_a", _G4R, mx=2, labels={_CK: "c0"}),
        "cpu_b": _nt("cpu_b", _C4, mx=2),
    }
    sr_a, pin_c0 = _pend("gpu_a", "a-sr", _SR, cid="pod-a-sr"), [
        _sp(_CK, _GPU4, 2, pin="c0")
    ]
    for h in (
        _pend("cpu_b", "b-al", _ALLOC, cid="pod-b-al"),
        _run("cpu_b", "b-run", _C4, idle=5_000),
    ):
        _evict(cfgs_a, [sr_a, h], ["a-sr"], _C_MAXN, pin_c0, max_nodes=1)
    c1, a_rep = {"gpu_a": _nt("gpu_a", _G4R, mx=1, labels={_CK: "c0"})}, _pend(
        "gpu_a", "a-rep", _ALLOC, cid="pod-a-rep"
    )
    _evict(c1, [sr_a, a_rep], ["a-sr"], _C_MAXT, pin_c0)

    cfgs_t2 = _tpu_nt("tpu", sz=2, mx=2, res=_T4)
    drain_r = [
        _pend("tpu", "d-0", _SR, rep="rep-d", cid="pd-0"),
        _run("tpu", "d-1", _T4, {_SLICE: "s-d", _WID: "1"}, rep="rep-d"),
    ]
    boot_b, g_sd = _pbatch("tpu", "b", 2, _ALLOC, rep="rep-b"), [
        _sp(_SLICE, _T4, 2, pin="s-d")
    ]
    _evict(cfgs_t2, drain_r + boot_b, ["d-0", "d-1"], _C_MAXT, g_sd)

    pin_al = _pend("gpu_a", "p-al", _ALLOC, cid="cp-al")
    for busy, exp in ((True, "p-al"), (False, "u-other")):
        u, ms = ({"CPU": 2}, 0) if busy else (None, 5_000)
        _evict(
            cfgs_a,
            [pin_al, _run("cpu_b", "u-other", _C4, used=u, idle=ms)],
            [exp],
            _C_MAXN,
            pin_c0,
            max_nodes=1,
        )

    p_inc = [_run("tpu", "p-0", _T4, {_SLICE: "s-pin", _WID: "0"}, rep="rep-p")]
    h_ok = _slice("tpu", "h", "s-ok", (0, 1), _T4, idle=60_000, rep="rep-h")
    _evict(cfgs_t2, p_inc + h_ok, ["p-0"], _C_MAXT, [_sp(_SLICE, _T4, 2, pin="s-pin")])

    cfgs_t4 = _tpu_nt("tpu", sz=4, mx=4, res=_T4)
    full_al = _pbatch("tpu", "f", 4, _ALLOC, rep="rep-full")
    inc0 = [_pend("tpu", "inc-0", _INST, rep="rep-inc", cid="pi0")]
    r2, f4 = _pbatch("tpu", "r", 2, _REQ, lid="lid-req"), [f"f-{i}" for i in range(4)]
    _evict(cfgs_t4, inc0 + full_al, ["inc-0"], _C_MAXT, inf_g=None)
    _evict(cfgs_t4, r2 + full_al, f4, _C_MAXT, inf_g=None)


@pytest.mark.parametrize(
    "case",
    ["idle_cpu_with_busy_gpu", "idle_gpu_with_busy_cpu", "all_idle_degraded_slice"],
)
def test_pinned_idle_protection_requires_bundle_fit_and_active_relevant_peer(case):
    """Pinned-domain idle protection requires bundle fit and a distinct active
    relevant peer."""
    if case == "all_idle_degraded_slice":
        t0 = _run(
            "tpu", "t-0", _T4, {_SLICE: "s-deg", _WID: "0"}, idle=60_000, rep="rep-deg"
        )
        c2, g_d = _tpu_nt("tpu", sz=2, mx=4, res=_T4), [
            _sp(_SLICE, _T4, 2, pin="s-deg")
        ]
        _evict(c2, [t0], ["t-0"], _C_IDLE, g_d, idle_s=30)
        return
    z_a = {_ZONE: "us-a"}
    cfgs = {
        "head": _nt("head", {"CPU": 0}, mx=1, head=True),
        "gpu": _nt("gpu", _G4R, mx=2),
        "cpu": _nt("cpu", _C4, mx=2),
    }
    hd, g_z = _head("head", "h-0", cpu=0.0), [_sp(_ZONE, _GPU4, 2, pin="us-a")]
    if case == "idle_cpu_with_busy_gpu":
        xs, exp = [
            hd,
            _run("gpu", "g-0", _G4R, z_a, _GPU4),
            _run("cpu", "c-0", _C4, z_a, idle=60_000),
        ], ["c-0"]
    else:
        xs, exp = [
            hd,
            _run("cpu", "c-1", _C4, z_a, _C4),
            _run("gpu", "g-1", _G4R, z_a, idle=60_000),
        ], ["g-1"]
    _evict(cfgs, xs, exp, _C_IDLE, g_z, max_nodes=3, idle_s=30)


def test_sibling_reuse_missing_label_guard_and_pinned_domain_types():
    """Min-workers TO_LAUNCH siblings are reused in-tick, running types missing
    locality_label do not scale-storm, and pinned sibling pairing includes
    domain_types excluded from unlabeled_candidate_types."""
    c_g, g0 = {"gpu": _nt("gpu", _G4R, mn=2, mx=4)}, [
        _run("gpu", "g-0", _G4R, {_CK: "c1"})
    ]
    _up(c_g, g0, {"gpu": 1}, [_sp(_CK, _GPU4, 2)])
    # More nodes don't help here, so max_workers is never the reason.
    for mx in (1, 4):
        c_c, c0 = {"cpu": _nt("cpu", _C4, mx=mx)}, [_run("cpu", "c-0", _C4)]
        rep = _inf0(c_c, c0, [_sp("missing_domain_key", _C4, 2)])
        assert len(rep.infeasible_gang_resource_requests) == 1
    cfgs_pin = {
        "gpu_a": _nt("gpu_a", _G4R, mx=2),
        "gpu_b": _nt("gpu_b", _G4R, mx=2, labels={_CK: "c2"}),
    }
    xs = [
        _run("gpu_a", "a-0", _G4R, {_CK: "c1"}, _GPU4),
        _pend("gpu_a", "a-1", _ALLOC, cid="ca-1"),
    ]
    _ok(cfgs_pin, xs, [_sp(_CK, _GPU4, 1, pin="c1")])


def test_vanished_midboot_batch_absorbs_strict_pack_gang_without_overlaunch():
    """An unclaimed mid-boot vanished batch projects synthetic REQUESTED slots
    that absorb a 4-bundle STRICT_PACK gang with 0 launches; a torn-down batch
    drops those slots and launches a fresh 4-worker replica."""
    cfgs, gang = _tpu_nt("tpu", sz=4, mx=8, res=_T4), [_sp(_SLICE, _T4, 4)]
    van = _pend("tpu", "v-0", _TERM, cid="pv-0", lid="lid-van", hist=(_ALLOC, _TERM))
    _ok(cfgs, [van, *_pbatch("tpu", "r", 3, _REQ, lid="lid-van")], gang)
    td = _pend(
        "tpu", "v-td", _TERM, cid="pv-td", lid="lid-td", hist=(_ALLOC, _TERMING, _TERM)
    )
    _up(cfgs, [td, *_pbatch("tpu", "tr", 3, _REQ, lid="lid-td")], {"tpu": 4}, gang)


def test_schedule_in_domain_prefers_running_before_booting_regardless_of_instance_order():
    """Mixed running + booting domains must place bundles on idle running nodes
    before pending nodes even when pending nodes appear first in current_instances."""
    cfgs = {"w0": _nt("w0", _C4, mx=4, labels={_RK: "d0"}, idle=30.0)}
    insts = [
        _pend("w0", "pend-1", _ALLOC, cid="cp-1"),
        _pend("w0", "pend-2", _ALLOC, cid="cp-2"),
        _run("w0", "run-0", _C4, {_RK: "d0"}, idle=60_000),
    ]
    gang = _sp(_RK, _C4, 2)
    # Must place one bundle on run-0 (keeping it alive) + one on pend-1, never
    # scheduling both on booting nodes and idle-terminating run-0.
    _check(cfgs, insts, gangs=[gang], idle_s=30.0, launch={}, term=[], inf_g=0)


def test_pinned_idle_unscheduled_min_workers_feasible_gang_and_multihost_units():
    """Verify: (1) unscheduled min_workers TO_LAUNCH peer does not shield expired
    nodes across TO_LAUNCH->QUEUED; (2) a feasible pinned gang does not shield
    surplus expired nodes; (3) multi-host build_idle_units respects protected_node_ids."""
    rk = {_RK: "rack-0"}
    cfgs_min = {
        "sh": _nt("sh", _G4R, mx=2, labels=rk),
        "peer": _nt("peer", _G4R, mn=1, mx=2, labels=rk),
    }
    sh_exp = [_run("sh", "sh-exp", _G4R, rk, idle=60_000)]
    g_inf = [_sp(_RK, _CG4, 5, "_pg_min_inf", "rack-0")]
    _check(
        cfgs_min,
        sh_exp,
        gangs=g_inf,
        idle_s=10.0,
        launch={"peer": 1},
        term=["sh-exp"],
        inf_g=1,
    )

    xs_f = [_run("gpu", f"g{i}", _G4R, rk, idle=60_000) for i in (0, 1)]
    g_f = [_sp(_RK, _GPU4, 1, "_pg_feas", "rack-0")]
    _check(
        {"gpu": _nt("gpu", _G4R, mx=4, labels=rk)},
        xs_f,
        gangs=g_f,
        idle_s=10.0,
        launch={},
        term=["g1"],
        inf_g=0,
    )

    c_mh = {"mw": _nt("mw", _G4R, sz=2, mx=6)}
    r0 = [
        _run("mw", "r0-0", _G4R, {_CK: "c0"}, _GPU4, rep="rep-0"),
        _run("mw", "r0-1", _G4R, {_CK: "c0"}, idle=60_000, rep="rep-0"),
    ]
    r1 = [
        _run("mw", f"r1-{i}", _G4R, {_CK: "c0"}, idle=60_000, rep="rep-1")
        for i in (0, 1)
    ]
    r2 = [
        _run("mw", f"r2-{i}", _G4R, {_CK: "c1"}, idle=60_000, rep="rep-2")
        for i in (0, 1)
    ]
    _evict(
        c_mh,
        r0 + r1 + r2,
        ["r2-0", "r2-1"],
        _C_IDLE,
        [_sp(_CK, _GPU4, 4, "_pg_mh_pin", "c0")],
        idle_s=10.0,
    )


def test_worker_index_locality_scales_without_fixed_label_helper():
    """Planned worker-index labels must scale from zero when pinned and must not
    collapse distinct indices onto one synthetic domain when unpinned."""
    cfgs = {"tpu": _nt("tpu", _T4, sz=4, mx=12, dom=_SLICE, wid=_WID)}
    # Pinned to worker index 0: each 4-host replica supplies one worker 0, so two
    # 4-TPU bundles require two replicas (8 hosts).
    _up(cfgs, [], {"tpu": 8}, [_sp(_WID, _T4, 2, pin="0")])
    # Unpinned on worker-index key: two 4-TPU bundles still need two replicas
    # because no single replica has two hosts sharing the same worker index.
    _up(cfgs, [], {"tpu": 8}, [_sp(_WID, _T4, 2)])
    # Out-of-range worker index stays infeasible; NOT_IN ["0"] picks a non-zero slot.
    _check(cfgs, [], gangs=[_sp(_WID, _T4, 1, pin="4")], launch={}, inf_g=1)
    _up(cfgs, [], {"tpu": 4}, [_gang(_WID, [_req(_T4, [(_WID, _NOT_IN, ["0"])])])])
    # Distinct replica sizes + fixed-index shadowing must seed a clean large-only index.
    mixed = {
        "small": _nt("small", _C4, sz=2, mx=2, dom=_SLICE, wid=_WID),
        "large": _nt("large", {"CPU": 16}, sz=4, mx=4, dom=_SLICE, wid=_WID),
    }
    _up(
        mixed,
        [],
        {"large": 4},
        [_lgang([_req(_C4), _req(_C4)], label=_WID)],
        max_nodes=4,
    )
    shadowed = {
        "fix1": _nt("fix1", _C4, mx=1, labels={_WID: "1"}),
        "large": _nt("large", {"CPU": 16}, sz=4, mx=4, dom=_SLICE, wid=_WID),
    }
    _up(
        shadowed,
        [],
        {"large": 4},
        [
            _gang(
                _WID,
                [
                    _req(_C4, [(_WID, _NOT_IN, ["0"])]),
                    _req(_C4, [(_WID, _NOT_IN, ["0"])]),
                ],
            )
        ],
        max_nodes=4,
    )


def test_domain_resource_totals_prefilter_is_bundle_order_independent():
    """Large + fractional resource totals must not drift past RESOURCE_EPSILON
    and prune a feasible static or cold-start domain based on bundle order."""
    key = "credits"
    big = 20_000_000
    # Static full-rack domain: 20_000_000 + 10 * 0.1 == 20_000_001 exactly.
    cfgs = {
        "big": _nt("big", {key: big}, mx=1, labels={_RK: "a"}),
        "small": _nt("small", {key: 1}, mx=1, labels={_RK: "a"}),
    }
    insts = [_run(nt, nt, cfg.resources, {_RK: "a"}) for nt, cfg in cfgs.items()]
    for quantities in ([0.1] * 10 + [big], [big] + [0.1] * 10):
        gang = _lgang([_req({key: q}) for q in quantities], label=_RK)
        _check(cfgs, insts, gangs=[gang], max_nodes=2, launch={}, term=[], inf_g=0)

    # Fractional used supply at large magnitude (1 ULP > RESOURCE_EPSILON):
    # (20M - 0.1) + (1 - 0.6) rounds to 20000000.299999997 vs demand 20000000.3.
    frac_cfgs = {
        "big": _nt("big", {key: big}, mx=1, labels={_RK: "a", "tier": "big"}),
        "small": _nt("small", {key: 1}, mx=1, labels={_RK: "a", "tier": "small"}),
    }
    frac_insts = [
        _run("big", "big", {key: big}, {_RK: "a", "tier": "big"}, used={key: 0.1}),
        _run("small", "small", {key: 1}, {_RK: "a", "tier": "small"}, used={key: 0.6}),
    ]
    frac_gang = _lgang(
        [
            _req({key: 19_999_999}),
            _req({key: 0.9}, [("tier", _IN, ["big"])]),
            _req({key: 0.4}, [("tier", _IN, ["small"])]),
        ],
        label=_RK,
    )
    _check(
        frac_cfgs,
        frac_insts,
        gangs=[frac_gang],
        max_nodes=2,
        launch={},
        term=[],
        inf_g=0,
    )

    # Cold-start exclusive domain (4-host slice, 5M credits each = 20M total).
    tpu_cfg = {"tpu": _nt("tpu", {key: 5_000_000, "TPU": 4}, sz=4, mx=12, dom=_SLICE)}
    whole = [{key: 5_000_000, "TPU": 4}] * 3 + [{key: 4_999_999, "TPU": 4}]
    parts = [{key: 0.1}] * 10
    for bundles in (parts + whole, whole + parts):
        gang = _lgang([_req(b) for b in bundles], label=_SLICE)
        _up(tpu_cfg, [], {"tpu": 4}, [gang])


if __name__ == "__main__":
    if os.environ.get("PARALLEL_CI"):
        sys.exit(pytest.main(["-n", "auto", "--boxed", "-vs", __file__]))
    else:
        sys.exit(pytest.main(["-sv", __file__]))
