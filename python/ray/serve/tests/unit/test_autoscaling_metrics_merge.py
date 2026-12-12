"""Equivalence tests for the columnar timeseries kernels.

`autoscaling_metrics_merge` is a flat-array port of the object kernels in
`metrics_utils`. Every test here pins the port against the original on the same
inputs, since the controller's autoscaling decisions depend on them agreeing.
"""

import random
import sys
from unittest import mock

import numpy as np
import pytest

from ray.serve._private import autoscaling_metrics_merge as merge
from ray.serve._private.autoscaling_state import DeploymentAutoscalingState
from ray.serve._private.common import DeploymentID, TimeStampedValue
from ray.serve._private.metrics_utils import (
    aggregate_timeseries,
    merge_instantaneous_total,
)
from ray.serve.config import AggregationFunction, AutoscalingConfig


def _to_arrays(tl):
    ts, val, offs = [], [], [0]
    for s in tl:
        ts += [p.timestamp for p in s]
        val += [p.value for p in s]
        offs.append(len(ts))
    return np.array(ts, "f8"), np.array(val, "f8"), np.array(offs, "i8")


def test_round_10ms_matches_c_round_on_ties():
    """The kernel rounds with C round() (half away from zero); np.round is half-to-even,
    so the two disagree on exact .5 ties at the 10ms scale."""
    ties = np.array([0.125, 1700000000.125])
    assert [float(x) for x in merge._round_10ms(ties)] == [0.13, 1700000000.13]
    assert float(np.round(ties[0], 2)) == 0.12


def test_array_merge_matches_object_kernels():
    """The numpy merge/aggregate must match the object-list Cython kernels exactly,
    for every aggregation function, on randomized ragged inputs."""
    rng = random.Random(7)
    for _ in range(600):
        tl = []
        for _ in range(rng.randint(1, 7)):
            tss = sorted(
                {
                    round(rng.uniform(88, 96) + j * rng.uniform(0.03, 0.6), 2)
                    for j in range(rng.randint(1, 10))
                }
            )
            tl.append([TimeStampedValue(t, float(rng.randint(0, 12))) for t in tss])
        merged = merge_instantaneous_total(tl)
        ref_merge = [(round(p.timestamp, 2), p.value) for p in merged]
        ts, val, offs = _to_arrays(tl)
        mts, mtot = merge.merge_instantaneous_total_arrays(ts, val, offs)
        assert ref_merge == [(round(float(t), 2), float(v)) for t, v in zip(mts, mtot)]
        now = 100.0
        lw = max(now - merged[-1].timestamp, 1e-3) if merged else 1e-3
        aligned = None
        ne = [s for s in tl if s]
        if merged and len(ne) > 1:
            a = max(s[0].timestamp for s in ne)
            if a <= merged[-1].timestamp:
                aligned = a
        for fn in (
            AggregationFunction.MEAN,
            AggregationFunction.MAX,
            AggregationFunction.MIN,
        ):
            # Mirror production: MAX/MIN read the window open on the 10ms
            # basis of the merged events; MEAN keeps it raw.
            ws = None
            if aligned is not None:
                a = aligned
                if fn in (AggregationFunction.MAX, AggregationFunction.MIN):
                    a = float(merge._round_10ms(np.array([a]))[0])
                ws = max(a, merged[0].timestamp)
            ref_v = (
                aggregate_timeseries(merged, fn, last_window_s=lw, window_start=ws)
                or 0.0
            )
            arr_v = merge.merge_and_aggregate_arrays(ts, val, offs, now, fn.value)
            assert abs(ref_v - arr_v) < 1e-9, (fn, ref_v, arr_v)


def test_array_merge_matches_object_kernels_dense_buckets():
    """Both harnesses above keep points >=10ms apart -- one pre-rounds timestamps to 2
    decimals, the other steps by >=0.031s -- so no two points of a source ever land in
    the same rounding bucket and the collapse path goes untested. This one packs several
    points per bucket, which is where change detection and rounding can disagree."""
    rng = random.Random(19)
    for _ in range(400):
        tl = []
        for _ in range(rng.randint(2, 5)):
            t = 88.0 + rng.random()
            s = []
            for _ in range(rng.randint(1, 9)):
                t += rng.choice([0.0005, 0.001, 0.003, 0.02, 0.5])
                s.append(TimeStampedValue(t, float(rng.choice([0, 1, 2, 3]))))
            tl.append(s)
        ts, val, offs = _to_arrays(tl)
        mts, mtot = merge.merge_instantaneous_total_arrays(ts, val, offs)
        ref = merge_instantaneous_total(tl)
        assert len(mts) == len(ref), (len(mts), len(ref), tl)
        for i, p in enumerate(ref):
            assert abs(float(mts[i]) - p.timestamp) < 1e-9, (i, tl)
            assert abs(float(mtot[i]) - p.value) < 1e-9, (i, tl)


def test_merge_emits_event_for_change_inside_one_bucket():
    """Regression: a source changing value twice inside ONE 10ms bucket must still emit
    an event. Rounding and collapsing before LOCF change detection nets the change to
    zero and drops it -- this input emptied the merge entirely, which makes
    merge_and_aggregate_arrays short-circuit to 0.0 and the deployment read no load."""
    tl = [
        [TimeStampedValue(0.7608, 0.0)],
        [TimeStampedValue(0.3669, 3.0), TimeStampedValue(0.3684, 0.0)],
    ]
    ts, val, offs = _to_arrays(tl)
    mts, mtot = merge.merge_instantaneous_total_arrays(ts, val, offs)
    ref = merge_instantaneous_total(tl)
    assert len(ref) == 1 and len(mts) == 1
    assert abs(float(mts[0]) - ref[0].timestamp) < 1e-9
    assert abs(float(mtot[0]) - ref[0].value) < 1e-9


def test_array_path_equals_production_object_path_unrounded_timestamps():
    """Array and object paths must agree on real (unrounded) time.time()-style stamps.

    test_array_merge_matches_object_kernels generates timestamps already rounded to 2
    decimals, which makes every round() inside the array path a no-op -- it cannot see a
    rounding divergence. Production timestamps are not 2-decimal.

    The reference here is the production method itself, not a reimplementation of its
    window logic, and time.time() is pinned because that method reads it internally.
    """
    rng = random.Random(11)
    for _ in range(200):
        tl = []
        for _ in range(rng.randint(1, 5)):
            base = 88.0 + rng.random()
            tss = sorted(
                {
                    base + j * (0.031 + rng.random() * 0.4)
                    for j in range(rng.randint(1, 8))
                }
            )
            tl.append([TimeStampedValue(t, float(rng.randint(0, 12))) for t in tss])

        das = DeploymentAutoscalingState(DeploymentID(name="d", app_name="a"))
        das._config = AutoscalingConfig(min_replicas=1, max_replicas=10)
        ts, val, offs = _to_arrays(tl)

        now = 100.0
        with mock.patch("time.time", return_value=now):
            expected = das._merge_and_aggregate_timeseries(list(tl))
            actual = merge.merge_and_aggregate_arrays(ts, val, offs, now, "mean")
        assert abs(expected - actual) < 1e-9, (expected, actual, tl)

        # A lone series is passed through untouched by the object path, so the array
        # path must not perturb its timestamps either.
        if len([s for s in tl if s]) == 1:
            mts, _ = merge.merge_instantaneous_total_arrays(ts, val, offs)
            merged = merge_instantaneous_total(tl)
            assert [float(p.timestamp) for p in merged] == [float(x) for x in mts]


def test_aggregate_arrays_max_min_count_value_in_effect_at_window_open():
    """MAX/MIN must count the total already in effect when the window opens
    (between events), like MEAN does -- not only events inside the window.
    Dropping the carried value under-reports MAX when the total only falls
    inside the window, and over-reports MIN when it only rises."""
    mts = np.array([0.1, 0.5, 0.9])
    # In effect at 0.3 (window open) is 6; the total then falls to 1.
    assert (
        merge.aggregate_arrays(mts, np.array([6.0, 1.0, 1.0]), "max", 0.3, 1.0) == 6.0
    )
    # In effect at 0.3 is 6; the total then rises to 16.
    assert (
        merge.aggregate_arrays(mts, np.array([6.0, 16.0, 16.0]), "min", 0.3, 1.0) == 6.0
    )


def test_merge_and_aggregate_max_min_idle_replica_opens_window():
    """A newly started idle replica (first value 0) adds no change event, so
    the window opens between merged events. The total in effect at the open
    (6 throughout [100.3, 100.6)) must count toward MAX/MIN."""
    # Replica A holds 6, then drops to 1 at 100.6; idle replica B starts 100.3.
    tl = [
        [TimeStampedValue(100.0, 6.0), TimeStampedValue(100.6, 1.0)],
        [TimeStampedValue(100.3, 0.0)],
    ]
    ts, val, offs = _to_arrays(tl)
    assert merge.merge_and_aggregate_arrays(ts, val, offs, 101.0, "max") == 6.0

    # MIN variant: A rises 6 -> 16 at 100.6; the in-effect 6 is the trough.
    tl[0][1] = TimeStampedValue(100.6, 16.0)
    ts, val, offs = _to_arrays(tl)
    assert merge.merge_and_aggregate_arrays(ts, val, offs, 101.0, "min") == 6.0


def test_merge_and_aggregate_max_min_rounding_guard():
    """Carrying the value in effect must not carry a *partial* total: B's
    first event at raw 1001.007 rounds forward to 1001.01, so a raw-basis
    window open would carry A's pre-B 0 into MIN. The total is 6 throughout
    the aligned window, so both MAX and MIN are 6."""
    tl = [
        [TimeStampedValue(1000.0, 1.0), TimeStampedValue(1000.5, 0.0)],
        [TimeStampedValue(1001.007, 6.0)],
    ]
    ts, val, offs = _to_arrays(tl)
    assert merge.merge_and_aggregate_arrays(ts, val, offs, 1002.0, "min") == 6.0
    assert merge.merge_and_aggregate_arrays(ts, val, offs, 1002.0, "max") == 6.0


def test_object_and_array_paths_agree_for_max_min_unrounded_timestamps():
    """The production object path (with a MAX/MIN config) and the array path
    must agree on unrounded timestamps, including the rounded window open."""
    rng = random.Random(23)
    for fn, fn_name in (
        (AggregationFunction.MAX, "max"),
        (AggregationFunction.MIN, "min"),
    ):
        for _ in range(100):
            tl = []
            for _ in range(rng.randint(2, 5)):
                base = 88.0 + rng.random()
                tss = sorted(
                    {
                        base + j * (0.031 + rng.random() * 0.4)
                        for j in range(rng.randint(1, 8))
                    }
                )
                tl.append([TimeStampedValue(t, float(rng.randint(0, 12))) for t in tss])
            das = DeploymentAutoscalingState(DeploymentID(name="d", app_name="a"))
            das._config = AutoscalingConfig(
                min_replicas=1, max_replicas=10, aggregation_function=fn
            )
            ts, val, offs = _to_arrays(tl)
            now = 100.0
            with mock.patch("time.time", return_value=now):
                expected = das._merge_and_aggregate_timeseries(list(tl))
                actual = merge.merge_and_aggregate_arrays(ts, val, offs, now, fn_name)
            assert abs(expected - actual) < 1e-9, (fn_name, expected, actual, tl)


def test_aggregate_arrays_rejects_an_unknown_function():
    """The object kernel raises on an unrecognized aggregation function; the array form
    must not quietly reduce with min instead."""
    mts, mtot = np.array([1.0, 2.0, 3.0]), np.array([5.0, 9.0, 1.0])
    with pytest.raises(ValueError, match="Invalid aggregation function"):
        merge.aggregate_arrays(mts, mtot, "p90", None, 1.0)
    assert merge.aggregate_arrays(mts, mtot, "max", None, 1.0) == 9.0
    assert merge.aggregate_arrays(mts, mtot, "min", None, 1.0) == 1.0


def _to_arrays_padded(tl, pad_head=2, pad_tail=1, junk=(99.0, 50.0)):
    """Same CSR as _to_arrays, but placed inside an oversized buffer with live data
    only in [offsets[0], offsets[-1]). Models a preallocated ingest buffer: slots
    outside that span belong to no source and must not affect the merge."""
    ts, val, offs = _to_arrays(tl)
    jt, jv = junk
    return (
        np.concatenate([np.full(pad_head, jt), ts, np.full(pad_tail, jt)]),
        np.concatenate([np.full(pad_head, jv), val, np.full(pad_tail, jv)]),
        offs + pad_head,
    )


@pytest.mark.parametrize(
    "tl",
    [
        [
            [TimeStampedValue(1.0, 5.0), TimeStampedValue(2.0, 7.0)],
            [TimeStampedValue(1.5, 3.0), TimeStampedValue(2.5, 4.0)],
        ],
        [[TimeStampedValue(1.0, 5.0), TimeStampedValue(2.0, 7.0)]],
        [
            [],
            [TimeStampedValue(1.0, 5.0)],
            [],
            [TimeStampedValue(2.0, 3.0)],
        ],
        [
            [TimeStampedValue(1.0011, 5.0), TimeStampedValue(1.0042, 7.0)],
            [TimeStampedValue(1.0035, 3.0)],
        ],
    ],
)
def test_merge_ignores_buffer_outside_the_csr_window(tl):
    """Only ts[offsets[0]:offsets[-1]] belongs to a source; the rest is spare capacity."""
    ref = merge_instantaneous_total(tl)
    mts, mtot = merge.merge_instantaneous_total_arrays(*_to_arrays_padded(tl))

    assert len(mts) == len(ref), (len(mts), len(ref))
    for i, p in enumerate(ref):
        assert abs(float(mts[i]) - p.timestamp) < 1e-9, i
        assert abs(float(mtot[i]) - p.value) < 1e-9, i


if __name__ == "__main__":
    sys.exit(pytest.main(["-v", __file__]))
