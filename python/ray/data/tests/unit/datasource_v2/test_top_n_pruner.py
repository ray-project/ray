import random
from typing import List, Optional

import pytest

from ray.data._internal.datasource_v2.common.top_n_pruner import KeyBounds, TopNPruner
from ray.data._internal.datasource_v2.interfaces.pushdown import TopNPushdown


def _prune(
    bounds: List[Optional[KeyBounds]],
    *,
    limit: int,
    descending: bool = True,
    buffer_units: int = 4096,
) -> List[int]:
    """The positions of ``bounds`` the pruner emits, in emission order."""
    pruner = TopNPruner(
        TopNPushdown(column="key", descending=descending, limit=limit),
        buffer_units=buffer_units,
    )
    emitted = []
    for position, unit_bounds in enumerate(bounds):
        emitted.extend(pruner.add(unit=position, bounds=unit_bounds))
    emitted.extend(pruner.finish())
    assert pruner.finish() == []
    return emitted


@pytest.mark.parametrize(
    "bounds, limit, descending, expected",
    [
        pytest.param(
            [KeyBounds(i * 10, i * 10 + 9, 10) for i in range(6)],
            10,
            True,
            [5],
            id="ascending-arrival-keeps-last",
        ),
        pytest.param(
            [KeyBounds(i * 10, i * 10 + 9, 10) for i in range(6)],
            10,
            False,
            [0],
            id="ascending-sort-keeps-first",
        ),
        pytest.param(
            [KeyBounds(i * 10, i * 10 + 9, 10) for i in range(6)],
            15,
            True,
            [4, 5],
            id="limit-spans-two-units",
        ),
        pytest.param(
            [KeyBounds(50, 60, 5), KeyBounds(10, 50, 5), KeyBounds(10, 49, 5)],
            5,
            True,
            [0, 1],
            id="max-equal-to-threshold-is-kept",
        ),
        pytest.param(
            [KeyBounds(50, 60, 5), KeyBounds(60, 90, 5), KeyBounds(61, 90, 5)],
            5,
            False,
            [0, 1],
            id="min-equal-to-threshold-is-kept-ascending",
        ),
        pytest.param(
            [KeyBounds(0, 9, 3), KeyBounds(10, 19, 3)],
            100,
            True,
            [0, 1],
            id="limit-above-total-rows-keeps-all",
        ),
        pytest.param(
            [KeyBounds(90, 99, 0), KeyBounds(0, 9, 10), KeyBounds(10, 19, 10)],
            10,
            True,
            [0, 2],
            id="uncounted-unit-sets-no-threshold-but-is-pruned-by-max",
        ),
        pytest.param(
            [KeyBounds(0, 9, 0), KeyBounds(90, 99, 10)],
            10,
            True,
            [1],
            id="uncounted-unit-past-threshold-is-dropped",
        ),
        pytest.param([], 5, True, [], id="no-units"),
    ],
)
def test_pruner_keeps_units_the_top_n_may_need(bounds, limit, descending, expected):
    assert sorted(_prune(bounds, limit=limit, descending=descending)) == expected


def test_unit_without_bounds_is_emitted_at_once_and_counts_no_rows():
    pruner = TopNPruner(TopNPushdown(column="key", descending=True, limit=5))
    assert pruner.add(unit="unknown", bounds=None) == ["unknown"]
    assert pruner.add(unit="low", bounds=KeyBounds(0, 9, 5)) == []
    # ``unknown`` added no rows, so ``low`` alone holds the five rows.
    assert pruner.add(unit="high", bounds=KeyBounds(10, 19, 4)) == []
    assert sorted(pruner.finish()) == ["high", "low"]


def test_full_buffer_emits_best_units_and_keeps_pruning_the_rest():
    # 100 rows in total never reach the limit, so nothing sets a threshold and
    # the buffer of 4 fills: its better half goes out, the rest waits.
    pruner = TopNPruner(
        TopNPushdown(column="key", descending=True, limit=1000), buffer_units=4
    )
    emitted = []
    for position in range(5):
        emitted.append(
            pruner.add(
                unit=position,
                bounds=KeyBounds(position * 10, position * 10 + 9, 20),
            )
        )
    assert emitted == [[], [], [], [], [2, 3, 4]]
    # A unit holding the whole limit now passes the two that still wait.
    assert pruner.add(unit=5, bounds=KeyBounds(500, 600, 1000)) == []
    assert pruner.finish() == [5]


@pytest.mark.parametrize("descending", [True, False])
@pytest.mark.parametrize("buffer_units", [1, 2, 8, 4096])
@pytest.mark.parametrize("seed", range(20))
def test_emitted_units_hold_the_whole_top_n(descending, buffer_units, seed):
    """Whatever the arrival order and buffer size, sorting only the emitted
    units' rows gives the same top-N keys as sorting every row."""
    rng = random.Random(seed)
    limit = rng.choice([1, 3, 10, 50])
    units, bounds = [], []
    for _ in range(rng.randrange(1, 40)):
        # Few distinct keys, so units tie at the threshold; nulls sort last.
        keys = [rng.randrange(0, 30) for _ in range(rng.randrange(1, 8))]
        nulls = rng.randrange(0, 3)
        units.append(keys + [None] * nulls)
        kind = rng.random()
        if kind < 0.15:
            bounds.append(None)
        else:
            # A unit under a partly matching filter counts no rows.
            num_rows = 0 if kind < 0.3 else len(keys)
            bounds.append(KeyBounds(min(keys), max(keys), num_rows))

    def top_n(positions):
        keys = [key for p in positions for key in units[p] if key is not None]
        nulls = [key for p in positions for key in units[p] if key is None]
        return (sorted(keys, reverse=descending) + nulls)[:limit]

    emitted = _prune(
        bounds, limit=limit, descending=descending, buffer_units=buffer_units
    )
    assert len(emitted) == len(set(emitted))
    assert top_n(emitted) == top_n(range(len(units)))


if __name__ == "__main__":
    import sys

    sys.exit(pytest.main(["-v", __file__]))
