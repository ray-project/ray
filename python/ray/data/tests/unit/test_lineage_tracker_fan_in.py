import sys
from dataclasses import dataclass
from typing import Dict, List, Optional, Sequence, Tuple

import pytest

from ray.data._internal.execution.lineage_tracker import (
    LineageTaskId,
    LineageTracker,
    ObjectReuseStatus,
    OutputIndex,
    ParentBlockOutput,
    ReconstructionPlanId,
)
from ray.data.tests.unit.lineage_tracker_util import (
    Action,
    Complete,
    ExpectObjectReuseStatus,
    ExpectPendingChildren,
    Fail,
    PlanRef,
    Submit,
    run_actions,
)

_SEED_TASK_IDS = ["seed_task_0", "seed_task_1"]
_CHILD_TASK_ID: LineageTaskId = "child_task"
#: The plan opened by the failure of the child every fan-in case fails.
_CHILD_PLAN = PlanRef("child_plan")


def test_fan_in_child_fail_recovers_all_seeds_and_reuse_status():
    """Fail a child that fans in from two seeds, then recover both seeds.

    Graph: ``seed_task_0 -> child_task <- seed_task_1``
    """
    run_actions(
        [
            Submit(_SEED_TASK_IDS[0]),
            Complete(_SEED_TASK_IDS[0], num_outputs=1),
            Submit(_SEED_TASK_IDS[1]),
            Complete(_SEED_TASK_IDS[1], num_outputs=1),
            Submit(_CHILD_TASK_ID, {_SEED_TASK_IDS[0]: [0], _SEED_TASK_IDS[1]: [0]}),
            # Reconstruction traces up to both of the child's seed parents.
            Fail(
                _CHILD_TASK_ID,
                expected_seed_task_ids=_SEED_TASK_IDS,
                plan=_CHILD_PLAN,
            ),
            # Recover the seeds one at a time.
            Submit(_SEED_TASK_IDS[0], plan=_CHILD_PLAN),
            ExpectPendingChildren(
                _SEED_TASK_IDS[0],
                _CHILD_PLAN,
                {_CHILD_TASK_ID: {_SEED_TASK_IDS[0]: [0], _SEED_TASK_IDS[1]: [0]}},
            ),
            ExpectObjectReuseStatus(
                _SEED_TASK_IDS[0], 0, _CHILD_PLAN, ObjectReuseStatus.OBJECT_REUSED
            ),
            Complete(_SEED_TASK_IDS[0], num_outputs=1, plan=_CHILD_PLAN),
            Submit(_SEED_TASK_IDS[1], plan=_CHILD_PLAN),
            ExpectPendingChildren(
                _SEED_TASK_IDS[1],
                _CHILD_PLAN,
                {_CHILD_TASK_ID: {_SEED_TASK_IDS[0]: [0], _SEED_TASK_IDS[1]: [0]}},
            ),
            ExpectObjectReuseStatus(
                _SEED_TASK_IDS[1], 0, _CHILD_PLAN, ObjectReuseStatus.OBJECT_REUSED
            ),
            Complete(_SEED_TASK_IDS[1], num_outputs=1, plan=_CHILD_PLAN),
            # One resubmission of the child discharges both seeds at once.
            Submit(
                _CHILD_TASK_ID,
                {_SEED_TASK_IDS[0]: [0], _SEED_TASK_IDS[1]: [0]},
                plan=_CHILD_PLAN,
            ),
            ExpectPendingChildren(_CHILD_TASK_ID, _CHILD_PLAN, {}),
            ExpectObjectReuseStatus(
                _CHILD_TASK_ID, 0, _CHILD_PLAN, ObjectReuseStatus.OBJECT_NEW
            ),
            ExpectPendingChildren(_SEED_TASK_IDS[0], _CHILD_PLAN, {}),
            # Since there is no active reconstruction plan at this point
            # (the reconstruction child task has already been submitted),
            # any objects for this plan should be unrelated.
            ExpectObjectReuseStatus(
                _SEED_TASK_IDS[0], 0, _CHILD_PLAN, ObjectReuseStatus.OBJECT_UNRELATED
            ),
            ExpectPendingChildren(_SEED_TASK_IDS[1], _CHILD_PLAN, {}),
            ExpectObjectReuseStatus(
                _SEED_TASK_IDS[1], 0, _CHILD_PLAN, ObjectReuseStatus.OBJECT_UNRELATED
            ),
        ]
    )


def test_fan_in_child_fail_recovers_all_seeds_and_reuse_status_multi_input():
    """Same as the single-input fan-in case, but with multiple outputs per seed.

    Graph: ``seed_task_0 -> child_task <- seed_task_1``
    """
    run_actions(
        [
            Submit(_SEED_TASK_IDS[0]),
            Complete(_SEED_TASK_IDS[0], num_outputs=2),
            Submit(_SEED_TASK_IDS[1]),
            Complete(_SEED_TASK_IDS[1], num_outputs=2),
            Submit(
                _CHILD_TASK_ID,
                {_SEED_TASK_IDS[0]: [0, 1], _SEED_TASK_IDS[1]: [0, 1]},
            ),
            Fail(
                _CHILD_TASK_ID,
                expected_seed_task_ids=_SEED_TASK_IDS,
                plan=_CHILD_PLAN,
            ),
            Submit(_SEED_TASK_IDS[0], plan=_CHILD_PLAN),
            ExpectPendingChildren(
                _SEED_TASK_IDS[0],
                _CHILD_PLAN,
                {
                    _CHILD_TASK_ID: {
                        _SEED_TASK_IDS[0]: [0, 1],
                        _SEED_TASK_IDS[1]: [0, 1],
                    }
                },
            ),
            ExpectObjectReuseStatus(
                _SEED_TASK_IDS[0], 0, _CHILD_PLAN, ObjectReuseStatus.OBJECT_REUSED
            ),
            ExpectObjectReuseStatus(
                _SEED_TASK_IDS[0], 1, _CHILD_PLAN, ObjectReuseStatus.OBJECT_REUSED
            ),
            Complete(_SEED_TASK_IDS[0], num_outputs=2, plan=_CHILD_PLAN),
            Submit(_SEED_TASK_IDS[1], plan=_CHILD_PLAN),
            ExpectPendingChildren(
                _SEED_TASK_IDS[1],
                _CHILD_PLAN,
                {
                    _CHILD_TASK_ID: {
                        _SEED_TASK_IDS[0]: [0, 1],
                        _SEED_TASK_IDS[1]: [0, 1],
                    }
                },
            ),
            ExpectObjectReuseStatus(
                _SEED_TASK_IDS[1], 0, _CHILD_PLAN, ObjectReuseStatus.OBJECT_REUSED
            ),
            ExpectObjectReuseStatus(
                _SEED_TASK_IDS[1], 1, _CHILD_PLAN, ObjectReuseStatus.OBJECT_REUSED
            ),
            Complete(_SEED_TASK_IDS[1], num_outputs=2, plan=_CHILD_PLAN),
            Submit(
                _CHILD_TASK_ID,
                {_SEED_TASK_IDS[0]: [0, 1], _SEED_TASK_IDS[1]: [0, 1]},
                plan=_CHILD_PLAN,
            ),
            ExpectPendingChildren(_CHILD_TASK_ID, _CHILD_PLAN, {}),
            ExpectObjectReuseStatus(
                _CHILD_TASK_ID, 0, _CHILD_PLAN, ObjectReuseStatus.OBJECT_NEW
            ),
            ExpectPendingChildren(_SEED_TASK_IDS[0], _CHILD_PLAN, {}),
            # Since there is no active reconstruction plan at this point
            # (the reconstruction child task has already been submitted),
            # any objects for this plan should be unrelated.
            ExpectObjectReuseStatus(
                _SEED_TASK_IDS[0], 0, _CHILD_PLAN, ObjectReuseStatus.OBJECT_UNRELATED
            ),
            ExpectObjectReuseStatus(
                _SEED_TASK_IDS[0], 1, _CHILD_PLAN, ObjectReuseStatus.OBJECT_UNRELATED
            ),
            ExpectPendingChildren(_SEED_TASK_IDS[1], _CHILD_PLAN, {}),
            ExpectObjectReuseStatus(
                _SEED_TASK_IDS[1], 0, _CHILD_PLAN, ObjectReuseStatus.OBJECT_UNRELATED
            ),
            ExpectObjectReuseStatus(
                _SEED_TASK_IDS[1], 1, _CHILD_PLAN, ObjectReuseStatus.OBJECT_UNRELATED
            ),
        ]
    )


_SEED: LineageTaskId = "seed_task"
_LEFT: LineageTaskId = "left_task"
_RIGHT: LineageTaskId = "right_task"
_COMMON: LineageTaskId = "common_task"
_PLAN = PlanRef("diamond_plan")

_PENDING_COMMON_CHILD = {_COMMON: {_LEFT: [0], _RIGHT: [0]}}

_BUILD_DIAMOND = [
    Submit(_SEED),
    Submit(_LEFT, {_SEED: [0]}),
    Submit(_RIGHT, {_SEED: [1]}),
    # Every consumer of the seed's outputs has been submitted, so it can complete.
    Complete(_SEED, num_outputs=2),
    Submit(_COMMON, {_LEFT: [0], _RIGHT: [0]}),
    Complete(_LEFT, num_outputs=1),
    Complete(_RIGHT, num_outputs=1),
]

_REPLAY_SEED_FOR_BOTH_BRANCHES = [
    Submit(_SEED, plan=_PLAN),
    ExpectPendingChildren(_SEED, _PLAN, {_LEFT: {_SEED: [0]}, _RIGHT: {_SEED: [1]}}),
    ExpectObjectReuseStatus(_SEED, 0, _PLAN, ObjectReuseStatus.OBJECT_REUSED),
    ExpectObjectReuseStatus(_SEED, 1, _PLAN, ObjectReuseStatus.OBJECT_REUSED),
    # Seed task can complete (finish outputting all blocks) before any branch
    # is resubmitted.
    Complete(_SEED, num_outputs=2, plan=_PLAN),
    # First output of the seed is ready to be scheduled.
    Submit(_LEFT, {_SEED: [0]}, plan=_PLAN),
    ExpectPendingChildren(_SEED, _PLAN, {_RIGHT: {_SEED: [1]}}),
    ExpectObjectReuseStatus(_SEED, 0, _PLAN, ObjectReuseStatus.OBJECT_PRUNED),
    ExpectObjectReuseStatus(_SEED, 1, _PLAN, ObjectReuseStatus.OBJECT_REUSED),
    # Second output of the seed is ready to be scheduled.
    Submit(_RIGHT, {_SEED: [1]}, plan=_PLAN),
    # Because both pending children tasks of the seed task are submitted,
    # we have removed all the child dependencies of the seed task (specific to this plan),
    # and any objects queried for this plan should be unrelated.
    ExpectPendingChildren(_SEED, _PLAN, {}),
    ExpectObjectReuseStatus(_SEED, 0, _PLAN, ObjectReuseStatus.OBJECT_UNRELATED),
    ExpectObjectReuseStatus(_SEED, 1, _PLAN, ObjectReuseStatus.OBJECT_UNRELATED),
    # Suppose right branch finishes first.
    ExpectPendingChildren(_RIGHT, _PLAN, _PENDING_COMMON_CHILD),
    # Suppose left branch finishes second.
    ExpectPendingChildren(_LEFT, _PLAN, _PENDING_COMMON_CHILD),
]

_REPLAY_SEED_FOR_LEFT_BRANCH = [
    Submit(_SEED, plan=_PLAN),
    # First output of the seed is ready to be scheduled.
    ExpectPendingChildren(_SEED, _PLAN, {_LEFT: {_SEED: [0]}}),
    ExpectObjectReuseStatus(_SEED, 0, _PLAN, ObjectReuseStatus.OBJECT_REUSED),
    ExpectObjectReuseStatus(_SEED, 1, _PLAN, ObjectReuseStatus.OBJECT_PRUNED),
    Complete(_SEED, num_outputs=2, plan=_PLAN),
    # Left branch is submitted.
    Submit(_LEFT, {_SEED: [0]}, plan=_PLAN),
    # Because left child task of the seed task is submitted,
    # we have removed all child dependencies of the seed task (specific to this plan),
    # and any objects queried for this plan should be unrelated.
    ExpectPendingChildren(_SEED, _PLAN, {}),
    ExpectObjectReuseStatus(_SEED, 0, _PLAN, ObjectReuseStatus.OBJECT_UNRELATED),
    ExpectObjectReuseStatus(_SEED, 1, _PLAN, ObjectReuseStatus.OBJECT_UNRELATED),
    ExpectPendingChildren(_LEFT, _PLAN, _PENDING_COMMON_CHILD),
]

_REPLAY_SEED_FOR_RIGHT_BRANCH = [
    Submit(_SEED, plan=_PLAN),
    # First output of the seed is ready to be scheduled.
    ExpectPendingChildren(_SEED, _PLAN, {_RIGHT: {_SEED: [1]}}),
    ExpectObjectReuseStatus(_SEED, 0, _PLAN, ObjectReuseStatus.OBJECT_PRUNED),
    ExpectObjectReuseStatus(_SEED, 1, _PLAN, ObjectReuseStatus.OBJECT_REUSED),
    Complete(_SEED, num_outputs=2, plan=_PLAN),
    # Right branch is submitted.
    Submit(_RIGHT, {_SEED: [1]}, plan=_PLAN),
    # Because right child task of the seed task is submitted,
    # we have removed all child dependencies of the seed task (specific to this plan),
    # and any objects queried for this plan should be unrelated.
    ExpectPendingChildren(_SEED, _PLAN, {}),
    ExpectObjectReuseStatus(_SEED, 0, _PLAN, ObjectReuseStatus.OBJECT_UNRELATED),
    ExpectObjectReuseStatus(_SEED, 1, _PLAN, ObjectReuseStatus.OBJECT_UNRELATED),
    ExpectPendingChildren(_RIGHT, _PLAN, _PENDING_COMMON_CHILD),
]

_COMPLETE_LEFT_ATTEMPT = [
    Complete(_LEFT, num_outputs=1, plan=_PLAN),
    ExpectPendingChildren(_LEFT, _PLAN, _PENDING_COMMON_CHILD),
    ExpectObjectReuseStatus(_LEFT, 0, _PLAN, ObjectReuseStatus.OBJECT_REUSED),
]

_COMPLETE_RIGHT_ATTEMPT = [
    Complete(_RIGHT, num_outputs=1, plan=_PLAN),
    ExpectPendingChildren(_RIGHT, _PLAN, _PENDING_COMMON_CHILD),
    ExpectObjectReuseStatus(_RIGHT, 0, _PLAN, ObjectReuseStatus.OBJECT_REUSED),
]

_RESUBMIT_COMMON_CHILD = [
    Submit(_COMMON, {_LEFT: [0], _RIGHT: [0]}, plan=_PLAN),
    # Since there is no active reconstruction plan at this point
    # (the reconstruction child task has already been submitted),
    # any objects for this plan should be unrelated.
    ExpectPendingChildren(_LEFT, _PLAN, {}),
    ExpectObjectReuseStatus(_LEFT, 0, _PLAN, ObjectReuseStatus.OBJECT_UNRELATED),
    ExpectPendingChildren(_RIGHT, _PLAN, {}),
    ExpectObjectReuseStatus(_RIGHT, 0, _PLAN, ObjectReuseStatus.OBJECT_UNRELATED),
]

_COMPLETE_COMMON_CHILD_RECONSTRUCTION = [
    ExpectPendingChildren(_COMMON, _PLAN, {}),
    ExpectObjectReuseStatus(_COMMON, 0, _PLAN, ObjectReuseStatus.OBJECT_NEW),
    Complete(_COMMON, num_outputs=1, plan=_PLAN),
]

_FAIL_COMMON_CHILD = Fail(_COMMON, expected_seed_task_ids=[_SEED], plan=_PLAN)

_DIAMOND_RECOVERY_CASES = [
    pytest.param(
        [
            *_BUILD_DIAMOND,
            _FAIL_COMMON_CHILD,
            *_REPLAY_SEED_FOR_BOTH_BRANCHES,
            *_COMPLETE_RIGHT_ATTEMPT,
            *_COMPLETE_LEFT_ATTEMPT,
            *_RESUBMIT_COMMON_CHILD,
            *_COMPLETE_COMMON_CHILD_RECONSTRUCTION,
        ],
        id="common_child_fails_once_and_reconstructs_diamond",
    ),
    pytest.param(
        [
            *_BUILD_DIAMOND,
            _FAIL_COMMON_CHILD,
            *_REPLAY_SEED_FOR_BOTH_BRANCHES,
            *_COMPLETE_RIGHT_ATTEMPT,
            *_COMPLETE_LEFT_ATTEMPT,
            *_RESUBMIT_COMMON_CHILD,
            _FAIL_COMMON_CHILD,
            *_REPLAY_SEED_FOR_BOTH_BRANCHES,
            *_COMPLETE_RIGHT_ATTEMPT,
            *_COMPLETE_LEFT_ATTEMPT,
            *_RESUBMIT_COMMON_CHILD,
            *_COMPLETE_COMMON_CHILD_RECONSTRUCTION,
        ],
        id="common_child_fails_twice_and_reconstructs_diamond_each_time",
    ),
    pytest.param(
        [
            *_BUILD_DIAMOND,
            _FAIL_COMMON_CHILD,
            *_REPLAY_SEED_FOR_BOTH_BRANCHES,
            Fail(_LEFT, expected_seed_task_ids=[_SEED], plan=_PLAN),
            *_REPLAY_SEED_FOR_LEFT_BRANCH,
            *_COMPLETE_LEFT_ATTEMPT,
            *_COMPLETE_RIGHT_ATTEMPT,
            *_RESUBMIT_COMMON_CHILD,
            *_COMPLETE_COMMON_CHILD_RECONSTRUCTION,
        ],
        id="common_child_fails_and_left_branch_fails_mid_reconstruction",
    ),
    pytest.param(
        [
            *_BUILD_DIAMOND,
            _FAIL_COMMON_CHILD,
            *_REPLAY_SEED_FOR_BOTH_BRANCHES,
            *_COMPLETE_LEFT_ATTEMPT,
            *_RESUBMIT_COMMON_CHILD,
            _FAIL_COMMON_CHILD,
            *_REPLAY_SEED_FOR_BOTH_BRANCHES,
            # The stale attempt from the first round, then the fresh one.
            *_COMPLETE_RIGHT_ATTEMPT,
            *_COMPLETE_RIGHT_ATTEMPT,
            *_COMPLETE_LEFT_ATTEMPT,
            *_RESUBMIT_COMMON_CHILD,
            *_COMPLETE_COMMON_CHILD_RECONSTRUCTION,
        ],
        id="common_child_fails_twice_but_first_right_reconstruction_is_still_in_progress",
    ),
]


@pytest.mark.parametrize("actions", _DIAMOND_RECOVERY_CASES)
def test_diamond_failure_recovery(actions: List[Action]):
    """Fail tasks in a diamond and rebuild it

    Graph: ``seed_task -> {left_task, right_task} -> common_task``, where the seed
    fans out over two disjoint output blocks that fan back in to a single common
    child.
    """
    run_actions(actions)


@dataclass(frozen=True)
class AllToAllGraph:
    """A stack of stages wired all to all, one width in ``layer_widths`` per stage.

    Every task of a stage produces one output block per consumer in the stage
    below, and every consumer takes one block -- the one at its own position --
    from every task of the stage above. ``(1, 2, 2, 1)`` is therefore a seed that
    fans out to two children, which both feed both grandchildren, which both feed
    a single sink.
    """

    layer_widths: Tuple[int, ...]

    @property
    def num_stages(self) -> int:
        return len(self.layer_widths)

    @property
    def id(self) -> str:
        """The shape, as it reads in the test id of every case built on it."""
        return "widths_" + "_".join(str(width) for width in self.layer_widths)

    def task(self, stage: int, position: int) -> LineageTaskId:
        return f"stage_{stage}_task_{position}"

    def positions(self, stage: int) -> List[int]:
        """Every task position within ``stage``."""
        return list(range(self.layer_widths[stage]))

    def tasks(self, stage: int) -> List[LineageTaskId]:
        return [self.task(stage, position) for position in self.positions(stage)]

    def num_outputs(self, stage: int) -> int:
        """How many output blocks every task of ``stage`` produces.

        One per consumer in the stage below, or a single block for the last
        stage, which has no consumers.
        """
        if stage == self.num_stages - 1:
            return 1
        return self.layer_widths[stage + 1]

    def inputs(
        self, stage: int, position: int
    ) -> Dict[LineageTaskId, List[OutputIndex]]:
        """The blocks the task at ``position`` in ``stage`` takes from above.

        Every task of the stage above produces one output block per consumer, and
        this consumer takes the block at its own position from every one of them.
        """
        if stage == 0:
            return {}
        return {parent_task_id: [position] for parent_task_id in self.tasks(stage - 1)}


_FIRST_FAILURE_PLAN = PlanRef("plan_of_first_failed_task")
_SECOND_FAILURE_PLAN = PlanRef("plan_of_second_failed_task")


def _submit_stage(
    graph: AllToAllGraph,
    stage: int,
    positions: Optional[Sequence[int]] = None,
    plan: Optional[PlanRef] = None,
) -> List[Action]:
    """
    Submit the tasks of the given ``stage`` against the outputs of the previous stage
    (``stage`` - 1) in the graph. This returns a list of submit actions necessary to
    submit all the given tasks ``positions`` in the given ``stage``.

    E.g. For a graph with layout (1, 5, 5, 1), submitting stage 2 with positions [0, 1]
    will return a list of Submit actions where each Submit action corresponds to submitting
    a task in the positions (0, 1) specified in stage 2 that depends on an output from each
    task in stage 1.

    Args:
        graph: The graph to submit the stage of.
        stage: The stage containing the tasks to submit.
        positions: The positions of tasks to submit. If not provided, all positions in the stage are submitted.
        plan: The plan to submit the stage against. If not provided, no plan is submitted.

    Returns:
        The sequence of submit actions to perform.
    """
    if positions is None:
        positions = graph.positions(stage)
    return [
        Submit(graph.task(stage, position), graph.inputs(stage, position), plan=plan)
        for position in positions
    ]


def _complete_stage(
    graph: AllToAllGraph,
    stage: int,
    positions: Optional[Sequence[int]] = None,
    plan: Optional[PlanRef] = None,
) -> List[Action]:
    """Complete the tasks of the given ``stage``. This returns a list of complete actions necessary to
    complete all the given tasks ``positions`` in the given ``stage``.

    E.g. For a graph with layout (1, 5, 5, 1), completing stage 2 with positions [0, 1]
    will return a list of Complete actions where each Complete action corresponds to completing
    the tasks in the positions (0, 1) specified in stage 2.

    Args:
        graph: The graph to complete the stage of.
        stage: The stage to complete.
        positions: The positions to complete. If not provided, all positions in the stage are completed.
        plan: The plan to complete the stage against. If not provided, no plan is completed.

    Returns:
        The sequence of complete actions to perform.
    """
    if positions is None:
        positions = graph.positions(stage)
    return [
        Complete(
            graph.task(stage, position),
            num_outputs=graph.num_outputs(stage),
            plan=plan,
        )
        for position in positions
    ]


def _fail(graph: AllToAllGraph, stage: int, position: int, plan: PlanRef) -> Action:
    """Fail one task of ``stage`` at the position specified.

    Args:
        graph: The graph to fail the task of.
        stage: The stage to fail the task of.
        position: The position of the task to fail.
        plan: The plan to fail the task against.

    Returns:
        The sequence of fail actions to perform.
    """
    return Fail(
        graph.task(stage, position),
        expected_seed_task_ids=sorted(graph.tasks(0)),
        plan=plan,
    )


def _expect_claims_on_stage(
    graph: AllToAllGraph,
    stage: int,
    plan: PlanRef,
    pending_positions: Sequence[int],
) -> List[Action]:
    """
    Verify the given ``stage`` only has child dependencies corresponding to the given pending positions.
    This returns a list of ExpectPendingChildren and ExpectObjectReuseStatus actions that assert that each
    task in the given ``stage`` only has pending output block indices corresponding to the given
    pending positions.

    E.g. For a graph with layout (1, 5, 5, 1), expecting claims on stage 1 with pending
    positions [0, 1] will return a list where, for each of the five tasks in stage 1, one
    ExpectPendingChildren action asserts that the only consumers still owed a block are the
    tasks at positions (0, 1) in stage 2 (each taking the block at its own position), followed
    by five ExpectObjectReuseStatus actions, one per consumer position in stage 2: positions
    (0, 1) are OBJECT_REUSED and positions (2, 3, 4) are OBJECT_PRUNED. Passing no pending
    positions instead expects every consumer position to be OBJECT_UNRELATED.

    Args:
        graph: The graph to expect the claims on.
        stage: The stage to check the child dependencies of.
        plan: The plan to expect the claims on.
        pending_positions: The positions to expect the claims on.

    Returns:
        The sequence of expect actions to perform.
    """
    consumer_stage = stage + 1
    expected_pending_consumers = {
        graph.task(consumer_stage, position): {
            parent_task_id: [position] for parent_task_id in graph.tasks(stage)
        }
        for position in pending_positions
    }
    actions: List[Action] = []
    for parent_task_id in graph.tasks(stage):
        actions.append(
            ExpectPendingChildren(parent_task_id, plan, expected_pending_consumers)
        )
        for position in graph.positions(consumer_stage):
            if not pending_positions:
                expected_status = ObjectReuseStatus.OBJECT_UNRELATED
            elif position in pending_positions:
                expected_status = ObjectReuseStatus.OBJECT_REUSED
            else:
                expected_status = ObjectReuseStatus.OBJECT_PRUNED
            actions.append(
                ExpectObjectReuseStatus(parent_task_id, position, plan, expected_status)
            )
    return actions


def _sink_fails(graph: AllToAllGraph) -> List[Action]:
    sink_task_id = graph.task(3, 0)
    actions = [
        # Build the graph down to the sink
        *_submit_stage(graph, 0),
        *_submit_stage(graph, 1),
        *_complete_stage(graph, 0),
        *_submit_stage(graph, 2),
        *_complete_stage(graph, 1),
        *_submit_stage(graph, 3),
        *_complete_stage(graph, 2),
        _fail(graph, stage=3, position=0, plan=_FIRST_FAILURE_PLAN),
        # Trigger seed stage reconstruction
        *_submit_stage(graph, 0, plan=_FIRST_FAILURE_PLAN),
        *_complete_stage(graph, 0, plan=_FIRST_FAILURE_PLAN),
    ]
    for stage in (1, 2):
        for position in graph.positions(stage):
            # We expext each position within the stage to be a pending dependency of the stage above.
            actions += _expect_claims_on_stage(
                graph,
                stage - 1,
                _FIRST_FAILURE_PLAN,
                pending_positions=graph.positions(stage)[position:],
            )
            actions += _submit_stage(graph, stage, [position], _FIRST_FAILURE_PLAN)
            # Once the position is submitted, we expect the stage above to no longer owe it.
            actions += _expect_claims_on_stage(
                graph,
                stage - 1,
                _FIRST_FAILURE_PLAN,
                pending_positions=graph.positions(stage)[position + 1 :],
            )
        actions += _complete_stage(graph, stage, plan=_FIRST_FAILURE_PLAN)
    actions += [
        # We expect the sink to be the only task of the stage above that is a pending dependency.
        *_expect_claims_on_stage(graph, 2, _FIRST_FAILURE_PLAN, pending_positions=[0]),
        *_submit_stage(graph, 3, [0], _FIRST_FAILURE_PLAN),
        # Once resolved, the sink should no longer be a pending dependency.
        *_expect_claims_on_stage(graph, 2, _FIRST_FAILURE_PLAN, pending_positions=[]),
        ExpectPendingChildren(sink_task_id, _FIRST_FAILURE_PLAN, {}),
        ExpectObjectReuseStatus(
            sink_task_id, 0, _FIRST_FAILURE_PLAN, ObjectReuseStatus.OBJECT_NEW
        ),
        *_complete_stage(graph, 3, [0], plan=_FIRST_FAILURE_PLAN),
    ]
    return actions


def _two_grandchildren_fail(graph: AllToAllGraph) -> List[Action]:
    first_task_id, second_task_id = graph.task(2, 0), graph.task(2, 1)
    actions = [
        *_submit_stage(graph, 0),
        *_submit_stage(graph, 1),
        *_complete_stage(graph, 0),
        *_submit_stage(graph, 2),
        *_complete_stage(graph, 1),
        # Complete the non-target tasks of the stage with the
        # target task to fail first.
        *_complete_stage(graph, 2, graph.positions(2)[2:]),
        _fail(graph, stage=2, position=0, plan=_FIRST_FAILURE_PLAN),
        _fail(graph, stage=2, position=1, plan=_SECOND_FAILURE_PLAN),
        # The seed stage re-executes once, registered against both plans.
        *_submit_stage(graph, 0, plan=_FIRST_FAILURE_PLAN),
        *_complete_stage(graph, 0, plan=_FIRST_FAILURE_PLAN),
        *_submit_stage(graph, 0, plan=_SECOND_FAILURE_PLAN),
        *_complete_stage(graph, 0, plan=_SECOND_FAILURE_PLAN),
    ]
    # Reconstruct child stage for each plan.
    for plan in (_FIRST_FAILURE_PLAN, _SECOND_FAILURE_PLAN):
        actions += _expect_claims_on_stage(
            graph, 0, plan, pending_positions=graph.positions(1)
        )
        for position in graph.positions(1):
            actions += _submit_stage(graph, 1, [position], plan)
            actions += _expect_claims_on_stage(
                graph, 0, plan, pending_positions=graph.positions(1)[position + 1 :]
            )
        actions += _complete_stage(graph, 1, plan=plan)
    actions += [
        # The first plan should only have the first task as a pending dependency.
        *_expect_claims_on_stage(graph, 1, _FIRST_FAILURE_PLAN, pending_positions=[0]),
        *_submit_stage(graph, 2, [0], _FIRST_FAILURE_PLAN),
        *_expect_claims_on_stage(graph, 1, _FIRST_FAILURE_PLAN, pending_positions=[]),
        ExpectPendingChildren(first_task_id, _FIRST_FAILURE_PLAN, {}),
        ExpectObjectReuseStatus(
            first_task_id, 0, _FIRST_FAILURE_PLAN, ObjectReuseStatus.OBJECT_NEW
        ),
        *_complete_stage(graph, 2, [0], plan=_FIRST_FAILURE_PLAN),
        # The second plan should only have the second task as a pending dependency.
        *_expect_claims_on_stage(graph, 1, _SECOND_FAILURE_PLAN, pending_positions=[1]),
        *_submit_stage(graph, 2, [1], _SECOND_FAILURE_PLAN),
        *_expect_claims_on_stage(graph, 1, _SECOND_FAILURE_PLAN, pending_positions=[]),
        ExpectPendingChildren(second_task_id, _SECOND_FAILURE_PLAN, {}),
        ExpectObjectReuseStatus(
            second_task_id, 0, _SECOND_FAILURE_PLAN, ObjectReuseStatus.OBJECT_NEW
        ),
        *_complete_stage(graph, 2, [1], plan=_SECOND_FAILURE_PLAN),
        *_submit_stage(graph, 3),
        *_complete_stage(graph, 3),
    ]
    return actions


def _one_grandchild_fails(graph: AllToAllGraph) -> List[Action]:
    failed_task_id = graph.task(2, 0)
    actions = [
        *_submit_stage(graph, 0),
        *_submit_stage(graph, 1),
        *_complete_stage(graph, 0),
        *_submit_stage(graph, 2),
        *_complete_stage(graph, 1),
        # Complete the non-target tasks of the stage with the
        # target task to fail first.
        *_complete_stage(graph, 2, graph.positions(2)[1:]),
        _fail(graph, stage=2, position=0, plan=_FIRST_FAILURE_PLAN),
        # Trigger seed stage reconstruction
        *_submit_stage(graph, 0, plan=_FIRST_FAILURE_PLAN),
        *_complete_stage(graph, 0, plan=_FIRST_FAILURE_PLAN),
    ]
    # All tasks of the child stage should need to be reconstructed.
    actions += _expect_claims_on_stage(
        graph, 0, _FIRST_FAILURE_PLAN, pending_positions=graph.positions(1)
    )
    for position in graph.positions(1):
        actions += _submit_stage(graph, 1, [position], _FIRST_FAILURE_PLAN)
        actions += _expect_claims_on_stage(
            graph,
            0,
            _FIRST_FAILURE_PLAN,
            pending_positions=graph.positions(1)[position + 1 :],
        )
    actions += _complete_stage(graph, 1, plan=_FIRST_FAILURE_PLAN)
    actions += [
        # The failed task should be the only task of the grandchild stage that is a pending dependency
        # of the child stage.
        *_expect_claims_on_stage(graph, 1, _FIRST_FAILURE_PLAN, pending_positions=[0]),
        *_submit_stage(graph, 2, [0], _FIRST_FAILURE_PLAN),
        *_expect_claims_on_stage(graph, 1, _FIRST_FAILURE_PLAN, pending_positions=[]),
        ExpectPendingChildren(failed_task_id, _FIRST_FAILURE_PLAN, {}),
        ExpectObjectReuseStatus(
            failed_task_id, 0, _FIRST_FAILURE_PLAN, ObjectReuseStatus.OBJECT_NEW
        ),
        *_complete_stage(graph, 2, [0], plan=_FIRST_FAILURE_PLAN),
        *_submit_stage(graph, 3),
        *_complete_stage(graph, 3),
    ]
    return actions


def _two_children_fail(graph: AllToAllGraph) -> List[Action]:
    first_task_id, second_task_id = graph.task(1, 0), graph.task(1, 1)
    return [
        *_submit_stage(graph, 0),
        *_submit_stage(graph, 1),
        *_complete_stage(graph, 0),
        *_complete_stage(graph, 1, graph.positions(1)[2:]),
        _fail(graph, stage=1, position=0, plan=_FIRST_FAILURE_PLAN),
        _fail(graph, stage=1, position=1, plan=_SECOND_FAILURE_PLAN),
        # The seed stage re-executes once, registered against both plans.
        *_submit_stage(graph, 0, plan=_FIRST_FAILURE_PLAN),
        *_complete_stage(graph, 0, plan=_FIRST_FAILURE_PLAN),
        *_submit_stage(graph, 0, plan=_SECOND_FAILURE_PLAN),
        *_complete_stage(graph, 0, plan=_SECOND_FAILURE_PLAN),
        # The first plan should only have the first task as a pending dependency
        # of the seed stage.
        *_expect_claims_on_stage(graph, 0, _FIRST_FAILURE_PLAN, pending_positions=[0]),
        *_submit_stage(graph, 1, [0], _FIRST_FAILURE_PLAN),
        *_expect_claims_on_stage(graph, 0, _FIRST_FAILURE_PLAN, pending_positions=[]),
        ExpectPendingChildren(first_task_id, _FIRST_FAILURE_PLAN, {}),
        ExpectObjectReuseStatus(
            first_task_id, 0, _FIRST_FAILURE_PLAN, ObjectReuseStatus.OBJECT_NEW
        ),
        *_complete_stage(graph, 1, [0], plan=_FIRST_FAILURE_PLAN),
        # The second plan should only have the second task as a pending dependency
        # of the seed stage.
        *_expect_claims_on_stage(graph, 0, _SECOND_FAILURE_PLAN, pending_positions=[1]),
        *_submit_stage(graph, 1, [1], _SECOND_FAILURE_PLAN),
        *_expect_claims_on_stage(graph, 0, _SECOND_FAILURE_PLAN, pending_positions=[]),
        ExpectPendingChildren(second_task_id, _SECOND_FAILURE_PLAN, {}),
        ExpectObjectReuseStatus(
            second_task_id, 0, _SECOND_FAILURE_PLAN, ObjectReuseStatus.OBJECT_NEW
        ),
        *_complete_stage(graph, 1, [1], plan=_SECOND_FAILURE_PLAN),
        *_submit_stage(graph, 2),
        *_complete_stage(graph, 2),
        *_submit_stage(graph, 3),
        *_complete_stage(graph, 3),
    ]


def _one_child_fails(graph: AllToAllGraph) -> List[Action]:
    failed_task_id = graph.task(1, 0)
    return [
        *_submit_stage(graph, 0),
        *_submit_stage(graph, 1),
        *_complete_stage(graph, 0),
        # Complete the non-target tasks of the stage with the
        # target task to fail first.
        *_complete_stage(graph, 1, graph.positions(1)[1:]),
        _fail(graph, stage=1, position=0, plan=_FIRST_FAILURE_PLAN),
        # Trigger seed stage reconstruction
        *_submit_stage(graph, 0, plan=_FIRST_FAILURE_PLAN),
        *_complete_stage(graph, 0, plan=_FIRST_FAILURE_PLAN),
        # The failed task should be the only task of the child stage that is a
        # pending dependency of the seed stage.
        *_expect_claims_on_stage(graph, 0, _FIRST_FAILURE_PLAN, pending_positions=[0]),
        *_submit_stage(graph, 1, [0], _FIRST_FAILURE_PLAN),
        *_expect_claims_on_stage(graph, 0, _FIRST_FAILURE_PLAN, pending_positions=[]),
        ExpectPendingChildren(failed_task_id, _FIRST_FAILURE_PLAN, {}),
        ExpectObjectReuseStatus(
            failed_task_id, 0, _FIRST_FAILURE_PLAN, ObjectReuseStatus.OBJECT_NEW
        ),
        *_complete_stage(graph, 1, [0], plan=_FIRST_FAILURE_PLAN),
        *_submit_stage(graph, 2),
        *_complete_stage(graph, 2),
        *_submit_stage(graph, 3),
        *_complete_stage(graph, 3),
    ]


_GRAPHS = [
    AllToAllGraph((1, 2, 2, 1)),
    AllToAllGraph((1, 5, 5, 1)),
]

_CASES = [
    _sink_fails,
    _two_grandchildren_fail,
    _one_grandchild_fails,
    _two_children_fail,
    _one_child_fails,
]

_ALL_TO_ALL_RECOVERY_CASES = [
    pytest.param(case(graph), id=f"{case.__name__.lstrip('_')}_{graph.id}")
    for graph in _GRAPHS
    for case in _CASES
]


@pytest.mark.parametrize("actions", _ALL_TO_ALL_RECOVERY_CASES)
def test_all_to_all_failure_recovery(actions: List[Action]):
    """Fail tasks in one stage of an all-to-all graph and rebuild only their branches.

    Graph: a stack of stages wired all to all (see :class:`AllToAllGraph`), run
    against a shape narrow enough to read and against a five-task-per-stage one.

    Every case is the same three phases -- build the graph down to the stage that
    fails, fail it and reconstruct, then resume execution and drain the rest of
    the graph -- and the cases between them vary which stage fails and whether one
    task of it fails or two.
    """
    run_actions(actions)


def test_retry_does_not_release_a_queued_sibling_again():
    """A retry within a plan re-runs a shared parent, but does not release a
    sibling whose input is already queued.

    Graph::

        seed --output 0--> left  --\\
             --output 1--> right --+--> common

    ``common`` fails, so the seed re-runs and releases the input of both
    branches. ``left`` is submitted and loses its output, while ``right``'s
    input is still queued. The retry re-runs the seed for the same plan, which
    must re-produce only ``left``'s input.
    """
    tracker = LineageTracker()
    seed, left, right, common = "seed", "left", "right", "common"
    left_input = [ParentBlockOutput(parent_lineage_task_id=seed, output_index=0)]
    right_input = [ParentBlockOutput(parent_lineage_task_id=seed, output_index=1)]

    tracker.register_task_submission(seed, [])
    tracker.register_task_submission(left, left_input)
    tracker.register_task_submission(right, right_input)
    tracker.register_task_submission(
        common,
        [
            ParentBlockOutput(parent_lineage_task_id=left, output_index=0),
            ParentBlockOutput(parent_lineage_task_id=right, output_index=0),
        ],
    )

    _, plan = tracker.register_task_failed(common)
    tracker.register_task_submission(seed, [], plan)
    assert set(tracker.get_pending_children(seed, plan)) == {left, right}
    # The seed completes and releases both branches' input.
    for output_index in (0, 1):
        tracker.register_block_queued(seed, output_index, plan)

    # left is submitted and loses its output. right's input is still queued.
    tracker.register_task_submission(left, left_input, plan)
    assert tracker.register_task_failed(left, plan) == ([seed], plan)
    tracker.register_task_submission(seed, [], plan)

    assert tracker.get_pending_children(seed, plan) == {
        left: [ParentBlockOutput(parent_lineage_task_id=seed, output_index=0)]
    }
    assert (
        tracker.get_object_reuse_status(seed, 0, plan)
        == ObjectReuseStatus.OBJECT_REUSED
    )
    assert (
        tracker.get_object_reuse_status(seed, 1, plan)
        == ObjectReuseStatus.OBJECT_PRUNED
    )
    with pytest.raises(ValueError, match="the plan does not owe it"):
        tracker.register_block_queued(seed, 1, plan)

    # The queued input from the first release is still valid for right.
    tracker.register_task_submission(right, right_input, plan)


# The tests below share one graph::
#
#     seed --output 0--> split --output 0--> left  --\\
#                              --output 1--> right --+--> common
#
# ``common`` fails, which opens the plan. Then ``left`` and ``right`` lose their
# input while they are re-executed for that plan.

_SEED_OUTPUT = [ParentBlockOutput(parent_lineage_task_id="seed", output_index=0)]
_LEFT_INPUT = [ParentBlockOutput(parent_lineage_task_id="split", output_index=0)]
_RIGHT_INPUT = [ParentBlockOutput(parent_lineage_task_id="split", output_index=1)]


def _register_split_graph(tracker: LineageTracker) -> ReconstructionPlanId:
    """Register the graph above, then fail ``common`` to open its plan."""
    tracker.register_task_submission("seed", [])
    tracker.register_task_submission("split", _SEED_OUTPUT)
    tracker.register_task_submission("left", _LEFT_INPUT)
    tracker.register_task_submission("right", _RIGHT_INPUT)
    tracker.register_task_submission(
        "common",
        [
            ParentBlockOutput(parent_lineage_task_id="left", output_index=0),
            ParentBlockOutput(parent_lineage_task_id="right", output_index=0),
        ],
    )
    seed_task_ids, plan = tracker.register_task_failed("common")
    assert seed_task_ids == ["seed"]
    return plan


def _produce_output(
    tracker: LineageTracker,
    lineage_task_id: LineageTaskId,
    output_index: OutputIndex,
    plan: ReconstructionPlanId,
) -> ObjectReuseStatus:
    """Produce one output of a re-execution the way the operator does. The output
    is queued for the plan only when the plan reuses it.
    """
    status = tracker.get_object_reuse_status(lineage_task_id, output_index, plan)
    if status is ObjectReuseStatus.OBJECT_REUSED:
        tracker.register_block_queued(lineage_task_id, output_index, plan)
    return status


def _re_execute(
    tracker: LineageTracker,
    lineage_task_id: LineageTaskId,
    dependencies: List[ParentBlockOutput],
    plan: ReconstructionPlanId,
    num_outputs: int,
) -> List[ObjectReuseStatus]:
    """Submit, produce every output of, and complete one re-execution."""
    tracker.register_task_submission(lineage_task_id, dependencies, plan)
    statuses = [
        _produce_output(tracker, lineage_task_id, output_index, plan)
        for output_index in range(num_outputs)
    ]
    tracker.register_task_complete(lineage_task_id, num_outputs, plan)
    return statuses


def _re_execute_up_to_left_and_right(
    tracker: LineageTracker, plan: ReconstructionPlanId
) -> None:
    """Re-execute ``seed`` and ``split`` for the plan, then submit ``left`` and
    ``right`` on the input ``split`` queued for them.
    """
    reused = ObjectReuseStatus.OBJECT_REUSED
    assert _re_execute(tracker, "seed", [], plan, num_outputs=1) == [reused]
    assert _re_execute(tracker, "split", _SEED_OUTPUT, plan, num_outputs=2) == [
        reused,
        reused,
    ]
    tracker.register_task_submission("left", _LEFT_INPUT, plan)
    tracker.register_task_submission("right", _RIGHT_INPUT, plan)


def _fail_left_after_its_re_execution(tracker: LineageTracker) -> ReconstructionPlanId:
    """Open the plan, re-execute up to ``left`` and ``right``, then fail ``left``.
    The seed is resubmitted for the plan.
    """
    plan = _register_split_graph(tracker)
    _re_execute_up_to_left_and_right(tracker, plan)
    assert tracker.register_task_failed("left", plan) == (["seed"], plan)
    return plan


def _submit_split_for_left(tracker: LineageTracker) -> ReconstructionPlanId:
    """Fail ``left``, re-execute the seed, and submit the re-execution of
    ``split`` for ``left``. That re-execution has produced output 0 so far.
    """
    plan = _fail_left_after_its_re_execution(tracker)
    _re_execute(tracker, "seed", [], plan, num_outputs=1)
    tracker.register_task_submission("split", _SEED_OUTPUT, plan)
    assert _produce_output(tracker, "split", 0, plan) is ObjectReuseStatus.OBJECT_REUSED
    return plan


def test_retry_does_not_resubmit_the_seed_while_a_parent_re_execution_is_queued():
    """``right`` loses its input while the re-execution of ``split`` for ``left``
    is still queued. That queued re-execution re-produces ``right``'s input too, so
    the seed is not resubmitted, and ``split`` is submitted on the input it has.
    """
    tracker = LineageTracker()
    plan = _fail_left_after_its_re_execution(tracker)
    reused = ObjectReuseStatus.OBJECT_REUSED
    assert _re_execute(tracker, "seed", [], plan, num_outputs=1) == [reused]

    assert tracker.register_task_failed("right", plan) == ([], plan)

    assert _re_execute(tracker, "split", _SEED_OUTPUT, plan, num_outputs=2) == [
        reused,
        reused,
    ]
    tracker.register_task_submission("left", _LEFT_INPUT, plan)
    tracker.register_task_submission("right", _RIGHT_INPUT, plan)


def test_retry_resubmits_the_seed_while_a_parent_re_execution_is_submitted():
    """``right`` loses its input after the re-execution of ``split`` for ``left``
    is submitted, but before it produces output 1. The seed is resubmitted. The
    submitted re-execution still produces output 1 for ``right``, so the next
    re-execution of ``split`` is redundant and its outputs are unrelated.
    """
    tracker = LineageTracker()
    plan = _submit_split_for_left(tracker)

    assert tracker.register_task_failed("right", plan) == (["seed"], plan)

    reused = ObjectReuseStatus.OBJECT_REUSED
    assert _produce_output(tracker, "split", 1, plan) is reused
    tracker.register_task_complete("split", 2, plan)
    tracker.register_task_submission("right", _RIGHT_INPUT, plan)
    assert _re_execute(tracker, "seed", [], plan, num_outputs=1) == [reused]
    unrelated = ObjectReuseStatus.OBJECT_UNRELATED
    assert _re_execute(tracker, "split", _SEED_OUTPUT, plan, num_outputs=2) == [
        unrelated,
        unrelated,
    ]


def test_retry_resubmits_the_seed_after_a_parent_re_execution_produced_the_input():
    """``right`` loses its input after the re-execution of ``split`` for ``left``
    already produced output 1. That re-execution does not produce output 1 again,
    so the seed is resubmitted and the next re-execution of ``split`` produces it.
    """
    tracker = LineageTracker()
    plan = _submit_split_for_left(tracker)
    # The plan has nothing left to re-produce from split, so output 1 is dropped.
    assert (
        _produce_output(tracker, "split", 1, plan) is ObjectReuseStatus.OBJECT_UNRELATED
    )

    assert tracker.register_task_failed("right", plan) == (["seed"], plan)

    tracker.register_task_complete("split", 2, plan)
    _re_execute(tracker, "seed", [], plan, num_outputs=1)
    assert _re_execute(tracker, "split", _SEED_OUTPUT, plan, num_outputs=2) == [
        ObjectReuseStatus.OBJECT_PRUNED,
        ObjectReuseStatus.OBJECT_REUSED,
    ]
    tracker.register_task_submission("right", _RIGHT_INPUT, plan)


def test_retry_does_not_resubmit_a_seed_that_is_already_queued():
    """``left`` and ``right`` lose their input before the resubmitted seed is
    submitted. The queued seed re-produces the input of both, so it is not
    returned a second time.
    """
    tracker = LineageTracker()
    plan = _fail_left_after_its_re_execution(tracker)

    assert tracker.register_task_failed("right", plan) == ([], plan)

    reused = ObjectReuseStatus.OBJECT_REUSED
    assert _re_execute(tracker, "seed", [], plan, num_outputs=1) == [reused]
    assert _re_execute(tracker, "split", _SEED_OUTPUT, plan, num_outputs=2) == [
        reused,
        reused,
    ]


def test_retry_resubmits_the_seed_while_a_later_parent_re_execution_is_submitted():
    """Two re-executions of ``split`` for the plan overlap. The first one completes
    after the second one is submitted. ``left`` then loses its input. The seed is
    resubmitted. The second re-execution still produces output 0 for ``left``, so
    the third re-execution of ``split`` is redundant and its outputs are unrelated.
    """
    tracker = LineageTracker()
    # The first re-execution of split produces both outputs and keeps going.
    plan = _submit_split_for_left(tracker)
    assert (
        _produce_output(tracker, "split", 1, plan) is ObjectReuseStatus.OBJECT_UNRELATED
    )
    assert tracker.register_task_failed("right", plan) == (["seed"], plan)
    _re_execute(tracker, "seed", [], plan, num_outputs=1)
    # The second re-execution of split is submitted, then the first one completes.
    tracker.register_task_submission("split", _SEED_OUTPUT, plan)
    tracker.register_task_complete("split", 2, plan)
    tracker.register_task_submission("left", _LEFT_INPUT, plan)

    assert tracker.register_task_failed("left", plan) == (["seed"], plan)

    reused = ObjectReuseStatus.OBJECT_REUSED
    assert _produce_output(tracker, "split", 0, plan) is reused
    assert _produce_output(tracker, "split", 1, plan) is reused
    tracker.register_task_complete("split", 2, plan)
    tracker.register_task_submission("left", _LEFT_INPUT, plan)
    tracker.register_task_submission("right", _RIGHT_INPUT, plan)
    assert _re_execute(tracker, "seed", [], plan, num_outputs=1) == [reused]
    unrelated = ObjectReuseStatus.OBJECT_UNRELATED
    assert _re_execute(tracker, "split", _SEED_OUTPUT, plan, num_outputs=2) == [
        unrelated,
        unrelated,
    ]


def test_re_execution_without_queued_input_for_a_finished_plan_raises():
    """A re-execution is only submitted for a plan that needs outputs from the task
    or queued input for it. After the plan is done with ``split``, submitting
    ``split`` for the plan again raises.
    """
    tracker = LineageTracker()
    plan = _register_split_graph(tracker)
    _re_execute_up_to_left_and_right(tracker, plan)

    with pytest.raises(ValueError, match="not registered as a known reconstruction"):
        tracker.register_task_submission("split", _SEED_OUTPUT, plan)


# ---------------------------------------------------------------------------
# A failed child that reuses its surviving inputs re-runs only the lost ones
# ---------------------------------------------------------------------------

_REUSE_SEEDS = ["seed_0", "seed_1", "seed_2"]
_REUSE_CHILD = "reusing_child"


def _fan_in_three_seeds(
    tracker: LineageTracker, outputs_per_seed: int = 1
) -> List[ParentBlockOutput]:
    """Run every seed, then submit the child on all of their outputs."""
    deps = []
    for seed in _REUSE_SEEDS:
        tracker.register_task_submission(seed, [], None)
        for index in range(outputs_per_seed):
            tracker.register_block_queued(seed, index)
            deps.append(ParentBlockOutput(seed, index))
        tracker.register_task_complete(seed, num_outputs=outputs_per_seed)
    tracker.register_task_submission(_REUSE_CHILD, deps, None)
    return deps


def _release_child(
    tracker: LineageTracker, deps: List[ParentBlockOutput], plan: str
) -> None:
    """Queue the child's whole input under ``plan`` and submit its re-run, as
    the producer operator does once every input is withheld."""
    for dep in deps:
        tracker.register_block_queued(
            dep.parent_lineage_task_id, dep.output_index, plan
        )
    tracker.register_task_submission(_REUSE_CHILD, deps, plan)


@pytest.mark.parametrize(
    "outputs_per_seed, reused_indices, expected_seeds",
    [
        pytest.param(1, {0, 2}, [_REUSE_SEEDS[1]], id="some_reused"),
        pytest.param(1, {0, 1, 2}, [], id="all_reused"),
        pytest.param(1, set(), _REUSE_SEEDS, id="none_reused"),
        # A parent is traced if any of its outputs to the task is lost.
        pytest.param(
            2, {0, 2, 3, 4, 5}, [_REUSE_SEEDS[0]], id="one_of_two_outputs_lost"
        ),
    ],
)
def test_parents_of_reused_inputs_are_not_traced(
    outputs_per_seed, reused_indices, expected_seeds
):
    """Only the parents of inputs the failed child doesn't reuse re-run. The
    plan still owes the child every input, reused ones included, so whichever
    input completes the set releases them all through the same queued
    registration, and the plan then owes nothing more."""
    tracker = LineageTracker()
    deps = _fan_in_three_seeds(tracker, outputs_per_seed)

    seeds, plan = tracker.register_task_failed(
        _REUSE_CHILD,
        reused_inputs={deps[index] for index in reused_indices},
    )

    assert seeds == expected_seeds
    for seed in _REUSE_SEEDS:
        assert tracker.get_pending_children(seed, plan) == {_REUSE_CHILD: deps}
    _release_child(tracker, deps, plan)
    for seed in _REUSE_SEEDS:
        assert tracker.get_pending_children(seed, plan) == {}


def test_reused_input_must_be_an_input_of_the_task():
    tracker = LineageTracker()
    _fan_in_three_seeds(tracker)

    with pytest.raises(ValueError, match="does not consume the reused inputs"):
        tracker.register_task_failed(
            _REUSE_CHILD, reused_inputs={ParentBlockOutput("other", 0)}
        )


def test_retrace_through_a_child_waiting_on_reused_inputs_stops_there():
    """The child reuses input 0 and waits for the rebuilt inputs. Another
    failure in the same plan traces through the child, here its own child that
    read an output it yielded before failing. The retrace stops at the child,
    so neither the reused input's seed nor the seeds already re-running for the
    child re-run again."""
    tracker = LineageTracker()
    deps = _fan_in_three_seeds(tracker)
    tracker.register_block_output(_REUSE_CHILD, "child/0", 0)
    tracker.register_block_queued(_REUSE_CHILD, 0)
    tracker.register_task_submission(
        "leaf", tracker.resolve_dependencies(["child/0"]), None
    )

    seeds, plan = tracker.register_task_failed(_REUSE_CHILD, reused_inputs={deps[0]})
    assert seeds == _REUSE_SEEDS[1:]

    assert tracker.register_task_failed("leaf", plan) == ([], plan)


def test_reuse_is_allowed_only_for_a_task_re_run_for_one_plan():
    """Reusing inputs plans a task's retry for one plan. It is not allowed
    when another plan needs the task, which would then run twice, nor when
    the plan already owes the task its inputs (a later failure traced through
    the task while it ran), which supply them all."""
    tracker = LineageTracker()
    deps = _fan_in_three_seeds(tracker)
    assert (
        tracker.ordered_parent_block_dependencies_if_reuse_allowed(_REUSE_CHILD) == deps
    )
    tracker.register_block_output(_REUSE_CHILD, "child/0", 0)
    tracker.register_block_queued(_REUSE_CHILD, 0)
    tracker.register_task_complete(_REUSE_CHILD, num_outputs=1)
    tracker.register_task_submission(
        "leaf", tracker.resolve_dependencies(["child/0"]), None
    )

    # The leaf's plan re-runs every seed. A seed failing in its re-run for
    # that plan may reuse inputs; failing on its own, it needs a second plan.
    _, plan = tracker.register_task_failed("leaf")
    assert (
        tracker.ordered_parent_block_dependencies_if_reuse_allowed(
            _REUSE_SEEDS[0], {plan}
        )
        == []
    )
    assert (
        tracker.ordered_parent_block_dependencies_if_reuse_allowed(_REUSE_SEEDS[0])
        is None
    )

    # The child re-runs for the plan, and the leaf's retry reads its output.
    # The leaf fails again, so the plan owes the running child its inputs
    # again when the child fails too.
    _release_child(tracker, deps, plan)
    tracker.register_block_queued(_REUSE_CHILD, 0, plan)
    tracker.register_task_submission("leaf", [ParentBlockOutput(_REUSE_CHILD, 0)], plan)
    tracker.register_task_failed("leaf", plan)
    assert (
        tracker.ordered_parent_block_dependencies_if_reuse_allowed(_REUSE_CHILD, {plan})
        is None
    )
    with pytest.raises(ValueError, match="may not reuse inputs"):
        tracker.register_task_failed(_REUSE_CHILD, plan, reused_inputs={deps[0]})


def test_reuse_is_not_allowed_for_an_attempt_serving_several_plans():
    """The child fails, and so does the leaf that read an output the child
    yielded before failing. One re-run of the child serves both plans.
    Submitting it for the child's own plan drops that plan from the child's
    node, so the node shows only the leaf's plan. If that re-run fails, the
    tracker must still deny reuse, from the plans the attempt served, or the
    failure registered for the child's own plan would reject the reused
    inputs."""
    tracker = LineageTracker()
    deps = _fan_in_three_seeds(tracker)
    tracker.register_block_output(_REUSE_CHILD, "child/0", 0)
    tracker.register_block_queued(_REUSE_CHILD, 0)
    tracker.register_task_submission(
        "leaf", tracker.resolve_dependencies(["child/0"]), None
    )
    _, child_plan = tracker.register_task_failed(_REUSE_CHILD)
    _, leaf_plan = tracker.register_task_failed("leaf")
    for plan in (child_plan, leaf_plan):
        _release_child(tracker, deps, plan)

    served_plans = {child_plan, leaf_plan}
    assert (
        tracker.ordered_parent_block_dependencies_if_reuse_allowed(
            _REUSE_CHILD, served_plans
        )
        is None
    )
    # Without reused inputs, the failure registers for every plan served.
    for plan in sorted(served_plans):
        tracker.register_task_failed(_REUSE_CHILD, plan)


if __name__ == "__main__":
    sys.exit(pytest.main(["-v", __file__]))
