from typing import Callable, List, Optional

from ray.data._internal.logical.interfaces import Operator, Optimizer, Plan, Rule
from ray.data.context import DataContext


class _MutableOperator(Operator):
    def __init__(
        self,
        name: str,
        input_dependencies: Optional[List[Operator]] = None,
    ):
        self._name = name
        self._input_dependencies: List[Operator] = list(input_dependencies or [])

    @property
    def name(self) -> str:
        return self._name

    @property
    def input_dependencies(self) -> List[Operator]:
        return self._input_dependencies

    def _apply_transform(self, transform: Callable[[Operator], Operator]) -> Operator:
        transformed_inputs = [
            op._apply_transform(transform) for op in self._input_dependencies
        ]
        self._input_dependencies = transformed_inputs
        return transform(self)


class _DummyPlan(Plan):
    def __init__(self, dag: Operator, context: DataContext):
        super().__init__(context)
        self._dag = dag

    @property
    def dag(self) -> Operator:
        return self._dag


class _TestOptimizer(Optimizer):
    def __init__(self, rules: List[Rule]):
        self._rules = rules
        self.post_optimize_calls = 0

    @property
    def rules(self) -> List[Rule]:
        return self._rules

    def _post_optimize(self, plan: Plan) -> Plan:
        self.post_optimize_calls += 1
        return plan


def test_optimize_converges_on_in_place_dependency_mutation():
    """Rules mutating root._input_dependencies in place must trigger another pass."""

    class _CollapseUpstreamRule(Rule):
        def __init__(self):
            self.num_calls = 0

        def apply(self, plan: Plan) -> Plan:
            self.num_calls += 1
            root = plan.dag
            assert isinstance(root, _MutableOperator)
            if (
                root.input_dependencies
                and root.input_dependencies[0].input_dependencies
            ):
                grandchild = root.input_dependencies[0].input_dependencies[0]
                # Mutate in place without replacing the root operator, matching
                # physical rules like FuseOperators.
                root._input_dependencies = [grandchild]
            return _DummyPlan(root, plan.context)

    ctx = DataContext.get_current()
    leaf = _MutableOperator("leaf")
    mid1 = _MutableOperator("mid1", [leaf])
    mid2 = _MutableOperator("mid2", [mid1])
    root = _MutableOperator("root", [mid2])

    rule = _CollapseUpstreamRule()
    optimizer = _TestOptimizer([rule])
    result = optimizer.optimize(_DummyPlan(root, ctx))

    # Pass 1: root->mid1; Pass 2: root->leaf; Pass 3: unchanged -> converges.
    assert rule.num_calls == 3
    assert optimizer.post_optimize_calls == 1
    assert result.dag is root
    assert result.dag.input_dependencies == [leaf]
    assert result.dag.dag_str == "_MutableOperator[leaf] -> _MutableOperator[root]"


def test_optimize_converges_on_in_place_name_mutation():
    """Rules mutating an operator name in place must continue until convergence."""

    class _RenameInPlaceRule(Rule):
        def __init__(self):
            self.num_calls = 0

        def apply(self, plan: Plan) -> Plan:
            self.num_calls += 1
            root = plan.dag
            assert isinstance(root, _MutableOperator)
            if root._name == "stage_0":
                root._name = "stage_1"
            elif root._name == "stage_1":
                root._name = "stage_2"
            return plan

    ctx = DataContext.get_current()
    root = _MutableOperator("stage_0")
    rule = _RenameInPlaceRule()
    optimizer = _TestOptimizer([rule])
    result = optimizer.optimize(_DummyPlan(root, ctx))

    # Pass 1: stage_0->stage_1; Pass 2: stage_1->stage_2; Pass 3: converges.
    assert rule.num_calls == 3
    assert optimizer.post_optimize_calls == 1
    assert result.dag is root
    assert result.dag.name == "stage_2"
    assert result.dag.dag_str == "_MutableOperator[stage_2]"


def test_optimize_noop_rule_runs_once():
    """When rules make no changes, Optimizer stops after a single pass."""

    class _NoOpRule(Rule):
        def __init__(self):
            self.num_calls = 0

        def apply(self, plan: Plan) -> Plan:
            self.num_calls += 1
            return plan

    ctx = DataContext.get_current()
    leaf = _MutableOperator("leaf")
    root = _MutableOperator("root", [leaf])
    rule = _NoOpRule()
    optimizer = _TestOptimizer([rule])
    result = optimizer.optimize(_DummyPlan(root, ctx))

    assert rule.num_calls == 1
    assert optimizer.post_optimize_calls == 1
    assert result.dag is root
    assert result.dag.dag_str == "_MutableOperator[leaf] -> _MutableOperator[root]"


def test_optimize_converges_on_root_replacement():
    """Rules replacing the root operator still converge properly."""

    class _PeelRootRule(Rule):
        def __init__(self):
            self.num_calls = 0

        def apply(self, plan: Plan) -> Plan:
            self.num_calls += 1
            if plan.dag.input_dependencies:
                return _DummyPlan(plan.dag.input_dependencies[0], plan.context)
            return plan

    ctx = DataContext.get_current()
    leaf = _MutableOperator("leaf")
    mid = _MutableOperator("mid", [leaf])
    root = _MutableOperator("root", [mid])
    rule = _PeelRootRule()
    optimizer = _TestOptimizer([rule])
    result = optimizer.optimize(_DummyPlan(root, ctx))

    # Pass 1: root->mid; Pass 2: mid->leaf; Pass 3: unchanged -> converges.
    assert rule.num_calls == 3
    assert optimizer.post_optimize_calls == 1
    assert result.dag is leaf
    assert result.dag.dag_str == "_MutableOperator[leaf]"


if __name__ == "__main__":
    import sys

    import pytest

    sys.exit(pytest.main(["-v", __file__]))
