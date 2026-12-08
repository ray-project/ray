import copy
from abc import ABC, abstractmethod
from dataclasses import dataclass, field, fields, replace
from enum import Enum
from typing import (
    TYPE_CHECKING,
    Any,
    Callable,
    Dict,
    Iterator,
    List,
    Optional,
    Set,
)

from .operator import Operator
from ray.data.block import BlockMetadata
from ray.data.expressions import Expr

if TYPE_CHECKING:
    from ray.data.block import Schema


@dataclass(frozen=True, repr=False, eq=False)
class LogicalOperator(Operator, ABC):
    """Abstract class for logical operators.

    A logical operator describes transformation, and later is converted into
    physical operator.
    """

    _name: Optional[str] = field(init=False, default=None, repr=False)
    _input_dependencies: List["LogicalOperator"] = field(
        init=False, default_factory=list, repr=False
    )

    @property
    def name(self) -> str:
        return self._name or self.__class__.__name__

    @property
    def num_outputs(self) -> Optional[int]:
        """Expected number of output blocks, if known."""
        return None

    def estimated_num_outputs(self) -> Optional[int]:
        """Returns the estimated number of blocks that
        would be outputted by this logical operator.

        This method does not execute the plan, so it does not take into consideration
        block splitting. This method only considers high-level block constraints like
        `Dataset.repartition(num_blocks=X)`. A more accurate estimation can be given by
        `PhysicalOperator.num_outputs_total()` during execution.
        """
        if self.num_outputs is not None:
            return self.num_outputs
        elif len(self.input_dependencies) == 1:
            return self.input_dependencies[0].estimated_num_outputs()
        return None

    # Override the following 3 methods to correct type hints.

    @property
    def input_dependencies(self) -> List["LogicalOperator"]:
        value = self._input_dependencies
        for x in value:
            assert isinstance(x, LogicalOperator), x
        return value

    @input_dependencies.setter
    def input_dependencies(self, value: List["LogicalOperator"]) -> None:
        for x in value:
            assert isinstance(x, LogicalOperator), x
        object.__setattr__(self, "_input_dependencies", value)

    def post_order_iter(self) -> Iterator["LogicalOperator"]:
        return super().post_order_iter()  # type: ignore

    def _apply_transform(
        self, transform: Callable[["LogicalOperator"], "LogicalOperator"]
    ) -> "LogicalOperator":
        input_dependencies = self.input_dependencies
        transformed_inputs = [
            input_op._apply_transform(transform) for input_op in input_dependencies
        ]
        if all(
            transformed_input is input_op
            for transformed_input, input_op in zip(
                transformed_inputs, input_dependencies
            )
        ):
            target = self
        else:
            target = self._with_new_input_dependencies(transformed_inputs)
        return transform(target)

    def _with_new_input_dependencies(
        self, input_dependencies: List["LogicalOperator"]
    ) -> "LogicalOperator":
        if "input_dependencies" in {field.name for field in fields(self)}:
            return replace(self, input_dependencies=input_dependencies)

        target = copy.copy(self)
        object.__setattr__(target, "_input_dependencies", input_dependencies)
        return target

    def _get_args(self) -> Dict[str, Any]:
        """This Dict must be serializable"""
        args: Dict[str, Any] = {}
        for dataclass_field in fields(self):
            key = dataclass_field.name
            value = getattr(self, key)
            # Keep underscore-prefixed keys to preserve legacy export schema.
            args[key if key.startswith("_") else f"_{key}"] = value
        args["_name"] = self.name
        # Preserve legacy export shape even though output deps are no longer tracked.
        args["_output_dependencies"] = []
        # Do not include input dependencies, since we only want to export this
        # operator-specific args. Adding input_dependencies isn't wrong, but can
        # lead to slow recursive calls with `sanitize_for_struct`, since logical
        # operators are dataclasses.
        args["_input_dependencies"] = []
        return args

    def infer_schema(self) -> Optional["Schema"]:
        """Returns the inferred schema of the output blocks."""
        return None

    def infer_metadata(self) -> "BlockMetadata":
        """A ``BlockMetadata`` that represents the aggregate metadata of the outputs.

        This method is used by methods like :meth:`~ray.data.Dataset.schema` to
        efficiently return metadata.
        """
        return BlockMetadata(None, None, None, None)

    def is_lineage_serializable(self) -> bool:
        """Returns whether the lineage of this operator can be serialized.

        An operator is lineage serializable if you can serialize it on one machine and
        deserialize it on another without losing information. Operators that store
        object references (e.g., ``InputData``) aren't lineage serializable because the
        objects aren't available on the deserialized machine.
        """
        return True


class LogicalOperatorSupportsProjectionPushdown(LogicalOperator):
    """Mixin for reading operators supporting projection pushdown"""

    def supports_projection_pushdown(self) -> bool:
        return False

    def get_projection_map(self) -> Optional[Dict[str, str]]:
        return None

    def apply_projection(
        self,
        projection_map: Optional[Dict[str, str]],
    ) -> LogicalOperator:
        return self


class LogicalOperatorSupportsProjectionPassThrough(ABC):
    """Mixin for operators that let a required-column set pass through them.

    ``ProjectionPushdown`` walks the plan top-down carrying the set of output
    columns an operator's consumers reference and asks each operator on the
    way which columns of its inputs that entails, so the pruning reaches the
    reads instead of stopping at the first non-``Project`` operator.

    This is distinct from ``LogicalOperatorSupportsProjectionPushdown``, which
    is for operators that *accept* a projection (like a read).
    """

    @abstractmethod
    def required_input_columns(
        self, required_output_columns: Optional[Set[str]]
    ) -> Optional[List[Optional[Set[str]]]]:
        """The columns each input has to provide for this operator to produce
        ``required_output_columns`` (``None`` meaning every output column).

        One entry per input, in ``input_dependencies`` order; a ``None`` entry
        keeps every column of that input. Returning ``None`` declines pruning
        below this operator altogether (e.g. when the output-to-input column
        mapping is unknown).
        """
        ...


class LogicalOperatorPreservesSchema(LogicalOperator):
    """Mixin for operators whose output column layout is identical to their
    single input's. Provides a default ``infer_schema()`` that delegates to
    the input. Use for ops like ``Filter``, ``Sort``, ``Limit``, etc., that
    only re-order or filter rows.

    List this mixin last in the bases of subclasses so the concrete operator
    base (e.g., ``AbstractMap``, ``AbstractAllToAll``) drives ``__init__`` /
    ``super()`` chains.
    """

    def infer_schema(self) -> Optional["Schema"]:
        assert len(self.input_dependencies) == 1, len(self.input_dependencies)
        return self.input_dependencies[0].infer_schema()


class LogicalOperatorUnifiesInputSchemas(LogicalOperator):
    """Mixin for n-ary operators whose output schema is the unification of
    all inputs' schemas (e.g., ``Union``, ``Mix``). Provides a default
    ``infer_schema()`` that returns the result of
    ``unify_schemas_with_validation`` over each input's schema, or
    ``None`` if any input's schema is unresolvable.

    List this mixin last in the bases of subclasses so the concrete operator
    base (e.g., ``NAry``) drives ``__init__`` / ``super()`` chains.
    """

    def infer_schema(self) -> Optional["Schema"]:
        import pyarrow as pa

        from ray.data._internal.util import unify_schemas_with_validation

        input_schemas = [op.infer_schema() for op in self.input_dependencies]
        if not all(isinstance(s, pa.Schema) for s in input_schemas):
            return None
        try:
            return unify_schemas_with_validation(input_schemas)
        except (pa.ArrowTypeError, pa.ArrowInvalid):
            return None


class LogicalOperatorSupportsPredicatePushdown(LogicalOperator):
    """Mixin for reading operators supporting predicate pushdown"""

    def supports_predicate_pushdown(self) -> bool:
        return False

    def supports_arithmetic_pushdown(self) -> bool:
        """Whether the read computes pushed arithmetic with its columns' types.

        Untyped, PyArrow computes arithmetic differently from Ray's row filter,
        so the optimizer keeps it in a ``Filter`` above the read.
        """
        return False

    def get_current_predicate(self) -> Optional[Expr]:
        return None

    def apply_predicate(
        self,
        predicate_expr: Expr,
    ) -> LogicalOperator:
        """Apply predicate pushdown and return the replacement subtree.

        Args:
            predicate_expr: Predicate offered for pushdown.

        Returns:
            1. ``self``: no pushdown; the caller keeps the original Filter.
            2. Replacement subtree without a top-level Filter: offered predicate accepted.
            3. Expression Filter wrapper: the unpushed predicate (possibly the full
               offered predicate); the caller copies it with the original filter's
               execution options.
        """
        return self


class PredicatePassThroughBehavior(Enum):
    """Defines how predicates can be passed through an operator."""

    # Predicate can be pushed through as-is (e.g., Sort, Repartition, RandomShuffle)
    PASSTHROUGH = "passthrough"

    # Predicate can be pushed through but needs column rebinding (e.g., Project)
    PASSTHROUGH_WITH_SUBSTITUTION = "passthrough_with_substitution"

    # Predicate can be pushed into each branch (e.g., Union)
    PUSH_INTO_BRANCHES = "push_into_branches"

    # Predicate can be conditionally pushed based on columns (e.g., Join)
    CONDITIONAL = "conditional"


class LogicalOperatorSupportsPredicatePassThrough(ABC):
    """Mixin for operators that allow predicates to be pushed through them.

    This is distinct from LogicalOperatorSupportsPredicatePushdown, which is for
    operators that can *accept* predicates (like Read). This trait is for operators
    that allow predicates to *pass through* them.
    """

    @abstractmethod
    def predicate_passthrough_behavior(self) -> PredicatePassThroughBehavior:
        """Returns the predicate passthrough behavior for this operator."""
        pass

    def get_column_substitutions(self) -> Optional[Dict[str, str]]:
        """Returns column renames needed when pushing through (for PASSTHROUGH_WITH_SUBSTITUTION).

        Returns:
            Dict mapping from old_name -> new_name, or None if no rebinding needed
        """
        return None
