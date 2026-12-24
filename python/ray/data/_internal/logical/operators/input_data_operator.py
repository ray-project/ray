import functools
from dataclasses import dataclass, field, replace
from typing import TYPE_CHECKING, Dict, List, Optional, Tuple

from ray.data._internal.execution.interfaces import RefBundle
from ray.data._internal.logical.determinism import is_plain_arrow_schema
from ray.data._internal.logical.interfaces import (
    LogicalOperator,
    LogicalOperatorSupportsPredicatePushdown,
    LogicalOperatorSupportsProjectionPushdown,
    SourceOperator,
)
from ray.data._internal.util import unify_schemas_with_validation
from ray.data.block import BlockMetadata
from ray.data.expressions import Expr

if TYPE_CHECKING:
    import pyarrow as pa

    from ray.data.context import DataContext

__all__ = [
    "InputData",
    "SharedSubplanInput",
]


@dataclass(frozen=True, repr=False, eq=False)
class InputData(LogicalOperator, SourceOperator):
    """Logical operator for input data.

    This may hold cached blocks from a previous Dataset execution.
    """

    input_data: List[RefBundle]
    _input_dependencies: list[LogicalOperator] = field(
        init=False, repr=False, default_factory=list
    )

    def output_data(self) -> Optional[List[RefBundle]]:
        return self.input_data

    @property
    def num_outputs(self) -> Optional[int]:
        return len(self.input_data)

    def infer_metadata(self) -> BlockMetadata:
        return self._cached_output_metadata

    @functools.cached_property
    def _cached_output_metadata(self) -> BlockMetadata:
        return BlockMetadata(
            num_rows=self._num_rows(),
            size_bytes=self._size_bytes(),
            input_files=None,
            exec_stats=None,
        )

    def _num_rows(self):
        if all(bundle.num_rows() is not None for bundle in self.input_data):
            return sum(bundle.num_rows() for bundle in self.input_data)
        else:
            return None

    def _size_bytes(self):
        metadata = [m for bundle in self.input_data for m in bundle.metadata]
        if all(m.size_bytes is not None for m in metadata):
            return sum(m.size_bytes for m in metadata)
        else:
            return None

    def infer_schema(self):
        return unify_schemas_with_validation([data.schema for data in self.input_data])

    def is_lineage_serializable(self) -> bool:
        # This operator isn't serializable because it contains ObjectRefs.
        return False

    def is_deterministic(self, context: "DataContext") -> bool:
        # Blocks with extension types can hold Python objects.
        return is_plain_arrow_schema(self.infer_schema())


@dataclass(frozen=True, repr=False, eq=False)
class SharedSubplanInput(
    LogicalOperatorSupportsProjectionPushdown,
    LogicalOperatorSupportsPredicatePushdown,
    SourceOperator,
):
    """One consumer's read of a subplan that several consumers share.

    Planning replaces each consumer edge of a shared subplan with its own
    instance, so the consumer and the subplan are planned as separate trees and
    connected afterwards. The instance never runs; it only answers the planner's
    questions about what it yields.

    ``columns`` and ``predicate`` say which part of the subplan's output the
    read yields. The pushdown rules narrow them to what the consumer uses, as
    they do for a file read, and ``shared_subplan`` then widens the subplan to
    cover every consumer.
    """

    subplan: LogicalOperator
    # The subplan's columns that this read yields, in order. ``None``: all.
    columns: Optional[Tuple[str, ...]] = None
    # The subplan's rows that this read yields. ``None``: all.
    predicate: Optional[Expr] = None
    _input_dependencies: list[LogicalOperator] = field(
        init=False, repr=False, default_factory=list
    )

    def __post_init__(self):
        object.__setattr__(self, "_name", self.subplan.name)

    def output_data(self) -> Optional[List[RefBundle]]:
        return None

    @property
    def num_outputs(self) -> Optional[int]:
        return self.subplan.num_outputs

    def estimated_num_outputs(self) -> Optional[int]:
        return self.subplan.estimated_num_outputs()

    def infer_metadata(self) -> BlockMetadata:
        metadata = self.subplan.infer_metadata()
        if self.columns is None and self.predicate is None:
            return metadata
        # Part of the subplan's output, of unknown size.
        return BlockMetadata(
            num_rows=None if self.predicate is not None else metadata.num_rows,
            size_bytes=None,
            input_files=metadata.input_files,
            exec_stats=None,
        )

    def infer_schema(self) -> Optional["pa.Schema"]:
        import pyarrow as pa

        schema = self.subplan.infer_schema()
        if schema is None or self.columns is None:
            return schema
        return pa.schema(
            [schema.field(name) for name in self.columns], metadata=schema.metadata
        )

    def supports_projection_pushdown(self) -> bool:
        import pyarrow as pa

        # Columns are picked from the subplan's Arrow schema.
        return isinstance(self.subplan.infer_schema(), pa.Schema)

    def get_projection_map(self) -> Optional[Dict[str, str]]:
        if self.columns is None:
            return None
        return {name: name for name in self.columns}

    def apply_projection(
        self,
        projection_map: Optional[Dict[str, str]],
    ) -> "SharedSubplanInput":
        if projection_map is None:
            return self
        return replace(self, columns=tuple(projection_map))

    def supports_predicate_pushdown(self) -> bool:
        return True

    def supports_arithmetic_pushdown(self) -> bool:
        # A ``Filter`` applies the predicate, as it would have above this read.
        return True

    def get_current_predicate(self) -> Optional[Expr]:
        return self.predicate

    def apply_predicate(self, predicate_expr: Expr) -> "SharedSubplanInput":
        if self.predicate is not None:
            predicate_expr = self.predicate & predicate_expr
        return replace(self, predicate=predicate_expr)
