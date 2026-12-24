import functools
from dataclasses import dataclass, field
from typing import List, Optional

from ray.data._internal.execution.interfaces import RefBundle
from ray.data._internal.logical.interfaces import LogicalOperator, SourceOperator
from ray.data._internal.util import unify_schemas_with_validation
from ray.data.block import BlockMetadata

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


@dataclass(frozen=True, repr=False, eq=False)
class SharedSubplanInput(LogicalOperator, SourceOperator):
    """One consumer's read of a subplan that several consumers share.

    Planning replaces each consumer edge of a shared subplan with its own
    instance, so the consumer and the subplan are planned as separate trees and
    connected afterwards. The instance never runs; it only answers the planner's
    questions about the subplan's output.
    """

    subplan: LogicalOperator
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
        return self.subplan.infer_metadata()

    def infer_schema(self):
        return self.subplan.infer_schema()
