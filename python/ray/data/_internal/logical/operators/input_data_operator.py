import functools
from dataclasses import dataclass, field
from typing import List, Optional

from ray.data._internal.execution.interfaces import RefBundle
from ray.data._internal.logical.interfaces import LogicalOperator, SourceOperator
from ray.data._internal.util import unify_schemas_with_validation
from ray.data.block import BlockMetadata, Schema

__all__ = [
    "InputData",
]


@dataclass(frozen=True, repr=False, eq=False)
class InputData(LogicalOperator, SourceOperator):
    """Logical operator for input data.

    This may hold cached blocks from a previous Dataset execution.
    """

    input_data: List[RefBundle]
    schema: Optional[Schema] = field(default=None, kw_only=True)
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
        schema = unify_schemas_with_validation(
            [data.schema for data in self.input_data]
        )
        return schema if schema is not None else self.schema

    def is_lineage_serializable(self) -> bool:
        # This operator isn't serializable because it contains ObjectRefs.
        return False
