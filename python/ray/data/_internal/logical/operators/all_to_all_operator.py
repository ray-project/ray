import enum
from dataclasses import InitVar, dataclass, field, replace
from typing import TYPE_CHECKING, Any, Dict, List, Optional, Set

from ray.data._internal.logical.interfaces import (
    ClusteredDistribution,
    LogicalOperator,
    LogicalOperatorPreservesSchema,
    LogicalOperatorSupportsPredicatePassThrough,
    LogicalOperatorSupportsProjectionPassThrough,
    PredicatePassThroughBehavior,
)
from ray.data._internal.planner.exchange.interfaces import ExchangeTaskSpec
from ray.data._internal.planner.exchange.shuffle_task_spec import ShuffleTaskSpec
from ray.data._internal.planner.exchange.sort_task_spec import SortKey, SortTaskSpec
from ray.data._internal.random_config import RandomSeedConfig
from ray.data.aggregate import AggregateFn, AggregateFnV2, Count
from ray.data.block import BlockMetadata

if TYPE_CHECKING:
    from ray.data.block import Schema

__all__ = [
    "AbstractAllToAll",
    "Aggregate",
    "AggregateMode",
    "RandomShuffle",
    "RandomizeBlocks",
    "Repartition",
    "Sort",
    "TopN",
]


@dataclass(frozen=True, repr=False, eq=False, init=False)
class AbstractAllToAll(LogicalOperator):
    """Abstract class for logical operators should be converted to physical
    AllToAllOperator.
    """

    def __init__(
        self,
        input_dependencies: List[LogicalOperator],
        sub_progress_bar_names: Optional[List[str]] = None,
        ray_remote_args: Optional[Dict[str, Any]] = None,
        *,
        name: Optional[str] = None,
    ):
        """Initialize an ``AbstractAllToAll`` logical operator.

        Args:
            input_dependencies: The operators preceding this operator in the plan DAG.
                The outputs of these operators will be the inputs to this operator.
            sub_progress_bar_names: Optional sub-stage progress bar names for this
                operator.
            ray_remote_args: Args to provide to :func:`ray.remote`.
            name: Name for this operator. This is the name that will appear when
                inspecting the logical plan of a Dataset.
        """
        object.__setattr__(self, "_input_dependencies", list(input_dependencies))
        if name is not None:
            object.__setattr__(self, "_name", name)
        object.__setattr__(self, "ray_remote_args", ray_remote_args or {})
        object.__setattr__(self, "sub_progress_bar_names", sub_progress_bar_names)


@dataclass(frozen=True, repr=False, eq=False)
class RandomizeBlocks(
    AbstractAllToAll,
    LogicalOperatorSupportsPredicatePassThrough,
    LogicalOperatorSupportsProjectionPassThrough,
    LogicalOperatorPreservesSchema,
):
    """Logical operator for randomize_block_order."""

    seed_config: Optional[RandomSeedConfig] = None
    ray_remote_args: Dict[str, Any] = field(default_factory=dict)
    sub_progress_bar_names: Optional[List[str]] = None
    input_dependencies: List[LogicalOperator] = field(repr=False, kw_only=True)

    def __post_init__(self):
        assert len(self.input_dependencies) == 1, len(self.input_dependencies)
        if self.seed_config is None:
            object.__setattr__(self, "seed_config", RandomSeedConfig())
        object.__setattr__(self, "_name", "RandomizeBlockOrder")

    def infer_metadata(self) -> "BlockMetadata":
        assert len(self.input_dependencies) == 1, len(self.input_dependencies)
        assert isinstance(self.input_dependencies[0], LogicalOperator)
        return self.input_dependencies[0].infer_metadata()

    def predicate_passthrough_behavior(self) -> PredicatePassThroughBehavior:
        # Randomizing block order doesn't affect filtering correctness
        return PredicatePassThroughBehavior.PASSTHROUGH

    def required_input_columns(
        self, required_output_columns: Optional[Set[str]]
    ) -> Optional[List[Optional[Set[str]]]]:
        return [required_output_columns]


@dataclass(frozen=True, repr=False, eq=False)
class RandomShuffle(
    AbstractAllToAll,
    LogicalOperatorSupportsPredicatePassThrough,
    LogicalOperatorSupportsProjectionPassThrough,
    LogicalOperatorPreservesSchema,
):
    """Logical operator for random_shuffle."""

    name: InitVar[str] = "RandomShuffle"
    seed_config: Optional[RandomSeedConfig] = None
    ray_remote_args: Dict[str, Any] = field(default_factory=dict)
    sub_progress_bar_names: Optional[List[str]] = None
    input_dependencies: List[LogicalOperator] = field(repr=False, kw_only=True)

    def __post_init__(self, name: str):
        assert len(self.input_dependencies) == 1, len(self.input_dependencies)
        if self.seed_config is None:
            object.__setattr__(self, "seed_config", RandomSeedConfig())
        if self.sub_progress_bar_names is None:
            object.__setattr__(
                self,
                "sub_progress_bar_names",
                [
                    ExchangeTaskSpec.MAP_SUB_PROGRESS_BAR_NAME,
                    ExchangeTaskSpec.REDUCE_SUB_PROGRESS_BAR_NAME,
                ],
            )
        object.__setattr__(self, "_name", name)

    def _with_new_input_dependencies(
        self, input_dependencies: List[LogicalOperator]
    ) -> LogicalOperator:
        return replace(self, input_dependencies=input_dependencies, name=self._name)

    def infer_metadata(self) -> "BlockMetadata":
        assert len(self.input_dependencies) == 1, len(self.input_dependencies)
        assert isinstance(self.input_dependencies[0], LogicalOperator)
        return self.input_dependencies[0].infer_metadata()

    def predicate_passthrough_behavior(self) -> PredicatePassThroughBehavior:
        # Random shuffle doesn't affect filtering correctness
        return PredicatePassThroughBehavior.PASSTHROUGH

    def required_input_columns(
        self, required_output_columns: Optional[Set[str]]
    ) -> Optional[List[Optional[Set[str]]]]:
        return [required_output_columns]


@dataclass(frozen=True, repr=False, eq=False)
class Repartition(
    AbstractAllToAll,
    LogicalOperatorSupportsPredicatePassThrough,
    LogicalOperatorSupportsProjectionPassThrough,
    LogicalOperatorPreservesSchema,
):
    """Logical operator for repartition."""

    shuffle: bool = False
    keys: Optional[List[str]] = None
    sort: bool = False
    ray_remote_args: Dict[str, Any] = field(default_factory=dict)
    sub_progress_bar_names: Optional[List[str]] = None
    input_dependencies: List[LogicalOperator] = field(repr=False, kw_only=True)
    num_outputs: Optional[int] = None

    def __post_init__(self):
        assert len(self.input_dependencies) == 1, len(self.input_dependencies)
        if self.shuffle:
            sub_progress_bar_names = [
                ExchangeTaskSpec.MAP_SUB_PROGRESS_BAR_NAME,
                ExchangeTaskSpec.REDUCE_SUB_PROGRESS_BAR_NAME,
            ]
        else:
            sub_progress_bar_names = [
                ShuffleTaskSpec.SPLIT_REPARTITION_SUB_PROGRESS_BAR_NAME,
            ]
        object.__setattr__(self, "sub_progress_bar_names", sub_progress_bar_names)

    def _with_new_input_dependencies(
        self, input_dependencies: List[LogicalOperator]
    ) -> LogicalOperator:
        return replace(
            self,
            input_dependencies=input_dependencies,
            num_outputs=self.num_outputs,
        )

    def infer_metadata(self) -> "BlockMetadata":
        assert len(self.input_dependencies) == 1, len(self.input_dependencies)
        assert isinstance(self.input_dependencies[0], LogicalOperator)
        return self.input_dependencies[0].infer_metadata()

    def predicate_passthrough_behavior(self) -> PredicatePassThroughBehavior:
        # Repartition doesn't affect filtering correctness
        return PredicatePassThroughBehavior.PASSTHROUGH

    def required_input_columns(
        self, required_output_columns: Optional[Set[str]]
    ) -> Optional[List[Optional[Set[str]]]]:
        if required_output_columns is None:
            return [None]
        return [required_output_columns | set(self.keys or [])]


@dataclass(frozen=True, repr=False, eq=False)
class Sort(
    AbstractAllToAll,
    LogicalOperatorSupportsPredicatePassThrough,
    LogicalOperatorSupportsProjectionPassThrough,
    LogicalOperatorPreservesSchema,
):
    """Logical operator for sort."""

    sort_key: SortKey
    ray_remote_args: Dict[str, Any] = field(default_factory=dict)
    sub_progress_bar_names: Optional[List[str]] = None
    input_dependencies: List[LogicalOperator] = field(repr=False, kw_only=True)

    def __post_init__(self):
        assert len(self.input_dependencies) == 1, len(self.input_dependencies)
        object.__setattr__(
            self,
            "sub_progress_bar_names",
            [
                SortTaskSpec.SORT_SAMPLE_SUB_PROGRESS_BAR_NAME,
                ExchangeTaskSpec.MAP_SUB_PROGRESS_BAR_NAME,
                ExchangeTaskSpec.REDUCE_SUB_PROGRESS_BAR_NAME,
            ],
        )

    def infer_metadata(self) -> "BlockMetadata":
        assert len(self.input_dependencies) == 1, len(self.input_dependencies)
        assert isinstance(self.input_dependencies[0], LogicalOperator)
        return self.input_dependencies[0].infer_metadata()

    def predicate_passthrough_behavior(self) -> PredicatePassThroughBehavior:
        # Sort doesn't affect filtering correctness
        return PredicatePassThroughBehavior.PASSTHROUGH

    def required_input_columns(
        self, required_output_columns: Optional[Set[str]]
    ) -> Optional[List[Optional[Set[str]]]]:
        if required_output_columns is None:
            return [None]
        return [required_output_columns | set(self.sort_key.get_columns())]


@dataclass(frozen=True, repr=False, eq=False)
class TopN(
    AbstractAllToAll,
    LogicalOperatorSupportsProjectionPassThrough,
    LogicalOperatorPreservesSchema,
):
    """Logical operator for selecting the first rows of a global sort."""

    sort_key: SortKey
    limit: int
    ray_remote_args: Dict[str, Any] = field(default_factory=dict)
    sub_progress_bar_names: Optional[List[str]] = None
    input_dependencies: List[LogicalOperator] = field(repr=False, kw_only=True)

    def __post_init__(self):
        assert len(self.input_dependencies) == 1, len(self.input_dependencies)
        object.__setattr__(self, "_name", f"limit={self.limit}")

    def required_input_columns(
        self, required_output_columns: Optional[Set[str]]
    ) -> Optional[List[Optional[Set[str]]]]:
        if required_output_columns is None:
            return [None]
        return [required_output_columns | set(self.sort_key.get_columns())]

    def infer_metadata(self) -> "BlockMetadata":
        input_metadata = self.input_dependencies[0].infer_metadata()
        input_rows = input_metadata.num_rows
        return BlockMetadata(
            num_rows=min(input_rows, self.limit) if input_rows is not None else None,
            size_bytes=None,
            input_files=input_metadata.input_files,
            exec_stats=None,
        )


class AggregateMode(str, enum.Enum):
    """What an ``Aggregate`` reads."""

    # Raw rows: aggregates them from start to finish.
    COMPLETE = "complete"
    # The partial state of a PartialAggregate (__agg{i}_* columns):
    # merges it by key and finalizes.
    FINAL = "final"


@dataclass(frozen=True, repr=False, eq=False)
class Aggregate(AbstractAllToAll, LogicalOperatorSupportsProjectionPassThrough):
    """Logical operator for aggregate."""

    key: Optional[str | List[str]]
    aggs: List[AggregateFn]
    num_partitions: Optional[int] = None
    ray_remote_args: Dict[str, Any] = field(default_factory=dict)
    sub_progress_bar_names: Optional[List[str]] = None
    mode: AggregateMode = AggregateMode.COMPLETE
    # FINAL mode only: cached output schema from before EagerAggregation
    # rewrite (raw target columns are replaced by __agg{i}_* state columns).
    output_schema: Optional["Schema"] = field(default=None, repr=False)
    input_dependencies: List[LogicalOperator] = field(repr=False, kw_only=True)

    def __post_init__(self):
        assert len(self.input_dependencies) == 1, len(self.input_dependencies)
        object.__setattr__(
            self,
            "sub_progress_bar_names",
            [
                SortTaskSpec.SORT_SAMPLE_SUB_PROGRESS_BAR_NAME,
                ExchangeTaskSpec.MAP_SUB_PROGRESS_BAR_NAME,
                ExchangeTaskSpec.REDUCE_SUB_PROGRESS_BAR_NAME,
            ],
        )

    @property
    def required_input_distribution(self) -> Optional[ClusteredDistribution]:
        """Each group in one partition; ``None`` for a global aggregation."""
        key_columns = SortKey(self.key).get_columns()
        if not key_columns:
            return None
        return ClusteredDistribution(tuple(key_columns))

    def required_input_columns(
        self, required_output_columns: Optional[Set[str]]
    ) -> Optional[List[Optional[Set[str]]]]:
        key_columns = SortKey(self.key).get_columns()
        required = set(key_columns)
        if self.mode is AggregateMode.FINAL:
            # The keys and every aggregation's partial state.
            from ray.data._internal.execution.operators.hash_aggregate_v2 import (
                _partial_state_columns,
                _partial_state_specs,
            )

            unpacked = _partial_state_specs(tuple(key_columns), tuple(self.aggs))
            if unpacked is None:
                return None
            _, specs = unpacked
            for state_columns in _partial_state_columns(specs):
                required.update(state_columns)
            return [required]
        for agg in self.aggs:
            if not isinstance(agg, AggregateFnV2):
                return None
            target = agg.get_target_column()
            if target is not None:
                required.add(target)
            elif not isinstance(agg, Count):
                # An aggregation without a target column (e.g. a custom one
                # with on=None) reads whole rows.
                return None
        if not required:
            return None
        return [required]

    def infer_schema(self) -> Optional["Schema"]:
        # Output = key field(s) from input schema + one field per aggregator.
        # Returns None if any aggregator can't declare its output field
        # (callers fall back to limit(1)).
        import pyarrow as pa

        assert len(self.input_dependencies) == 1, len(self.input_dependencies)
        if self.mode is AggregateMode.FINAL:
            return self.output_schema
        input_schema = self.input_dependencies[0].infer_schema()
        if not isinstance(input_schema, pa.Schema):
            return None

        fields: List[pa.Field] = []
        if self.key is not None:
            keys = self.key if isinstance(self.key, list) else [self.key]
            for key in keys:
                try:
                    fields.append(input_schema.field(key))
                except (KeyError, TypeError, ValueError):
                    return None
        for agg in self.aggs:
            f = agg.output_field(input_schema)
            if f is None:
                return None
            fields.append(f)
        return pa.schema(fields)
