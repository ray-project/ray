"""Aggregations to pass to ``Dataset.aggregate()`` and ``GroupedData.aggregate()``.

Each section of the Aggregation API reference has its own module, and
``base.py`` holds the classes that every aggregation extends. README.md says
where a new aggregation goes.
"""

from ray.data.aggregate.approximate import ApproximateQuantile, ApproximateTopK
from ray.data.aggregate.base import (
    AccumulatorType,
    AggOutputType,
    AggregateFn,
    AggregateFnV2,
    VectorizedAggregateFnV2,
)
from ray.data.aggregate.data_quality import MissingValuePercentage, ZeroPercentage
from ray.data.aggregate.summary import (
    AbsMax,
    Count,
    Max,
    Mean,
    Min,
    Quantile,
    Std,
    Sum,
    SupportsRichComparisonType,
)
from ray.data.aggregate.values import (
    AsList,
    CountDistinct,
    TopKUnique,
    Unique,
    ValueCounter,
)

__all__ = [
    "AbsMax",
    "AccumulatorType",
    "AggOutputType",
    "AggregateFn",
    "AggregateFnV2",
    "ApproximateQuantile",
    "ApproximateTopK",
    "AsList",
    "Count",
    "CountDistinct",
    "Max",
    "Mean",
    "Min",
    "MissingValuePercentage",
    "Quantile",
    "Std",
    "Sum",
    "SupportsRichComparisonType",
    "TopKUnique",
    "Unique",
    "ValueCounter",
    "VectorizedAggregateFnV2",
    "ZeroPercentage",
]
