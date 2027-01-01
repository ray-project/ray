# The Aggregation API

`ray.data.aggregate` holds the aggregations that `Dataset.aggregate()` and
`GroupedData.aggregate()` compute. Each section of the
[Aggregation API reference](../../../../doc/source/data/api/aggregate.rst) has
its own module, as each section of the preprocessor reference has in
`ray.data.preprocessors`. `__init__.py` re-exports every class, so
`ray.data.aggregate.Sum` keeps working.

## Where a class goes

| Section of `aggregate.rst` | Module            |
| -------------------------- | ----------------- |
| Base classes               | `base.py`         |
| Summary statistics         | `summary.py`      |
| Values and frequencies     | `values.py`       |
| Data quality               | `data_quality.py` |
| Approximate aggregations   | `approximate.py`  |

`base.py` holds `AggregateFnV2`, which every aggregation extends, along with
`VectorizedAggregateFnV2`, the deprecated `AggregateFn`, and the helpers that
several modules share. A helper that only one module uses goes in that module.

## Adding an aggregation

1. Subclass `AggregateFnV2` and implement `aggregate_block()` and `combine()`.
   If you can merge a whole column of partial results at once, for example with
   a PyArrow compute function, subclass `VectorizedAggregateFnV2` and implement
   `_combine_column()` instead of `combine()`.
2. List the class in a section of `aggregate.rst`, and put it in that
   section's module. A new section gets a new module, named after the section.
3. Import it in `__init__.py` and add it to `__all__`.

`tests/unit/test_aggregate_layout.py` checks that `ray.data.aggregate` exports
every class, that `base.py` holds only the classes that aggregations extend and
the other modules only aggregations, that no class hides a module, and that
each module stays under 1,000 lines.
