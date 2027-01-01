.. _aggregations_api_ref:

Aggregation API
===============

Pass :class:`AggregateFnV2 <ray.data.aggregate.AggregateFnV2>` objects to
:meth:`Dataset.aggregate() <ray.data.Dataset.aggregate>` or
:meth:`Dataset.groupby().aggregate() <ray.data.grouped_data.GroupedData.aggregate>` to
compute aggregations.

.. currentmodule:: ray.data.aggregate

Base classes
------------

Subclass :class:`AggregateFnV2` to write your own aggregation.

.. autosummary::
    :nosignatures:
    :toctree: doc/

    AggregateFnV2
    AggregateFn

Summary statistics
------------------

.. autosummary::
    :nosignatures:
    :toctree: doc/

    Count
    Sum
    Min
    Max
    Mean
    Std
    AbsMax
    Quantile

Values and frequencies
----------------------

.. autosummary::
    :nosignatures:
    :toctree: doc/

    Unique
    AsList
    CountDistinct
    ValueCounter
    TopKUnique

Data quality
------------

.. autosummary::
    :nosignatures:
    :toctree: doc/

    MissingValuePercentage
    ZeroPercentage

Approximate aggregations
------------------------

These aggregations use Apache DataSketches and need the ``datasketches`` package.

.. autosummary::
    :nosignatures:
    :toctree: doc/

    ApproximateQuantile
    ApproximateTopK
