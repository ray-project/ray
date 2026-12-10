"""Operations that combine several Datasets into one.

API group: Splitting, Merging, Joining Datasets. These plan n-ary logical
operators such as ``Union``, ``Mix``, ``Join`` and ``Zip``.
"""

import time
import warnings
from typing import TYPE_CHECKING, Any, Dict, List, Optional, Tuple

from ray.data._internal.logical.interfaces import LogicalPlan
from ray.data._internal.logical.operators import (
    Join,
    Mix as MixLogicalOperator,
    MixStoppingCondition,
    Union as UnionLogicalOperator,
    Zip,
)
from ray.data._internal.stats import DatasetStats
from ray.data._internal.util import AllToAllAPI
from ray.data.dataset.api_groups import SMJ_API_GROUP
from ray.data.dataset.base import _DatasetBase
from ray.data.dataset.schema import Schema
from ray.data.expressions import Expr
from ray.util.annotations import Deprecated, PublicAPI

# ray.data.dataset builds Dataset and MaterializedDataset from the mixins in this
# package, then binds them into this module so that methods can use them.
if TYPE_CHECKING:
    from ray.data.dataset import Dataset


class _CombineMixin(_DatasetBase):
    """Combines several Datasets into one."""

    @PublicAPI(api_group=SMJ_API_GROUP)
    def union(self, *other: "Dataset") -> "Dataset":
        """Concatenate :class:`Datasets <ray.data.Dataset>` across rows.

        The union doesn't append one dataset after another. By default, it
        emits blocks in the order the input datasets produce them, so the
        output order isn't deterministic. If you set
        ``DataContext.execution_options.preserve_order`` to ``True``, it
        interleaves blocks round-robin: one block from each dataset in
        argument order, then the next block from each, until every dataset
        runs out. Within each dataset, blocks keep their order.

        .. caution::
            Unioned datasets aren't lineage-serializable. As a result, they can't be
            used as a tunable hyperparameter in Ray Tune.

        Examples:

            >>> import ray
            >>> ctx = ray.data.DataContext.get_current()
            >>> ctx.execution_options.preserve_order = True
            >>> ds1 = ray.data.range(4, override_num_blocks=2)
            >>> ds2 = ray.data.range(4, override_num_blocks=2)
            >>> [row["id"] for row in ds1.union(ds2).take_all()]
            [0, 1, 0, 1, 2, 3, 2, 3]
            >>> ctx.execution_options.preserve_order = False

        Args:
            *other: The datasets to combine with this one. The datasets
                must have the same schema as this dataset, otherwise the
                behavior is undefined.

        Returns:
            A new dataset holding the rows of the input datasets.
        """
        start_time = time.perf_counter()

        datasets = [self] + list(other)
        logical_plans = [union_ds._logical_plan for union_ds in datasets]
        op = UnionLogicalOperator(
            [plan.dag for plan in logical_plans],
        )
        logical_plan = LogicalPlan(op, self.context)

        stats = DatasetStats(
            metadata={"Union": []},
            parent=[d._raw_stats() for d in datasets],
        )
        stats.time_total_s = time.perf_counter() - start_time
        return Dataset(
            logical_plan,
            self.context.copy(),
            stats,
        )

    @PublicAPI(stability="alpha", api_group=SMJ_API_GROUP)
    def mix(
        self,
        *other: "Dataset",
        weights: Optional[List[float]] = None,
        stopping_condition: MixStoppingCondition = MixStoppingCondition.STOP_ON_LONGEST_DROP,
    ) -> "Dataset":
        """Mix this dataset with others using weighted interleaving.

        This is a streaming operator that interleaves blocks from multiple
        input datasets into a single output stream, respecting the target row
        ratio specified by ``weights``. Each output block is drawn from exactly
        one input dataset; the operator tracks cumulative row counts and always
        pulls from whichever dataset has fallen furthest behind its target ratio.

        .. caution::
            Mixed datasets aren't lineage-serializable. As a result, they can't
            be used as a tunable hyperparameter in Ray Tune.

        Examples:

            >>> import ray
            >>> ds1 = ray.data.from_items([{"x": 1}, {"x": 2}, {"x": 3}, {"x": 4}]).repartition(2)
            >>> ds2 = ray.data.from_items([{"x": 5}, {"x": 6}, {"x": 7}, {"x": 8}]).repartition(2)
            >>> ds = ds1.mix(ds2, weights=[0.5, 0.5])
            >>> list(ds.iter_batches(batch_size=4))  # doctest: +SKIP
            [{'x': [1, 2, 5, 6]}, {'x': [3, 4, 7, 8]}]

        Args:
            *other: The other datasets to mix with this one. All datasets
                must produce the same schema.
            weights: Target row ratios for each dataset, where the first
                weight corresponds to ``self`` and subsequent weights
                correspond to ``*other`` in order. If ``None``, defaults
                to equal weight per dataset. Weights are normalized
                internally so they don't need to sum to 1.
            stopping_condition: Controls when the pipeline terminates.
                See :class:`~ray.data.MixStoppingCondition` for options.
                Defaults to ``STOP_ON_LONGEST_DROP``.

        Returns:
            A new dataset whose rows are interleaved from the input datasets
            according to the specified weights.

        Raises:
            ValueError: If the length of ``weights`` doesn't match the
                number of datasets.
        """
        datasets = [self] + list(other)

        if weights is None:
            weights = [1.0] * len(datasets)

        if len(weights) != len(datasets):
            raise ValueError(
                f"Number of datasets ({len(datasets)}) must match "
                f"number of weights ({len(weights)})."
            )

        start_time = time.perf_counter()

        logical_plans = [ds._logical_plan for ds in datasets]
        op = MixLogicalOperator(
            [plan.dag for plan in logical_plans],
            weights=weights,
            stopping_condition=stopping_condition,
        )
        logical_plan = LogicalPlan(op, self.context)

        stats = DatasetStats(
            metadata={"Mix": []},
            parent=[d._raw_stats() for d in datasets],
        )
        stats.time_total_s = time.perf_counter() - start_time
        return Dataset(
            logical_plan,
            self.context.copy(),
            stats,
        )

    @AllToAllAPI
    @PublicAPI(api_group=SMJ_API_GROUP)
    def join(
        self,
        ds: "Dataset",
        join_type: str,
        num_partitions: int,
        on: Tuple[str, ...] = ("id",),
        right_on: Optional[Tuple[str, ...]] = None,
        left_suffix: Optional[str] = None,
        right_suffix: Optional[str] = None,
        *,
        condition: Optional[Expr] = None,
        partition_size_hint: Optional[int] = None,
        aggregator_ray_remote_args: Optional[Dict[str, Any]] = None,
        validate_schemas: bool = False,
    ) -> "Dataset":
        """Join :class:`Datasets <ray.data.Dataset>` on join keys.

        Joins require the ``polars`` package.

        Before joining, Ray Data fills missing non-key columns in each shuffle
        partition with nulls of their declared types. This applies to inputs with
        a known Arrow schema, and to pandas inputs whose join keys have a known
        scalar type. For pandas inputs, Ray Data doesn't fill columns with the
        ``object`` dtype, or with a nested, extension, or unknown type. If a join
        key has one of these types, it doesn't fill any column of that input.
        Ray Data also casts join keys that are entirely null in a partition to their
        declared type. For inputs with a known Arrow schema, it does the same for
        non-key columns.

        .. tip::

            Joins hash-shuffle both input datasets by key. Under
            ``ShuffleStrategy.SHUFFLE_V2`` the shuffle goes through
            :ref:`disk-based shuffle <disk-based-shuffle>` by default, so it isn't
            bounded by the cluster's aggregate object-store memory. Shuffling
            through the object store instead
            (``ray.data.DataContext.get_current().use_disk_based_hash_shuffle = False``
            or ``RAY_DATA_ENABLE_DISK_SHUFFLE=0``) is deprecated and will be
            removed in Ray 2.64.

        Args:
            ds: Other dataset to join against
            join_type: The kind of join that should be performed, one of ("inner",
                "left_outer", "right_outer", "full_outer", "left_semi", "right_semi",
                "left_anti", "right_anti").
            num_partitions: Total number of "partitions" input sequences will be split
                into with each partition being joined independently. Increasing number
                of partitions allows to reduce individual partition size, hence reducing
                memory requirements when individual partitions are being joined. Note
                that, consequently, this will also be a total number of blocks that will
                be produced as a result of executing join.
            on: The columns from the left operand that will be used as
                keys for the join operation.
            right_on: The columns from the right operand that will be
                used as keys for the join operation. When none, `on` will
                be assumed to be a list of columns to be used for the right dataset
                as well.
            left_suffix: Suffix for left non-key columns with overlapping names,
                including list and struct columns. Semi and anti joins keep the
                original names of the retained side.
            right_suffix: Suffix for right output columns with overlapping names,
                including list and struct columns.
            condition: (Optional) Additional join condition, as an expression over
                the *input* column names of both operands (before any suffix is
                applied). Every conjunct of the form ``col("a") == col("b")``
                with ``a`` from one operand and ``b`` from the other is hashed
                on like the ``on`` keys, so the join only produces the rows
                that satisfy it. Unlike the ``on`` keys, the two columns
                aren't merged into one: both stay in the output, as with
                ``join(...).filter(col("a") == col("b"))`` on an inner join. A
                column name that exists in both operands is ambiguous and
                raises. ``condition`` complements ``on``; it can't replace it,
                and any other kind of conjunct (``<``, a comparison against a
                literal, ``|``, ...) is not supported yet.
            partition_size_hint: (Optional) **Deprecated** and ignored. The join is
                now executed on the v2 hash-shuffle path, which sizes reduce-task
                memory from observed partition sizes rather than a hint. This
                parameter has no effect and will be removed in a future release.
            aggregator_ray_remote_args: (Optional) Parameter overriding `ray.remote`
                args passed when constructing joining (aggregator) workers.
            validate_schemas: (Optional) Controls whether validation of provided
                configuration against input schemas will be performed (defaults to
                false, since obtaining schemas could be prohibitively expensive).

        Returns:
            A :class:`Dataset` that holds rows of input left Dataset joined with the
            right Dataset based on join type and keys.

        Examples:

            >>> import ray
            >>> doubles_ds = ray.data.range(4).map(
            ...     lambda row: {"id": row["id"], "double": int(row["id"]) * 2}
            ... )
            >>> squares_ds = ray.data.range(4).map(
            ...     lambda row: {"id": row["id"], "square": int(row["id"]) ** 2}
            ... )
            >>> # Inner join example
            >>> joined_ds = doubles_ds.join(
            ...     squares_ds,
            ...     join_type="inner",
            ...     num_partitions=2,
            ...     on=("id",),
            ... )
            >>> for row in sorted(joined_ds.take_all(), key=lambda item: item["id"]):
            ...     print(row)
            {'id': 0, 'double': 0, 'square': 0}
            {'id': 1, 'double': 2, 'square': 1}
            {'id': 2, 'double': 4, 'square': 4}
            {'id': 3, 'double': 6, 'square': 9}

            >>> # Left anti-join example: find rows in doubles_ds that don't match squares_ds
            >>> partial_squares_ds = ray.data.range(2).map(
            ...     lambda row: {"id": row["id"] + 2, "square": int(row["id"]) ** 2}
            ... )
            >>> anti_joined_ds = doubles_ds.join(
            ...     partial_squares_ds,
            ...     join_type="left_anti",
            ...     num_partitions=2,
            ...     on=("id",),
            ... )
            >>> for row in sorted(anti_joined_ds.take_all(), key=lambda item: item["id"]):
            ...     print(row)
            {'id': 0, 'double': 0}
            {'id': 1, 'double': 2}

            >>> # Left semi-join example: find rows in doubles_ds that have matches in squares_ds
            >>> # (only returns columns from left dataset)
            >>> semi_joined_ds = doubles_ds.join(
            ...     squares_ds,
            ...     join_type="left_semi",
            ...     num_partitions=2,
            ...     on=("id",),
            ... )
            >>> for row in sorted(semi_joined_ds.take_all(), key=lambda item: item["id"]):
            ...     print(row)
            {'id': 0, 'double': 0}
            {'id': 1, 'double': 2}
            {'id': 2, 'double': 4}
            {'id': 3, 'double': 6}
        """

        if not isinstance(on, (tuple, list)):
            raise ValueError(
                f"Expected tuple or list as `on` (got {type(on).__name__})"
            )

        if right_on and not isinstance(right_on, (tuple, list)):
            raise ValueError(
                f"Expected tuple or list as `right_on` (got {type(right_on).__name__})"
            )

        if condition is not None and not isinstance(condition, Expr):
            raise ValueError(
                f"Expected an `Expr` as `condition` (got {type(condition).__name__})"
            )

        # NOTE: If no separate keys provided for the right side, assume just the left
        #       side ones
        right_on = right_on or on

        if partition_size_hint is not None:
            warnings.warn(
                "`partition_size_hint` is deprecated and ignored: joins now run on "
                "the v2 hash-shuffle path, which sizes reduce-task memory from "
                "observed partition sizes. It will be removed in a future release.",
                DeprecationWarning,
                stacklevel=2,
            )

        op = Join(
            left_input_op=self._logical_plan.dag,
            right_input_op=ds._logical_plan.dag,
            left_key_columns=on,
            right_key_columns=right_on,
            join_type=join_type,
            num_partitions=num_partitions,
            left_columns_suffix=left_suffix,
            right_columns_suffix=right_suffix,
            partition_size_hint=partition_size_hint,
            aggregator_ray_remote_args=aggregator_ray_remote_args,
            condition=condition,
        )

        # Fails now on an unknown or ambiguous column when the input schemas are
        # inferable; otherwise the planner reports it.
        resolved = op.resolve_condition() if condition is not None else None

        # NOTE: By default validating schemas are disabled as it could be arbitrarily
        #       expensive (potentially executing whole pipeline to completion) to fetch
        #       one currently
        if validate_schemas:
            left_op_schema: Optional["Schema"] = self.schema()
            right_op_schema: Optional["Schema"] = ds.schema()

            if condition is not None and resolved is None:
                # The schemas couldn't be inferred; resolve against the
                # executed ones.
                resolved = op.resolve_condition(left_op_schema, right_op_schema)
            left_keys, right_keys = tuple(on), tuple(right_on)
            if resolved is not None:
                left_keys += resolved.left_condition_key_columns
                right_keys += resolved.right_condition_key_columns
            Join._validate_schemas(
                left_op_schema, right_op_schema, left_keys, right_keys
            )

        return Dataset._from_parent(self, LogicalPlan(op, self.context))

    @Deprecated(
        message=(
            "`Dataset.zip` is deprecated and will be removed in Ray 2.64. Use `join` "
            "on a shared key instead. `zip` relies on deterministic ordering for "
            "correctness, which Ray Data doesn't guarantee by default."
        ),
        warning=True,
    )
    def zip(self, *other: "Dataset") -> "Dataset":
        """Zip the columns of this dataset with the columns of another.

        The datasets must have the same number of rows. Their column sets are
        merged, and any duplicate column names are disambiguated with suffixes like
        ``"_1"``.

        .. note::
            The smaller of the two datasets is repartitioned to align the number
            of rows per block with the larger dataset.

        .. note::
            Zipped datasets aren't lineage-serializable. As a result, they can't be used
            as a tunable hyperparameter in Ray Tune.

        Examples:
            >>> import ray
            >>> ds1 = ray.data.range(5)
            >>> ds2 = ray.data.range(5)
            >>> ds3 = ray.data.range(5)
            >>> ds1.zip(ds2, ds3).take_batch()
            {'id': array([0, 1, 2, 3, 4]), 'id_1': array([0, 1, 2, 3, 4]), 'id_2': array([0, 1, 2, 3, 4])}

        Args:
            *other: The datasets to combine with this one. The datasets
                must have the same row count as this dataset, otherwise the
                ValueError is raised.

        Returns:
            A :class:`Dataset` containing the columns of the second dataset
            concatenated horizontally with the columns of the first dataset,
            with duplicate column names disambiguated with suffixes like ``"_1"``.

        Raises:
            ValueError: If the datasets have different row counts.
        """
        op = Zip(
            [self._logical_plan.dag] + [other._logical_plan.dag for other in other]
        )
        logical_plan = LogicalPlan(op, self.context)
        return Dataset._from_parent(self, logical_plan)
