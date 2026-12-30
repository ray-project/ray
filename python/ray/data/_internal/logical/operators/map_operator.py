import functools
import inspect
import logging
from dataclasses import dataclass, field
from typing import (
    TYPE_CHECKING,
    Any,
    Callable,
    Dict,
    Iterable,
    List,
    Literal,
    Optional,
    Sequence,
    Set,
    Tuple,
    Union,
)

from ray.data._internal.compute import ComputeStrategy, TaskPoolStrategy
from ray.data._internal.logical.interfaces import (
    LogicalOperator,
    LogicalOperatorPreservesSchema,
    LogicalOperatorSupportsPredicatePassThrough,
    LogicalOperatorSupportsProjectionPassThrough,
    PredicatePassThroughBehavior,
)
from ray.data._internal.logical.operators.one_to_one_operator import AbstractOneToOne
from ray.data._internal.random_config import RandomSeedConfig
from ray.data.block import UserDefinedFunction
from ray.data.expressions import (
    AliasExpr,
    ColumnExpr,
    Expr,
    StarExpr,
    expand_projection_exprs,
    expand_star_exprs,
    exprlist_to_fields,
    is_rename_expr,
)
from ray.data.preprocessor import Preprocessor

if TYPE_CHECKING:
    import pyarrow as pa

    from ray.data.block import Schema

__all__ = [
    "AbstractMap",
    "AbstractUDFMap",
    "Explode",
    "Filter",
    "FlatMap",
    "MapBatches",
    "MapRows",
    "Project",
    "StreamingRepartition",
    "ShuffleBatches",
    "CSE_TEMP_COLUMN_PREFIX",
]


logger = logging.getLogger(__name__)

CSE_TEMP_COLUMN_PREFIX = "__ray_data_cse_"


@dataclass(frozen=True, repr=False, eq=False, init=False)
class AbstractMap(AbstractOneToOne):
    """Abstract class for logical operators that should be converted to physical
    MapOperator.
    """

    def __init__(
        self,
        name: Optional[str] = None,
        input_dependencies: Optional[List[LogicalOperator]] = None,
        *,
        can_modify_num_rows: bool,
        min_rows_per_bundled_input: Optional[int] = None,
        ray_remote_args: Optional[Dict[str, Any]] = None,
        ray_remote_args_fn: Optional[Callable[[], Dict[str, Any]]] = None,
        compute: Optional[ComputeStrategy] = None,
    ):
        """Initialize an ``AbstractMap`` logical operator that will later
        be converted into a physical ``MapOperator``.

        Args:
            name: Name for this operator. This is the name that will appear when
                inspecting the logical plan of a Dataset.
            input_dependencies: The operators preceding this operator in the plan
                DAG. The outputs of these operators will be the inputs to this
                operator.
            can_modify_num_rows: Whether the operator can change the row count. False if
                # of input rows = # of output rows. True otherwise.
            min_rows_per_bundled_input: Minimum number of rows a single bundle of
                blocks passed on to the task must possess.
            ray_remote_args: Args to provide to :func:`ray.remote`.
            ray_remote_args_fn: A function that returns a dictionary of remote
                args passed to each map worker. The purpose of this argument is
                to generate dynamic arguments for each actor/task, and it will
                be called each time prior to initializing the worker. Args
                returned from this dict always override the args in
                ``ray_remote_args``. Note: this is an advanced, experimental
                feature.
            compute: The compute strategy, either ``TaskPoolStrategy`` (default)
                to use Ray tasks, or ``ActorPoolStrategy`` to use an
                autoscaling actor pool.
        """
        super().__init__(
            input_dependencies=input_dependencies,
            can_modify_num_rows=can_modify_num_rows,
            name=name,
        )
        object.__setattr__(
            self, "min_rows_per_bundled_input", min_rows_per_bundled_input
        )
        object.__setattr__(self, "ray_remote_args", ray_remote_args or {})
        object.__setattr__(self, "ray_remote_args_fn", ray_remote_args_fn)
        object.__setattr__(self, "compute", compute or TaskPoolStrategy())
        object.__setattr__(self, "per_block_limit", None)

    def set_per_block_limit(self, per_block_limit: int):
        object.__setattr__(self, "per_block_limit", per_block_limit)


@dataclass(frozen=True, repr=False, eq=False, init=False)
class DiskShuffleMap(AbstractMap):
    """Logical identity of a disk-shuffle writer (``plan_disk_hash_shuffle_map``).

    The writer is a plain task-pool map, but the planner would tag it with the
    shuffle's logical op (Repartition, Sort, Aggregate, Join), which map fusion
    can't reason about. The plan function tags the writer with this op instead
    so the upstream read or map fuses into it like into any other map. Not
    user-facing: it never appears in a logical plan.
    """

    shuffle_id: str

    def __init__(
        self,
        name: str,
        input_op: Optional[LogicalOperator],
        ray_remote_args: Optional[Dict[str, Any]] = None,
        *,
        shuffle_id: str,
    ):
        super().__init__(
            name,
            [input_op] if input_op is not None else [],
            # The writer reports the rows it wrote, which a map-side combiner
            # can make fewer than it read.
            can_modify_num_rows=True,
            ray_remote_args=ray_remote_args,
        )
        object.__setattr__(self, "shuffle_id", shuffle_id)

    def _get_args(self) -> Dict[str, Any]:
        args = super()._get_args()
        for key in [
            "can_modify_num_rows",
            "min_rows_per_bundled_input",
            "ray_remote_args",
            "ray_remote_args_fn",
            "compute",
            "per_block_limit",
        ]:
            args[f"_{key}"] = getattr(self, key)
        return args


@dataclass(frozen=True, repr=False, eq=False, init=False)
class AbstractUDFMap(AbstractMap):
    """Abstract class for logical operators performing a UDF that should be converted
    to physical MapOperator.
    """

    fn: UserDefinedFunction
    fn_args: Optional[Iterable[Any]] = None
    fn_kwargs: Optional[Dict[str, Any]] = None
    fn_constructor_args: Optional[Iterable[Any]] = None
    fn_constructor_kwargs: Optional[Dict[str, Any]] = None
    ray_remote_args_fn: Optional[Callable[[], Dict[str, Any]]] = None

    def __init__(
        self,
        name: str,
        input_dependencies: List[LogicalOperator],
        fn: UserDefinedFunction,
        *,
        can_modify_num_rows: bool,
        fn_args: Optional[Iterable[Any]] = None,
        fn_kwargs: Optional[Dict[str, Any]] = None,
        fn_constructor_args: Optional[Iterable[Any]] = None,
        fn_constructor_kwargs: Optional[Dict[str, Any]] = None,
        min_rows_per_bundled_input: Optional[int] = None,
        compute: Optional[ComputeStrategy] = None,
        ray_remote_args_fn: Optional[Callable[[], Dict[str, Any]]] = None,
        ray_remote_args: Optional[Dict[str, Any]] = None,
    ):
        """Initialize AbstractUDFMap.

        Args:
            name: Name for this operator. This is the name that will appear when
                inspecting the logical plan of a Dataset.
            input_dependencies: The operators preceding this operator in the plan DAG.
                The outputs of these operators will be the inputs to this operator.
            fn: User-defined function to be called.
            can_modify_num_rows: Whether the UDF can change the row count. False if
                # of input rows = # of output rows. True otherwise.
            fn_args: Arguments to `fn`.
            fn_kwargs: Keyword arguments to `fn`.
            fn_constructor_args: Arguments to provide to the initializor of `fn` if
                `fn` is a callable class.
            fn_constructor_kwargs: Keyword Arguments to provide to the initializor of
                `fn` if `fn` is a callable class.
            min_rows_per_bundled_input: The target number of rows to pass to
                ``MapOperator._add_bundled_input()``.
            compute: The compute strategy, either ``TaskPoolStrategy`` (default) to use
                Ray tasks, or ``ActorPoolStrategy`` to use an autoscaling actor pool.
            ray_remote_args_fn: A function that returns a dictionary of remote args
                passed to each map worker. The purpose of this argument is to generate
                dynamic arguments for each actor/task, and will be called each time
                prior to initializing the worker. Args returned from this dict will
                always override the args in ``ray_remote_args``. Note: this is an
                advanced, experimental feature.
            ray_remote_args: Args to provide to :func:`ray.remote`.
        """
        name = self._get_operator_name(name, fn)
        super().__init__(
            name,
            input_dependencies,
            can_modify_num_rows=can_modify_num_rows,
            min_rows_per_bundled_input=min_rows_per_bundled_input,
            ray_remote_args=ray_remote_args,
            compute=compute,
        )
        object.__setattr__(self, "fn", fn)
        object.__setattr__(self, "fn_args", fn_args)
        object.__setattr__(self, "fn_kwargs", fn_kwargs)
        object.__setattr__(self, "fn_constructor_args", fn_constructor_args)
        object.__setattr__(self, "fn_constructor_kwargs", fn_constructor_kwargs)
        object.__setattr__(self, "ray_remote_args_fn", ray_remote_args_fn)

    def _get_operator_name(self, op_name: str, fn: UserDefinedFunction):
        """Gets the Operator name including the map `fn` UDF name."""
        # If the input `fn` is a Preprocessor, the
        # name is simply the name of the Preprocessor class.
        if inspect.ismethod(fn) and isinstance(fn.__self__, Preprocessor):
            return fn.__self__.__class__.__name__

        # Otherwise, it takes the form of `<MapOperator class>(<UDF name>)`,
        # e.g. `MapBatches(my_udf)`.
        try:
            if inspect.isclass(fn):
                # callable class
                return f"{op_name}({fn.__name__})"
            elif inspect.ismethod(fn):
                # class method
                return f"{op_name}({fn.__self__.__class__.__name__}.{fn.__name__})"
            elif inspect.isfunction(fn):
                # normal function or lambda function.
                return f"{op_name}({fn.__name__})"
            elif isinstance(fn, functools.partial):
                # functools.partial
                return f"{op_name}({fn.func.__name__})"
            else:
                # callable object.
                return f"{op_name}({fn.__class__.__name__})"
        except AttributeError as e:
            logger.error("Failed to get name of UDF %s: %s", fn, e)
            return "<unknown>"


@dataclass(frozen=True, repr=False, eq=False)
class MapBatches(AbstractUDFMap):
    """Logical operator for map_batches."""

    fn: UserDefinedFunction
    input_dependencies: list[LogicalOperator] = field(repr=False, kw_only=True)
    can_modify_num_rows: bool = False
    batch_size: Union[Optional[int], Literal["auto"]] = None
    batch_format: Optional[str] = "default"
    zero_copy_batch: bool = True
    fn_args: Optional[Iterable[Any]] = None
    fn_kwargs: Optional[Dict[str, Any]] = None
    fn_constructor_args: Optional[Iterable[Any]] = None
    fn_constructor_kwargs: Optional[Dict[str, Any]] = None
    min_rows_per_bundled_input: Optional[int] = None
    compute: Optional[ComputeStrategy] = None
    ray_remote_args_fn: Optional[Callable[[], Dict[str, Any]]] = None
    ray_remote_args: Dict[str, Any] = field(default_factory=dict)
    per_block_limit: Optional[int] = None

    def __post_init__(self):
        assert len(self.input_dependencies) == 1, len(self.input_dependencies)
        if self.compute is None:
            object.__setattr__(self, "compute", TaskPoolStrategy())
        object.__setattr__(
            self,
            "_name",
            self._get_operator_name(self.__class__.__name__, self.fn),
        )
        self._wrap_torch_inference()

    def _wrap_torch_inference(self) -> None:
        """Detect a ``TorchInference`` UDF and wrap it in the managed
        callable that drives collate/transfer/process/finalize.
        """
        from ray.data._internal.utils.torch_inference import (
            is_torch_inference_class,
            is_torch_inference_instance,
            validate_torch_inference_op,
        )

        if is_torch_inference_instance(self.fn):
            raise ValueError(
                "Pass the `TorchInference` subclass to `map_batches`, "
                "not an instance of it."
            )
        if not is_torch_inference_class(self.fn):
            return

        validate_torch_inference_op(
            self.fn,
            self.fn_args,
            self.fn_kwargs,
            self.compute,
            self.ray_remote_args,
        )
        self._set_torch_inference_udf()

    def _set_torch_inference_udf(self) -> None:
        """Replace ``fn`` with the managed serial wrapper."""
        from ray.data._internal.utils.torch_inference import (
            make_torch_inference_callable,
        )

        object.__setattr__(self, "fn", make_torch_inference_callable(self.fn))


@dataclass(frozen=True, repr=False, eq=False)
class ShuffleBatches(
    AbstractMap,
    LogicalOperatorSupportsProjectionPassThrough,
    LogicalOperatorPreservesSchema,
):
    """Shuffle rows within target-sized batches or whole input blocks.

    Limit pushdown can truncate shuffle batches. Fusion must not rebundle them
    because task grouping determines the batch-indexed random seeds.
    """

    batch_size: Optional[int]
    seed_config: RandomSeedConfig
    input_dependencies: list[LogicalOperator] = field(repr=False, kw_only=True)
    can_modify_num_rows: bool = field(init=False, default=False)
    min_rows_per_bundled_input: Optional[int] = field(init=False, default=None)
    ray_remote_args: Dict[str, Any] = field(default_factory=dict)
    ray_remote_args_fn: Optional[Callable[[], Dict[str, Any]]] = None
    compute: Optional[ComputeStrategy] = None
    per_block_limit: Optional[int] = None

    def __post_init__(self):
        assert len(self.input_dependencies) == 1, len(self.input_dependencies)
        if self.batch_size is not None and self.batch_size <= 0:
            raise ValueError(f"batch_size must be positive, got {self.batch_size}")
        if self.compute is None:
            object.__setattr__(self, "compute", TaskPoolStrategy())
        object.__setattr__(
            self,
            "min_rows_per_bundled_input",
            self.batch_size,
        )
        object.__setattr__(self, "_name", "ShuffleBatches")

    def required_input_columns(
        self, required_output_columns: Optional[Set[str]]
    ) -> Optional[List[Optional[Set[str]]]]:
        return [required_output_columns]


@dataclass(frozen=True, repr=False, eq=False)
class MapRows(AbstractUDFMap):
    """Logical operator for map."""

    fn: UserDefinedFunction
    input_dependencies: list[LogicalOperator] = field(repr=False, kw_only=True)
    fn_args: Optional[Iterable[Any]] = None
    fn_kwargs: Optional[Dict[str, Any]] = None
    fn_constructor_args: Optional[Iterable[Any]] = None
    fn_constructor_kwargs: Optional[Dict[str, Any]] = None
    compute: Optional[ComputeStrategy] = None
    ray_remote_args_fn: Optional[Callable[[], Dict[str, Any]]] = None
    ray_remote_args: Dict[str, Any] = field(default_factory=dict)
    can_modify_num_rows: bool = field(init=False, default=False)
    min_rows_per_bundled_input: Optional[int] = field(init=False, default=None)
    per_block_limit: Optional[int] = None

    def __post_init__(self):
        assert len(self.input_dependencies) == 1, len(self.input_dependencies)
        if self.compute is None:
            object.__setattr__(self, "compute", TaskPoolStrategy())
        object.__setattr__(self, "_name", self._get_operator_name("Map", self.fn))


@dataclass(frozen=True, repr=False, eq=False)
class Filter(
    AbstractUDFMap,
    LogicalOperatorSupportsProjectionPassThrough,
    LogicalOperatorPreservesSchema,
):
    """Logical operator for filter."""

    predicate_expr: Optional[Expr] = None
    fn: Optional[UserDefinedFunction] = None
    input_dependencies: list[LogicalOperator] = field(repr=False, kw_only=True)
    fn_args: Optional[Iterable[Any]] = None
    fn_kwargs: Optional[Dict[str, Any]] = None
    fn_constructor_args: Optional[Iterable[Any]] = None
    fn_constructor_kwargs: Optional[Dict[str, Any]] = None
    compute: Optional[ComputeStrategy] = None
    ray_remote_args_fn: Optional[Callable[[], Dict[str, Any]]] = None
    ray_remote_args: Dict[str, Any] = field(default_factory=dict)
    can_modify_num_rows: bool = field(init=False, default=True)
    min_rows_per_bundled_input: Optional[int] = field(init=False, default=None)
    per_block_limit: Optional[int] = None
    processed_join_conjuncts: Tuple[Expr, ...] = ()

    def __post_init__(self):
        assert len(self.input_dependencies) == 1, len(self.input_dependencies)
        provided_params = sum([self.fn is not None, self.predicate_expr is not None])
        if provided_params != 1:
            raise ValueError(
                "Exactly one of 'fn', or 'predicate_expr' must be provided "
                f"(received fn={self.fn}, predicate_expr={self.predicate_expr})"
            )
        if self.compute is None:
            object.__setattr__(self, "compute", TaskPoolStrategy())
        object.__setattr__(
            self,
            "_name",
            self._get_operator_name(self.__class__.__name__, self.fn),
        )

    def is_expression_based(self) -> bool:
        return self.predicate_expr is not None

    def required_input_columns(
        self, required_output_columns: Optional[Set[str]]
    ) -> Optional[List[Optional[Set[str]]]]:
        if self.predicate_expr is None or required_output_columns is None:
            return None
        from ray.data._internal.planner.plan_expression.expression_visitors import (
            get_column_references,
        )

        predicate_columns = set(get_column_references(self.predicate_expr))
        return [required_output_columns | predicate_columns]

    def _get_operator_name(self, op_name: str, fn: UserDefinedFunction):
        if self.is_expression_based():
            # Get a concise inline string representation of the expression
            from ray.data._internal.planner.plan_expression.expression_visitors import (
                _InlineExprReprVisitor,
            )

            expr_str = _InlineExprReprVisitor().visit(self.predicate_expr)

            # Truncate only the final result if too long
            max_length = 60
            if len(expr_str) > max_length:
                expr_str = expr_str[: max_length - 3] + "..."

            return f"{op_name}({expr_str})"
        return super()._get_operator_name(op_name, fn)


@dataclass(frozen=True, repr=False, eq=False)
class Project(
    AbstractMap,
    LogicalOperatorSupportsPredicatePassThrough,
    LogicalOperatorSupportsProjectionPassThrough,
):
    """Logical operator for all Projection Operations."""

    exprs: list["Expr"]
    _common_sub_exprs: list["Expr"] = field(
        default_factory=list,
        repr=False,
        kw_only=True,
    )
    input_dependencies: list[LogicalOperator] = field(repr=False, kw_only=True)
    compute: Optional[ComputeStrategy] = None
    ray_remote_args: Dict[str, Any] = field(default_factory=dict)
    ray_remote_args_fn: Optional[Callable[[], Dict[str, Any]]] = None
    can_modify_num_rows: bool = field(init=False, default=False)
    min_rows_per_bundled_input: Optional[int] = field(init=False, default=None)
    batch_size: Optional[int] = field(init=False, default=None)
    batch_format: str = field(init=False, default="pyarrow")
    zero_copy_batch: bool = field(init=False, default=True)
    per_block_limit: Optional[int] = None

    def __post_init__(self):
        assert len(self.input_dependencies) == 1, len(self.input_dependencies)
        # Eagerly expand ``StarExpr`` when the input schema is known. By the time
        # optimizer rules see this op, the projection list contains only
        # explicit ``col()`` and computed expressions, no ``StarExpr``.
        # When the input schema is opaque (e.g., upstream UDF map), the
        # ``StarExpr`` is preserved and runtime ``eval_projection``
        # expands it on a per-block basis.
        import pyarrow as pa

        input_schema = self.input_dependencies[0].infer_schema()
        if isinstance(input_schema, pa.Schema):
            object.__setattr__(
                self, "exprs", expand_star_exprs(self.exprs, input_schema)
            )
        # Eagerly expand any expression that stands for several output
        # columns (``UnnestExpr`` today) into ordinary named expressions, via
        # ``Expr.expand_projection``. Unlike star expansion this runs even
        # without an input schema: an unnest wrapping a UDF resolves its
        # struct type from the UDF's declared ``return_dtype``. If an
        # expression cannot be expanded at plan time it raises here, so no
        # multi-column marker survives into optimizer rules or runtime
        # evaluation.
        object.__setattr__(
            self,
            "exprs",
            expand_projection_exprs(
                self.exprs,
                input_schema if isinstance(input_schema, pa.Schema) else None,
            ),
        )
        if self.compute is None:
            object.__setattr__(
                self,
                "compute",
                self._detect_and_get_compute_strategy(self.get_all_exprs()),
            )
        for expr in self.exprs:
            if expr.name is None and not isinstance(expr, StarExpr):
                raise TypeError(
                    "All Project expressions must be named (use .alias(name) or col(name)), "
                    "or be a star() expression."
                )

    def _detect_and_get_compute_strategy(self, exprs: list["Expr"]) -> ComputeStrategy:
        """Detect if expressions contain callable class UDFs and return appropriate compute strategy.

        If any expression contains a callable class UDF, returns ActorPoolStrategy.
        Otherwise returns TaskPoolStrategy.
        """
        from ray.data._internal.planner.plan_expression.expression_visitors import (
            _CallableClassUDFCollector,
        )

        # Check all expressions for callable class UDFs
        for expr in exprs:
            collector = _CallableClassUDFCollector()
            collector.visit(expr)
            if collector.get_callable_class_udfs():
                # Found at least one callable class UDF - use actor semantics
                from ray.data._internal.compute import ActorPoolStrategy

                return ActorPoolStrategy(min_size=1, max_size=None)

        # No callable class UDFs found - use task-based execution
        from ray.data._internal.compute import TaskPoolStrategy

        return TaskPoolStrategy()

    def has_star_expr(self) -> bool:
        return self.get_star_expr() is not None

    def is_idempotent(self) -> bool:
        """Return whether every output expression of this projection is idempotent."""
        return all(expr.is_idempotent() for expr in self.exprs)

    def get_star_expr(self) -> Optional[StarExpr]:
        """Check if this projection contains a star() expression."""
        for expr in self.exprs:
            if isinstance(expr, StarExpr):
                return expr

        return None

    def get_common_sub_exprs(self) -> list["Expr"]:
        return self._common_sub_exprs

    def get_all_exprs(self) -> list["Expr"]:
        """Both projection expressions and common expressions"""
        return [*self._common_sub_exprs, *self.exprs]

    def required_input_columns(
        self, required_output_columns: Optional[Set[str]]
    ) -> Optional[List[Optional[Set[str]]]]:
        if self.has_star_expr():
            return None
        from ray.data._internal.planner.plan_expression.expression_visitors import (
            get_column_references,
        )

        exprs = [
            expr
            for expr in self.exprs
            if required_output_columns is None or expr.name in required_output_columns
        ]
        common_sub_exprs = self.get_common_sub_exprs()
        temp_names = {expr.name for expr in common_sub_exprs}
        required: Set[str] = set()
        for expr in [*common_sub_exprs, *exprs]:
            required.update(get_column_references(expr))
        return [required - temp_names]

    def predicate_passthrough_behavior(self) -> PredicatePassThroughBehavior:
        return PredicatePassThroughBehavior.PASSTHROUGH_WITH_SUBSTITUTION

    def get_column_substitutions(self) -> Optional[Dict[str, str]]:
        """Returns the column renames from this projection.

        Maps source_column_name -> output_column_name. This is what we need
        to rebind predicates when pushing through.
        """
        # Reuse the existing logic from projection pushdown
        from ray.data._internal.logical.rules.projection_pushdown import (
            _extract_input_columns_renaming_mapping,
        )

        rename_map = _extract_input_columns_renaming_mapping(self.exprs)
        return rename_map if rename_map else None

    def preserves_columns(self, columns: Sequence[str]) -> bool:
        """Whether each of ``columns`` passes through unchanged, same name."""

        has_star = any(isinstance(e, StarExpr) for e in self.exprs)
        # The last expression for a name wins, as in eval_projection.
        final_exprs: Dict[str, "Expr"] = {}
        for e in self.exprs:
            if not isinstance(e, StarExpr):
                final_exprs[e.name] = e
        # star() doesn't pass along a column that another expression renames.
        rename_sources = {e.expr.name for e in self.exprs if is_rename_expr(e)}

        for column in columns:
            expr = final_exprs.get(column)
            if expr is None:
                # Only star() can pass it along.
                if not has_star or column in rename_sources:
                    return False
                continue
            # Must be the same column, maybe aliased to its own name.
            while isinstance(expr, AliasExpr):
                expr = expr.expr
            if not (isinstance(expr, ColumnExpr) and expr.name == column):
                return False
        return True

    def infer_schema(self) -> Optional["Schema"]:
        import pyarrow as pa

        assert len(self.input_dependencies) == 1, len(self.input_dependencies)
        input_schema = self.input_dependencies[0].infer_schema()
        # Only Arrow schemas are supported for static expression resolution.
        # (``PandasBlockSchema`` chains fall back to ``limit(1)`` execution.)
        if not isinstance(input_schema, pa.Schema):
            return None
        working_schema = input_schema
        for common_expr in self.get_common_sub_exprs():
            field = common_expr.to_field(working_schema)
            if field is None:
                return None
            working_schema = working_schema.append(field)
        fields = exprlist_to_fields(self.exprs, working_schema)
        if fields is None:
            return None
        if self.get_common_sub_exprs():
            temp_names = {expr.name for expr in self.get_common_sub_exprs()}
            fields = [field for field in fields if field.name not in temp_names]
        return pa.schema(fields)


def validate_explode_column(schema: "pa.Schema", column: str) -> int:
    """Return ``column``'s index in ``schema``, raising if it can't be exploded.

    The one check behind both the plan-time validation in ``Explode`` and the
    run-time validation in the block kernel, so the two raise the same errors.
    """
    import pyarrow as pa

    from ray.data.namespace_expressions.list_namespace import _is_list_like

    col_idx = schema.get_field_index(column)
    if col_idx == -1:
        raise ValueError(
            f"explode() column {column!r} not found in input columns {schema.names}."
        )
    column_type = schema.field(col_idx).type
    # A ``null``-typed column (every value null) is a column of null lists:
    # each row explodes to one null row.
    if not (_is_list_like(column_type) or pa.types.is_null(column_type)):
        raise ValueError(
            f"explode() requires a list-typed column (list, large_list, "
            f"fixed_size_list, list_view, or large_list_view), but column "
            f"{column!r} has type {column_type}."
        )
    return col_idx


@dataclass(frozen=True, repr=False, eq=False)
class Explode(AbstractMap):
    """Logical operator that expands each element of one or more list columns
    into its own row, replicating all other columns.

    Semantics: a null list produces one row with a null value; an empty list
    produces no rows. Exploding a ``list<list<T>>`` removes exactly one level
    of nesting. Several columns explode in lockstep: a row produces as many
    rows as its longest list, and shorter lists pad with nulls.

    ``Dataset.explode`` builds this directly; ``Dataset.with_columns`` lowers
    each ``ExplodeExpr`` into a ``Project`` (computing the list-typed
    expressions) followed by this operator.
    """

    columns: Tuple[str, ...]
    input_dependencies: list[LogicalOperator] = field(repr=False, kw_only=True)
    compute: Optional[ComputeStrategy] = None
    ray_remote_args: Dict[str, Any] = field(default_factory=dict)
    ray_remote_args_fn: Optional[Callable[[], Dict[str, Any]]] = None
    can_modify_num_rows: bool = field(init=False, default=True)
    min_rows_per_bundled_input: Optional[int] = field(init=False, default=None)
    # ``LimitPushdown`` stops at this row-count-changing operator and applies
    # the limit as a ``dataclasses.replace(op, per_block_limit=...)``, so the
    # field must be a real init field.
    per_block_limit: Optional[int] = None

    def __post_init__(self):
        import pyarrow as pa

        assert len(self.input_dependencies) == 1, len(self.input_dependencies)
        assert self.columns, "Explode requires at least one column"
        # Exploding a column twice would make the block kernel drop it from
        # the schema twice -- taking an unrelated column with it -- so reject
        # it here, where every construction path passes.
        duplicates = {c for c in self.columns if self.columns.count(c) > 1}
        if duplicates:
            raise ValueError(
                f"explode() got duplicate columns: {sorted(duplicates)}. "
                "Each column can only be exploded once."
            )
        if self.compute is None:
            object.__setattr__(self, "compute", TaskPoolStrategy())
        object.__setattr__(self, "columns", tuple(self.columns))
        object.__setattr__(self, "_name", f"Explode({', '.join(self.columns)})")

        # Validate eagerly when the input schema is known; otherwise the
        # block-level kernel raises the same errors at runtime.
        input_schema = self.input_dependencies[0].infer_schema()
        if isinstance(input_schema, pa.Schema):
            for column in self.columns:
                validate_explode_column(schema=input_schema, column=column)

    def infer_schema(self) -> Optional["Schema"]:
        import pyarrow as pa

        schema = self.input_dependencies[0].infer_schema()
        if not isinstance(schema, pa.Schema):
            return None
        for column in self.columns:
            column_type = schema.field(column).type
            if pa.types.is_null(column_type):
                # All-null lists explode to all-null rows: type is unchanged.
                continue
            exploded = (
                column_type.value_field.with_name(column)
                # A null list produces a null row even if elements are
                # non-nullable, and a zipped column pads short rows with
                # nulls.
                .with_nullable(True)
            )
            schema = schema.set(schema.get_field_index(column), exploded)
        return schema


@dataclass(frozen=True, repr=False, eq=False)
class FlatMap(AbstractUDFMap):
    """Logical operator for flat_map."""

    fn: UserDefinedFunction
    input_dependencies: list[LogicalOperator] = field(repr=False, kw_only=True)
    fn_args: Optional[Iterable[Any]] = None
    fn_kwargs: Optional[Dict[str, Any]] = None
    fn_constructor_args: Optional[Iterable[Any]] = None
    fn_constructor_kwargs: Optional[Dict[str, Any]] = None
    compute: Optional[ComputeStrategy] = None
    ray_remote_args_fn: Optional[Callable[[], Dict[str, Any]]] = None
    ray_remote_args: Dict[str, Any] = field(default_factory=dict)
    can_modify_num_rows: bool = field(init=False, default=True)
    min_rows_per_bundled_input: Optional[int] = field(init=False, default=None)
    per_block_limit: Optional[int] = None

    def __post_init__(self):
        assert len(self.input_dependencies) == 1, len(self.input_dependencies)
        if self.compute is None:
            object.__setattr__(self, "compute", TaskPoolStrategy())
        object.__setattr__(
            self,
            "_name",
            self._get_operator_name(self.__class__.__name__, self.fn),
        )


@dataclass(frozen=True, repr=False, eq=False)
class StreamingRepartition(
    AbstractMap,
    LogicalOperatorSupportsPredicatePassThrough,
    LogicalOperatorSupportsProjectionPassThrough,
    LogicalOperatorPreservesSchema,
):
    """Logical operator for streaming repartition operation.

    Args:
        input_dependencies: The operators preceding this operator in the plan DAG.
        target_num_rows_per_block: The target number of rows per block granularity for
            streaming repartition.
        strict: If True, guarantees that all output blocks, except for the last one,
            will have exactly target_num_rows_per_block rows. If False, uses best-effort
            bundling and may produce at most one block smaller than target_num_rows_per_block
            per input block without forcing exact sizes through block splitting.
            Defaults to False.
    """

    target_num_rows_per_block: int
    input_dependencies: list[LogicalOperator] = field(repr=False, kw_only=True)
    strict: bool = False
    can_modify_num_rows: bool = field(init=False, default=False)
    min_rows_per_bundled_input: Optional[int] = field(init=False, default=None)
    ray_remote_args: Dict[str, Any] = field(default_factory=dict)
    ray_remote_args_fn: Optional[Callable[[], Dict[str, Any]]] = None
    compute: Optional[ComputeStrategy] = None
    per_block_limit: Optional[int] = None

    def __post_init__(self):
        assert len(self.input_dependencies) == 1, len(self.input_dependencies)
        if self.target_num_rows_per_block <= 0:
            raise ValueError(
                "target_num_rows_per_block must be positive for streaming repartition, "
                f"got {self.target_num_rows_per_block}"
            )
        if self.compute is None:
            object.__setattr__(self, "compute", TaskPoolStrategy())
        object.__setattr__(
            self,
            "_name",
            f"StreamingRepartition[num_rows_per_block={self.target_num_rows_per_block},strict={self.strict}]",
        )

    def required_input_columns(
        self, required_output_columns: Optional[Set[str]]
    ) -> Optional[List[Optional[Set[str]]]]:
        return [required_output_columns]

    def predicate_passthrough_behavior(self) -> PredicatePassThroughBehavior:
        # StreamingRepartition only re-bundles rows into different block sizes.
        # It doesn't modify schema or filter rows, so filters can safely pass through.
        return PredicatePassThroughBehavior.PASSTHROUGH
