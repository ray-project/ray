from __future__ import annotations

import datetime
import decimal
import functools
import numbers
import uuid as builtin_uuid
from abc import ABC, abstractmethod
from collections import Counter
from dataclasses import dataclass, field
from enum import Enum
from typing import (
    TYPE_CHECKING,
    Any,
    Callable,
    Collection,
    Dict,
    Generic,
    List,
    Optional,
    Tuple,
    Type,
    TypeVar,
    Union,
)

import pyarrow
import pyarrow.compute as pc

from ray.data.block import BatchColumn
from ray.data.datatype import DataType
from ray.util.annotations import DeveloperAPI, PublicAPI

if TYPE_CHECKING:
    import pyarrow.compute

    from ray.data.namespace_expressions.arr_namespace import _ArrayNamespace
    from ray.data.namespace_expressions.dt_namespace import _DatetimeNamespace
    from ray.data.namespace_expressions.list_namespace import _ListNamespace
    from ray.data.namespace_expressions.map_namespace import _MapNamespace
    from ray.data.namespace_expressions.string_namespace import _StringNamespace
    from ray.data.namespace_expressions.struct_namespace import _StructNamespace

T = TypeVar("T")

UDFCallable = Callable[..., "UDFExpr"]
Decorated = Union[UDFCallable, Type[T]]

# Whether to reseed the random number generator after each Ray Dataset execution.
DEFAULT_RESEED_AFTER_EXECUTION = True


@DeveloperAPI(stability="alpha")
class Operation(str, Enum):
    """Enumeration of supported operations in expressions.

    This enum defines all the binary operations that can be performed
    between expressions, including arithmetic, comparison, and boolean operations.

    Attributes:
        ADD: Addition operation (+)
        SUB: Subtraction operation (-)
        MUL: Multiplication operation (*)
        DIV: Division operation (/)
        MOD: Modulo operation (%)
        FLOORDIV: Floor division operation (//)
        GT: Greater than comparison (>)
        LT: Less than comparison (<)
        GE: Greater than or equal comparison (>=)
        LE: Less than or equal comparison (<=)
        EQ: Equality comparison (==)
        NE: Not equal comparison (!=)
        AND: Logical AND operation (&)
        OR: Logical OR operation (|)
        NOT: Logical NOT operation (~)
        IS_NULL: Check if value is null
        IS_NOT_NULL: Check if value is not null
        IN: Check if value is in a list
        NOT_IN: Check if value is not in a list
    """

    ADD = "add"
    SUB = "sub"
    MUL = "mul"
    DIV = "div"
    MOD = "mod"
    FLOORDIV = "floordiv"
    GT = "gt"
    LT = "lt"
    GE = "ge"
    LE = "le"
    EQ = "eq"
    NE = "ne"
    AND = "and"
    OR = "or"
    NOT = "not"
    IS_NULL = "is_null"
    IS_NOT_NULL = "is_not_null"
    IN = "in"
    NOT_IN = "not_in"


class _ExprVisitor(ABC, Generic[T]):
    """Base visitor with generic dispatch for Ray Data expressions."""

    def visit(self, expr: "Expr") -> T:
        if isinstance(expr, ColumnExpr):
            return self.visit_column(expr)
        elif isinstance(expr, LiteralExpr):
            return self.visit_literal(expr)
        elif isinstance(expr, BinaryExpr):
            return self.visit_binary(expr)
        elif isinstance(expr, UnaryExpr):
            return self.visit_unary(expr)
        elif isinstance(expr, AliasExpr):
            return self.visit_alias(expr)
        elif isinstance(expr, UDFExpr):
            return self.visit_udf(expr)
        elif isinstance(expr, DownloadExpr):
            return self.visit_download(expr)
        elif isinstance(expr, StarExpr):
            return self.visit_star(expr)
        elif isinstance(expr, UnnestExpr):
            return self.visit_unnest(expr)
        elif isinstance(expr, ExplodeExpr):
            return self.visit_explode(expr)
        elif isinstance(expr, MonotonicallyIncreasingIdExpr):
            return self.visit_monotonically_increasing_id(expr)
        elif isinstance(expr, RandomExpr):
            return self.visit_random(expr)
        elif isinstance(expr, UUIDExpr):
            return self.visit_uuid(expr)
        else:
            raise TypeError(f"Unsupported expression type for conversion: {type(expr)}")

    @abstractmethod
    def visit_column(self, expr: "ColumnExpr") -> T:
        pass

    @abstractmethod
    def visit_literal(self, expr: "LiteralExpr") -> T:
        pass

    @abstractmethod
    def visit_binary(self, expr: "BinaryExpr") -> T:
        pass

    @abstractmethod
    def visit_unary(self, expr: "UnaryExpr") -> T:
        pass

    @abstractmethod
    def visit_alias(self, expr: "AliasExpr") -> T:
        pass

    @abstractmethod
    def visit_udf(self, expr: "UDFExpr") -> T:
        pass

    @abstractmethod
    def visit_star(self, expr: "StarExpr") -> T:
        pass

    def visit_unnest(self, expr: "UnnestExpr") -> T:
        """Handle an ``UnnestExpr``.

        Concrete, unlike the other ``visit_*`` methods: ``UnnestExpr`` is a
        plan-time marker that ``Project.__post_init__`` desugars away, so no
        visitor running during planning or evaluation can encounter one. Only
        the visitors reachable from user code before ``with_columns`` override
        this; the rest inherit an error that names the real constraint instead
        of the generic "unsupported expression type" from ``visit``.
        """
        raise TypeError(
            "unnest() expands to multiple columns, so it has no single value "
            "to evaluate. Pass it directly to `with_columns`; it cannot be "
            "composed into another expression."
        )

    def visit_explode(self, expr: "ExplodeExpr") -> T:
        """Handle an ``ExplodeExpr``.

        Concrete, like ``visit_unnest``: ``ExplodeExpr`` is a plan-time
        marker that ``Dataset.with_columns`` lowers into an ``Explode``
        logical operator, so no visitor running during planning or
        evaluation can encounter one. The error names the real constraint
        instead of the generic "unsupported expression type" from
        ``visit``.
        """
        raise TypeError(
            "explode() produces a different number of rows than its input, "
            "so it cannot be composed into another expression or used where "
            "a single row-preserving value is required (filters, sort keys, "
            "arithmetic). Use it as the top-level expression of "
            "with_column()/with_columns(), or call Dataset.explode()."
        )

    @abstractmethod
    def visit_download(self, expr: "DownloadExpr") -> T:
        pass

    @abstractmethod
    def visit_monotonically_increasing_id(
        self, expr: "MonotonicallyIncreasingIdExpr"
    ) -> T:
        pass

    @abstractmethod
    def visit_random(self, expr: "RandomExpr") -> T:
        pass

    @abstractmethod
    def visit_uuid(self, expr: "UUIDExpr") -> T:
        pass


# Operators whose PyArrow result depends on the operand types.
_ARITHMETIC_OPERATIONS = frozenset(
    {
        Operation.ADD,
        Operation.SUB,
        Operation.MUL,
        Operation.DIV,
        Operation.MOD,
        Operation.FLOORDIV,
    }
)

_ORDERING_OPERATIONS = frozenset(
    {
        Operation.GT,
        Operation.LT,
        Operation.GE,
        Operation.LE,
    }
)

_COMPARISON_OPERATIONS = _ORDERING_OPERATIONS | {Operation.EQ, Operation.NE}


def _typed_literal(value: Any) -> "pyarrow.compute.Expression":
    """``value`` as a PyArrow literal that keeps its own type.

    PyArrow narrows a plain literal to the column's type, so int8 ``x + 100``
    wraps to -56, while Ray's row filter computes it in int64.
    """
    scalar = pyarrow.scalar(value)
    # PyArrow narrows even an int64 literal; a cast to its own type is not a
    # literal, so it keeps that type.
    return pc.scalar(scalar).cast(scalar.type)


class _PyArrowExpressionVisitor(_ExprVisitor["pyarrow.compute.Expression"]):
    """Visitor that converts Ray Data expressions to PyArrow compute expressions.

    A PyArrow expression has no types until it is bound to a file, so its
    arithmetic can differ from Ray's row filter. With ``schema``, arithmetic is
    built from the operand types and computes what the row filter computes.
    """

    def __init__(self, schema: Optional["pyarrow.Schema"] = None):
        self._schema = schema

    def _visit_arithmetic(self, expr: "BinaryExpr") -> "pyarrow.compute.Expression":
        from ray.data._internal.planner.plan_expression.expression_evaluator import (
            _ARROW_EXPR_OPS_MAP,
        )

        left_type = expr.left.get_type(self._schema)
        right_type = expr.right.get_type(self._schema)
        if left_type is None or right_type is None:
            raise ValueError(
                f"Can't resolve the operand types of {expr} from the schema."
            )
        left, right = (
            _typed_literal(side.value)
            if isinstance(side, LiteralExpr)
            else self.visit(side)
            for side in (expr.left._unalias(), expr.right._unalias())
        )
        return _ARROW_EXPR_OPS_MAP[expr.op](left, right, types=(left_type, right_type))

    def _visit_compared(
        self, side: "Expr", other: "Expr"
    ) -> "pyarrow.compute.Expression":
        """Convert one side of a comparison with ``other``.

        A naive midnight ``datetime`` compared with a date column becomes that
        date. It compares the same, and only a literal of the column's type
        lets PyArrow skip Parquet row groups by their statistics.

        An integer compared with a decimal column becomes a ``Decimal``.
        PyArrow can't bind an int64 literal to a decimal column (it raises
        "Precision is not great enough"), while Ray's row filter compares them.
        """
        side, other = side._unalias(), other._unalias()
        if isinstance(side, LiteralExpr) and isinstance(other, ColumnExpr):
            value = side.value
            other_type = other.get_type(self._schema)
            if (
                isinstance(value, datetime.datetime)
                and value.tzinfo is None
                and value == datetime.datetime.combine(value.date(), datetime.time())
                and other_type is not None
                and pyarrow.types.is_date(other_type)
            ):
                return pc.scalar(value.date())
            if (
                isinstance(value, numbers.Integral)
                and not isinstance(value, bool)
                and other_type is not None
                and pyarrow.types.is_decimal(other_type)
            ):
                return pc.scalar(decimal.Decimal(int(value)))
        return self.visit(side)

    def visit_column(self, expr: "ColumnExpr") -> "pyarrow.compute.Expression":
        return pc.field(expr.name)

    def visit_literal(self, expr: "LiteralExpr") -> "pyarrow.compute.Expression":
        return pc.scalar(expr.value)

    def visit_binary(self, expr: "BinaryExpr") -> "pyarrow.compute.Expression":
        import pyarrow as pa

        if expr.op in (Operation.IN, Operation.NOT_IN):
            left = self.visit(expr.left)
            if isinstance(expr.right, LiteralExpr):
                right_value = expr.right.value
                right = (
                    pa.array(right_value)
                    if isinstance(right_value, list)
                    else pa.array([right_value])
                )
                left_type = (
                    expr.left.get_type(self._schema)
                    if self._schema is not None
                    else None
                )
                if (
                    left_type is not None
                    and pa.types.is_float32(left_type)
                    and pa.types.is_float64(right.type)
                ):
                    # On a block, ``pc.is_in`` casts the values to the column's
                    # type. Left float64, PyArrow's statistics check reads a float32
                    # minimum like 0.1 as just above 0.1 and skips its row group.
                    right = right.cast(left_type)
            else:
                raise ValueError(
                    f"is_in/not_in operations require the right operand to be a "
                    f"literal list, got {type(expr.right).__name__}."
                )
            result = pc.is_in(left, right)
            return pc.invert(result) if expr.op == Operation.NOT_IN else result

        if self._schema is not None and expr.op in _ARITHMETIC_OPERATIONS:
            return self._visit_arithmetic(expr)

        if self._schema is not None and expr.op in _COMPARISON_OPERATIONS:
            left = self._visit_compared(expr.left, other=expr.right)
            right = self._visit_compared(expr.right, other=expr.left)
        else:
            left = self.visit(expr.left)
            right = self.visit(expr.right)
        from ray.data._internal.planner.plan_expression.expression_evaluator import (
            _ARROW_EXPR_OPS_MAP,
        )

        if expr.op in _ARROW_EXPR_OPS_MAP:
            return _ARROW_EXPR_OPS_MAP[expr.op](left, right)
        raise ValueError(f"Unsupported binary operation for PyArrow: {expr.op}")

    def visit_unary(self, expr: "UnaryExpr") -> "pyarrow.compute.Expression":
        operand = self.visit(expr.operand)
        from ray.data._internal.planner.plan_expression.expression_evaluator import (
            _ARROW_EXPR_OPS_MAP,
        )

        if expr.op in _ARROW_EXPR_OPS_MAP:
            return _ARROW_EXPR_OPS_MAP[expr.op](operand)
        raise ValueError(f"Unsupported unary operation for PyArrow: {expr.op}")

    def visit_alias(self, expr: "AliasExpr") -> "pyarrow.compute.Expression":
        return self.visit(expr.expr)

    def visit_udf(self, expr: "UDFExpr") -> "pyarrow.compute.Expression":
        if isinstance(expr, PyArrowComputeUDFExpr):
            args = [self.visit(a) for a in expr.args]
            positional = expr.pc_positional
            if self._schema is not None and expr.pc_positional_operands:
                # PyArrow would narrow these literals to the column's type too.
                positional = [_typed_literal(value) for value in positional]
            return expr.pc_func(*args, *positional, **expr.pc_kwargs)
        raise TypeError("UDF expressions cannot be converted to PyArrow expressions")

    def visit_download(self, expr: "DownloadExpr") -> "pyarrow.compute.Expression":
        raise TypeError(
            "Download expressions cannot be converted to PyArrow expressions"
        )

    def visit_star(self, expr: "StarExpr") -> "pyarrow.compute.Expression":
        raise TypeError("Star expressions cannot be converted to PyArrow expressions")

    def visit_monotonically_increasing_id(
        self, expr: "MonotonicallyIncreasingIdExpr"
    ) -> "pyarrow.compute.Expression":
        raise TypeError(
            "Monotonically Increasing ID expressions cannot be converted to PyArrow expressions"
        )

    def visit_random(self, expr: "RandomExpr") -> "pyarrow.compute.Expression":
        raise TypeError("Random expressions cannot be converted to PyArrow expressions")

    def visit_uuid(self, expr: "UUIDExpr") -> "pyarrow.compute.Expression":
        raise TypeError("UUID expressions cannot be converted to PyArrow expressions")


class _PyArrowConvertibilityVisitor(_ExprVisitor[bool]):
    """Visitor that reports whether an expression can be lowered to PyArrow.

    This mirrors the node/operation support of :class:`_PyArrowExpressionVisitor`
    but only inspects the expression structure, it never builds PyArrow objects.
    With ``schema``, arithmetic must also resolve to a type against it.
    """

    def __init__(self, schema: Optional["pyarrow.Schema"] = None):
        self._schema = schema

    def visit_column(self, expr: "ColumnExpr") -> bool:
        return True

    def visit_literal(self, expr: "LiteralExpr") -> bool:
        return True

    def visit_alias(self, expr: "AliasExpr") -> bool:
        return self.visit(expr.expr)

    def visit_binary(self, expr: "BinaryExpr") -> bool:
        # ``is_in``/``not_in`` are convertible only when the right operand is a
        # literal (the converter reads ``expr.right.value`` directly).
        if expr.op in (Operation.IN, Operation.NOT_IN):
            return isinstance(expr.right, LiteralExpr) and self.visit(expr.left)

        from ray.data._internal.planner.plan_expression.expression_evaluator import (
            _ARROW_EXPR_OPS_MAP,
        )

        if not (
            expr.op in _ARROW_EXPR_OPS_MAP
            and self.visit(expr.left)
            and self.visit(expr.right)
        ):
            return False
        if self._schema is not None and expr.op in _ARITHMETIC_OPERATIONS:
            return expr.get_type(self._schema) is not None
        return True

    def visit_unary(self, expr: "UnaryExpr") -> bool:
        from ray.data._internal.planner.plan_expression.expression_evaluator import (
            _ARROW_EXPR_OPS_MAP,
        )

        return expr.op in _ARROW_EXPR_OPS_MAP and self.visit(expr.operand)

    def visit_udf(self, expr: "UDFExpr") -> bool:
        # Only PyArrow compute UDFs have a PyArrow equivalent. Generic Python
        # UDFs do not.
        return isinstance(expr, PyArrowComputeUDFExpr) and all(
            self.visit(a) for a in expr.args
        )

    def visit_download(self, expr: "DownloadExpr") -> bool:
        return False

    def visit_star(self, expr: "StarExpr") -> bool:
        return False

    def visit_unnest(self, expr: "UnnestExpr") -> bool:
        return False

    def visit_explode(self, expr: "ExplodeExpr") -> bool:
        return False

    def visit_monotonically_increasing_id(
        self, expr: "MonotonicallyIncreasingIdExpr"
    ) -> bool:
        return False

    def visit_random(self, expr: "RandomExpr") -> bool:
        return False

    def visit_uuid(self, expr: "UUIDExpr") -> bool:
        return False


def _eval_kernel_type(
    op: "Operation", operand_types: List["pyarrow.DataType"]
) -> Optional["pyarrow.DataType"]:
    """Run the PyArrow kernel for ``op`` on empty arrays of the given types
    and return the result type.

    This delegates type promotion to the same kernels that runtime
    evaluation uses (``_ARROW_EXPR_OPS_MAP``), so plan-time type
    predictions match runtime by construction. Returns ``None`` if the
    operation isn't supported or the kernel rejects the combination.
    """
    # Deferred import to avoid a circular dependency with the planner module.
    from ray.data._internal.planner.plan_expression.expression_evaluator import (
        _ARROW_EXPR_OPS_MAP,
    )

    op_fn = _ARROW_EXPR_OPS_MAP.get(op)
    assert op_fn is not None, f"Operation not supported: {op}"

    try:
        empty_arrays = [pyarrow.array([], type=t) for t in operand_types]
        result = op_fn(*empty_arrays)
    except Exception:
        return None

    return result.type


@DeveloperAPI(stability="alpha")
@dataclass(frozen=True)
class Expr(ABC):
    """Base class for all expression nodes.

    This is the abstract base class that all expression types inherit from.
    It provides operator overloads for building complex expressions using
    standard Python operators.

    Expressions form a tree structure where each node represents an operation
    or value. The tree can be evaluated against data batches to compute results.

    Example:
        >>> from ray.data.expressions import col, lit
        >>> # Create an expression tree: (col("x") + 5) * col("y")
        >>> expr = (col("x") + lit(5)) * col("y")
        >>> # This creates a BinaryExpr with operation=MUL
        >>> # left=BinaryExpr(op=ADD, left=ColumnExpr("x"), right=LiteralExpr(5))
        >>> # right=ColumnExpr("y")

    Note:
        This class should not be instantiated directly. Use the concrete
        subclasses like ColumnExpr, LiteralExpr, etc.
    """

    data_type: DataType

    @property
    def name(self) -> str | None:
        """Get the name associated with this expression.

        Returns:
            The name for expressions that have one (ColumnExpr, AliasExpr),
            None otherwise.
        """
        return None

    @abstractmethod
    def structurally_equals(self, other: Any) -> bool:
        """Compare two expression ASTs for structural equality."""
        raise NotImplementedError

    def to_pyarrow(
        self, schema: Optional["pyarrow.Schema"] = None
    ) -> "pyarrow.compute.Expression":
        """Convert this Ray Data expression to a PyArrow compute expression.

        Args:
            schema: Schema of the data the expression will run on. With it,
                arithmetic computes the same values as Ray Data does on a
                block, and a date column compared with a midnight
                ``datetime`` gets a date literal, which Parquet statistics can
                skip row groups by. An int compared with a decimal column
                becomes a ``Decimal``, and float64 ``is_in`` values against a
                float32 column become float32, so both compare as Ray Data
                does on a block. Without it, PyArrow's own rules apply:
                integer ``/`` truncates and a number takes the column's width.

        Returns:
            A PyArrow compute expression equivalent to this Ray Data expression.

        Raises:
            ValueError: If the expression contains operations not supported by PyArrow.
            TypeError: If the expression type cannot be converted to PyArrow.
        """
        return _PyArrowExpressionVisitor(schema=schema).visit(self)

    def _is_pyarrow_convertible(
        self, schema: Optional["pyarrow.Schema"] = None
    ) -> bool:
        """Return whether this expression can be lowered to PyArrow.

        Used by predicate pushdown to decide whether a filter can be pushed into
        a datasource (which evaluates the predicate via PyArrow). UDFs and other
        Python only expressions are not convertible and must stay as a
        ``Filter`` operator that is evaluated in Python.

        Unlike :meth:`to_pyarrow`, this inspects the expression structure only.
        It does not build any PyArrow objects (see
        :class:`_PyArrowConvertibilityVisitor`).

        Args:
            schema: If given, arithmetic must also resolve to a type against
                it, as ``to_pyarrow(schema)`` requires.

        Returns:
            Whether this expression can be lowered to a PyArrow compute
            expression.
        """
        return _PyArrowConvertibilityVisitor(schema=schema).visit(self)

    def _is_null_rejecting(self, null_columns: Collection[str]) -> bool:
        """Prove that replacing the given columns with nulls cannot yield True.

        This is a sufficient, conservative proof, not expression evaluation.
        Unknown operations return False. In particular, null rejection alone
        doesn't prove that moving a predicate between backends preserves its
        evaluation semantics.

        Args:
            null_columns: Column names to treat as null simultaneously.

        Returns:
            Whether the predicate is guaranteed not to pass these rows.
        """
        from ray.data._internal.planner.plan_expression.expression_visitors import (
            _NullRejection,
            _NullRejectionVisitor,
        )

        return (
            _NullRejectionVisitor(null_columns).visit(self)
            is not _NullRejection.UNKNOWN
        )

    @functools.cached_property
    def _idempotent(self) -> bool:
        """Memoized idempotency result (see :meth:`is_idempotent`).

        ``cached_property`` stores the value in the instance ``__dict__`` on first
        access; this is safe because expressions are immutable. The visitor recurses
        through child ``is_idempotent()`` calls, so this cache is filled bottom-up and
        querying every node of a tree is linear overall.
        """
        from ray.data._internal.planner.plan_expression.expression_visitors import (
            _IDEMPOTENCY_VISITOR,
        )

        return _IDEMPOTENCY_VISITOR.visit(self)

    def is_idempotent(self) -> bool:
        """Return whether this expression is safe to duplicate, reorder, or move.

        Returns ``False`` for non-idempotent expressions (``random``, ``uuid``,
        ``monotonically_increasing_id``, and any composite containing them).
        Optimizer rules consult this before any rewrite that would change an
        expression's evaluation count, row set, or position.

        Returns:
            Whether the expression tree contains no non-idempotent nodes.
        """
        return self._idempotent

    def __repr__(self) -> str:
        """Return a tree-structured string representation of the expression.

        Returns:
            A multi-line string showing the expression tree structure using
            box-drawing characters for visual clarity.

        Example:
            >>> from ray.data.expressions import col, lit
            >>> expr = (col("x") + lit(5)) * col("y")
            >>> print(expr)
            MUL
                ├── left: ADD
                │   ├── left: COL('x')
                │   └── right: LIT(5)
                └── right: COL('y')
        """
        from ray.data._internal.planner.plan_expression.expression_visitors import (
            _TreeReprVisitor,
        )

        return _TreeReprVisitor().visit(self)

    def _bin(self, other: Any, op: Operation) -> "Expr":
        """Create a binary expression with the given operation.

        Args:
            other: The right operand expression or literal value
            op: The operation to perform

        Returns:
            A new BinaryExpr representing the operation

        Note:
            If other is not an Expr, it will be automatically converted to a LiteralExpr.
        """
        if not isinstance(other, Expr):
            other = LiteralExpr(other)
        return BinaryExpr(op, self, other)

    #
    # Arithmetic ops
    #

    def __add__(self, other: Any) -> "Expr":
        """Addition operator (+)."""
        return self._bin(other, Operation.ADD)

    def __radd__(self, other: Any) -> "Expr":
        """Reverse addition operator (for literal + expr)."""
        return LiteralExpr(other)._bin(self, Operation.ADD)

    def __sub__(self, other: Any) -> "Expr":
        """Subtraction operator (-)."""
        return self._bin(other, Operation.SUB)

    def __rsub__(self, other: Any) -> "Expr":
        """Reverse subtraction operator (for literal - expr)."""
        return LiteralExpr(other)._bin(self, Operation.SUB)

    def __mul__(self, other: Any) -> "Expr":
        """Multiplication operator (*)."""
        return self._bin(other, Operation.MUL)

    def __rmul__(self, other: Any) -> "Expr":
        """Reverse multiplication operator (for literal * expr)."""
        return LiteralExpr(other)._bin(self, Operation.MUL)

    def __mod__(self, other: Any):
        """Modulation operator (%)."""
        return self._bin(other, Operation.MOD)

    def __rmod__(self, other: Any):
        """Modulation operator (%)."""
        return LiteralExpr(other)._bin(self, Operation.MOD)

    def __truediv__(self, other: Any) -> "Expr":
        """Division operator (/)."""
        return self._bin(other, Operation.DIV)

    def __rtruediv__(self, other: Any) -> "Expr":
        """Reverse division operator (for literal / expr)."""
        return LiteralExpr(other)._bin(self, Operation.DIV)

    def __floordiv__(self, other: Any) -> "Expr":
        """Floor division operator (//)."""
        return self._bin(other, Operation.FLOORDIV)

    def __rfloordiv__(self, other: Any) -> "Expr":
        """Reverse floor division operator (for literal // expr)."""
        return LiteralExpr(other)._bin(self, Operation.FLOORDIV)

    # comparison
    def __gt__(self, other: Any) -> "Expr":
        """Greater than operator (>)."""
        return self._bin(other, Operation.GT)

    def __lt__(self, other: Any) -> "Expr":
        """Less than operator (<)."""
        return self._bin(other, Operation.LT)

    def __ge__(self, other: Any) -> "Expr":
        """Greater than or equal operator (>=)."""
        return self._bin(other, Operation.GE)

    def __le__(self, other: Any) -> "Expr":
        """Less than or equal operator (<=)."""
        return self._bin(other, Operation.LE)

    def __eq__(self, other: Any) -> "Expr":
        """Equality operator (==)."""
        return self._bin(other, Operation.EQ)

    def __ne__(self, other: Any) -> "Expr":
        """Not equal operator (!=)."""
        return self._bin(other, Operation.NE)

    # boolean
    def __and__(self, other: Any) -> "Expr":
        """Logical AND operator (&)."""
        return self._bin(other, Operation.AND)

    def __or__(self, other: Any) -> "Expr":
        """Logical OR operator (|)."""
        return self._bin(other, Operation.OR)

    def __invert__(self) -> "Expr":
        """Logical NOT operator (~)."""
        return UnaryExpr(Operation.NOT, self)

    # predicate methods
    def is_null(self) -> "Expr":
        """Check if the expression value is null."""
        return UnaryExpr(Operation.IS_NULL, self)

    def is_not_null(self) -> "Expr":
        """Check if the expression value is not null."""
        return UnaryExpr(Operation.IS_NOT_NULL, self)

    def is_in(self, values: Union[List[Any], "Expr"]) -> "Expr":
        """Check if the expression value is in a list of values."""
        if not isinstance(values, Expr):
            values = LiteralExpr(values)
        return self._bin(values, Operation.IN)

    def not_in(self, values: Union[List[Any], "Expr"]) -> "Expr":
        """Check if the expression value is not in a list of values."""
        if not isinstance(values, Expr):
            values = LiteralExpr(values)
        return self._bin(values, Operation.NOT_IN)

    def alias(self, name: str) -> "Expr":
        """Rename the expression.

        This method allows you to assign a new name to an expression result.
        This is particularly useful when you want to specify the output column name
        directly within the expression rather than as a separate parameter.

        Args:
            name: The new name for the expression

        Returns:
            An AliasExpr that wraps this expression with the specified name

        Example:
            >>> from ray.data.expressions import col, lit
            >>> # Create an expression with a new aliased name
            >>> expr = (col("price") * col("quantity")).alias("total")
            >>> # Can be used with Dataset operations that support named expressions
        """
        return AliasExpr(
            data_type=self.data_type, expr=self, _name=name, _is_rename=False
        )

    def explode(self) -> "ExplodeExpr":
        """Expand each element of this list-typed expression into its own row.

        Equivalent to :func:`explode`. See it for full semantics.

        Returns:
            An ExplodeExpr suitable for use as the top-level expression of
            :meth:`Dataset.with_column <ray.data.Dataset.with_column>` or an
            entry of :meth:`Dataset.with_columns
            <ray.data.Dataset.with_columns>`.

        Example:
            >>> import ray
            >>> from ray.data.expressions import col
            >>> ds = ray.data.from_items([{"items": [1, 2]}, {"items": [3]}])
            >>> ds.with_column("item", col("items").explode()).count()
            3
        """
        return explode(self)

    # rounding helpers
    def ceil(self) -> "UDFExpr":
        """Round values up to the nearest integer."""
        return _create_pyarrow_compute_udf(pc.ceil)(self)

    def floor(self) -> "UDFExpr":
        """Round values down to the nearest integer."""
        return _create_pyarrow_compute_udf(pc.floor)(self)

    def round(self) -> "UDFExpr":
        """Round values to the nearest integer using PyArrow semantics."""
        return _create_pyarrow_compute_udf(pc.round)(self)

    def trunc(self) -> "UDFExpr":
        """Truncate fractional values toward zero."""
        return _create_pyarrow_compute_udf(pc.trunc)(self)

    # logarithmic helpers
    def ln(self) -> "UDFExpr":
        """Compute the natural logarithm of the expression."""
        return _create_pyarrow_compute_udf(pc.ln, return_dtype=DataType.float64())(self)

    def log10(self) -> "UDFExpr":
        """Compute the base-10 logarithm of the expression."""
        return _create_pyarrow_compute_udf(pc.log10, return_dtype=DataType.float64())(
            self
        )

    def log2(self) -> "UDFExpr":
        """Compute the base-2 logarithm of the expression."""
        return _create_pyarrow_compute_udf(pc.log2, return_dtype=DataType.float64())(
            self
        )

    def exp(self) -> "UDFExpr":
        """Compute the natural exponential of the expression."""
        return _create_pyarrow_compute_udf(pc.exp, return_dtype=DataType.float64())(
            self
        )

    # trigonometric helpers
    def sin(self) -> "UDFExpr":
        """Compute the sine of the expression (in radians)."""
        return _create_pyarrow_compute_udf(pc.sin, return_dtype=DataType.float64())(
            self
        )

    def cos(self) -> "UDFExpr":
        """Compute the cosine of the expression (in radians)."""
        return _create_pyarrow_compute_udf(pc.cos, return_dtype=DataType.float64())(
            self
        )

    def tan(self) -> "UDFExpr":
        """Compute the tangent of the expression (in radians)."""
        return _create_pyarrow_compute_udf(pc.tan, return_dtype=DataType.float64())(
            self
        )

    def asin(self) -> "UDFExpr":
        """Compute the arcsine (inverse sine) of the expression, returning radians."""
        return _create_pyarrow_compute_udf(pc.asin, return_dtype=DataType.float64())(
            self
        )

    def acos(self) -> "UDFExpr":
        """Compute the arccosine (inverse cosine) of the expression, returning radians."""
        return _create_pyarrow_compute_udf(pc.acos, return_dtype=DataType.float64())(
            self
        )

    def atan(self) -> "UDFExpr":
        """Compute the arctangent (inverse tangent) of the expression, returning radians."""
        return _create_pyarrow_compute_udf(pc.atan, return_dtype=DataType.float64())(
            self
        )

    # arithmetic helpers
    def negate(self) -> "UDFExpr":
        """Compute the negation of the expression.

        Returns:
            A UDFExpr that computes the negation (multiplies values by -1).

        Example:
            >>> from ray.data.expressions import col
            >>> import ray
            >>> ds = ray.data.from_items([{"x": 5}, {"x": -3}])
            >>> ds = ds.with_column("neg_x", col("x").negate())
            >>> # Result: neg_x = [-5, 3]
        """
        return _create_pyarrow_compute_udf(pc.negate_checked)(self)

    def sign(self) -> "UDFExpr":
        """Compute the sign of the expression.

        Returns:
            A UDFExpr that returns -1 for negative values, 0 for zero, and 1 for positive values.

        Example:
            >>> from ray.data.expressions import col
            >>> import ray
            >>> ds = ray.data.from_items([{"x": 5}, {"x": -3}, {"x": 0}])
            >>> ds = ds.with_column("sign_x", col("x").sign())
            >>> # Result: sign_x = [1, -1, 0]
        """
        return _create_pyarrow_compute_udf(pc.sign)(self)

    def power(self, exponent: Any) -> "UDFExpr":
        """Raise the expression to the given power.

        Args:
            exponent: The exponent to raise the expression to.

        Returns:
            A UDFExpr that computes the power operation.

        Example:
            >>> from ray.data.expressions import col, lit
            >>> import ray
            >>> ds = ray.data.from_items([{"x": 2}, {"x": 3}])
            >>> ds = ds.with_column("x_squared", col("x").power(2))
            >>> # Result: x_squared = [4, 9]
            >>> ds = ds.with_column("x_cubed", col("x").power(3))
            >>> # Result: x_cubed = [8, 27]
        """
        return _create_pyarrow_compute_udf(pc.power, positional_operands=True)(
            self, exponent
        )

    def abs(self) -> "UDFExpr":
        """Compute the absolute value of the expression.

        Returns:
            A UDFExpr that computes the absolute value.

        Example:
            >>> from ray.data.expressions import col
            >>> import ray
            >>> ds = ray.data.from_items([{"x": 5}, {"x": -3}])
            >>> ds = ds.with_column("abs_x", col("x").abs())
            >>> # Result: abs_x = [5, 3]
        """
        return _create_pyarrow_compute_udf(pc.abs_checked)(self)

    # NULL Handling
    def is_nan(self) -> "UDFExpr":
        return _create_pyarrow_compute_udf(pc.is_nan, return_dtype=DataType.bool())(
            self
        )

    def is_finite(self) -> "UDFExpr":
        return _create_pyarrow_compute_udf(pc.is_finite, return_dtype=DataType.bool())(
            self
        )

    def is_inf(self) -> "UDFExpr":
        return _create_pyarrow_compute_udf(pc.is_inf, return_dtype=DataType.bool())(
            self
        )

    def cast(self, target_type: DataType, *, safe: bool = True) -> "UDFExpr":
        """Cast the expression to a specified type.

        This method allows you to convert the expression result to a different
        data type using PyArrow's cast function. By default, it uses safe casting
        which raises errors on overflow or invalid conversions.

        Args:
            target_type: The Ray Data :class:`~ray.data.datatype.DataType` to cast to,
                for example ``DataType.int64()``, ``DataType.float64()``,
                or ``DataType.string()``.
            safe: If True (default), raise errors on overflow or invalid conversions.
                If False, allow unsafe conversions (which may result in data loss).

        Returns:
            A UDFExpr that casts the expression to the target type.

        Example:
            >>> from ray.data.expressions import col
            >>> from ray.data.datatype import DataType
            >>> import ray
            >>>
            >>> ds = ray.data.range(10)
            >>> # Cast float result to int64
            >>> ds = ds.with_column("part", (col("id") % 2).cast(DataType.int64()))
            >>> # Cast to float64
            >>> ds = ds.with_column("id_float", col("id").cast(DataType.float64()))
            >>> # Cast to string
            >>> ds = ds.with_column("id_str", col("id").cast(DataType.string()))
        """

        # Only Ray Data's DataType is supported to keep the API surface small.
        if not isinstance(target_type, DataType):
            raise TypeError(
                f"target_type must be a ray.data.datatype.DataType, got: "
                f"{type(target_type).__name__}. "
                "Use the DataType factories (e.g., DataType.int64(), DataType.string())."
            )

        # Python-type-backed DataTypes (e.g., DataType(int)) require values to infer
        # the Arrow type, which isn't available in the expression context. Provide
        # a clear error instead of a confusing failure later.
        if target_type.is_python_type():
            raise TypeError(
                "Python-type-backed DataType (e.g., DataType(int), DataType(str)) "
                "requires values to infer the Arrow type, which is not available in "
                "the cast() context. Please use an Arrow-backed DataType instead, "
                "such as DataType.int64(), DataType.float64(), or DataType.string()."
            )

        # Convert the target DataType to its Arrow representation.
        pa_target_type = target_type.to_arrow_dtype()

        # The expression result uses the provided DataType as its logical type.
        ray_target_dtype = target_type

        # Create UDF that performs the cast
        @pyarrow_udf(return_dtype=ray_target_dtype)
        def cast_udf(arr: pyarrow.Array) -> pyarrow.Array:
            return pc.cast(arr, pa_target_type, safe=safe)

        return cast_udf(self)

    @property
    def arr(self) -> "_ArrayNamespace":
        """Access array operations for this expression."""
        from ray.data.namespace_expressions.arr_namespace import _ArrayNamespace

        return _ArrayNamespace(self)

    @property
    def list(self) -> "_ListNamespace":
        """Access list operations for this expression.

        Returns:
            A _ListNamespace that provides list-specific operations for both
            PyArrow ``List`` and ``FixedSizeList`` columns.

        Example:
            >>> from ray.data.expressions import col
            >>> import ray
            >>> ds = ray.data.from_items([
            ...     {"items": [1, 2, 3]},
            ...     {"items": [4, 5]}
            ... ])
            >>> ds = ds.with_column("num_items", col("items").list.len())
            >>> ds = ds.with_column("first_item", col("items").list[0])
            >>> ds = ds.with_column("slice", col("items").list[1:3])
        """
        from ray.data.namespace_expressions.list_namespace import _ListNamespace

        return _ListNamespace(self)

    @property
    def str(self) -> "_StringNamespace":
        """Access string operations for this expression.

        Returns:
            A _StringNamespace that provides string-specific operations.

        Example:
            >>> from ray.data.expressions import col
            >>> import ray
            >>> ds = ray.data.from_items([
            ...     {"name": "Alice"},
            ...     {"name": "Bob"}
            ... ])
            >>> ds = ds.with_column("upper_name", col("name").str.upper())
            >>> ds = ds.with_column("name_len", col("name").str.len())
            >>> ds = ds.with_column("starts_a", col("name").str.starts_with("A"))
        """
        from ray.data.namespace_expressions.string_namespace import _StringNamespace

        return _StringNamespace(self)

    @property
    def struct(self) -> "_StructNamespace":
        """Access struct operations for this expression.

        Returns:
            A _StructNamespace that provides struct-specific operations.

        Example:
            >>> from ray.data.expressions import col
            >>> import ray
            >>> import pyarrow as pa
            >>> ds = ray.data.from_arrow(pa.table({
            ...     "user": pa.array([
            ...         {"name": "Alice", "age": 30}
            ...     ], type=pa.struct([
            ...         pa.field("name", pa.string()),
            ...         pa.field("age", pa.int32())
            ...     ]))
            ... }))
            >>> ds = ds.with_column("age", col("user").struct["age"])  # by name
            >>> ds = ds.with_column("name", col("user").struct.field_by_index(0))  # by index
            >>> ds = ds.with_column("name2", col("user").struct[0])  # bracket by index
        """
        from ray.data.namespace_expressions.struct_namespace import _StructNamespace

        return _StructNamespace(self)

    @property
    def map(self) -> "_MapNamespace":
        """Access map/dict operations for this expression."""
        from ray.data.namespace_expressions.map_namespace import _MapNamespace

        return _MapNamespace(self)

    @property
    def dt(self) -> "_DatetimeNamespace":
        """Access datetime operations for this expression."""
        from ray.data.namespace_expressions.dt_namespace import _DatetimeNamespace

        return _DatetimeNamespace(self)

    def _unalias(self) -> "Expr":
        return self

    def get_type(self, input_schema: "pyarrow.Schema") -> Optional["pyarrow.DataType"]:
        """Resolve the output PyArrow data type given the input schema.

        The default implementation converts ``self.data_type`` (the
        construction-time hint) to a PyArrow type. That's the right
        answer for self-contained expressions (``LiteralExpr``,
        ``UDFExpr``, ``DownloadExpr``, ``MonotonicallyIncreasingIdExpr``,
        ``RandomExpr``, ``UUIDExpr``).

        Schema-dependent expressions (``ColumnExpr``, ``BinaryExpr``,
        ``UnaryExpr``, ``AliasExpr``, ``StarExpr``) override this to
        resolve against ``input_schema``.

        Returns ``None`` if the type cannot be statically determined
        (for example, a UDF without a declared ``return_dtype`` or a
        column not found in ``input_schema``). Callers fall back to
        runtime inference (``Dataset.schema()`` falling back to a
        ``limit(1)`` execution).
        """
        try:
            return self.data_type.to_arrow_dtype()
        except Exception:
            return None

    def nullable(self, input_schema: "pyarrow.Schema") -> bool:
        """Whether the output of this expression may contain nulls.

        The default is the conservative ``True``; subclasses that produce
        a non-nullable output (e.g., ``is_null``, ``RandomExpr``) override.
        """
        return True

    def to_field(self, input_schema: "pyarrow.Schema") -> Optional["pyarrow.Field"]:
        """Return the output PyArrow ``Field`` given the input schema.

        Defaults to ``pa.field(self.name, self.get_type(input_schema),
        nullable=self.nullable(input_schema))``. Returns ``None`` when
        either the type can't be resolved or the expression has no name
        (the latter is invalid for projection list entries; ``Project``
        enforces this in ``__post_init__``).
        """
        data_type = self.get_type(input_schema)
        if data_type is None:
            return None
        name = self.name
        if name is None:
            return None
        return pyarrow.field(name, data_type, nullable=self.nullable(input_schema))

    def expand_projection(
        self, input_schema: Optional["pyarrow.Schema"]
    ) -> List["Expr"]:
        """Return the projection-list entries this expression stands for.

        Almost every expression denotes exactly one output column and so
        returns ``[self]``. An expression that denotes *several* columns —
        ``UnnestExpr`` today, a regex column selector tomorrow — overrides
        this to expand itself into ordinary named expressions.

        ``Project.__post_init__`` applies this once, when the plan is built,
        so optimizer rules and the evaluation engine only ever see
        single-column expressions. ``input_schema`` is the schema of the
        operator's input, or ``None`` when it is not known at plan time
        (e.g. downstream of an opaque ``map_batches``); an implementation
        that cannot expand without it should raise rather than defer to
        runtime.
        """
        return [self]


@DeveloperAPI(stability="alpha")
@dataclass(frozen=True, eq=False, repr=False)
class ColumnExpr(Expr):
    """Expression that references a column by name.

    This expression type represents a reference to an existing column
    in the dataset. When evaluated, it returns the values from the
    specified column.

    Args:
        name: The name of the column to reference

    Example:
        >>> from ray.data.expressions import col
        >>> # Reference the "age" column
        >>> age_expr = col("age") # Creates ColumnExpr(name="age")
    """

    _name: str
    data_type: DataType = field(default_factory=lambda: DataType(object), init=False)

    @property
    def name(self) -> str:
        """Get the column name."""
        return self._name

    def _rename(self, name: str):
        return AliasExpr(self.data_type, self, name, _is_rename=True)

    def structurally_equals(self, other: Any) -> bool:
        return isinstance(other, ColumnExpr) and self.name == other.name

    def get_type(self, input_schema: "pyarrow.Schema") -> Optional["pyarrow.DataType"]:
        try:
            return input_schema.field(self._name).type
        except (KeyError, ValueError):
            return None

    def nullable(self, input_schema: "pyarrow.Schema") -> bool:
        try:
            return input_schema.field(self._name).nullable
        except (KeyError, ValueError):
            return True

    def to_field(self, input_schema: "pyarrow.Schema") -> Optional["pyarrow.Field"]:
        # Preserve the input field verbatim (including metadata).
        try:
            return input_schema.field(self._name)
        except (KeyError, ValueError):
            return None


@DeveloperAPI(stability="alpha")
@dataclass(frozen=True, eq=False, repr=False)
class LiteralExpr(Expr):
    """Expression that represents a constant scalar value.

    This expression type represents a literal value that will be broadcast
    to all rows when evaluated. The value can be any Python object.

    Args:
        value: The constant value to represent

    Example:
        >>> from ray.data.expressions import lit
        >>> import numpy as np
        >>> # Create a literal value
        >>> five = lit(5) # Creates LiteralExpr(value=5)
        >>> name = lit("John") # Creates LiteralExpr(value="John")
        >>> numpy_val = lit(np.int32(42)) # Creates LiteralExpr with numpy type
    """

    value: Any
    data_type: DataType = field(init=False)

    def __post_init__(self):
        # Infer the type from the value using DataType.infer_dtype
        inferred_dtype = DataType.infer_dtype(self.value)

        # Use object.__setattr__ since the dataclass is frozen
        object.__setattr__(self, "data_type", inferred_dtype)

    def structurally_equals(self, other: Any) -> bool:
        return (
            isinstance(other, LiteralExpr)
            and self.value == other.value
            and type(self.value) is type(other.value)
        )

    # ``get_type`` is inherited from ``Expr``: ``data_type`` is inferred
    # from ``value`` in ``__post_init__``.
    def nullable(self, input_schema: "pyarrow.Schema") -> bool:
        return self.value is None


@DeveloperAPI(stability="alpha")
@dataclass(frozen=True, eq=False, repr=False)
class BinaryExpr(Expr):
    """Expression that represents a binary operation between two expressions.

    This expression type represents an operation with two operands (left and right).
    The operation is specified by the `op` field, which must be one of the
    supported operations from the Operation enum.

    Args:
        op: The operation to perform (from Operation enum)
        left: The left operand expression
        right: The right operand expression

    Example:
        >>> from ray.data.expressions import col, lit, Operation
        >>> # Manually create a binary expression (usually done via operators)
        >>> expr = BinaryExpr(Operation.ADD, col("x"), lit(5))
        >>> # This is equivalent to: col("x") + lit(5)
    """

    op: Operation
    left: Expr
    right: Expr

    data_type: DataType = field(default_factory=lambda: DataType(object), init=False)

    def structurally_equals(self, other: Any) -> bool:
        return (
            isinstance(other, BinaryExpr)
            and self.op is other.op
            and self.left.structurally_equals(other.left)
            and self.right.structurally_equals(other.right)
        )

    def get_type(self, input_schema: "pyarrow.Schema") -> Optional["pyarrow.DataType"]:
        # IN/NOT_IN take a list literal on the right and always return bool;
        # don't try to type-check the list against the kernel.
        if self.op in (Operation.IN, Operation.NOT_IN):
            return pyarrow.bool_()

        left_type = self.left.get_type(input_schema)
        right_type = self.right.get_type(input_schema)
        if left_type is None or right_type is None:
            return None

        return _eval_kernel_type(self.op, [left_type, right_type])

    def nullable(self, input_schema: "pyarrow.Schema") -> bool:
        return self.left.nullable(input_schema) or self.right.nullable(input_schema)


@DeveloperAPI(stability="alpha")
@dataclass(frozen=True, eq=False, repr=False)
class UnaryExpr(Expr):
    """Expression that represents a unary operation on a single expression.

    This expression type represents an operation with one operand.
    Common unary operations include logical NOT, IS NULL, IS NOT NULL, etc.

    Args:
        op: The operation to perform (from Operation enum)
        operand: The operand expression

    Example:
        >>> from ray.data.expressions import col
        >>> # Check if a column is null
        >>> expr = col("age").is_null()  # Creates UnaryExpr(IS_NULL, col("age"))
        >>> # Logical not
        >>> expr = ~(col("active"))  # Creates UnaryExpr(NOT, col("active"))
    """

    op: Operation
    operand: Expr

    # Default to bool return dtype for unary operations like is_null() and NOT.
    # This enables chaining operations such as col("x").is_not_null().alias("valid"),
    # where downstream expressions (like AliasExpr) need the data type.
    data_type: DataType = field(default_factory=lambda: DataType.bool(), init=False)

    def structurally_equals(self, other: Any) -> bool:
        return (
            isinstance(other, UnaryExpr)
            and self.op is other.op
            and self.operand.structurally_equals(other.operand)
        )

    def get_type(self, input_schema: "pyarrow.Schema") -> Optional["pyarrow.DataType"]:
        # IS_NULL / IS_NOT_NULL always return bool regardless of operand type.
        if self.op in (Operation.IS_NULL, Operation.IS_NOT_NULL):
            return pyarrow.bool_()

        operand_type = self.operand.get_type(input_schema)
        if operand_type is None:
            return None

        return _eval_kernel_type(self.op, [operand_type])

    def nullable(self, input_schema: "pyarrow.Schema") -> bool:
        if self.op in (Operation.IS_NULL, Operation.IS_NOT_NULL):
            return False
        return self.operand.nullable(input_schema)


@dataclass(frozen=True)
class _CallableClassSpec:
    """Specification for a callable class UDF.

    This dataclass captures the class type and constructor arguments needed
    to instantiate a callable class UDF on an actor. It consolidates the
    callable class metadata that was previously spread across multiple fields.

    Attributes:
        cls: The original callable class type
        args: Positional arguments for the constructor
        kwargs: Keyword arguments for the constructor
        _cached_key: Pre-computed key that survives serialization
    """

    cls: type
    args: Tuple[Any, ...] = ()
    kwargs: Dict[str, Any] = field(default_factory=dict)
    _cached_key: Optional[Tuple] = field(default=None, compare=False, repr=False)

    def __post_init__(self):
        """Pre-compute and cache the key at construction time.

        This ensures the same key survives serialization, since the cached
        key tuple (containing the already-computed repr strings) gets pickled
        and unpickled as-is.
        """
        if self._cached_key is None:
            class_id = f"{self.cls.__module__}.{self.cls.__qualname__}"
            try:
                key = (
                    class_id,
                    self.args,
                    tuple(sorted(self.kwargs.items())),
                )
                # Verify the key is actually hashable (args may contain lists)
                hash(key)
            except TypeError:
                # Fallback for unhashable args/kwargs - use repr for comparison
                key = (class_id, repr(self.args), repr(self.kwargs))
            # Use object.__setattr__ since dataclass is frozen
            object.__setattr__(self, "_cached_key", key)

    def make_key(self) -> Tuple:
        """Return the pre-computed hashable key for UDF instance lookup.

        The key uniquely identifies a UDF by its class and constructor arguments.
        This ensures that the same class with different constructor args
        (e.g., Multiplier(2) vs Multiplier(3)) are treated as distinct UDFs.

        Returns:
            A hashable tuple that uniquely identifies this UDF configuration.
        """
        return self._cached_key


class _CallableClassUDF:
    """A wrapper that makes callable class UDFs appear as regular functions.

    This class wraps callable class UDFs for use in expressions. It provides
    an `init()` method that should be called at actor startup via `init_fn`
    to instantiate the underlying class before any blocks are processed.

    Key responsibilities:
    1. Store the callable class and constructor arguments
    2. Provide init() for actor startup initialization
    3. Handle async bridging for coroutine/async generator UDFs
    4. Reuse the same instance across all calls (actor semantics)

    Example:
        >>> @udf(return_dtype=DataType.int32())
        ... class AddOffset:
        ...     def __init__(self, offset=1):
        ...         self.offset = offset
        ...     def __call__(self, x):
        ...         return pc.add(x, self.offset)
        >>>
        >>> add_five = AddOffset(5)  # Creates _CallableClassUDF internally
        >>> expr = add_five(col("value"))  # Creates UDFExpr with fn=_CallableClassUDF
    """

    def __init__(
        self,
        cls: type,
        ctor_args: Tuple[Any, ...],
        ctor_kwargs: Dict[str, Any],
        return_dtype: DataType,
    ):
        """Initialize the _CallableClassUDF wrapper.

        Args:
            cls: The original callable class
            ctor_args: Constructor positional arguments
            ctor_kwargs: Constructor keyword arguments
            return_dtype: The return data type for schema inference
        """
        self._cls = cls
        self._ctor_args = ctor_args
        self._ctor_kwargs = ctor_kwargs
        self._return_dtype = return_dtype
        # Instance created by init() at actor startup
        self._instance = None
        # Cache the spec to avoid creating new instances on each access
        self._callable_class_spec = _CallableClassSpec(
            cls=cls,
            args=ctor_args,
            kwargs=ctor_kwargs,
        )

    @property
    def __name__(self) -> str:
        """Return the original class name for error messages."""
        return self._cls.__name__

    @property
    def callable_class_spec(self) -> _CallableClassSpec:
        """Return the callable class spec for this UDF.

        Used for deduplication when the same UDF appears multiple times
        in an expression tree.
        """
        return self._callable_class_spec

    def init(self) -> None:
        """Initialize the UDF instance. Called at actor startup via init_fn.

        This ensures the callable class is instantiated before any blocks
        are processed, matching the behavior of map_batches callable classes.
        """
        if self._instance is None:
            self._instance = self._cls(*self._ctor_args, **self._ctor_kwargs)

    def __call__(self, *args: Any, **kwargs: Any) -> Any:
        """Call the UDF instance.

        Args:
            *args: Evaluated expression arguments (PyArrow arrays, etc.)
            **kwargs: Evaluated expression keyword arguments

        Returns:
            The result of calling the UDF instance

        Raises:
            RuntimeError: If init() was not called before __call__
        """
        if self._instance is None:
            raise RuntimeError(
                f"_CallableClassUDF '{self._cls.__name__}' was not initialized. "
                f"init() must be called before __call__. This typically happens "
                f"via init_fn at actor startup."
            )

        from ray.data.util.expression_utils import _call_udf_instance_with_async_bridge

        # Call instance directly, handling async if needed
        return _call_udf_instance_with_async_bridge(self._instance, *args, **kwargs)


@DeveloperAPI(stability="alpha")
@dataclass(frozen=True, eq=False, repr=False)
class UDFExpr(Expr):
    """Expression that represents a user-defined function call.

    This expression type wraps a UDF with schema inference capabilities,
    allowing UDFs to be used seamlessly within the expression system.

    UDFs operate on batches of data, where each column argument is passed
    as a PyArrow Array containing multiple values from that column across the batch.

    Args:
        fn: The user-defined function to call. For callable classes, this is an
            _CallableClassUDF instance that handles lazy instantiation internally.
        args: List of argument expressions (positional arguments)
        kwargs: Dictionary of keyword argument expressions

    Example:
        >>> from ray.data.expressions import col, udf
        >>> import pyarrow as pa
        >>> import pyarrow.compute as pc
        >>> from ray.data.datatype import DataType
        >>>
        >>> @udf(return_dtype=DataType.int32())
        ... def add_one(x: pa.Array) -> pa.Array:
        ...     return pc.add(x, 1)
        >>>
        >>> # Use in expressions
        >>> expr = add_one(col("value"))

        >>> # Callable class example
        >>> @udf(return_dtype=DataType.int32())
        ... class AddOffset:
        ...     def __init__(self, offset=1):
        ...         self.offset = offset
        ...     def __call__(self, x: pa.Array) -> pa.Array:
        ...         return pc.add(x, self.offset)
        >>>
        >>> # Use callable class
        >>> add_five = AddOffset(5)
        >>> expr = add_five(col("value"))
    """

    fn: Callable[..., BatchColumn]  # Can be regular function OR _CallableClassUDF
    args: List[Expr]
    kwargs: Dict[str, Expr]

    @property
    def callable_class_spec(self) -> Optional[_CallableClassSpec]:
        """Return callable_class_spec if fn is an _CallableClassUDF, else None.

        This property maintains backward compatibility with code that checks
        for callable_class_spec.
        """
        if isinstance(self.fn, _CallableClassUDF):
            return self.fn.callable_class_spec
        return None

    def structurally_equals(self, other: Any) -> bool:
        if not isinstance(other, UDFExpr):
            return False

        # For callable class UDFs (_CallableClassUDF), compare the callable_class_spec.
        # For regular function UDFs, compare fn directly.
        if isinstance(self.fn, _CallableClassUDF):
            if not isinstance(other.fn, _CallableClassUDF):
                return False
            if self.fn.callable_class_spec != other.fn.callable_class_spec:
                return False
        else:
            if self.fn != other.fn:
                return False

        return (
            len(self.args) == len(other.args)
            and all(a.structurally_equals(b) for a, b in zip(self.args, other.args))
            and self.kwargs.keys() == other.kwargs.keys()
            and all(
                self.kwargs[k].structurally_equals(other.kwargs[k])
                for k in self.kwargs.keys()
            )
        )


@DeveloperAPI(stability="alpha")
@dataclass(frozen=True, eq=False, repr=False)
class PyArrowComputeUDFExpr(UDFExpr):
    """A UDFExpr backed by a PyArrow compute function.

    Unlike generic UDFExprs, these can be converted to native
    ``pyarrow.compute.Expression`` objects, enabling predicate pushdown
    into file-based datasources (Parquet, CSV, etc.).
    """

    pc_func: Callable[..., pyarrow.Array] = field(default=None)  # type: ignore[assignment]
    pc_positional: Tuple[Any, ...] = field(default=())
    pc_kwargs: Dict[str, Any] = field(default_factory=dict)
    # Whether ``pc_positional`` holds operands, like ``power``'s exponent,
    # rather than options, so the pushed filter types them.
    pc_positional_operands: bool = False

    def structurally_equals(self, other: Any) -> bool:
        if not isinstance(other, PyArrowComputeUDFExpr):
            return False

        return (
            self.pc_func is other.pc_func
            and self.pc_positional == other.pc_positional
            and self.pc_kwargs == other.pc_kwargs
            and self.pc_positional_operands == other.pc_positional_operands
            and len(self.args) == len(other.args)
            and all(a.structurally_equals(b) for a, b in zip(self.args, other.args))
            and self.kwargs.keys() == other.kwargs.keys()
            and all(
                self.kwargs[k].structurally_equals(other.kwargs[k])
                for k in self.kwargs.keys()
            )
        )


def _create_udf_callable(
    fn: Callable[..., BatchColumn],
    return_dtype: DataType,
) -> Callable[..., UDFExpr]:
    """Create a callable that generates UDFExpr when called with expressions.

    Args:
        fn: The user-defined function to wrap. Can be a regular function
            or an _CallableClassUDF instance (for callable classes).
        return_dtype: The return data type of the UDF

    Returns:
        A callable that creates UDFExpr instances when called with expressions
    """

    def udf_callable(*args, **kwargs) -> UDFExpr:
        # Convert arguments to expressions if they aren't already
        expr_args = []
        for arg in args:
            if isinstance(arg, Expr):
                expr_args.append(arg)
            else:
                expr_args.append(LiteralExpr(arg))

        expr_kwargs = {}
        for k, v in kwargs.items():
            if isinstance(v, Expr):
                expr_kwargs[k] = v
            else:
                expr_kwargs[k] = LiteralExpr(v)

        return UDFExpr(
            fn=fn,
            args=expr_args,
            kwargs=expr_kwargs,
            data_type=return_dtype,
        )

    # Preserve original function metadata
    functools.update_wrapper(udf_callable, fn)

    # Store the original function for access if needed
    udf_callable._original_fn = fn

    return udf_callable


@PublicAPI(stability="alpha")
def udf(return_dtype: DataType) -> Callable[..., UDFExpr]:
    """Decorator to convert a UDF into an expression-compatible function.

    This decorator allows UDFs to be used seamlessly within the expression system,
    enabling schema inference and integration with other expressions.

    IMPORTANT: UDFs operate on batches of data, not individual rows. When your UDF
    is called, each column argument will be passed as a PyArrow Array containing
    multiple values from that column across the batch. Under the hood, when working
    with multiple columns, they get translated to PyArrow arrays (one array per column).

    Args:
        return_dtype: The data type of the return value of the UDF

    Returns:
        A callable that creates UDFExpr instances when called with expressions

    Example:
        >>> from ray.data.expressions import col, udf
        >>> import pyarrow as pa
        >>> import pyarrow.compute as pc
        >>> import ray
        >>>
        >>> # UDF that operates on a batch of values (PyArrow Array)
        >>> @udf(return_dtype=DataType.int32())
        ... def add_one(x: pa.Array) -> pa.Array:
        ...     return pc.add(x, 1)  # Vectorized operation on the entire Array
        >>>
        >>> # UDF that combines multiple columns (each as a PyArrow Array)
        >>> @udf(return_dtype=DataType.string())
        ... def format_name(first: pa.Array, last: pa.Array) -> pa.Array:
        ...     return pc.binary_join_element_wise(first, last, " ")  # Vectorized string concatenation
        >>>
        >>> # Callable class UDF
        >>> @udf(return_dtype=DataType.int32())
        ... class AddOffset:
        ...     def __init__(self, offset=1):
        ...         self.offset = offset
        ...     def __call__(self, x: pa.Array) -> pa.Array:
        ...         return pc.add(x, self.offset)
        >>>
        >>> # Use in dataset operations
        >>> ds = ray.data.from_items([
        ...     {"value": 5, "first": "John", "last": "Doe"},
        ...     {"value": 10, "first": "Jane", "last": "Smith"}
        ... ])
        >>>
        >>> # Single column transformation (operates on batches)
        >>> ds_incremented = ds.with_column("value_plus_one", add_one(col("value")))
        >>>
        >>> # Multi-column transformation (each column becomes a PyArrow Array)
        >>> ds_formatted = ds.with_column("full_name", format_name(col("first"), col("last")))
        >>>
        >>> # Callable class usage
        >>> add_five = AddOffset(5)
        >>> ds_with_offset = ds.with_column("value_plus_five", add_five(col("value")))
        >>>
        >>> # Can also be used in complex expressions
        >>> ds_complex = ds.with_column("doubled_plus_one", add_one(col("value")) * 2)
    """

    def decorator(
        func_or_class: Union[Callable[..., BatchColumn], Type[T]],
    ) -> Decorated:
        # Check if this is a callable class (has __call__ method defined)
        if isinstance(func_or_class, type) and issubclass(func_or_class, Callable):
            # Wrapper that delays instantiation and returns expressions instead of executing.
            # Without this, MyClass(args) would instantiate on the driver and
            # instance(col(...)) would try to execute rather than building an expression.
            class ExpressionAwareCallableClass:
                """Intercepts callable class instantiation to delay until actor execution.

                Allows natural syntax like:
                    add_five = AddOffset(5)
                    ds.with_column("result", add_five(col("x")))

                When instantiated, creates an _CallableClassUDF that is completely
                self-contained - it handles lazy instantiation and async bridging
                internally. From the planner's perspective, this is just a regular
                callable function.
                """

                def __init__(self, *args, **kwargs):
                    # Create an _CallableClassUDF that is self-contained.
                    # It lazily instantiates the class on first call (on the worker)
                    # and handles async bridging internally.
                    self._expr_udf = _CallableClassUDF(
                        cls=func_or_class,
                        ctor_args=args,
                        ctor_kwargs=kwargs,
                        return_dtype=return_dtype,
                    )

                def __call__(self, *call_args, **call_kwargs):
                    # Create UDFExpr with fn=_CallableClassUDF
                    # The _CallableClassUDF is self-contained - no external setup needed
                    return _create_udf_callable(
                        self._expr_udf,
                        return_dtype,
                    )(*call_args, **call_kwargs)

            # Preserve the original class name and module for better error messages
            ExpressionAwareCallableClass.__name__ = func_or_class.__name__
            ExpressionAwareCallableClass.__qualname__ = func_or_class.__qualname__
            ExpressionAwareCallableClass.__module__ = func_or_class.__module__

            return ExpressionAwareCallableClass
        else:
            # Regular function
            return _create_udf_callable(func_or_class, return_dtype)

    return decorator


def _create_pyarrow_wrapper(
    fn: Callable[..., BatchColumn],
) -> Callable[..., BatchColumn]:
    """Wrap a PyArrow compute function to auto-convert inputs to PyArrow format.

    This wrapper ensures that pandas Series and numpy arrays are converted to
    PyArrow Arrays before being passed to the function, enabling PyArrow compute
    functions to work seamlessly with any block format.

    Args:
        fn: The PyArrow compute function to wrap

    Returns:
        A wrapped function that handles format conversion
    """

    @functools.wraps(fn)
    def arrow_wrapper(*args, **kwargs):
        import numpy as np
        import pandas as pd
        import pyarrow as pa

        def to_arrow(val):
            """Convert a value to PyArrow Array if needed."""
            if isinstance(val, (pa.Array, pa.ChunkedArray)):
                return val, False
            elif isinstance(val, pd.Series):
                return pa.Array.from_pandas(val), True
            elif isinstance(val, np.ndarray):
                return pa.array(val), False
            else:
                return val, False

        # Convert inputs to PyArrow and track pandas flags
        args_results = [to_arrow(arg) for arg in args]
        kwargs_results = {k: to_arrow(v) for k, v in kwargs.items()}
        converted_args = [v[0] for v in args_results]
        converted_kwargs = {k: v[0] for k, v in kwargs_results.items()}
        input_was_pandas = any(v[1] for v in args_results) or any(
            v[1] for v in kwargs_results.values()
        )
        # Call function with converted inputs
        result = fn(*converted_args, **converted_kwargs)

        # Convert result back to pandas if input was pandas
        if input_was_pandas and isinstance(result, (pa.Array, pa.ChunkedArray)):
            result = result.to_pandas()

        return result

    return arrow_wrapper


@PublicAPI(stability="alpha")
def pyarrow_udf(return_dtype: DataType) -> Callable[..., UDFExpr]:
    """Decorator for PyArrow compute functions with automatic format conversion.

    This decorator wraps arbitrary PyArrow logic to automatically convert pandas
    Series and numpy arrays to PyArrow Arrays, ensuring the function works seamlessly
    regardless of the underlying block format (pandas, arrow, or items).

    The resulting UDFExpr is opaque to the optimizer -- it cannot be converted to a
    native ``pyarrow.compute.Expression`` and therefore will not participate in
    predicate pushdown. Use this for operations that involve custom logic or that
    cannot be expressed as a single ``pc.*`` call (e.g., strip with optional
    characters, cast, list slicing).

    For operations that are a direct 1:1 wrapper around a single ``pc.*`` function,
    use ``_create_pyarrow_compute_udf`` instead, which produces a
    :class:`PyArrowComputeUDFExpr` that retains the compute function identity
    and enables predicate pushdown.

    Args:
        return_dtype: The data type of the return value

    Returns:
        A callable that creates UDFExpr instances with automatic conversion
    """

    def decorator(func: Callable[..., BatchColumn]) -> Callable[..., UDFExpr]:
        # Wrap the function with PyArrow conversion logic
        wrapped_fn = _create_pyarrow_wrapper(func)
        # Create UDFExpr callable using the wrapped function
        return _create_udf_callable(wrapped_fn, return_dtype)

    return decorator


def _create_pyarrow_compute_udf(
    pc_func: Callable[..., pyarrow.Array],
    return_dtype: DataType | None = None,
    positional_operands: bool = False,
) -> Callable[..., "PyArrowComputeUDFExpr"]:
    """Create an expression UDF that is a direct 1:1 wrapper around a ``pc.*`` function.

    Unlike :func:`pyarrow_udf`, the returned :class:`PyArrowComputeUDFExpr` records
    the original ``pc_func``, positional args, and kwargs.  This allows the optimizer
    to convert the node into a native ``pyarrow.compute.Expression`` for predicate
    pushdown into file-based datasources (Parquet, CSV, etc.).

    Use this for operations like ``starts_with``, ``match_regex``, ``ceil``, ``abs``,
    etc., where the semantics map exactly to a single PyArrow compute call.
    Set ``positional_operands`` when the positional values are operands, like
    ``power``'s exponent, rather than options.
    """

    def wrapper(
        expr: "Expr", *positional: Any, **kwargs: Any
    ) -> "PyArrowComputeUDFExpr":
        @pyarrow_udf(return_dtype=return_dtype or expr.data_type)
        def udf(arr: pyarrow.Array) -> pyarrow.Array:
            return pc_func(arr, *positional, **kwargs)

        udf_expr = udf(expr)
        return PyArrowComputeUDFExpr(
            fn=udf_expr.fn,
            args=udf_expr.args,
            kwargs=udf_expr.kwargs,
            data_type=udf_expr.data_type,
            pc_func=pc_func,
            pc_positional=positional,
            pc_kwargs=kwargs,
            pc_positional_operands=positional_operands,
        )

    return wrapper


@DeveloperAPI(stability="alpha")
@dataclass(frozen=True, eq=False, repr=False)
class DownloadExpr(Expr):
    """Expression that represents a download operation."""

    uri_column_name: str
    filesystem: "pyarrow.fs.FileSystem" = None
    data_type: DataType = field(default_factory=lambda: DataType.binary(), init=False)

    def structurally_equals(self, other: Any) -> bool:
        return (
            isinstance(other, DownloadExpr)
            and self.uri_column_name == other.uri_column_name
        )

    # ``get_type`` is inherited from ``Expr``: ``data_type`` is fixed to binary.


@DeveloperAPI(stability="alpha")
@dataclass(frozen=True, eq=False, repr=False)
class AliasExpr(Expr):
    """Expression that represents an alias for an expression."""

    expr: Expr
    _name: str
    _is_rename: bool

    @property
    def name(self) -> str:
        """Get the alias name."""
        return self._name

    def alias(self, name: str) -> "Expr":
        # Always unalias before creating new one
        return AliasExpr(
            self.expr.data_type, self.expr, _name=name, _is_rename=self._is_rename
        )

    def _unalias(self) -> "Expr":
        return self.expr

    def structurally_equals(self, other: Any) -> bool:
        return (
            isinstance(other, AliasExpr)
            and self.expr.structurally_equals(other.expr)
            and self.name == other.name
            and self._is_rename == other._is_rename
        )

    def get_type(self, input_schema: "pyarrow.Schema") -> Optional["pyarrow.DataType"]:
        return self.expr.get_type(input_schema)

    def nullable(self, input_schema: "pyarrow.Schema") -> bool:
        return self.expr.nullable(input_schema)

    def to_field(self, input_schema: "pyarrow.Schema") -> Optional["pyarrow.Field"]:
        inner: Optional["pyarrow.Field"] = self.expr.to_field(input_schema)
        if inner is None:
            # Fall back to deriving from get_type if the wrapped expression
            # doesn't have a name (e.g., AliasExpr wrapping BinaryExpr).
            data_type = self.expr.get_type(input_schema)
            if data_type is None:
                return None
            return pyarrow.field(
                self._name, data_type, nullable=self.expr.nullable(input_schema)
            )
        # Preserve the wrapped field's type/nullability/metadata, swap the name.
        return inner.with_name(self._name)


@DeveloperAPI(stability="alpha")
def is_rename_expr(expr: Expr) -> bool:
    """Return True iff ``expr`` is a column rename of the form
    ``col(src)._rename(dst)``.

    Renames are ``AliasExpr`` with ``_is_rename=True`` wrapping a
    ``ColumnExpr``. ``rename_columns`` produces them, and ``Project``
    star-expansion treats them specially: the renamed field substitutes
    for its source column in place rather than appending at the end.
    """
    return (
        isinstance(expr, AliasExpr)
        and expr._is_rename
        and isinstance(expr.expr, ColumnExpr)
    )


@DeveloperAPI(stability="alpha")
@dataclass(frozen=True, eq=False, repr=False)
class StarExpr(Expr):
    """Expression that represents all columns from the input.

    This is a special expression used in projections to indicate that
    all existing columns should be preserved at this position in the output.
    It's typically used internally by operations like with_column() and
    rename_columns() to maintain existing columns.

    Example:
        When with_column("new_col", expr) is called, it creates:
        Project(exprs=[star(), expr.alias("new_col")])

        This means: keep all existing columns, then add/overwrite "new_col"
    """

    # TODO: Add UnresolvedExpr. Both StarExpr and UnresolvedExpr won't have a defined data_type.
    data_type: DataType = field(default_factory=lambda: DataType(object), init=False)

    def structurally_equals(self, other: Any) -> bool:
        return isinstance(other, StarExpr)

    def to_field(self, input_schema: "pyarrow.Schema") -> Optional["pyarrow.Field"]:
        # ``StarExpr`` represents many columns, not one. ``exprlist_to_fields``
        # expands it inline rather than calling ``to_field`` on it.
        return None

    def expand_projection(
        self, input_schema: Optional["pyarrow.Schema"]
    ) -> List["Expr"]:
        # Deliberately not on this hook. Unlike an unnest, expanding a star
        # rewrites *sibling* entries: a rename ``AliasExpr`` elsewhere in the
        # projection list is substituted at its source column's position and
        # its trailing copy dropped. A per-expression method cannot reach its
        # siblings, so ``expand_star_exprs`` rewrites the whole list instead,
        # and runs before this hook.
        return [self]


@DeveloperAPI(stability="alpha")
@dataclass(frozen=True, eq=False, repr=False)
class UnnestExpr(Expr):
    """Expression that expands a struct-typed expression into one output
    column per struct field.

    This is a plan-time marker, analogous to ``StarExpr``: it never survives
    into the optimizer or the evaluation engine. ``Project.__post_init__``
    eagerly desugars it (via ``expand_projection``) into one
    ``expr.struct.field_by_index(i).alias(field_name)`` projection entry per
    struct field, so downstream code only ever sees ordinary named
    expressions. The struct field names and order come from the expression's
    resolved PyArrow struct type; ``CommonSubExprElimination`` then
    deduplicates the shared inner subtree so it is evaluated once per block.

    Because desugaring needs the struct type at plan time, the wrapped
    expression must either carry a declared struct ``return_dtype`` (UDFs) or
    reference a struct column resolvable from the input schema. Otherwise
    ``Project`` construction raises.

    See :func:`unnest` for the public constructor.
    """

    #: The wrapped expression; must resolve to a PyArrow struct type.
    expr: Expr

    # Like ``StarExpr``, an unnest has no single output type.
    data_type: DataType = field(default_factory=lambda: DataType(object), init=False)

    def structurally_equals(self, other: Any) -> bool:
        return isinstance(other, UnnestExpr) and self.expr.structurally_equals(
            other.expr
        )

    def alias(self, name: str) -> "Expr":
        raise TypeError(
            "unnest() cannot be aliased: it produces one output column per "
            "struct field, named after the fields themselves. Pass it "
            "positionally to with_columns(), e.g. "
            "ds.with_columns(unnest(expr))."
        )

    def to_field(self, input_schema: "pyarrow.Schema") -> Optional["pyarrow.Field"]:
        # ``UnnestExpr`` represents many columns, not one. It is desugared by
        # ``expand_projection`` before any schema resolution happens.
        return None

    def expand_projection(
        self, input_schema: Optional["pyarrow.Schema"]
    ) -> List["Expr"]:
        """Desugar into one aliased struct-field access per struct field.

        ``unnest(expr)`` where ``expr`` resolves to
        ``struct<f0: t0, f1: t1, ...>`` expands to::

            expr.struct.field_by_index(0).alias("f0"),
            expr.struct.field_by_index(1).alias("f1"),
            ...

        Fields are accessed by index (never by name) so the expansion is
        unambiguous even for structs with duplicate field names — though such
        structs are rejected below, since both fields would target the same
        output column and one would silently win. The N entries share the
        single inner ``Expr`` subtree, so ``CommonSubExprElimination`` hoists
        it into a temp column evaluated once per block.

        The struct type is resolved via ``Expr.get_type``: self-typed
        expressions (a UDF with a declared ``return_dtype``) resolve without a
        schema; schema-dependent expressions (``col("s")``) need
        ``input_schema``. If the type cannot be resolved when the plan is
        built — e.g. ``unnest(col("s"))`` downstream of an opaque
        ``map_batches`` — this raises rather than deferring to runtime.
        """
        try:
            resolved_type = self.expr.get_type(input_schema)
        except AttributeError:
            # Schema-dependent inner expression, but ``input_schema`` is None.
            resolved_type = None
        if resolved_type is None:
            raise ValueError(
                "unnest() requires the struct type of the wrapped expression "
                "to be known when the plan is built, but it could not be "
                "resolved. Either wrap an expression with a declared struct "
                "return_dtype (e.g. @udf(return_dtype=DataType.struct(...))), "
                "or ensure the input dataset's schema is known (upstream "
                "map/map_batches calls make it unavailable)."
            )
        if not pyarrow.types.is_struct(resolved_type):
            raise TypeError(
                f"unnest() requires a struct-typed expression, but the "
                f"wrapped expression resolves to {resolved_type}."
            )

        field_names = [
            resolved_type.field(i).name for i in range(resolved_type.num_fields)
        ]
        duplicates = {name for name, n in Counter(field_names).items() if n > 1}
        if duplicates:
            raise ValueError(
                f"unnest() cannot expand a struct with duplicate field names "
                f"{sorted(duplicates)}: the expanded columns would overwrite "
                f"each other."
            )

        return [
            self.expr.struct.field_by_index(i).alias(field_name)
            for i, field_name in enumerate(field_names)
        ]


@DeveloperAPI(stability="alpha")
@dataclass(frozen=True, eq=False, repr=False)
class ExplodeExpr(Expr):
    """Expression that expands each element of a list-typed expression into
    its own output row, replicating all other columns.

    This is a plan-time marker, like ``UnnestExpr``: it never survives into
    the optimizer or the evaluation engine. ``Dataset.with_columns`` lowers
    it into a ``Project`` that computes the wrapped expression (when it is
    not already a plain column reference) followed by an ``Explode`` logical
    operator, which changes the number of rows — something a projection
    cannot do.

    Semantics: each list element becomes one row; a null list produces one
    row with a null value; an empty list produces no rows. Exploding a
    ``list<list<T>>`` removes exactly one level of nesting. Several explodes
    in one call zip, padding short lists with nulls.

    See :func:`explode` for the public constructor.
    """

    #: The wrapped expression; must resolve to a list, large_list, or
    #: fixed_size_list type.
    expr: Expr

    # The output type depends on the input schema; resolved in ``get_type``.
    data_type: DataType = field(default_factory=lambda: DataType(object), init=False)

    def structurally_equals(self, other: Any) -> bool:
        return isinstance(other, ExplodeExpr) and self.expr.structurally_equals(
            other.expr
        )

    def alias(self, name: str) -> "Expr":
        raise TypeError(
            "explode() cannot be aliased: its output column name is the key "
            "it is mapped to in with_column()/with_columns(), e.g. "
            'ds.with_column("item", explode(col("items"))).'
        )

    def get_type(self, input_schema: "pyarrow.Schema") -> Optional["pyarrow.DataType"]:
        """Resolve to the element type of the wrapped list-typed expression.

        Returns ``None`` when the inner type cannot be statically resolved;
        raises ``TypeError`` when it resolves to a non-list type, since no
        schema would make the explode valid.
        """
        from ray.data.namespace_expressions.list_namespace import _is_list_like

        try:
            resolved_type = self.expr.get_type(input_schema)
        except AttributeError:
            # Schema-dependent inner expression, but ``input_schema`` is None.
            resolved_type = None
        if resolved_type is None:
            return None
        if pyarrow.types.is_null(resolved_type):
            # A column of null lists explodes to one null row each.
            return resolved_type
        if not _is_list_like(resolved_type):
            raise TypeError(
                f"explode() requires a list, large_list, or fixed_size_list "
                f"typed expression, but the wrapped expression resolves to "
                f"{resolved_type}."
            )
        return resolved_type.value_type

    # ``nullable`` stays the inherited ``True``: a null list produces a null
    # row even when the list's elements are non-nullable.

    def expand_projection(
        self, input_schema: Optional["pyarrow.Schema"]
    ) -> List["Expr"]:
        # Safety net: ``with_columns`` intercepts ``ExplodeExpr`` before
        # building the ``Project``, so reaching this means it leaked into a
        # projection list some other way.
        raise ValueError(
            "explode() changes the number of rows and cannot be part of a "
            "projection; use it as the top-level expression of "
            "with_column()/with_columns(), or call Dataset.explode()."
        )


@DeveloperAPI(stability="alpha")
@dataclass(frozen=True, eq=False, repr=False)
class MonotonicallyIncreasingIdExpr(Expr):
    """Expression that represents a monotonically increasing ID column."""

    # Unique identifier for each expression to isolate row count state
    _instance_id: str = field(default_factory=lambda: str(builtin_uuid.uuid4()))

    data_type: DataType = field(default_factory=lambda: DataType.int64(), init=False)

    def structurally_equals(self, other: Any) -> bool:
        # Non-deterministic, never structurally equal to another expression
        return False

    # ``get_type`` is inherited from ``Expr``: ``data_type`` is fixed to int64.
    def nullable(self, input_schema: "pyarrow.Schema") -> bool:
        return False


@DeveloperAPI
@dataclass(frozen=True, eq=False, repr=False)
class RandomExpr(Expr):
    """Expression that represents a random number generation operation.

    Args:
        seed: The seed to use for the random number generator.
        reseed_after_execution: Whether to reseed the random number generator after each execution.
            This parameter is ignored when ``seed`` is None.

    Example:
        >>> from ray.data.expressions import random
        >>> random()
        RANDOM()
        >>> random(seed=1234)
        RANDOM(seed=1234, reseed_after_execution=True)
    """

    seed: int | None = None
    reseed_after_execution: bool = DEFAULT_RESEED_AFTER_EXECUTION
    data_type: DataType = field(default_factory=lambda: DataType.float64(), init=False)

    # Unique identifier for each expression to isolate block count state
    _instance_id: str = field(default_factory=lambda: str(builtin_uuid.uuid4()))

    def structurally_equals(self, other: Any) -> bool:
        return (
            isinstance(other, RandomExpr)
            and self.data_type == other.data_type
            and self.seed == other.seed
            and self.reseed_after_execution == other.reseed_after_execution
        )

    # ``get_type`` is inherited from ``Expr``: ``data_type`` is fixed to float64.
    def nullable(self, input_schema: "pyarrow.Schema") -> bool:
        return False


@DeveloperAPI
@dataclass(frozen=True, eq=False, repr=False)
class UUIDExpr(Expr):
    """Expression that represents a UUID generation operation.

    Example:
        >>> from ray.data.expressions import UUIDExpr
        >>> # Generate UUIDs
        >>> UUIDExpr()
        UUID()
    """

    data_type: DataType = field(default_factory=lambda: DataType.string(), init=False)

    def structurally_equals(self, other: Any) -> bool:
        return isinstance(other, UUIDExpr)

    # ``get_type`` is inherited from ``Expr``: ``data_type`` is fixed to string.
    def nullable(self, input_schema: "pyarrow.Schema") -> bool:
        return False


@DeveloperAPI(stability="alpha")
def expand_star_exprs(exprs: List[Expr], input_schema: "pyarrow.Schema") -> List[Expr]:
    """Replace any ``StarExpr`` in ``exprs`` with explicit ``col(name)``
    references for each input schema column, substituting any rename
    ``AliasExpr`` (``_is_rename=True`` wrapping a ``ColumnExpr``) in place
    of its source column.

    Mirrors the runtime expansion in
    ``ray.data._internal.planner.plan_expression.expression_evaluator.eval_projection``
    and the schema resolution in ``exprlist_to_fields``, so plan-time and
    runtime semantics — including the position of renamed columns — agree
    by construction. Called eagerly from ``Project.__post_init__`` when the
    input schema is known, so downstream optimizer rules can treat
    projection lists uniformly without ``StarExpr`` special cases.

    A rename whose source column is not in ``input_schema`` is left in its
    original (trailing) position so it still evaluates — and raises a
    "column not found" error — at runtime, matching ``eval_projection``.

    When ``input_schema`` is ``None`` or the projection has no
    ``StarExpr``, the input list is returned unchanged.
    """
    if input_schema is None or not any(isinstance(e, StarExpr) for e in exprs):
        return exprs

    input_names = set(input_schema.names)
    rename_by_source: Dict[str, AliasExpr] = {}
    for expr in exprs:
        if is_rename_expr(expr) and expr.expr.name in input_names:
            rename_by_source[expr.expr.name] = expr

    expanded: List[Expr] = []
    for expr in exprs:
        if isinstance(expr, StarExpr):
            for name in input_schema.names:
                rename = rename_by_source.get(name)
                expanded.append(rename if rename is not None else ColumnExpr(name))
        elif is_rename_expr(expr) and expr.expr.name in input_names:
            # Substituted in place during star expansion above; drop the
            # trailing copy so the renamed column keeps its source position.
            continue
        else:
            expanded.append(expr)
    return expanded


@DeveloperAPI(stability="alpha")
def expand_projection_exprs(
    exprs: List[Expr], input_schema: Optional["pyarrow.Schema"]
) -> List[Expr]:
    """Expand every multi-column expression in ``exprs`` in place, via
    :meth:`Expr.expand_projection`.

    Most expressions denote a single output column and pass through
    unchanged. ``UnnestExpr`` desugars into one aliased struct-field access
    per field of its struct type. Any future multi-column expression — a
    regex column selector, say — joins in by overriding
    ``Expr.expand_projection``; neither this driver nor its caller in
    ``Project.__post_init__`` needs to change.

    ``StarExpr`` is the one exception: star expansion rewrites sibling
    entries, so it gets its own whole-list pass in ``expand_star_exprs``,
    which runs first.

    Called eagerly from ``Project.__post_init__``, so no multi-column marker
    ever reaches optimizer rules or ``eval_projection``.
    """
    expanded: List[Expr] = []
    for expr in exprs:
        expanded.extend(expr.expand_projection(input_schema))
    return expanded


@DeveloperAPI(stability="alpha")
def exprlist_to_fields(
    exprs: List[Expr], input_schema: "pyarrow.Schema"
) -> Optional[List["pyarrow.Field"]]:
    """Resolve a list of expressions against the input schema into PyArrow fields.

    Any ``StarExpr`` is first expanded in place via ``expand_star_exprs``
    (each rename ``AliasExpr`` substituted at its source column's position),
    yielding a fully ordered, star-free projection list. The expanded list
    is then resolved positionally. Sharing ``expand_star_exprs`` with the
    runtime ``eval_projection`` (which expands the star the same way) keeps
    plan-time schema order and runtime output order identical by
    construction, including the position of renamed columns.

    Deduplicates on field name with last-wins semantics, matching the
    runtime ``eval_projection`` (which uses ``fill_column``/upsert when
    building the output block). This is what makes
    ``with_column("a", expr)`` (which builds ``[StarExpr(), expr.alias("a")]``)
    produce a single ``a`` field equal to the new expression's output type
    even if ``a`` was already in the input schema.

    Returns ``None`` if any expression cannot be resolved (e.g., a
    UDFExpr without a declared ``return_dtype``, or a column — including
    a rename source — not present in ``input_schema``). Callers (typically
    ``Project.infer_schema``) propagate that ``None`` upward so that
    ``Dataset.schema()`` falls back to a ``limit(1)`` execution.

    Args:
        exprs: The projection list. May contain ``StarExpr`` plus
            named expressions; ``Project`` enforces that every
            non-star expression has a name.
        input_schema: The input ``pa.Schema`` to resolve against.

    Returns:
        A list of ``pa.Field`` in projection order, or ``None`` if
        any expression is unresolvable.
    """
    # Output fields, deduped by name with last-wins semantics (matching
    # runtime ``eval_projection``'s ``fill_column``/upsert behavior).
    output_field_index: Dict[str, int] = {}
    output_fields: List["pyarrow.Field"] = []

    def _upsert_field(field_: "pyarrow.Field") -> None:
        idx = output_field_index.get(field_.name)
        if idx is None:
            output_field_index[field_.name] = len(output_fields)
            output_fields.append(field_)
        else:
            output_fields[idx] = field_

    # ``expand_star_exprs`` substitutes renames in place and drops the
    # ``StarExpr``; a rename whose source is missing stays in the list and
    # fails ``to_field`` below -> ``None`` (matching the runtime's
    # "column not found" error). ``ColumnExpr.to_field`` returns the input
    # field verbatim, so star-expanded columns preserve type and metadata.
    for expr in expand_star_exprs(exprs, input_schema):
        resolved = expr.to_field(input_schema)
        if resolved is None:
            return None
        _upsert_field(resolved)

    return output_fields


@PublicAPI(stability="beta")
def col(name: str) -> ColumnExpr:
    """Reference an existing column by name.

    This is the primary way to reference columns in expressions.
    The returned expression will extract values from the specified
    column when evaluated.

    Args:
        name: The name of the column to reference

    Returns:
        A ColumnExpr that references the specified column

    Example:
        >>> from ray.data.expressions import col
        >>> # Reference columns in an expression
        >>> expr = col("price") * col("quantity")
        >>>
        >>> # Use with Dataset.with_column()
        >>> import ray
        >>> ds = ray.data.from_items([{"price": 10, "quantity": 2}])
        >>> ds = ds.with_column("total", col("price") * col("quantity"))
    """
    return ColumnExpr(name)


@PublicAPI(stability="beta")
def lit(value: Any) -> LiteralExpr:
    """Create a literal expression from a constant value.

    This creates an expression that represents a constant scalar value.
    The value will be broadcast to all rows when the expression is evaluated.

    Args:
        value: The constant value to represent. Can be any Python object
               (int, float, str, bool, etc.)

    Returns:
        A LiteralExpr containing the specified value

    Example:
        >>> from ray.data.expressions import col, lit
        >>> # Create literals of different types
        >>> five = lit(5)
        >>> pi = lit(3.14159)
        >>> name = lit("Alice")
        >>> flag = lit(True)
        >>>
        >>> # Use in expressions
        >>> expr = col("age") + lit(1) # Add 1 to age column
        >>>
        >>> # Use with Dataset.with_column()
        >>> import ray
        >>> ds = ray.data.from_items([{"age": 25}, {"age": 30}])
        >>> ds = ds.with_column("age_plus_one", col("age") + lit(1))
    """
    return LiteralExpr(value)


# TODO remove
@DeveloperAPI(stability="alpha")
def star() -> StarExpr:
    """References all input columns from the input.

    This is a special expression used in projections to preserve all
    existing columns. It's typically used with operations that want to
    add or modify columns while keeping the rest.

    Returns:
        A StarExpr that represents all input columns.
    """
    return StarExpr()


@PublicAPI(stability="alpha")
def unnest(expr: Expr) -> UnnestExpr:
    """Expand a struct-typed expression into one output column per struct field.

    Use this with :meth:`Dataset.with_columns
    <ray.data.Dataset.with_columns>` to let a single expression — typically
    a UDF that computes several related values and returns them bundled as
    a struct — produce multiple output columns. The output column names and
    order come from the struct's fields. The wrapped expression is
    evaluated once per block, not once per field.

    The struct type must be known when the plan is built: either the
    wrapped expression declares it (a UDF's ``return_dtype``), or it is a
    reference to a struct column of a dataset whose schema is known.

    Expansion is one level deep: a field that is itself a struct comes out
    as a single struct-typed column, not flattened further. Chaining a
    second ``with_columns(unnest(col(...)))`` flattens it, provided the
    intermediate schema is known at plan time: it is when the struct type
    came from a declared ``return_dtype``; for a plain struct column, call
    ``materialize()`` between the two steps. ``unnest()`` cannot wrap
    another ``unnest()`` — the inner one already denotes multiple columns,
    so there is no single struct value left to expand — and raises
    ``TypeError`` if you try.

    Args:
        expr: An expression that resolves to a PyArrow struct type.

    Returns:
        An UnnestExpr suitable for passing positionally to
        :meth:`Dataset.with_columns <ray.data.Dataset.with_columns>`.

    Example:
        >>> import pyarrow as pa
        >>> import pyarrow.compute as pc
        >>> import ray
        >>> from ray.data.datatype import DataType
        >>> from ray.data.expressions import col, udf, unnest
        >>>
        >>> @udf(return_dtype=DataType.struct([
        ...     ("sum_ab", DataType.int64()),
        ...     ("product_ab", DataType.int64()),
        ... ]))
        ... def make_features(a: pa.Array, b: pa.Array) -> pa.StructArray:
        ...     return pa.StructArray.from_arrays(
        ...         [pc.add(a, b).combine_chunks(), pc.multiply(a, b).combine_chunks()],
        ...         names=["sum_ab", "product_ab"],
        ...     )
        >>>
        >>> ds = ray.data.from_items([{"a": 2, "b": 10}, {"a": 3, "b": 20}])
        >>> ds.with_columns(unnest(make_features(col("a"), col("b")))).show(1)
        {'a': 2, 'b': 10, 'sum_ab': 12, 'product_ab': 20}
    """
    if isinstance(expr, UnnestExpr):
        raise TypeError("unnest() cannot be nested inside another unnest().")
    if not isinstance(expr, Expr):
        raise TypeError(f"unnest() expects an expression, got {type(expr).__name__}.")
    return UnnestExpr(expr=expr)


@PublicAPI(stability="alpha")
def explode(expr: Expr) -> ExplodeExpr:
    """Expand each element of a list-typed expression into its own row.

    Use this as the top-level expression of :meth:`Dataset.with_column
    <ray.data.Dataset.with_column>` (or a mapping entry of
    :meth:`Dataset.with_columns <ray.data.Dataset.with_columns>`). Each
    element of the list becomes one output row and all other columns are
    replicated; the mapping key (or ``with_column``'s column name) names the
    output column. To explode an existing list column without deriving a new
    expression, :meth:`Dataset.explode <ray.data.Dataset.explode>` is a
    shorthand.

    Semantics:

    * Each list element becomes its own row.
    * A null list produces one row with a null value.
    * An empty list produces no rows.
    * Exploding a ``list<list<T>>`` removes exactly one level of nesting.

    The wrapped expression must resolve to a PyArrow ``list``,
    ``large_list``, or ``fixed_size_list`` type. All sibling expressions in
    the same ``with_columns`` call are evaluated on the pre-explode rows and
    then replicated. Several ``explode()`` entries in one ``with_columns``
    call expand in lockstep: a row produces as many rows as its longest
    list, and shorter lists pad with nulls. Because explode changes the
    number of rows, it cannot be composed into a larger expression
    (``explode(x) + 1``), aliased, or used in filters or sort keys.

    Args:
        expr: An expression that resolves to a list-typed value.

    Returns:
        An ExplodeExpr suitable for use as a mapping value in
        :meth:`Dataset.with_columns <ray.data.Dataset.with_columns>`.

    Example:
        >>> import ray
        >>> from ray.data.expressions import col, explode
        >>> ds = ray.data.from_items([
        ...     {"id": 1, "sentence": "hello world"},
        ...     {"id": 2, "sentence": "ray data"},
        ... ])
        >>> ds.with_column(
        ...     "word", explode(col("sentence").str.split(" "))
        ... ).take_all()
        [{'id': 1, 'sentence': 'hello world', 'word': 'hello'}, {'id': 1, 'sentence': 'hello world', 'word': 'world'}, {'id': 2, 'sentence': 'ray data', 'word': 'ray'}, {'id': 2, 'sentence': 'ray data', 'word': 'data'}]
    """
    if isinstance(expr, ExplodeExpr):
        raise TypeError("explode() cannot be nested inside another explode().")
    if isinstance(expr, (UnnestExpr, StarExpr)):
        raise TypeError(
            f"explode() expects an expression with a single list-typed "
            f"value, got {type(expr).__name__}."
        )
    if not isinstance(expr, Expr):
        raise TypeError(f"explode() expects an expression, got {type(expr).__name__}.")
    return ExplodeExpr(expr=expr)


@PublicAPI(stability="alpha")
def download(
    uri_column_name: str,
    *,
    filesystem: Optional["pyarrow.fs.FileSystem"] = None,
) -> DownloadExpr:
    """Create a download expression that downloads content from URIs.

    This creates an expression that will download bytes from URIs stored in
    a specified column. When evaluated, it will fetch the content from each URI
    and return the downloaded bytes.

    A missing object (404), an access-denied object (403) or an invalid URI
    yields ``None`` for that row, and each block logs one warning counting
    such rows. Transient failures (5xx, throttling, timeouts, dropped
    connections) are retried with backoff inside the storage client and then
    re-fetched up to ``RAY_DATA_DOWNLOAD_MAX_ATTEMPTS`` times per task
    (default 2); if they still fail, the task raises ``DownloadError`` instead
    of yielding ``None``, so no row is silently lost. With the default
    settings a URI that never recovers holds its task for about four minutes
    before the error is raised: each attempt spends up to
    ``RAY_DATA_OBSTORE_RETRY_TIMEOUT_S`` (120 seconds) in client retries,
    plus the ``RAY_DATA_DOWNLOAD_RETRY_BACKOFF_MS`` pause between attempts,
    and ``DataContext.max_map_retries`` multiplies that again. Bad
    credentials raise too rather than producing a column of nulls: a 403
    whose S3 error code says so (for example ``InvalidAccessKeyId`` or
    ``SignatureDoesNotMatch``) on the obstore backend, and on either backend
    a block in which every URI is denied, which is the only signal available
    to the PyArrow backend because its HEAD requests carry no error code.
    Tune the client retry budget with the ``RAY_DATA_OBSTORE_RETRY_*``
    environment variables, retry the task with
    ``DataContext.retried_map_errors`` and ``max_map_retries``, or tolerate
    the failure with ``DataContext.max_errored_blocks``.

    Args:
        uri_column_name: The name of the column containing URIs to download from
        filesystem: PyArrow filesystem to use for reading remote files.
            If None, the filesystem is auto-detected from the path scheme.
    Returns:
        A DownloadExpr that will download content from the specified URI column

    Example:
        >>> from ray.data.expressions import download
        >>> import ray
        >>> # Create dataset with URIs
        >>> ds = ray.data.from_items([
        ...     {"uri": "s3://bucket/file1.jpg", "id": "1"},
        ...     {"uri": "s3://bucket/file2.jpg", "id": "2"}
        ... ])
        >>> # Add downloaded bytes column
        >>> ds_with_bytes = ds.with_column("bytes", download("uri"))
    """
    return DownloadExpr(uri_column_name=uri_column_name, filesystem=filesystem)


@PublicAPI(stability="alpha")
def monotonically_increasing_id() -> MonotonicallyIncreasingIdExpr:
    """Create an expression that generates monotonically increasing IDs.

    The generated IDs are guaranteed to be monotonically increasing and unique,
    but not consecutive. The current implementation puts the record number within
    each task in the lower 33 bits, and the task ID in the 30 bits above them. The
    sign bit of the 64-bit ID is unused. Records
    within the block(s) assigned to a task receive consecutive IDs. Note that IDs
    are not globally ordered across tasks.

    The assumption is that the dataset schedules less than 1 billion tasks, and
    each task processes less than 8 billion records.

    The function is non-deterministic because its result depends on task IDs.

    Returns:
        A MonotonicallyIncreasingIdExpr that generates unique IDs.

    Example:
        >>> from ray.data.expressions import monotonically_increasing_id
        >>> import ray
        >>> ds = ray.data.range(4, override_num_blocks=2)
        >>> ds = ds.with_column("uid", monotonically_increasing_id())
        >>> ds.take_all()  # doctest: +SKIP
        [{'id': 0, 'uid': 0}, {'id': 1, 'uid': 1}, {'id': 2, 'uid': 8589934592}, {'id': 3, 'uid': 8589934593}]

    """
    return MonotonicallyIncreasingIdExpr()


@PublicAPI(stability="alpha")
def random(
    *,
    seed: int | None = None,
    reseed_after_execution: bool = DEFAULT_RESEED_AFTER_EXECUTION,
) -> RandomExpr:
    """Create an expression that generates random numbers.

    This creates an expression that generates random floating-point numbers
    between 0 (inclusive) and 1 (exclusive) for each row. The generator can
    be optionally seeded for reproducibility.

    Args:
        seed: An optional integer seed for the random number generator. If None,
            uses system randomness (non-deterministic).
        reseed_after_execution: If False, the random number generator (RNG) will be
            initialized with the provided ``seed``. Each dataset execution will produce
            the same set of random values (except for the usual randomness due to task
            parallelism and ordering of the data). If True, the provided seed is treated
            as an "initial" seed and each dataset execution will generate new random
            values. This is useful for reproducibility across multiple epochs in model
            training. Under the hood, the seed sequence used to initialize the RNG consists
            of three components: an index of the Ray task, an index of the dataset execution,
            and the provided ``seed``. Defaults to True.

    Returns:
        A :class:`RandomExpr` that generates random numbers

    Example:
        >>> from ray.data.expressions import random
        >>> random()
        RANDOM()

        >>> from ray.data.expressions import random
        >>> import ray
        >>> ds = ray.data.range(10)
        >>> # Add random column without seed
        >>> ds.with_column("rand", random()).take(3)  # doctest: +SKIP
        [{'id': 0, 'rand': 0.013528930983987442},
         {'id': 1, 'rand': 0.7534846535881974},
         {'id': 4, 'rand': 0.13351018846379803}]

        For reproducibility, we can provide an integer seed.

        >>> ds.with_column("rand", random(seed=42)).take_batch(batch_size=3)  # doctest: +SKIP
        {'id': array([0, 1, 2]), 'rand': array([0.67791253, 0.48577076, 0.48211206])}

        By default, `reseed_after_execution` is True, so each dataset execution will
        generate new random values. This is useful for reproducibility across multiple
        epochs in model training.

        >>> # Same dataset but executed for the second time
        >>> ds.with_column("rand", random(seed=42)).take_batch(batch_size=3)  # doctest: +SKIP
        {'id': array([0, 1, 2]), 'rand': array([0.49661147, 0.36291881, 0.8829356 ])}

        When `reseed_after_execution` is False, the random numbers are fully reproducible across
        executions.

        >>> # 1st execution
        >>> ds.with_column("rand", random(seed=42, reseed_after_execution=False)).take_batch(batch_size=3)  # doctest: +SKIP
        {'id': array([0, 1, 2]), 'rand': array([0.23680187, 0.09952025, 0.09413677])}
        >>> # 2nd execution
        >>> ds.with_column("rand", random(seed=42, reseed_after_execution=False)).take_batch(batch_size=3)  # doctest: +SKIP
        {'id': array([0, 1, 2]), 'rand': array([0.23680187, 0.09952025, 0.09413677])}
    """
    return RandomExpr(
        seed=seed,
        reseed_after_execution=reseed_after_execution,
    )


@PublicAPI(stability="alpha")
def uuid() -> UUIDExpr:
    """Create a UUID expression that generates unique identifiers.

    This creates an expression that generates unique identifiers (strings) for each row.
    The identifiers are generated using the UUID4 algorithm.

    Returns:
        A :class:`UUIDExpr` that generates unique identifiers

    Example:
        >>> from ray.data.expressions import uuid
        >>> import ray
        >>> ds = ray.data.range(10)
        >>> ds.with_column("uuid", uuid().str.replace("-", "")).take(5)  # doctest: +SKIP
        [{'id': 0, 'uuid': '2899f7bd87164b98a774df730a99c8b3'},
         {'id': 1, 'uuid': 'e398656a73b0475fb6d9d5d4389a23e6'},
         {'id': 2, 'uuid': '6ef8e2a18c6c4b7e8a4089b3fcfd8094'},
         {'id': 3, 'uuid': 'c4abbc54bc8947899ed3ab0bf1eaf75a'},
         {'id': 4, 'uuid': 'b6265f98e2d0431ea86d837e8a16d31c'}]

    """
    return UUIDExpr()


# ──────────────────────────────────────
# Public API for evaluation
# ──────────────────────────────────────
# Note: Implementation details are in _expression_evaluator.py

# Re-export eval_expr for public use

__all__ = [
    "Operation",
    "Expr",
    "ColumnExpr",
    "LiteralExpr",
    "BinaryExpr",
    "RandomExpr",
    "UUIDExpr",
    "UnaryExpr",
    "UDFExpr",
    "DownloadExpr",
    "AliasExpr",
    "StarExpr",
    "UnnestExpr",
    "ExplodeExpr",
    "MonotonicallyIncreasingIdExpr",
    "pyarrow_udf",
    "udf",
    "col",
    "lit",
    "download",
    "monotonically_increasing_id",
    "random",
    "star",
    "unnest",
    "explode",
    "uuid",
    "_ArrayNamespace",
    "_ListNamespace",
    "_StringNamespace",
    "_StructNamespace",
    "_MapNamespace",
    "_DatetimeNamespace",
]


def __getattr__(name: str):
    """Lazy import of namespace classes to avoid circular imports."""
    if name == "_ArrayNamespace":
        from ray.data.namespace_expressions.arr_namespace import _ArrayNamespace

        return _ArrayNamespace
    elif name == "_ListNamespace":
        from ray.data.namespace_expressions.list_namespace import _ListNamespace

        return _ListNamespace
    elif name == "_StringNamespace":
        from ray.data.namespace_expressions.string_namespace import _StringNamespace

        return _StringNamespace
    elif name == "_StructNamespace":
        from ray.data.namespace_expressions.struct_namespace import _StructNamespace

        return _StructNamespace
    elif name == "_MapNamespace":
        from ray.data.namespace_expressions.map_namespace import _MapNamespace

        return _MapNamespace
    elif name == "_DatetimeNamespace":
        from ray.data.namespace_expressions.dt_namespace import _DatetimeNamespace

        return _DatetimeNamespace
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
