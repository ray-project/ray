from __future__ import annotations

import ast
import logging
import operator
from typing import Any, Callable, Dict, List, Optional, Tuple, TypeVar, Union

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.dataset as ds

from ray.data._internal.execution.interfaces.task_context import TaskContext
from ray.data._internal.logical.rules.projection_pushdown import (
    _extract_input_columns_renaming_mapping,
)
from ray.data._internal.tensor_extensions.arrow import convert_to_pyarrow_array
from ray.data.block import Block, BlockAccessor, BlockColumn, BlockType
from ray.data.expressions import (
    AliasExpr,
    BinaryExpr,
    CaseExpr,
    ColumnExpr,
    DownloadExpr,
    Expr,
    LiteralExpr,
    MonotonicallyIncreasingIdExpr,
    Operation,
    RandomExpr,
    StarExpr,
    UDFExpr,
    UnaryExpr,
    UUIDExpr,
    _create_pyarrow_wrapper,
    _ExprVisitor,
    col,
    is_rename_expr,
)

logger = logging.getLogger(__name__)


def _pa_is_in(left: Any, right: Any) -> Any:
    if not isinstance(right, (pa.Array, pa.ChunkedArray)):
        right = pa.array(right.as_py() if isinstance(right, pa.Scalar) else right)
    if isinstance(left, (pa.Array, pa.ChunkedArray)) and pa.types.is_null(left.type):
        # An all-None pandas column converts to a null-typed Arrow array, and
        # `pc.is_in` rejects a null-typed array against a non-null value set.
        # Casting nulls to the value set's type doesn't change the result.
        left = left.cast(right.type)
    return pc.is_in(left, right)


def _recast_via_widening(value: Any, other: Any) -> Any:
    """Widen a narrow NumPy column used with a Python number to 64 bits.

    Arrow blocks treat a Python number as 64-bit, so int8 ``x + 100`` is 200
    there, while NumPy keeps int8 and wraps to -56.
    """
    if not isinstance(value, pd.Series) or not isinstance(value.dtype, np.dtype):
        return value
    if value.dtype.itemsize >= 8 or isinstance(other, bool):
        return value
    if isinstance(other, int) and value.dtype.kind in "iu":
        return value.astype(np.int64)
    if isinstance(other, float) and value.dtype.kind == "f":
        return value.astype(np.float64)
    return value


def _pd_arithmetic(op: Callable[[Any, Any], Any]) -> Callable[[Any, Any], Any]:
    def apply(left: Any, right: Any) -> Any:
        return op(
            _recast_via_widening(value=left, other=right),
            _recast_via_widening(value=right, other=left),
        )

    return apply


_PANDAS_EXPR_OPS_MAP: Dict[Operation, Callable[..., Any]] = {
    Operation.ADD: _pd_arithmetic(op=operator.add),
    Operation.SUB: _pd_arithmetic(op=operator.sub),
    Operation.MUL: _pd_arithmetic(op=operator.mul),
    Operation.DIV: _pd_arithmetic(op=operator.truediv),
    Operation.MOD: operator.mod,
    Operation.FLOORDIV: operator.floordiv,
    Operation.GT: operator.gt,
    Operation.LT: operator.lt,
    Operation.GE: operator.ge,
    Operation.LE: operator.le,
    Operation.EQ: operator.eq,
    Operation.NE: operator.ne,
    Operation.AND: operator.and_,
    Operation.OR: operator.or_,
    Operation.NOT: operator.invert,
    Operation.IS_NULL: pd.isna,
    Operation.IS_NOT_NULL: pd.notna,
    Operation.IN: lambda left, right: left.isin(right),
    Operation.NOT_IN: lambda left, right: ~left.isin(right),
}


# Operand types of a ``pc.Expression`` pair. An expression has no type until it
# is bound to a file, so ``Expr.to_pyarrow(schema)`` passes them in.
_Types = Tuple[pa.DataType, pa.DataType]


def _is_pa_string_type(t: pa.DataType) -> bool:
    return pa.types.is_string(t) or pa.types.is_large_string(t)


def _decoded(t: pa.DataType) -> pa.DataType:
    return t.value_type if pa.types.is_dictionary(t) else t


def _is_pa_string_like(x: Union[pa.Array, pa.ChunkedArray]) -> bool:
    return _is_pa_string_type(_decoded(x.type))


def _pa_decode_dict_string_array(x: Union[pa.Array, pa.ChunkedArray]) -> Any:
    """Convert Arrow dictionary-encoded string arrays to regular string arrays.

    Dictionary encoding stores strings as indices into a dictionary of unique values.
    This function converts them back to regular string arrays for string operations.

    Example:
        # Input: pa.array(['a', 'b']).dictionary_encode()
        #   -- dictionary: ["a", "b"]
        #   -- indices: [0, 1]
        # Output: regular string array ["a", "b"]
    Args:
        x: The input array to convert.
    Returns:
        The converted string array.
    """
    if pa.types.is_dictionary(x.type) and _is_pa_string_type(x.type.value_type):
        return pc.cast(x, pa.string())
    return x


def _to_pa_string_input(x: Any) -> Any:
    if isinstance(x, str):
        return pa.scalar(x)
    if isinstance(x, (pa.Array, pa.ChunkedArray)) and _is_pa_string_like(x):
        return _pa_decode_dict_string_array(x)
    actual_type = (
        str(x.type) if isinstance(x, (pa.Array, pa.ChunkedArray)) else type(x).__name__
    )
    raise TypeError(
        "Expected string or string-like pyarrow Array/ChunkedArray for string "
        f"concatenation, got {actual_type}."
    )


def _pa_add_or_concat(left: Any, right: Any, types: Optional[_Types] = None) -> Any:
    if types is not None:
        if not any(_is_pa_string_type(_decoded(t)) for t in types):
            return pc.add(left, right)
        left, right = (
            side.cast(pa.string()) if pa.types.is_dictionary(t) else side
            for side, t in zip((left, right), types)
        )
        return pc.binary_join_element_wise(left, right, "")
    if isinstance(left, pa.Scalar):
        left = left.as_py()
    if isinstance(right, pa.Scalar):
        right = right.as_py()
    # If either side is string-like, perform string concatenation.
    if (
        isinstance(left, str)
        or isinstance(right, str)
        or (isinstance(left, (pa.Array, pa.ChunkedArray)) and _is_pa_string_like(left))
        or (
            isinstance(right, (pa.Array, pa.ChunkedArray)) and _is_pa_string_like(right)
        )
    ):
        left_input = _to_pa_string_input(left)
        right_input = _to_pa_string_input(right)
        return pc.binary_join_element_wise(left_input, right_input, "")
    return pc.add(left, right)


def _is_integer_operand(x: Any) -> bool:
    """Whether ``x`` is a Python int or an Arrow integer array / scalar."""
    if isinstance(x, (pa.Array, pa.ChunkedArray, pa.Scalar)):
        return pa.types.is_integer(x.type)
    return isinstance(x, (int, np.integer)) and not isinstance(x, (bool, np.bool_))


def _are_integers(left: Any, right: Any, types: Optional[_Types]) -> bool:
    if types is not None:
        return pa.types.is_integer(types[0]) and pa.types.is_integer(types[1])
    return _is_integer_operand(left) and _is_integer_operand(right)


def _to_arrow(x: Any) -> Any:
    if isinstance(x, (pa.Array, pa.ChunkedArray, pa.Scalar, pc.Expression)):
        return x
    return pa.scalar(x)


def _as_float64(x: Any) -> Any:
    if isinstance(x, pc.Expression):
        return x.cast(pa.float64())
    return pc.cast(_to_arrow(x), pa.float64())


def _pa_floor_divide(left: Any, right: Any, types: Optional[_Types] = None) -> Any:
    """Floor division (``//``) with Python semantics.

    ``pc.divide`` truncates toward zero for integers, so ``pc.floor`` of that
    result rounds ``-7 // 2`` to ``-3`` instead of ``-4``. For two integer
    operands, subtract one whenever the division was inexact and the operands
    have opposite signs. Division by zero still raises, as ``pc.divide`` does.

    ``pc.Expression`` operands have no type until they are bound to a schema.
    Without ``types`` the integer check can't be made, so they are divided in
    float64 instead, which floors correctly for integers below 2**53 and is a
    no-op for floats. Unlike the integer path, this doesn't raise on a zero
    divisor.
    """
    if types is None and (
        isinstance(left, pc.Expression) or isinstance(right, pc.Expression)
    ):
        return pc.floor(pc.divide(_as_float64(left), _as_float64(right)))
    quotient = pc.divide(left, right)
    if _are_integers(left, right, types):
        left_arrow, right_arrow = _to_arrow(left), _to_arrow(right)
        remainder = pc.subtract(left_arrow, pc.multiply(quotient, right_arrow))
        # Both sides are null on the same rows, so this equals ``pc.and_``,
        # which PyArrow expressions don't have.
        needs_adjust = pc.and_kleene(
            pc.not_equal(remainder, 0),
            pc.not_equal(pc.less(left_arrow, 0), pc.less(right_arrow, 0)),
        )
        # The quotient is at least as wide as the left side, so subtracting
        # in the left side's type doesn't change its type.
        adjust_type = quotient.type if types is None else types[0]
        quotient = pc.subtract(quotient, needs_adjust.cast(adjust_type))
    return pc.floor(quotient)


def _pa_mod(left: Any, right: Any, types: Optional[_Types] = None) -> Any:
    # r = N - floor(N / M) * M
    quotient = _pa_floor_divide(left, right, types)
    return pc.subtract(left, pc.multiply(quotient, right))


def _pa_true_divide(left: Any, right: Any, types: Optional[_Types] = None) -> Any:
    # Python's ``/`` divides integers as floats; PyArrow truncates them.
    if _are_integers(left, right, types):
        # ``safe=False`` rounds integers above 2**53 instead of raising.
        left, right = (
            float(side)
            if isinstance(side, (int, np.integer))
            else side.cast(pa.float64(), safe=False)
            for side in (left, right)
        )
        # Checked, so integer division by zero still raises.
        return pc.divide_checked(left, right)
    # Unchecked, so float division by zero stays inf or NaN, as on pandas blocks.
    return pc.divide(left, right)


# PyArrow picks the result type itself once the literals are typed, so these
# take ``types`` only to share one signature with the other arithmetic.
def _pa_subtract(left: Any, right: Any, types: Optional[_Types] = None) -> Any:
    return pc.subtract(left, right)


def _pa_multiply(left: Any, right: Any, types: Optional[_Types] = None) -> Any:
    return pc.multiply(left, right)


def _pa_case_when(*operands: Any) -> Any:
    """SQL ``CASE`` on Arrow data, with ``pc.case_when``.

    ``operands`` holds each WHEN clause's condition, then each clause's value,
    then the ELSE value. ``pc.case_when`` already treats a null condition as
    false and casts the values to their common type, but has no kernel for a
    null-typed operand, so those are cast first: a condition to bool and a value
    to the type of the first value that has one.
    """
    num_clauses = len(operands) // 2
    conditions = [_to_arrow(x) for x in operands[:num_clauses]]
    values = [_to_arrow(x) for x in operands[num_clauses:]]
    conditions = [
        c.cast(pa.bool_()) if pa.types.is_null(c.type) else c for c in conditions
    ]
    value_type = next(
        (v.type for v in values if not pa.types.is_null(v.type)), pa.null()
    )
    values = [v.cast(value_type) if pa.types.is_null(v.type) else v for v in values]
    return pc.case_when(pc.make_struct(*conditions), *values)


# On a pandas block, the operands are converted to Arrow and the result back.
_case_when = _create_pyarrow_wrapper(_pa_case_when)


_ARROW_EXPR_OPS_MAP: Dict[Operation, Callable[..., Any]] = {
    Operation.ADD: _pa_add_or_concat,
    Operation.SUB: _pa_subtract,
    Operation.MUL: _pa_multiply,
    Operation.DIV: _pa_true_divide,
    Operation.MOD: _pa_mod,
    Operation.FLOORDIV: _pa_floor_divide,
    Operation.GT: pc.greater,
    Operation.LT: pc.less,
    Operation.GE: pc.greater_equal,
    Operation.LE: pc.less_equal,
    Operation.EQ: pc.equal,
    Operation.NE: pc.not_equal,
    Operation.AND: pc.and_kleene,
    Operation.OR: pc.or_kleene,
    Operation.NOT: pc.invert,
    Operation.IS_NULL: pc.is_null,
    Operation.IS_NOT_NULL: pc.is_valid,
    Operation.IN: _pa_is_in,
    Operation.NOT_IN: lambda left, right: pc.invert(_pa_is_in(left, right)),
}


# NOTE: (srinathk) There are 3 distinct stages of handling passed in exprs:
# 1. Parsing it (as text)
# 2. Resolving unbound names (to schema)
# 3. Converting resolved expressions to PA ones
# Need to break up the abstraction provided by ExpressionEvaluator.

ScalarType = TypeVar("ScalarType")


class ExpressionEvaluator:
    @staticmethod
    def get_filters(expression: str) -> ds.Expression:
        """Parse and evaluate the expression to generate a filter condition.

        Args:
            expression: A string representing the filter expression to parse.

        Returns:
            A PyArrow compute expression for filtering data.

        """
        try:
            tree = ast.parse(expression, mode="eval")
            return _ConvertToArrowExpressionVisitor().visit(tree.body)
        except SyntaxError as e:
            raise ValueError(f"Invalid syntax in the expression: {expression}") from e
        except Exception as e:
            logger.exception(f"Error processing expression: {e}")
            raise

    @staticmethod
    def parse_native_expression(expression: str) -> "Expr":
        """Parse and evaluate the expression to generate a Ray Data expression.

        Args:
            expression: A string representing the filter expression to parse.

        Returns:
            A Ray Data Expr object for filtering data.

        """
        try:
            tree = ast.parse(expression, mode="eval")
            return _ConvertToNativeExpressionVisitor().visit(tree.body)
        except SyntaxError as e:
            raise ValueError(f"Invalid syntax in the expression: {expression}") from e
        except Exception as e:
            logger.exception(f"Error processing expression: {e}")
            raise


class _ConvertToArrowExpressionVisitor(ast.NodeVisitor):
    # TODO: Deprecate this visitor after we remove string support in filter API.
    def visit_Compare(self, node: ast.Compare) -> ds.Expression:
        """Handle comparison operations (e.g., a == b, a < b, a in b).

        Args:
            node: The AST node representing a comparison operation.

        Returns:
            An expression representing the comparison.
        """
        # Handle left operand
        # TODO Validate columns
        if isinstance(node.left, ast.Attribute):
            # Visit and handle attributes
            left_expr = self.visit(node.left)
        elif isinstance(node.left, ast.Name):
            # Treat as a simple field
            left_expr = self.visit(node.left)
        elif isinstance(node.left, ast.Constant):
            # Constant values are used directly
            left_expr = node.left.value
        else:
            raise ValueError(f"Unsupported left operand type: {type(node.left)}")

        comparators = [self.visit(comp) for comp in node.comparators]

        op = node.ops[0]
        if isinstance(op, ast.In):
            return pc.is_in(left_expr, comparators[0])
        elif isinstance(op, ast.NotIn):
            return ~pc.is_in(left_expr, comparators[0])
        elif isinstance(op, ast.Eq):
            return left_expr == comparators[0]
        elif isinstance(op, ast.NotEq):
            return left_expr != comparators[0]
        elif isinstance(op, ast.Lt):
            return left_expr < comparators[0]
        elif isinstance(op, ast.LtE):
            return left_expr <= comparators[0]
        elif isinstance(op, ast.Gt):
            return left_expr > comparators[0]
        elif isinstance(op, ast.GtE):
            return left_expr >= comparators[0]
        else:
            raise ValueError(f"Unsupported operator type: {op}")

    def visit_BoolOp(self, node: ast.BoolOp) -> ds.Expression:
        """Handle logical operations (e.g., a and b, a or b).

        Args:
            node: The AST node representing a boolean operation.

        Returns:
            An expression representing the logical operation.
        """
        conditions = [self.visit(value) for value in node.values]
        combined_expr = conditions[0]

        for condition in conditions[1:]:
            if isinstance(node.op, ast.And):
                # Combine conditions with logical AND
                combined_expr &= condition
            elif isinstance(node.op, ast.Or):
                # Combine conditions with logical OR
                combined_expr |= condition
            else:
                raise ValueError(
                    f"Unsupported logical operator: {type(node.op).__name__}"
                )

        return combined_expr

    def visit_Name(self, node: ast.Name) -> ds.Expression:
        """Handle variable (name) nodes and return them as pa.dataset.Expression.

        Even if the name contains periods, it's treated as a single string.

        Args:
            node: The AST node representing a variable.

        Returns:
            The variable wrapped as a pa.dataset.Expression.
        """
        # Directly use the field name as a string (even if it contains periods)
        field_name = node.id
        return pc.field(field_name)

    def visit_Attribute(self, node: ast.Attribute) -> object:
        """Handle attribute access (e.g., np.nan).

        Args:
            node: The AST node representing an attribute access.

        Returns:
            object: The attribute value.

        Raises:
            ValueError: If the attribute is unsupported.
        """
        # Recursively visit the left side (base object or previous attribute)
        if isinstance(node.value, ast.Attribute):
            # If the value is an attribute, recursively resolve it
            left_expr = self.visit(node.value)
            return pc.field(f"{left_expr}.{node.attr}")

        elif isinstance(node.value, ast.Name):
            # If the value is a name (e.g., "foo"), we can directly return the field
            left_name = node.value.id  # The base name, e.g., "foo"
            return pc.field(f"{left_name}.{node.attr}")

        raise ValueError(f"Unsupported attribute: {node.attr}")

    def visit_List(self, node: ast.List) -> ds.Expression:
        """Handle list literals.

        Args:
            node: The AST node representing a list.

        Returns:
            The list of elements wrapped as a pa.dataset.Expression.
        """
        elements = [self.visit(elt) for elt in node.elts]
        return pa.array(elements)

    def visit_UnaryOp(self, node: ast.UnaryOp) -> ds.Expression:
        """Handle case where comparator is UnaryOP (e.g., a == -1).

        AST for this expression will be Compare(left=Name(id='a'), ops=[Eq()],
        comparators=[UnaryOp(op=USub(), operand=Constant(value=1))])

        Args:
            node: The constant value.

        Returns:
            A PyArrow scalar expression representing the unary operation result.
        """
        op = node.op
        if isinstance(op, ast.USub):
            return pc.scalar(-node.operand.value)
        else:
            raise ValueError(f"Unsupported unary operator: {op}")

    # TODO (srinathk) Note that visit_Constant does not return pa.dataset.Expression
    # because to support function in() which takes in a List, the elements in the List
    # needs to values instead of pa.dataset.Expression per pyarrow.dataset.Expression
    # specification. May be down the road, we can update it as Arrow relaxes this
    # constraint.
    def visit_Constant(self, node: ast.Constant) -> object:
        """Handle constant values (e.g., numbers, strings).

        Args:
            node: The AST node representing a constant value.

        Returns:
            object: The constant value itself (e.g., number, string, or boolean).
        """
        return node.value  # Return the constant value directly.

    def visit_Call(self, node: ast.Call) -> ds.Expression:
        """Handle function calls (e.g., is_nan(a), is_valid(b)).

        Args:
            node: The AST node representing a function call.

        Returns:
            The corresponding expression based on the function called.

        Raises:
            ValueError: If the function is unsupported or has incorrect arguments.
        """
        func_name = node.func.id
        function_map = {
            "is_nan": lambda arg: arg.is_nan(),
            "is_null": lambda arg, nan_is_null=False: arg.is_null(
                nan_is_null=nan_is_null
            ),
            "is_valid": lambda arg: arg.is_valid(),
            "is_in": lambda arg1, arg2: pc.is_in(arg1, arg2),
        }

        if func_name in function_map:
            # Visit all arguments of the function call
            args = [self.visit(arg) for arg in node.args]
            # Handle the "is_null" function with one or two arguments
            if func_name == "is_null":
                if len(args) == 1:
                    return function_map[func_name](args[0])
                elif len(args) == 2:
                    return function_map[func_name](args[0], args[1])
                else:
                    raise ValueError("is_null function requires one or two arguments.")
            # Handle the "is_in" function with exactly two arguments
            elif func_name == "is_in" and len(args) != 2:
                raise ValueError("is_in function requires two arguments.")
            # Ensure the function has one argument (for functions like is_valid)
            elif func_name != "is_in" and len(args) != 1:
                raise ValueError(f"{func_name} function requires exactly one argument.")
            # Call the corresponding function with the arguments
            return function_map[func_name](*args)
        else:
            raise ValueError(f"Unsupported function: {func_name}")


class _ConvertToNativeExpressionVisitor(ast.NodeVisitor):
    """AST visitor that converts string expressions to Ray Data expressions."""

    def visit_Compare(self, node: ast.Compare) -> "Expr":
        """Handle comparison operations (e.g., a == b, a < b, a in b)."""
        from ray.data.expressions import BinaryExpr, Operation

        if len(node.ops) != 1 or len(node.comparators) != 1:
            raise ValueError("Only simple binary comparisons are supported")

        left = self.visit(node.left)
        right = self.visit(node.comparators[0])
        op = node.ops[0]

        # Map AST comparison operators to Ray Data operations
        op_map = {
            ast.Eq: Operation.EQ,
            ast.NotEq: Operation.NE,
            ast.Lt: Operation.LT,
            ast.LtE: Operation.LE,
            ast.Gt: Operation.GT,
            ast.GtE: Operation.GE,
            ast.In: Operation.IN,
            ast.NotIn: Operation.NOT_IN,
        }

        if type(op) not in op_map:
            raise ValueError(f"Unsupported comparison operator: {type(op).__name__}")

        return BinaryExpr(op_map[type(op)], left, right)

    def visit_BoolOp(self, node: ast.BoolOp) -> "Expr":
        """Handle logical operations (e.g., a and b, a or b)."""
        from ray.data.expressions import BinaryExpr, Operation

        conditions = [self.visit(value) for value in node.values]
        combined_expr = conditions[0]

        for condition in conditions[1:]:
            if isinstance(node.op, ast.And):
                combined_expr = BinaryExpr(Operation.AND, combined_expr, condition)
            elif isinstance(node.op, ast.Or):
                combined_expr = BinaryExpr(Operation.OR, combined_expr, condition)
            else:
                raise ValueError(
                    f"Unsupported logical operator: {type(node.op).__name__}"
                )

        return combined_expr

    def visit_UnaryOp(self, node: ast.UnaryOp) -> "Expr":
        """Handle unary operations (e.g., not a, -5)."""
        from ray.data.expressions import Operation, UnaryExpr, lit

        if isinstance(node.op, ast.Not):
            operand = self.visit(node.operand)
            return UnaryExpr(Operation.NOT, operand)
        elif isinstance(node.op, ast.USub):
            operand = self.visit(node.operand)
            return operand * lit(-1)
        else:
            raise ValueError(f"Unsupported unary operator: {type(node.op).__name__}")

    def visit_Name(self, node: ast.Name) -> "Expr":
        """Handle variable names (column references)."""
        from ray.data.expressions import col

        return col(node.id)

    def visit_Constant(self, node: ast.Constant) -> "Expr":
        """Handle constant values (numbers, strings, booleans)."""
        from ray.data.expressions import lit

        return lit(node.value)

    def visit_List(self, node: ast.List) -> "Expr":
        """Handle list literals."""
        from ray.data.expressions import LiteralExpr, lit

        # Visit all elements first
        visited_elements = [self.visit(elt) for elt in node.elts]

        # Try to extract constant values for literal list
        elements = []
        for elem in visited_elements:
            if isinstance(elem, LiteralExpr):
                elements.append(elem.value)
            else:
                # For compatibility with Arrow visitor, we need to support non-literals
                # but Ray Data expressions may have limitations here
                raise ValueError(
                    "List contains non-constant expressions. Ray Data expressions "
                    "currently only support lists of constant values."
                )

        return lit(elements)

    def visit_Attribute(self, node: ast.Attribute) -> "Expr":
        """Handle attribute access (e.g., for nested column names)."""
        from ray.data.expressions import col

        # For nested column names like "user.age", combine them with dots
        if isinstance(node.value, ast.Name):
            return col(f"{node.value.id}.{node.attr}")
        elif isinstance(node.value, ast.Attribute):
            # Recursively handle nested attributes
            left_expr = self.visit(node.value)
            if isinstance(left_expr, ColumnExpr):
                return col(f"{left_expr._name}.{node.attr}")

        raise ValueError(
            f"Unsupported attribute access: {node.attr}. Node details: {ast.dump(node)}"
        )

    def visit_Call(self, node: ast.Call) -> "Expr":
        """Handle function calls for operations like is_null, is_not_null, is_nan, random."""
        from ray.data.expressions import (
            BinaryExpr,
            Operation,
            UnaryExpr,
        )

        func_name = node.func.id if isinstance(node.func, ast.Name) else str(node.func)

        if func_name == "is_null":
            if len(node.args) != 1:
                raise ValueError("is_null() expects exactly one argument")
            operand = self.visit(node.args[0])
            return UnaryExpr(Operation.IS_NULL, operand)
        # Adding this conditional to keep it consistent with the current implementation,
        # of carrying Pyarrow's semantic of `is_valid`
        elif func_name == "is_valid" or func_name == "is_not_null":
            if len(node.args) != 1:
                raise ValueError(f"{func_name}() expects exactly one argument")
            operand = self.visit(node.args[0])
            return UnaryExpr(Operation.IS_NOT_NULL, operand)
        elif func_name == "is_nan":
            if len(node.args) != 1:
                raise ValueError("is_nan() expects exactly one argument")
            operand = self.visit(node.args[0])
            # Use x != x pattern for NaN detection (NaN != NaN is True)
            return BinaryExpr(Operation.NE, operand, operand)
        elif func_name == "is_in":
            if len(node.args) != 2:
                raise ValueError("is_in() expects exactly two arguments")
            left = self.visit(node.args[0])
            right = self.visit(node.args[1])
            return BinaryExpr(Operation.IN, left, right)
        elif func_name == "random":
            raise ValueError(
                "random() is not supported in string expressions. "
                "String expressions are deprecated. Please use the expression API instead: "
                "from ray.data.expressions import random; ds.filter(expr=(random(seed=42)>0.5))"
            )
        elif func_name == "uuid":
            raise ValueError(
                "uuid() is not supported in string expressions. "
                "String expressions are deprecated. Please use the expression API instead: "
                "ds.filter(expr=uuid().str.starts_with('a'))"
            )
        else:
            raise ValueError(f"Unsupported function: {func_name}")


class NativeExpressionEvaluator(_ExprVisitor[Union[BlockColumn, ScalarType]]):
    """Visitor-based expression evaluator that uses Block and BlockColumns

    This evaluator implements the visitor pattern to traverse expression trees
    and evaluate them against Block data structures. It maintains operation
    mappings in shared state and returns consistent BlockColumn types.
    """

    def __init__(self, block: Block):
        """Initialize the evaluator with a block and operation mappings.

        Args:
            block: The Block to evaluate expressions against.
        """
        self.block = block
        self.block_accessor = BlockAccessor.for_block(block)

        # Use BlockAccessor to determine operation mappings
        block_type = self.block_accessor.block_type()
        if block_type == BlockType.PANDAS:
            self.ops = _PANDAS_EXPR_OPS_MAP
        elif block_type == BlockType.ARROW:
            self.ops = _ARROW_EXPR_OPS_MAP
        else:
            raise TypeError(f"Unsupported block type: {block_type}")

    def visit_column(self, expr: ColumnExpr) -> Union[BlockColumn, ScalarType]:
        """Visit a column expression and return the column data.

        Args:
            expr: The column expression.

        Returns:
            The column data as a BlockColumn.
        """
        return self.block[expr.name]

    def visit_literal(self, expr: LiteralExpr) -> Union[BlockColumn, ScalarType]:
        """Visit a literal expression and return the literal value.

        Args:
            expr: The literal expression.

        Returns:
            The literal value.
        """
        # Given that expressions support pandas blocks, we need to return the value as is.
        # Pandas has multiple dtype_backends, so there's no guarantee on the return type.
        return expr.value

    def visit_binary(self, expr: BinaryExpr) -> Union[BlockColumn, ScalarType]:
        """Visit a binary expression and return the result of the operation.

        Args:
            expr: The binary expression.

        Returns:
            The result of the binary operation as a BlockColumn.
        """
        left_result = self.visit(expr.left)
        right_result = self.visit(expr.right)

        return self.ops[expr.op](left_result, right_result)

    def visit_unary(self, expr: UnaryExpr) -> Union[BlockColumn, ScalarType]:
        """Visit a unary expression and return the result of the operation.

        Args:
            expr: The unary expression.

        Returns:
            The result of the unary operation as a BlockColumn.
        """
        operand_result = self.visit(expr.operand)
        return self.ops[expr.op](operand_result)

    def visit_udf(self, expr: UDFExpr) -> Union[BlockColumn, ScalarType]:
        """Visit a UDF expression and return the result of the function call.

        Args:
            expr: The UDF expression.

        Returns:
            The result of the UDF call as a BlockColumn.
        """
        args = [self.visit(arg) for arg in expr.args]
        kwargs = {k: self.visit(v) for k, v in expr.kwargs.items()}

        result = expr.fn(*args, **kwargs)
        function_name = getattr(expr.fn, "__name__", type(expr.fn).__name__)

        if not isinstance(result, (pd.Series, np.ndarray, pa.Array, pa.ChunkedArray)):
            raise TypeError(
                f"UDF '{function_name}' returned invalid type {type(result).__name__}. "
                f"Expected type (pandas.Series, numpy.ndarray, pyarrow.Array, "
                f"pyarrow.ChunkedArray)"
            )

        block_type = self.block_accessor.block_type()
        if block_type == BlockType.ARROW:
            if isinstance(result, np.ndarray):
                result = convert_to_pyarrow_array(result, function_name)
            elif isinstance(result, pd.Series):
                result = pa.Array.from_pandas(result)
        elif block_type == BlockType.PANDAS and isinstance(
            result, (pa.Array, pa.ChunkedArray)
        ):
            result = result.to_pandas()

        return result

    def visit_alias(self, expr: AliasExpr) -> Union[BlockColumn, ScalarType]:
        """Visit an alias expression and return the renamed result.

        Args:
            expr: The alias expression.

        Returns:
            A Block with the data from the inner expression.
        """
        # Evaluate the inner expression
        return self.visit(expr.expr)

    def visit_case(self, expr: CaseExpr) -> Union[BlockColumn, ScalarType]:
        """Visit a CASE expression and return the value each row selects.

        Args:
            expr: The CASE expression.

        Returns:
            The selected values as a BlockColumn, or a scalar if every
            condition and value is one.
        """
        conditions = [self.visit(condition) for condition, _ in expr.when_clauses]
        values = [self.visit(value) for value in expr._values()]
        result = _case_when(*conditions, *values)
        # A CASE of constants gives a ``pa.Scalar``. Return its Python value, as
        # ``visit_literal`` does, because a pandas block can't take a ``pa.Scalar``.
        return result.as_py() if isinstance(result, pa.Scalar) else result

    def visit_star(self, expr: StarExpr) -> Union[BlockColumn, ScalarType]:
        """Visit a star expression.

        Args:
            expr: The star expression.

        Returns:
            TypeError: StarExpr cannot be evaluated as a regular expression.
        """
        # star() should not be evaluated directly - it's handled at Project level
        raise TypeError(
            "StarExpr cannot be evaluated as a regular expression. "
            "It should only be used in Project operations."
        )

    def visit_download(self, expr: DownloadExpr) -> Union[BlockColumn, ScalarType]:
        """Visit a download expression.

        Args:
            expr: The download expression.

        Returns:
            TypeError: DownloadExpr evaluation not yet implemented.
        """
        raise TypeError(
            "DownloadExpr evaluation is not yet implemented in NativeExpressionEvaluator."
        )

    def visit_monotonically_increasing_id(
        self, expr: MonotonicallyIncreasingIdExpr
    ) -> Union[BlockColumn, ScalarType]:
        """Visit a monotonically_increasing_id expression.

        Args:
            expr: The monotonically_increasing_id expression.

        Returns:
            The result of the monotonically_increasing_id expression as a BlockColumn.
        """
        ctx = TaskContext.get_current()
        assert (
            ctx is not None
        ), "TaskContext is required for monotonically_increasing_id()"

        # Key the counter by expression instance ID so that multiple expressions
        # in the same projection will have isolated row count state.
        # This is required because a single task may process multiple blocks if
        # the upstream data source does not compress the data into a single block.
        counter_key = f"_mono_id_{expr._instance_id}_counter"

        start_idx = ctx.kwargs.get(counter_key, 0)
        num_rows = self.block_accessor.num_rows()
        end_idx = start_idx + num_rows
        ctx.kwargs[counter_key] = end_idx

        # int64 (signed): upper 30 bits = task ID, lower 33 bits = row number.
        # Note end_idx is an exclusive upper bound, as the max row ID is end_idx - 1.
        ROW_BITS = 33
        TASK_BITS = 30
        if end_idx > (1 << ROW_BITS):
            raise ValueError(
                f"Cannot generate monotonically increasing IDs: row count for this task exceeds the maximum allowed value of {(1 << ROW_BITS) - 1}"
            )
        if ctx.task_idx >= (1 << TASK_BITS):
            raise ValueError(
                f"Cannot generate monotonically increasing IDs: number of tasks exceeds the maximum allowed value of {(1 << TASK_BITS) - 1}"
            )

        partition_mask = ctx.task_idx << ROW_BITS
        ids = partition_mask + np.arange(start_idx, end_idx, dtype=np.int64)

        block_type = self.block_accessor.block_type()
        if block_type == BlockType.PANDAS:
            return pd.Series(ids)
        elif block_type == BlockType.ARROW:
            return pa.array(ids)
        else:
            raise TypeError(f"Unsupported block type: {block_type}")

    def visit_random(self, expr: RandomExpr) -> Union[BlockColumn, ScalarType]:
        """Visit a random expression and return the result of the operation.

        Args:
            expr: The random expression.

        Returns:
            The result of the random operation as a BlockColumn.
        """
        from ray.data._internal.planner.plan_expression.synthetic_impl import (
            eval_random,
        )

        return eval_random(
            self.block_accessor.num_rows(),
            self.block_accessor.block_type(),
            seed=expr.seed,
            reseed_after_execution=expr.reseed_after_execution,
            instance_id=expr._instance_id,
        )

    def visit_uuid(self, expr: UUIDExpr) -> Union[BlockColumn, ScalarType]:
        """Visit a uuid expression and return the result of the operation.

        Args:
            expr: The uuid expression.

        Returns:
            The result of the uuid operation as a BlockColumn.
        """
        from ray.data._internal.planner.plan_expression.synthetic_impl import eval_uuid

        return eval_uuid(
            self.block_accessor.num_rows(), self.block_accessor.block_type()
        )


def eval_expr(expr: Expr, block: Block) -> Union[BlockColumn, ScalarType]:
    """Evaluate an expression against a block using the visitor pattern.

    Args:
        expr: The expression to evaluate.
        block: The Block to evaluate against.

    Returns:
        The evaluated result as a BlockColumn or a scalar value.
    """
    evaluator = NativeExpressionEvaluator(block)
    return evaluator.visit(expr)


def _eval_projection_without_cse(projection_exprs: List[Expr], block: Block) -> Block:
    """Evaluate a projection (list of expressions) against a block.

    Handles projection semantics including:
    - Empty projections
    - Star() expressions for preserving existing columns
    - Rename detection
    - Column ordering

    Args:
        projection_exprs: List of expressions to evaluate (may include StarExpr)
        block: The block to project

    Returns:
        A new block with the projected schema
    """
    block_accessor = BlockAccessor.for_block(block)

    # Skip projection only for schema-less empty blocks.
    if block_accessor.num_rows() == 0 and len(block_accessor.column_names()) == 0:
        return block

    # Handle simple cases early.
    if len(projection_exprs) == 0:
        return block_accessor.select([])

    input_column_names = list(block_accessor.column_names())
    # Collect input column rename map from the projection list
    input_column_rename_map = _extract_input_columns_renaming_mapping(projection_exprs)

    # Expand star expr (if any). ``Project.__post_init__`` eagerly expands
    # ``StarExpr`` to explicit ``col()`` refs whenever the
    # input schema is known, so this runtime branch is hit only on the
    # UDF-fallback path (Project on top of an opaque-schema input).
    if isinstance(projection_exprs[0], StarExpr):
        # Bucket the trailing exprs: rename ``AliasExpr``s of an input
        # column get placed into the original column's position (so the
        # output preserves on-disk column order); anything else (e.g.
        # ``with_column`` computed expressions) is appended afterwards.
        rename_exprs_by_source: Dict[str, Expr] = {}
        extra_exprs: List[Expr] = []
        for expr in projection_exprs[1:]:
            # e.g. ``col(source)._rename(new_name)`` — bucket by ``source`` for column order.
            # ``rename_exprs_by_source``: input column name -> that rename ``AliasExpr``.
            if is_rename_expr(expr) and expr.expr.name in input_column_rename_map:
                rename_exprs_by_source[expr.expr.name] = expr
            else:
                extra_exprs.append(expr)

        ordered_exprs: List[Expr] = []
        for c in input_column_names:
            if c in rename_exprs_by_source:
                ordered_exprs.append(rename_exprs_by_source.pop(c))
            elif c not in input_column_rename_map:
                ordered_exprs.append(col(c))

        # Any rename whose source column isn't in the block falls through to
        # ``extra_exprs`` so evaluation raises a "column not found" error
        # instead of silently dropping the expression.
        extra_exprs = list(rename_exprs_by_source.values()) + extra_exprs

        projection_exprs = ordered_exprs + extra_exprs

    names, output_cols = zip(*[(e.name, eval_expr(e, block)) for e in projection_exprs])

    # This clumsy workaround is necessary to be able to fill in Pyarrow tables
    # that has to be "seeded" from existing table with N rows, and couldn't be
    # started from a truly empty table.
    #
    # TODO fix
    new_block = BlockAccessor.for_block(block).fill_column("__stub__", None)
    new_block = BlockAccessor.for_block(new_block).drop(input_column_names)

    for name, output_col in zip(names, output_cols):
        new_block = BlockAccessor.for_block(new_block).fill_column(name, output_col)

    return BlockAccessor.for_block(new_block).drop(["__stub__"])


def _drop_cse_temp_columns(block: Block, temp_columns: List[str]) -> Block:
    block_accessor = BlockAccessor.for_block(block)
    drop_columns = [
        name for name in temp_columns if name in block_accessor.column_names()
    ]
    if not drop_columns:
        return block
    return block_accessor.drop(drop_columns)


def eval_projection(
    projection_exprs: List[Expr],
    block: Block,
    *,
    common_sub_exprs: Optional[List[Expr]] = None,
) -> Block:
    """Evaluate a projection (list of expressions) against a block.

    If CSE common expressions are provided, they are evaluated first into
    temporary columns on a working block. Visible projection expressions are
    then evaluated against that working block.
    """
    block_accessor = BlockAccessor.for_block(block)

    # Skip projection only for schema-less empty blocks. Evaluating the CSE
    # common expressions against such a block would raise a KeyError (there
    # are no columns to resolve against), so short-circuit before the CSE
    # branch, mirroring the guard in ``_eval_projection_without_cse``.
    if block_accessor.num_rows() == 0 and len(block_accessor.column_names()) == 0:
        return block

    if not common_sub_exprs:
        return _eval_projection_without_cse(projection_exprs, block)

    working_block = block
    for common_expr in common_sub_exprs:
        assert common_expr.name is not None
        working_block = BlockAccessor.for_block(working_block).fill_column(
            common_expr.name,
            eval_expr(common_expr, working_block),
        )

    output_block = _eval_projection_without_cse(projection_exprs, working_block)
    temp_columns = [expr.name for expr in common_sub_exprs]
    return _drop_cse_temp_columns(output_block, temp_columns)
