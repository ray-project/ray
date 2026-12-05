"""Shared utilities for stages."""

from typing import Any, Dict, List, Union

import numpy as np


def truncate_str(s: str, max_length: int, suffix: str = "...[truncated]") -> str:
    """Truncate a string to max_length, appending suffix if truncated."""
    if len(s) <= max_length:
        return s
    return s[:max_length] + suffix


def is_missing(value: Any) -> bool:
    """Whether a row value is missing.

    Ray Data stores `None` as NaN in a column whose other rows hold arrays.
    """
    return value is None or (isinstance(value, float) and np.isnan(value))


def maybe_convert_ndarray_to_list(
    params: Union[np.ndarray, List[Any], Dict[str, Any]]
) -> Union[List[Any], Dict[str, Any]]:
    """Convert all ndarray to list in the params. This is because Ray Data
    by default converts all lists to ndarrays when passing data around, but
    vLLM expects lists.

    Args:
        params: The parameters to convert.

    Returns:
        The converted parameters.
    """
    if isinstance(params, dict):
        return {k: maybe_convert_ndarray_to_list(v) for k, v in params.items()}
    elif isinstance(params, list):
        return [maybe_convert_ndarray_to_list(v) for v in params]
    elif isinstance(params, np.ndarray):
        return params.tolist()
    return params


def drop_none_values(params: Any) -> Any:
    """Recursively drop dict entries whose value is None.

    When rows in one block carry different nested dicts (for example different
    JSON schemas in ``structured_outputs``), Arrow unifies them into one struct
    type, and each row comes back with the other rows' keys set to None. A schema
    such as ``{"properties": {"name": {...}, "status": None}}`` is invalid, so the
    structured output backend rejects it. Arrow can't tell these keys from a key
    the user set to None on purpose, so both are dropped. None items inside lists
    are kept, so ``"enum": ["a", None]`` is unchanged.

    Args:
        params: The parameters to clean.

    Returns:
        The parameters without None-valued dict entries.
    """
    if isinstance(params, dict):
        return {k: drop_none_values(v) for k, v in params.items() if v is not None}
    if isinstance(params, list):
        return [drop_none_values(v) for v in params]
    return params


def to_token_id_list(value: Any, name: str) -> List[int]:
    """Validate that `value` is a list of integer token IDs and return it as one.

    Args:
        value: A list or ndarray of token IDs.
        name: The column name, used in error messages.

    Returns:
        The token IDs as a list of Python ints.
    """
    value = maybe_convert_ndarray_to_list(value)
    if not isinstance(value, list) or not all(
        isinstance(token_id, (int, np.integer)) and not isinstance(token_id, bool)
        for token_id in value
    ):
        raise ValueError(f"'{name}' must be a list of integer token IDs.")
    return [int(token_id) for token_id in value]
