import dataclasses
from dataclasses import asdict, fields
from typing import Awaitable, Callable, List, Optional, Tuple

import aiohttp.web

from ray.dashboard.optional_utils import rest_response
from ray.dashboard.runtime_env_redaction import (
    redact_state_rows,
    should_redact_runtime_env,
)
from ray.dashboard.utils import HTTPStatusCode
from ray.util.state.common import (
    DEFAULT_LIMIT,
    DEFAULT_RPC_TIMEOUT,
    RAY_MAX_LIMIT_FROM_API_SERVER,
    ListApiOptions,
    ListApiResponse,
    PredicateType,
    StateSchema,
    SummaryApiOptions,
    SummaryApiResponse,
    SupportedFilterType,
    filter_fields,
)
from ray.util.state.exception import DataSourceUnavailable
from ray.util.state.util import convert_string_to_type


def do_reply(
    status_code: HTTPStatusCode, error_message: str, result: ListApiResponse, **kwargs
):
    return rest_response(
        status_code=status_code,
        message=error_message,
        result=result,
        convert_google_style=False,
        **kwargs,
    )


async def handle_list_api(
    list_api_fn: Callable[[ListApiOptions], Awaitable[ListApiResponse]],
    req: aiohttp.web.Request,
):
    try:
        result = asdict(await list_api_fn(option=options_from_req(req)))
        if should_redact_runtime_env(req):
            result["result"] = redact_state_rows(result["result"])
        return do_reply(
            status_code=HTTPStatusCode.OK,
            error_message="",
            result=result,
        )
    except ValueError as e:
        return do_reply(
            status_code=HTTPStatusCode.BAD_REQUEST,
            error_message=str(e),
            result=None,
        )
    except DataSourceUnavailable as e:
        return do_reply(
            status_code=HTTPStatusCode.INTERNAL_ERROR,
            error_message=str(e),
            result=None,
        )


def _get_filters_from_req(
    req: aiohttp.web.Request,
) -> List[Tuple[str, PredicateType, SupportedFilterType]]:
    filter_keys = req.query.getall("filter_keys", [])
    filter_predicates = req.query.getall("filter_predicates", [])
    filter_values = req.query.getall("filter_values", [])
    assert len(filter_keys) == len(filter_values)
    filters = []
    for key, predicate, val in zip(filter_keys, filter_predicates, filter_values):
        filters.append((key, predicate, val))
    return filters


def options_from_req(req: aiohttp.web.Request) -> ListApiOptions:
    """Obtain `ListApiOptions` from the aiohttp request."""
    limit = int(
        req.query.get("limit") if req.query.get("limit") is not None else DEFAULT_LIMIT
    )

    if limit > RAY_MAX_LIMIT_FROM_API_SERVER:
        raise ValueError(
            f"Given limit {limit} exceeds the supported "
            f"limit {RAY_MAX_LIMIT_FROM_API_SERVER}. Use a lower limit, or set the "
            f"`RAY_MAX_LIMIT_FROM_API_SERVER` environment variable to a larger value."
        )

    timeout = int(req.query.get("timeout", 30))
    filters = _get_filters_from_req(req)
    detail = convert_string_to_type(req.query.get("detail", False), bool)
    exclude_driver = convert_string_to_type(req.query.get("exclude_driver", True), bool)

    return ListApiOptions(
        limit=limit,
        timeout=timeout,
        filters=filters,
        detail=detail,
        exclude_driver=exclude_driver,
    )


def summary_options_from_req(req: aiohttp.web.Request) -> SummaryApiOptions:
    timeout = int(req.query.get("timeout", DEFAULT_RPC_TIMEOUT))
    filters = _get_filters_from_req(req)
    summary_by = req.query.get("summary_by", None)
    return SummaryApiOptions(timeout=timeout, filters=filters, summary_by=summary_by)


class _InvalidFilterValue(ValueError):
    """A filter value could not be converted to the column's scalar type."""


async def handle_summary_api(
    summary_fn: Callable[[SummaryApiOptions], SummaryApiResponse],
    req: aiohttp.web.Request,
):
    try:
        result = await summary_fn(option=summary_options_from_req(req))
    except _InvalidFilterValue as e:
        return do_reply(
            status_code=HTTPStatusCode.BAD_REQUEST,
            error_message=str(e),
            result=None,
        )
    return do_reply(
        status_code=HTTPStatusCode.OK,
        error_message="",
        result=asdict(result),
    )


_OPTIONAL_FILTER_TYPES = {
    Optional[int]: int,
    Optional[float]: float,
    Optional[bool]: bool,
}


def convert_filters_type(
    filter: List[Tuple[str, PredicateType, SupportedFilterType]],
    schema: StateSchema,
) -> List[Tuple[str, PredicateType, SupportedFilterType]]:
    """Convert filter values to the scalar types declared by the state schema.

    Both the CLI and SDK send filter values as HTTP query strings. Convert
    them before applying either predicate, even for nullable columns.

    Args:
        filter: A list of (key, predicate, value) tuples.
        schema: The state schema. It is used to infer the type of the column for filter.

    Returns:
        A new list of filters with correct types that match the schema.
    """
    if not filter:
        return []

    new_filter = []
    filterable_columns = schema.filterable_columns()
    if dataclasses.is_dataclass(schema):
        # Keep all fields so existing scalar validation runs before row matching.
        schema = {field.name: field.type for field in fields(schema)}
    else:
        schema = schema.schema_dict()

    for col, predicate, val in filter:
        column_type = schema.get(col)
        if isinstance(val, str) and col.lower() in filterable_columns:
            # Only parse text for optional fields. Direct manager calls can
            # supply numbers that must be compared without coercion.
            column_type = schema.get(col.lower())
            column_type = _OPTIONAL_FILTER_TYPES.get(column_type, column_type)
        if column_type is not None:
            try:
                already_typed = isinstance(val, column_type)
            except TypeError:
                # Calling `isinstance` to the Literal type raises a TypeError.
                # Ignore this case.
                pass
            else:
                if already_typed:
                    # Do nothing.
                    pass
                elif column_type is int or column_type == "integer":
                    try:
                        val = convert_string_to_type(val, int)
                    except ValueError:
                        raise _InvalidFilterValue(
                            f"Invalid filter `--filter '{col}{predicate}{val}'`. "
                            f"Expected an integer, e.g. `--filter '{col}{predicate}123'`."
                        )
                elif column_type is float or column_type == "number":
                    try:
                        val = convert_string_to_type(
                            val,
                            float,
                        )
                    except ValueError:
                        raise _InvalidFilterValue(
                            f"Invalid filter `--filter '{col}{predicate}{val}'`. "
                            f"Expected a float, e.g. `--filter '{col}{predicate}1.5'`."
                        )
                elif column_type is bool or column_type == "boolean":
                    try:
                        val = convert_string_to_type(val, bool)
                    except ValueError:
                        raise _InvalidFilterValue(
                            f"Invalid filter `--filter '{col}{predicate}{val}'`. "
                            "Expected True, true, 1, False, false, or 0."
                        )
        new_filter.append((col, predicate, val))
    return new_filter


def do_filter(
    data: List[dict],
    filters: List[Tuple[str, PredicateType, SupportedFilterType]],
    state_dataclass: StateSchema,
    detail: bool,
) -> List[dict]:
    """Return the filtered data given filters.

    Args:
        data: A list of state data.
        filters: A list of KV tuple to filter data (key, val). The data is filtered
            if data[key] != val.
        state_dataclass: The state schema.
        detail: If True, include detail-only columns; otherwise drop them.

    Returns:
        A list of filtered state data in dictionary. Each state data's
        unnecessary columns are filtered by the given state_dataclass schema.
    """
    filters = convert_filters_type(filters, state_dataclass)
    result = []
    for datum in data:
        match = True
        for filter_column, filter_predicate, filter_value in filters:
            filterable_columns = state_dataclass.filterable_columns()
            filter_column = filter_column.lower()
            if filter_column not in filterable_columns:
                raise ValueError(
                    f"The given filter column {filter_column} is not supported. "
                    "Enter filters with –-filter key=value "
                    "or –-filter key!=value "
                    f"Supported filter columns: {filterable_columns}"
                )

            if filter_column not in datum:
                match = False
            elif filter_predicate == "=":
                if isinstance(filter_value, str) and isinstance(
                    datum[filter_column], str
                ):
                    # Case insensitive match for string filter values.
                    match = datum[filter_column].lower() == filter_value.lower()
                elif isinstance(filter_value, str) and isinstance(
                    datum[filter_column], bool
                ):
                    match = datum[filter_column] == convert_string_to_type(
                        filter_value, bool
                    )
                elif isinstance(filter_value, str) and isinstance(
                    datum[filter_column], int
                ):
                    match = datum[filter_column] == convert_string_to_type(
                        filter_value, int
                    )
                else:
                    match = datum[filter_column] == filter_value
            elif filter_predicate == "!=":
                if isinstance(filter_value, str) and isinstance(
                    datum[filter_column], str
                ):
                    match = datum[filter_column].lower() != filter_value.lower()
                else:
                    match = datum[filter_column] != filter_value
            else:
                raise ValueError(
                    f"Unsupported filter predicate {filter_predicate} is given. "
                    "Available predicates: =, !=."
                )

            if not match:
                break

        if match:
            result.append(filter_fields(datum, state_dataclass, detail))
    return result
