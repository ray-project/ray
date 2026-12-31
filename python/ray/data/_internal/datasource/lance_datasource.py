import copy
from typing import TYPE_CHECKING, Any, Dict, Iterator, List, Optional, Tuple, Union

import numpy as np

from ray._common.retry import call_with_retry
from ray.data._internal.object_extensions.arrow import _contains_pickle_object_type
from ray.data._internal.util import _check_import
from ray.data.block import BlockMetadata
from ray.data.context import DataContext
from ray.data.datasource.datasource import Datasource, ReadTask
from ray.data.expressions import ColumnExpr, Expr

if TYPE_CHECKING:
    import pyarrow


# Only these options are known to preserve unfiltered fragment row counts.
# Unknown options must not produce a potentially incorrect exact count.
_ROW_COUNT_PRESERVING_SCANNER_OPTIONS = {
    "columns",
    "fragments",
    "batch_size",
    "batch_size_bytes",
    "batch_readahead",
    "fragment_readahead",
    "scan_in_order",
    "prefilter",
    "with_row_id",
    "with_row_address",
    "use_stats",
    "io_buffer_size",
    "late_materialization",
    "blob_handling",
    "use_scalar_index",
    "scan_stats_callback",
    "strict_batch_size",
    "order_by",
    "disable_scoring_autoprojection",
}


# Options with ordinary scan output. Search, generated columns and unknown
# options keep the original scanner and the Project above it.
_PROJECTION_SCANNER_OPTIONS = {
    "columns",
    "filter",
    "fragments",
    "batch_size",
    "batch_size_bytes",
    "batch_readahead",
    "fragment_readahead",
    "scan_in_order",
    "io_buffer_size",
    "use_stats",
    "late_materialization",
    "use_scalar_index",
    "scan_stats_callback",
    "strict_batch_size",
}


def _contains_lance_blob(field: "pyarrow.Field") -> bool:
    # The default scanner returns descriptors for blobs, whose Arrow type
    # differs from the dataset field's storage type.
    if (field.metadata or {}).get(b"lance-encoding:blob") == b"true" or getattr(
        field.type, "extension_name", None
    ) == "lance.blob.v2":
        return True
    return any(
        _contains_lance_blob(field.type.field(i)) for i in range(field.type.num_fields)
    )


class LanceDatasource(Datasource):
    """Lance datasource, for reading Lance dataset."""

    def __init__(
        self,
        uri: Union[str, List[str]],
        version: Optional[Union[int, str]] = None,
        columns: Optional[List[str]] = None,
        filter: Optional[str] = None,
        storage_options: Optional[Dict[str, str]] = None,
        scanner_options: Optional[Dict[str, Any]] = None,
    ):
        super().__init__()
        _check_import(self, module="lance", package="pylance")

        import lance

        self._projection_map = None
        if isinstance(uri, str):
            self.uris = [uri]
        else:
            self.uris = list(uri)
        if len(self.uris) == 0:
            raise ValueError("`uri` must not be empty.")
        self.scanner_options = dict(scanner_options or {})
        if columns is not None:
            self.scanner_options["columns"] = columns
        if filter is not None:
            self.scanner_options["filter"] = filter
        self.storage_options = storage_options
        self.lance_datasets = [
            lance.dataset(uri=u, version=version, storage_options=storage_options)
            for u in self.uris
        ]
        # Use the dataset-level (not fragment-level) schema: Lance fills nulls
        # for columns missing from older fragments under schema evolution, so
        # only the dataset schema is a correct output contract.
        if len(self.lance_datasets) > 1:
            from ray.data._internal.util import unify_schemas_with_validation

            self._schema = unify_schemas_with_validation(
                [ds.schema for ds in self.lance_datasets]
            )
        else:
            self._schema = self.lance_datasets[0].schema

        self._supports_projection = self._is_plain_scan()
        explicit = self.scanner_options.get("columns")
        if self._supports_projection and explicit is not None:
            self._supports_projection = isinstance(explicit, list) and self._can_select(
                explicit
            )
            if self._supports_projection:
                self.scanner_options["columns"] = list(explicit)
                self._schema = self._selected_schema(explicit)

        data_context = DataContext.get_current()
        lance_config = data_context.lance_config
        match = []
        match.extend(lance_config.read_fragments_errors_to_retry)
        match.extend(data_context.retried_io_errors)
        self._retry_params = {
            "description": "read lance fragments",
            "match": match,
            "max_attempts": lance_config.read_fragments_max_attempts,
            "max_backoff_s": lance_config.read_fragments_retry_max_backoff_s,
        }

    def supports_predicate_pushdown(self) -> bool:
        return True

    def _is_plain_scan(self) -> bool:
        import pyarrow as pa
        import pyarrow.compute as pc

        schema = self._schema
        predicate = self.scanner_options.get("filter")
        return (
            self.scanner_options.keys() <= _PROJECTION_SCANNER_OPTIONS
            and (predicate is None or isinstance(predicate, (str, pc.Expression)))
            and isinstance(schema, pa.Schema)
            and len(schema.names) == len(set(schema.names))
            # Keep the existing read-time check on the original columns.
            and not any(
                _contains_pickle_object_type(f.type) or _contains_lance_blob(f)
                for f in schema
            )
            and all(
                ds.schema.equals(schema, check_metadata=True)
                for ds in self.lance_datasets
            )
        )

    def _can_select(self, names: List[str]) -> bool:
        return (
            bool(names)
            and all(
                isinstance(name, str)
                and name.isidentifier()
                and self._schema.get_field_index(name) >= 0
                and (self._projection_map is None or name in self._projection_map)
                for name in names
            )
            and len(names) == len(set(names))
        )

    def _selected_schema(self, names: List[str]) -> "pyarrow.Schema":
        import pyarrow as pa

        return pa.schema(
            [self._schema.field(name) for name in names], metadata=self._schema.metadata
        )

    def supports_projection_pushdown(self) -> bool:
        return self._supports_projection

    def _can_pushdown_projection(self, exprs: List[Expr]) -> bool:
        return all(isinstance(expr, ColumnExpr) for expr in exprs) and self._can_select(
            [expr.name for expr in exprs]
        )

    def apply_projection(
        self, projection_map: Optional[Dict[str, str]]
    ) -> "LanceDatasource":
        if projection_map is None:
            return self
        names = list(projection_map)
        if not self._supports_projection or not self._can_select(names):
            return self
        # Names refer to the current visible schema. The downstream selection
        # defines the new order even when a previous projection reordered it.
        clone = copy.copy(self)
        clone._projection_map = {name: name for name in names}
        return clone

    def _for_checkpoint_filter(
        self, id_column: str, *, custom_filter: bool
    ) -> "LanceDatasource":
        """Supply restore dependencies within the original user-selected columns."""
        if self._projection_map is None or (
            not custom_filter and id_column in self._projection_map
        ):
            return self
        clone = copy.copy(self)
        clone._projection_map = None
        if not custom_filter:
            # The default filter only needs the ID in addition to the output.
            names = [*self._projection_map, id_column]
            if clone._can_select(names):
                clone._projection_map = {name: name for name in names}
        return clone

    def apply_predicate(self, predicate_expr: Expr) -> "LanceDatasource":
        if self._projection_map is not None:
            from ray.data._internal.planner.plan_expression.expression_visitors import (
                get_column_references,
            )

            # A subsequent Ray Filter cannot see fields removed by a Project.
            # Filters already attached to the scanner keep their native scope.
            if not set(get_column_references(predicate_expr)).issubset(
                self._projection_map
            ):
                return self
        return super().apply_predicate(predicate_expr)

    def get_read_tasks(
        self,
        parallelism: int,
        per_task_row_limit: Optional[int] = None,
        data_context: Optional["DataContext"] = None,
    ) -> List[ReadTask]:
        read_tasks = []
        # Explicit columns belong to the source. Automatic columns belong to
        # this read and can move past a restore filter without reopening Lance.
        columns = self._get_data_columns()
        schema = self._schema if columns is None else self._selected_schema(columns)

        # Combine the pushed predicate with the scanner's filter for data scans.
        filter_expr = (
            str(self._predicate_expr.to_pyarrow())
            if self._predicate_expr is not None
            else None
        )
        filter_from_arg = self.scanner_options.get("filter")
        if filter_from_arg is not None:
            filter_expr = (
                filter_from_arg
                if filter_expr is None
                else f"({filter_expr}) AND ({filter_from_arg})"
            )

        fragments_override = self.scanner_options.get("fragments")
        if fragments_override is not None and len(self.lance_datasets) > 1:
            raise ValueError(
                "scanner_options['fragments'] is not supported when reading "
                "multiple Lance datasets."
            )
        if fragments_override is not None:
            fragments_per_dataset = [fragments_override]
        else:
            fragments_per_dataset = [
                lance_ds.get_fragments() for lance_ds in self.lance_datasets
            ]

        total_fragments = sum(len(fragments) for fragments in fragments_per_dataset)
        if total_fragments == 0:
            return read_tasks

        fragment_entries = [
            (lance_ds, fragment)
            for lance_ds, fragments in zip(self.lance_datasets, fragments_per_dataset)
            for fragment in fragments
        ]

        def _make_read_fn(groups, opts, retry, schema):
            return lambda: _read_fragments_with_retry(groups, opts, retry, schema)

        # Cap at the fragment count, since we can't create more non-empty read tasks
        # than fragments. Guard against parallelism <= 0 to avoid ZeroDivisionError
        # in np.array_split.
        num_read_tasks = max(1, min(parallelism, total_fragments))
        for chunk_indices in np.array_split(range(total_fragments), num_read_tasks):
            if len(chunk_indices) <= 0:
                continue

            dataset_fragment_groups = []
            current_lance_ds = None
            current_fragment_ids = []
            chunk_fragments = []
            for index in chunk_indices:
                lance_ds, fragment = fragment_entries[index]
                if current_lance_ds is not None and lance_ds is not current_lance_ds:
                    dataset_fragment_groups.append(
                        (current_lance_ds, current_fragment_ids)
                    )
                    current_fragment_ids = []
                current_lance_ds = lance_ds
                current_fragment_ids.append(fragment.metadata.id)
                chunk_fragments.append(fragment)
            if current_lance_ds is not None:
                dataset_fragment_groups.append((current_lance_ds, current_fragment_ids))

            num_rows = self._get_read_task_num_rows(chunk_fragments, filter_expr)
            input_files = [
                data_file.path()
                for fragment in chunk_fragments
                for data_file in fragment.data_files()
            ]

            metadata = BlockMetadata(
                num_rows=num_rows,
                size_bytes=None,
                input_files=input_files,
                exec_stats=None,
            )
            # Use a copy per task to avoid mutation races when tasks run in parallel.
            task_scanner_options = dict(self.scanner_options)
            if columns is not None:
                task_scanner_options["columns"] = columns
            if filter_expr is not None:
                task_scanner_options["filter"] = filter_expr
            retry_params = self._retry_params

            read_task = ReadTask(
                _make_read_fn(
                    dataset_fragment_groups,
                    task_scanner_options,
                    retry_params,
                    schema,
                ),
                metadata,
                schema=schema,
                per_task_row_limit=per_task_row_limit,
            )
            read_tasks.append(read_task)
        return read_tasks

    def _get_read_task_num_rows(
        self,
        fragments: List[Any],
        filter_expr: Any,
    ) -> Optional[int]:
        if filter_expr is not None:
            # Planning can request read tasks repeatedly, including before an
            # early-terminating read. Let execution determine filtered counts
            # instead of scanning the predicate columns during planning.
            return None

        for key, value in self.scanner_options.items():
            if key in {"fast_search", "include_deleted_rows"} and value is False:
                continue
            if value is not None and key not in _ROW_COUNT_PRESERVING_SCANNER_OPTIONS:
                # Search, limits, offsets, and other row-set modifiers cannot use
                # fragment live-row counts. Determine the count during execution.
                return None

        return sum(fragment.count_rows() for fragment in fragments)

    def estimate_inmemory_data_size(self) -> Optional[int]:
        # TODO(chengsu): Add memory size estimation to improve auto-tune of parallelism.
        return None


def _read_fragments_with_retry(
    dataset_fragment_groups,
    scanner_options,
    retry_params,
    schema,
) -> Iterator["pyarrow.Table"]:
    return call_with_retry(
        lambda: _read_fragments(dataset_fragment_groups, scanner_options, schema),
        **retry_params,
    )


def _read_fragments(
    dataset_fragment_groups: List[Tuple[Any, List[int]]],
    scanner_options,
    schema,
) -> Iterator["pyarrow.Table"]:
    """Read Lance fragments in batches.

    NOTE: Use fragment ids, instead of fragments as parameter, because pickling
    LanceFragment is expensive.
    """
    import pyarrow

    for lance_ds, fragment_ids in dataset_fragment_groups:
        fragments = [lance_ds.get_fragment(id) for id in fragment_ids]
        task_scanner_options = dict(scanner_options)
        task_scanner_options["fragments"] = fragments
        scanner = lance_ds.scanner(**task_scanner_options)
        for batch in scanner.to_reader():
            table = pyarrow.Table.from_batches([batch])
            table = _fill_missing_columns(table, schema, task_scanner_options)
            yield table


def _fill_missing_columns(table, schema, scanner_options) -> "pyarrow.Table":
    """Null-fill and reorder each block to the unified ReadTask schema; skipped under `columns=` projection."""
    if scanner_options.get("columns") is not None:
        # Projection already trims to the requested columns.
        return table
    import pyarrow as pa

    missing = [f.name for f in schema if f.name not in table.schema.names]
    if missing:
        for name in missing:
            table = table.append_column(
                name, pa.nulls(len(table), type=schema.field(name).type)
            )
    # Scanners return columns out of unified-schema order; reorder via select.
    if table.schema.names != schema.names:
        table = table.select(schema.names)
    return table
