import math
from contextlib import ExitStack, closing
from functools import partial
from itertools import groupby
from typing import Any, Dict, Iterator, List, Optional, Sequence, cast

import pyarrow as pa
import pyarrow.dataset as pds
from pyarrow.fs import FileSystem, LocalFileSystem
from typing_extensions import override

from ray._common.retry import call_with_retry
from ray.data._internal.arrow_block import (
    _BATCH_SIZE_PRESERVING_STUB_COL_NAME,
    ArrowBlockAccessor,
)
from ray.data._internal.datasource_v2.common.file_reader import (
    _ARROW_DEFAULT_BATCH_SIZE,
    FileFormat,
    FileReader,
)
from ray.data._internal.datasource_v2.common.partitioning_utils import (
    _evaluate_path_predicate,
)
from ray.data._internal.datasource_v2.common.pushdown_utils import (
    _split_predicate_by_columns,
)
from ray.data._internal.datasource_v2.formats.orc.orc_batch_size_estimator import (
    estimate_batch_size,
)
from ray.data._internal.datasource_v2.formats.orc.orc_metadata import (
    OrcFileMetadata,
    OrcStripeMetadata,
    orc_read_unit_id,
    physical_columns,
    read_orc_layout,
)
from ray.data._internal.datasource_v2.interfaces.file_manifest import (
    FileChunk,
    FileManifest,
)
from ray.data._internal.datasource_v2.interfaces.read_units import ReadUnit
from ray.data._internal.datasource_v2.interfaces.synthesized_columns import (
    ReadUnitPosition,
    SynthesizedColumn,
)
from ray.data._internal.object_extensions.arrow import raise_on_pickle_object_columns
from ray.data._internal.planner.plan_expression.expression_visitors import (
    get_column_references,
)
from ray.data._internal.util import iterate_with_retry
from ray.data.context import DataContext
from ray.data.datasource.partitioning import Partitioning
from ray.data.expressions import Expr
from ray.util.annotations import DeveloperAPI


@DeveloperAPI
class OrcFileReader(FileReader):
    """Read ORC files in batches using PyArrow Dataset fragments.

    Manifest chunks select physical stripes. Whole files retain Arrow batch
    streaming; selected stripes use Arrow's existing stripe decoder.
    Path-derived partition values take precedence over same-named file columns
    and are synthesized before filtering and projection.
    """

    def __init__(
        self,
        format: FileFormat,
        batch_size: Optional[int] = None,
        columns: Optional[List[str]] = None,
        predicate: Optional[Expr] = None,
        limit: Optional[int] = None,
        filesystem: Optional[FileSystem] = None,
        partitioning: Optional[Partitioning] = None,
        ignore_prefixes: Optional[List[str]] = None,
        synthesized_columns: Sequence[SynthesizedColumn] = (),
        schema: Optional[pa.Schema] = None,
        target_block_size: Optional[int] = None,
    ):
        """Initialize the ORC reader.

        Args:
            format: File format passed to the base reader.
            batch_size: Explicit batch row count, which takes priority over estimates.
            columns: Columns to read, or None for all columns.
            predicate: Row filter applied during reading.
            limit: Maximum number of output rows.
            filesystem: Filesystem used to open files.
            partitioning: Path-derived partition columns.
            ignore_prefixes: File name prefixes ignored by PyArrow.
            synthesized_columns: Columns appended after reading.
            schema: Unified schema for file reads and partition values.
            target_block_size: Target output batch size in bytes when batch_size
                is unset. Observed batches refine subsequent read() calls.
        """
        super().__init__(
            format=format,
            batch_size=(
                batch_size if batch_size is not None else _ARROW_DEFAULT_BATCH_SIZE
            ),
            columns=columns,
            predicate=predicate,
            limit=limit,
            filesystem=filesystem,
            partitioning=partitioning,
            ignore_prefixes=ignore_prefixes,
            synthesized_columns=synthesized_columns,
            schema=schema,
        )
        self._explicit_batch_size = batch_size
        self._target_block_size = target_block_size
        self._sampled_batch_size: Optional[int] = None

    @override
    def _resolve_batch_size(self, dataset: pds.Dataset, manifest: FileManifest) -> int:
        """Use explicit rows, cached feedback, footer statistics, or the default."""
        if self._explicit_batch_size is not None:
            return self._explicit_batch_size
        if self._sampled_batch_size is not None:
            return self._sampled_batch_size
        if self._target_block_size is None:
            return _ARROW_DEFAULT_BATCH_SIZE

        batch_size = _ARROW_DEFAULT_BATCH_SIZE
        fragment = next(dataset.get_fragments(), None)
        if fragment is not None:
            excluded = {column.name for column in self._synthesized_columns}
            if self._partition_parser is not None:
                excluded.update(self._partition_parser(fragment.path))
            estimated = estimate_batch_size(
                fragment,
                self._columns,
                self._target_block_size,
                schema=self._file_dataset_schema,
                excluded_columns=tuple(excluded),
            )
            if estimated is not None:
                batch_size = estimated
        self._sampled_batch_size = batch_size
        return batch_size

    @override
    def read(self, input_split: FileManifest) -> Iterator[pa.Table]:
        """Keep the declared order after per-file partition synthesis."""
        schema = self._schema
        for table in super().read(input_split):
            if self._columns is None and schema is not None:
                produced = set(table.column_names)
                schema_names = schema.names
                schema_name_set = set(schema_names)
                column_names = [name for name in schema_names if name in produced]
                column_names.extend(
                    name for name in table.column_names if name not in schema_name_set
                )
                table = table.select(column_names)
            yield table

    @override
    def _read_fragment_batches(self, dataset, scanner_kwargs, manifest):
        if all(m is None for m in manifest.file_chunk_metadatas):
            yield from super()._read_fragment_batches(dataset, scanner_kwargs, manifest)
            return
        fragments = {f.path: f for f in dataset.get_fragments()}
        entries = zip(manifest.paths, manifest.file_chunk_metadatas)
        for (path, whole), group in groupby(
            entries, key=lambda item: (item[0], item[1] is None)
        ):
            if whole:
                yield from super()._read_fragments_sequential(
                    (self._get_whole_file_fragment(fragments[path]) for _ in group),
                    scanner_kwargs,
                )
            else:
                yield from self._read_stripes(
                    path, (metadata for _, metadata in group), scanner_kwargs
                )

    def _read_stripes(self, path, metadatas, scanner_kwargs):
        import pyarrow.orc as orc

        filesystem = self._filesystem or LocalFileSystem()
        reader = layout = None
        ctx = DataContext.get_current()
        with ExitStack() as inputs:

            def open_reader():
                nonlocal reader, layout
                if reader is None:
                    try:
                        source = inputs.enter_context(filesystem.open_input_file(path))
                        owner = orc.ORCFile(source)
                        actual = read_orc_layout(owner, path, source.size())
                        if layout is not None and actual != layout:
                            raise ValueError(f"ORC layout changed for {path}")
                        reader, layout = owner, actual
                    except BaseException:
                        inputs.close()
                        raise
                return reader

            def read(stripe):
                nonlocal reader
                try:
                    yield from self._iter_stripe_tables(
                        open_reader(), path, stripe, scanner_kwargs
                    )
                except BaseException:
                    inputs.close()
                    reader = None
                    raise

            call_with_retry(
                open_reader,
                description=f"open ORC {path}",
                match=ctx.retried_io_errors,
                max_attempts=ctx.io_retry_max_attempts,
            )
            layout = cast(OrcFileMetadata, layout)
            stripes = layout.stripes
            assert stripes is not None
            for metadata in metadatas:
                run = FileChunk.from_metadata(metadata)
                indices = run.unit_ids
                if any(not 0 <= i < len(stripes) for i in indices):
                    raise ValueError(f"Invalid ORC stripe assignment for {path}")
                if sum(stripes[i].num_rows for i in indices) != run.num_rows:
                    raise ValueError(f"ORC layout changed for {path}")
                if len(set(indices)) != len(indices):
                    raise ValueError(f"Duplicate ORC stripe assignments for {path}")
                for index in indices:
                    stripe = stripes[index]
                    unit = ReadUnit(
                        id=orc_read_unit_id(path, index),
                        source=path,
                        index=index,
                        count=len(stripes),
                        num_rows=stripe.num_rows,
                    )
                    cursor = 0
                    with closing(
                        iterate_with_retry(
                            partial(read, stripe),
                            f"read ORC unit {unit.id}",
                            match=ctx.retried_io_errors,
                            max_attempts=ctx.io_retry_max_attempts,
                        )
                    ) as batches:
                        for table in batches:
                            if table.num_rows:
                                yield table, ReadUnitPosition(
                                    unit, cursor, stripe.row_offset
                                )
                                cursor += table.num_rows

    def _iter_stripe_tables(
        self, reader, path, stripe: OrcStripeMetadata, scanner_kwargs
    ):
        def scan(schema, kwargs):
            columns = physical_columns(reader.schema, kwargs["columns"])
            # Empty read_stripe projections lose row counts on released Arrow.
            # Use the validated footer count without decoding any file column.
            if columns:
                try:
                    batch = reader.read_stripe(stripe.index, columns=columns)
                except (AttributeError, NotImplementedError) as error:
                    raise RuntimeError(f"Cannot read ORC stripe for {path}") from error
                table = pa.Table.from_batches([batch])
            else:
                table = pa.table(
                    {_BATCH_SIZE_PRESERVING_STUB_COL_NAME: pa.nulls(stripe.num_rows)}
                )
            raise_on_pickle_object_columns(table)
            fragment = next(pds.dataset(table).get_fragments())
            yield from fragment.scanner(schema=schema, **kwargs).scan_batches()

        yield from self._scan_tables(path, reader.schema, scanner_kwargs, scan)

    @override
    def _iter_fragment_tables(
        self, fragment: pds.Fragment, scanner_kwargs: dict
    ) -> Iterator[pa.Table]:
        """Read one ORC fragment and apply its path-derived partition values.

        PyArrow reads physical columns and evaluates data predicates. Partition
        values are synthesized from the path, then any residual predicate is
        evaluated on the resulting table.
        """
        if self._partition_parser is None:
            yield from super()._iter_fragment_tables(fragment, scanner_kwargs)
            return

        yield from self._scan_tables(
            fragment.path,
            fragment.physical_schema,
            scanner_kwargs,
            lambda schema, kwargs: fragment.scanner(
                schema=schema, **kwargs
            ).scan_batches(),
        )

    def _scan_tables(
        self,
        path: str,
        physical_schema: pa.Schema,
        scanner_kwargs: Dict[str, Any],
        scan,
    ) -> Iterator[pa.Table]:
        partitions = self._get_partition_values(path)
        synthesized = {column.name for column in self._synthesized_columns}
        schema = self._schema
        if self._partition_parser is None:
            # Follow FileReader's whole-file schema fallback for unpartitioned reads.
            schema = self._file_dataset_schema
        if schema is None:
            schema = physical_schema
        schema = pa.schema([field for field in schema if field.name not in synthesized])

        for name, value in partitions.items():
            if schema.get_field_index(name) == -1:
                schema = schema.append(
                    pa.field(name, self._broadcast_partition_value(name, value, 0).type)
                )

        schema_names = set(schema.names)
        output_columns = (
            schema.names
            if self._columns is None
            else [name for name in self._columns if name in schema_names]
        )
        filter_columns = (
            get_column_references(self._predicate)
            if self._predicate is not None
            else []
        )
        required_columns = list(dict.fromkeys(output_columns + filter_columns))

        data_predicate = self._predicate
        residual_predicate = None
        if self._predicate is not None:
            split = _split_predicate_by_columns(
                predicate=self._predicate,
                partition_columns=set(partitions),
                schema=schema,
            )
            data_predicate = split.data_predicate
            residual_predicate = split.residual_predicate
            # Compare the same typed values that will appear in the output.
            # A missing directory key stays a data predicate, so root-file
            # values and logical nulls cannot be pruned by a path guess.
            if split.partition_predicate is not None and (
                _evaluate_path_predicate(
                    split.partition_predicate,
                    partitions,
                    self._schema,
                    path=path,
                )
                is False
            ):
                return

        # The shared kwargs are also used by concurrent fragment reads.
        scan_kwargs: Dict[str, Any] = dict(scanner_kwargs)

        required_names = set(required_columns)
        # Partition fields come from the path, so only read physical columns.
        scan_kwargs["columns"] = [
            name for name in required_columns if name not in partitions
        ]
        # Only the data part goes to PyArrow, typed with this file's scan schema.
        scan_kwargs["filter"] = (
            data_predicate.to_pyarrow(schema=schema)
            if data_predicate is not None
            else None
        )
        file_schema = pa.schema(
            [field for field in schema if field.name not in partitions]
        )
        for tagged in scan(file_schema, scan_kwargs):
            table = pa.Table.from_batches([tagged.record_batch])
            table = self._apply_partition_values(
                table, partitions, required_columns=required_names
            )
            if residual_predicate is not None:
                table = ArrowBlockAccessor(table).filter(residual_predicate)
            yield table

    @override
    def _on_batch_read(self, table: pa.Table) -> None:
        super()._on_batch_read(table)
        if self._target_block_size is None or table.nbytes == 0 or table.num_rows == 0:
            return
        row_size = table.nbytes / table.num_rows
        self._sampled_batch_size = max(math.ceil(self._target_block_size / row_size), 1)
