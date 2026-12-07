"""Single-query HiveServer2 datasource for the Ray Data V2 read path."""

import re
from dataclasses import dataclass, replace
from typing import AbstractSet, FrozenSet, Iterable, Iterator, List, Optional, Tuple

import pyarrow as pa

from ray.data._internal.datasource_v2.common.pushdown_utils import (
    combine_predicate_chain,
    flatten_predicate_chain,
)
from ray.data._internal.datasource_v2.formats.hive.hive_contract import HiveReadSpec
from ray.data._internal.datasource_v2.formats.hive.hive_hs2 import (
    _EMPTY_PROJECTION_COLUMN,
    infer_table_metadata,
    read_hs2_batches,
)
from ray.data._internal.datasource_v2.formats.hive.hive_sql import (
    filter_sql,
    quote_identifier,
)
from ray.data._internal.datasource_v2.interfaces.datasource_v2 import (
    DatasourceCategory,
    DataSourceWithMetadata,
)
from ray.data._internal.datasource_v2.interfaces.file_indexer import (
    FileIndexer,
    FileInfo,
)
from ray.data._internal.datasource_v2.interfaces.file_manifest import FileManifest
from ray.data._internal.datasource_v2.interfaces.pushdown import (
    SupportsColumnPruning,
    SupportsFilterPushdown,
    SupportsLimitPushdown,
)
from ray.data._internal.datasource_v2.interfaces.reader import Reader
from ray.data._internal.datasource_v2.interfaces.scanner import Scanner
from ray.data.expressions import Expr, Operation

_READ_UNIT = "hive://read"


class _HiveIndexer(FileIndexer):
    """Emit one manifest entry for the complete table or query read.

    Listing doesn't connect to HiveServer2. This entry represents the whole
    query, not a split. Future parallel table reads must describe each disjoint
    split in its manifest unit so the reader can issue the corresponding query.
    """

    def list_files(
        self,
        paths,
        *,
        filesystem=None,
        pruners=None,
        preserve_order=False,
        predicate=None,
        limit=None,
        projected_columns=None,
        shuffle_config=None,
        execution_idx=0,
        excluded_read_unit_ids: Optional[AbstractSet[str]] = None,
    ) -> Iterable[FileManifest]:
        if _READ_UNIT not in (excluded_read_unit_ids or ()):
            yield FileManifest.construct_manifest(
                paths=[_READ_UNIT], sizes=[0], chunk_metadatas=[None]
            )

    def list_file_infos(
        self, paths, *, filesystem=None, pruners=None, preserve_order=False
    ) -> Iterable[FileInfo]:
        yield FileInfo(path=_READ_UNIT, size=0)


class _HiveReader(Reader[FileManifest]):
    def __init__(self, spec: HiveReadSpec, schema: pa.Schema, **options):
        self._spec = spec
        self._schema = schema
        self._options = options

    def read(self, input_split: FileManifest) -> Iterator[pa.Table]:
        if len(input_split) != 1 or input_split.paths[0] != _READ_UNIT:
            raise ValueError("HiveServer2 requires exactly one read unit")
        yield from read_hs2_batches(self._spec, self._schema, **self._options)


class _HiveScanner(Scanner[FileManifest]):
    """Read caller-supplied SQL without advertising SQL rewrite capabilities."""

    def __init__(self, spec: HiveReadSpec, schema: pa.Schema):
        self._spec = spec
        self._schema = schema

    def read_schema(self) -> pa.Schema:
        return self._schema

    def create_reader(self) -> _HiveReader:
        return _HiveReader(self._spec, self._schema)


class _ProtectedHiveReadSpec:
    """Keep connection settings and predicates out of metadata exports."""

    def __init__(self, spec: HiveReadSpec, predicate_sql: Optional[str] = None):
        self.spec = spec
        self.predicate_sql = predicate_sql

    def __repr__(self) -> str:
        return "<Hive read spec>"

    def __deepcopy__(self, memo):
        # dataclasses.asdict deep-copies non-dataclass values before exporting.
        return self


@dataclass(frozen=True, eq=False)
class _HiveTableScanner(
    Scanner[FileManifest],
    SupportsColumnPruning,
    SupportsFilterPushdown,
    SupportsLimitPushdown,
):
    """Immutable table scan with projection, filter, and limit pushdown."""

    _protected_spec: _ProtectedHiveReadSpec
    _schema: pa.Schema
    _string_columns: FrozenSet[str]

    @property
    def _spec(self) -> HiveReadSpec:
        return self._protected_spec.spec

    def read_schema(self) -> pa.Schema:
        if self.columns is None:
            return self._schema
        return pa.schema(
            [self._schema.field(name) for name in self.columns],
            metadata=self._schema.metadata,
        )

    def prune_columns(self, columns: List[str]) -> "_HiveTableScanner":
        available = self.read_schema().names
        if any(name not in available for name in columns):
            raise ValueError("HiveServer2 projection references an unavailable column")
        return replace(self, columns=tuple(columns))

    def push_limit(self, limit: int) -> "_HiveTableScanner":
        # Ray accepts booleans, but Hive LIMIT requires an integer literal.
        # Hive also parses LIMIT as a signed 32-bit integer. Keep unsupported
        # Dataset limits in Ray rather than changing their requested row count.
        if isinstance(limit, bool) or limit > 2**31 - 1:
            return self
        return super().push_limit(limit)

    def push_filters(
        self, predicate: Expr
    ) -> Tuple["_HiveTableScanner", Optional[Expr]]:
        # A SQL WHERE would otherwise execute before an existing limit.
        if self._spec.limit is not None or self.limit is not None:
            return self, predicate
        schema = self.read_schema()
        pushed_sql: List[str] = []
        residual: List[Expr] = []
        for conjunct in flatten_predicate_chain(predicate, Operation.AND):
            sql = filter_sql(conjunct, schema, self._string_columns)
            if sql is None:
                residual.append(conjunct)
            else:
                pushed_sql.append(sql)
        if not pushed_sql:
            return self, predicate

        previous = self._protected_spec.predicate_sql
        if previous is not None:
            pushed_sql.insert(0, previous)
        combined = " AND ".join(pushed_sql)
        if len(pushed_sql) > 1:
            combined = f"({combined})"
        return (
            replace(self, _protected_spec=_ProtectedHiveReadSpec(self._spec, combined)),
            combine_predicate_chain(residual, Operation.AND),
        )

    # The single-unit Hive indexer can't use a predicate for listing. Keep the
    # mixin's default pushed_predicate() so literals aren't exported there.

    def pushed_limit(self) -> Optional[int]:
        limits = [
            limit for limit in (self._spec.limit, self.limit) if limit is not None
        ]
        return min(limits) if limits else None

    def create_reader(self) -> _HiveReader:
        identifier = self._spec.table_identifier
        assert identifier is not None
        database, table = identifier
        local_projection = self.columns is not None and any(
            re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", name) is None
            for name in self.columns
        )
        projection = (
            "*"
            if self.columns is None or local_projection
            else ", ".join(quote_identifier(name) for name in self.columns)
        )
        if self.columns == ():
            projection = f"1 AS {quote_identifier(_EMPTY_PROJECTION_COLUMN)}"
        statement = f"SELECT {projection} FROM {quote_identifier(database)}.{quote_identifier(table)}"
        if self._protected_spec.predicate_sql is not None:
            statement += f" WHERE {self._protected_spec.predicate_sql}"
        limit = self.pushed_limit()
        if limit is not None:
            statement += f" LIMIT {limit}"
        return _HiveReader(
            self._spec,
            self.read_schema(),
            statement=statement,
            limit=limit,
            empty_projection=self.columns == (),
            **({"source_schema": self._schema} if local_projection else {}),
        )


class HiveDatasourceV2(DataSourceWithMetadata[FileManifest]):
    """Read a table or trusted query through one data operation per execution."""

    def __init__(self, spec: HiveReadSpec):
        super().__init__("Hive", DatasourceCategory.DATABASE)
        self._spec = spec
        self._string_columns: FrozenSet[str] = frozenset()

    @property
    def paths(self) -> List[str]:
        return [_READ_UNIT]

    def _get_file_indexer(self) -> FileIndexer:
        return _HiveIndexer()

    def get_file_partitioner(self, *, hints=None):
        return None

    def infer_schema(self, sample: Optional[FileManifest]) -> pa.Schema:
        if self._spec.schema is not None:
            return self._spec.schema
        schema, self._string_columns = infer_table_metadata(self._spec)
        return schema

    def create_scanner(self, schema: pa.Schema, filesystem=None, **options) -> Scanner:
        if self._spec.table is not None:
            return _HiveTableScanner(
                _ProtectedHiveReadSpec(self._spec), schema, self._string_columns
            )
        return _HiveScanner(self._spec, schema)
