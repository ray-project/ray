# Datasource V2

The read path behind `ray.data.read_*` when
`DataContext.use_datasource_v2 = True`. A datasource says *where* the data is
and *how* to decode it; the framework does listing, planning, pushdown, task
grouping and execution. Parquet is the file-based reference implementation.
Hive uses the metadata-backed path to stream one HiveServer2 query per execution.
Delta Lake uses it to list the data files a table version's log names.

## Layout

```
interfaces/       abstract classes and the types in their signatures. Imports nothing else here.
common/           format-independent implementations. Imports only interfaces/.
formats/<name>/   one folder per format. May import both.
```

A new format adds one folder under `formats/` and changes nothing in
`interfaces/`.

## How a read works

The unit of work is a `FileManifest`: an Arrow block with one row per piece
of data a reader can open, in columns `__path`, `__file_size` and
`__file_chunk_metadata` (`None` for the whole file, or a `FileChunk` naming
a run of read units inside it). `__path` is any string the reader can act
on, not necessarily a filesystem path.

A call to `read_*` runs these steps. The datasource supplies the object in
each; the framework calls it.

| Step | Object | Runs where | Does |
| --- | --- | --- | --- |
| 1. Plan | `DataSourceV2` | driver, in `_read_datasource_v2` | infers the schema (a `FileDataSourceV2` lists a sample of files for it; a `DataSourceWithMetadata` answers from its metadata), builds a `Scanner`, picks the `FileIndexer` and `FilePartitioner`, and emits two logical operators: `ListFiles(paths, indexer, partitioner)` feeding `ReadFiles(scanner)`. |
| 2. Optimize | `Scanner` | driver, optimizer rules | each rule calls a `push_*` method on the scanner and gets a new scanner back; the pushdowns it accepted are copied onto `ListFiles` as a `ListFilesPushdown`. |
| 3. Index | `FileIndexer` | `ListFiles` tasks | turns the datasource's `paths` into `FileManifest` rows, skipping pieces the pushdowns rule out by metadata. |
| 4. Partition | `FilePartitioner` | same tasks | regroups manifest rows into one manifest per read task. |
| 5. Read | `Reader` | `ReadFiles` tasks, one per manifest | `scanner.create_reader().read(manifest)` yields `pyarrow.Table`s (pandas `DataFrame`s for `read_json(lines=True)`), honouring every pushdown. |

Indexing skips whole pieces; the reader filters rows and is what makes the
result correct, so a scanner must never report a pushdown its reader does not
enforce. Manifests travel through the object store; the `Scanner`,
`FileIndexer` and `FilePartitioner` are pickled into the task functions, so
open connections belong inside `list_files` and `read`.

## Class hierarchy

Arrows: solid with a hollow head is inheritance, dotted is "creates or
returns", solid with a plain head is "holds a reference to".

```mermaid
classDiagram
    class DataSourceV2 {
        paths
        infer_schema()
        create_scanner()
        _get_file_indexer()
        get_file_partitioner(hints)
    }
    class FileDataSourceV2 {
        filesystem
        file_extensions
        shuffle
    }
    class DataSourceWithMetadata {
        schema_needs_file_sample() is False
    }
    class Scanner {
        read_schema()
        create_reader()
    }
    class FileScanner {
        partition pruning from paths
    }
    class ArrowFileScanner {
        + filter, column, limit pushdown
    }
    class Reader {
        read(manifest)
    }
    class FileReader {
        pyarrow.dataset decode
    }
    DataSourceV2 <|-- FileDataSourceV2
    DataSourceV2 <|-- DataSourceWithMetadata
    Scanner <|-- FileScanner
    FileScanner <|-- ArrowFileScanner
    Reader <|-- FileReader
    DataSourceV2 ..> Scanner : create_scanner() returns
    Scanner ..> Reader : create_reader() returns
```

A pushdown mixin on a scanner is a promise the optimizer believes.
`ArrowFileScanner` carries the three data pushdowns only because it knows
`FileReader` enforces them through `pyarrow.dataset`.

```mermaid
classDiagram
    class FileIndexer {
        list_files()
    }
    class NonSamplingFileIndexer {
        walks a PyArrow filesystem, one row per file
    }
    class FilePartitioner {
        add_input()
        next_partition()
        finalize()
    }
    class RoundRobinPartitioner {
        deals whole files into buckets
    }
    class OnlineBinPacker {
        pool of open bins, splits at read units
    }
    class InMemorySizeEstimator {
        estimate_in_memory_sizes(manifest)
    }
    class SamplingInMemorySizeEstimator {
        reads one file per listing task
    }
    FileIndexer <|-- NonSamplingFileIndexer
    FilePartitioner <|-- RoundRobinPartitioner
    FilePartitioner <|-- OnlineBinPacker
    InMemorySizeEstimator <|-- SamplingInMemorySizeEstimator
    RoundRobinPartitioner --> InMemorySizeEstimator : sizes rows with
    DataSourceV2 ..> FileIndexer : _get_file_indexer() returns
    DataSourceV2 ..> FilePartitioner : get_file_partitioner(hints) returns
```

Parquet sits at the bottom of every ladder: `ParquetDatasourceV2`,
`FooterFileIndexer(NonSamplingFileIndexer)`, `OnlineBinPacker`,
`ParquetScanner(ArrowFileScanner)`, `ParquetFileReader(FileReader)`.

## Adding a format

Extend `FileDataSourceV2` when the framework finds the files by walking a
filesystem, `DataSourceWithMetadata` when a catalog or database knows them.
Never extend `DataSourceV2` directly.

| Piece | File format | Catalog or engine source |
| --- | --- | --- |
| `<Name>DatasourceV2` | `paths`, `filesystem`, `_get_file_indexer`, `get_file_partitioner`, `infer_schema`, `create_scanner` | `paths` (one label the indexer interprets), `_get_file_indexer`, `get_file_partitioner`, `infer_schema(None)`, `create_scanner` |
| Indexer | `NonSamplingFileIndexer` as is | implement `FileIndexer.list_files`: ask the catalog, emit manifest rows |
| Partitioner | `RoundRobinPartitioner(SamplingInMemorySizeEstimator(reader), hints=hints)` | `None` (one task per listing block) or `OnlineBinPacker` |
| `<Name>Scanner` | `ArrowFileScanner` when `FileReader` decodes the format; otherwise `FileScanner` plus the `Supports*` mixins your reader honours | `Scanner` plus the `Supports*` mixins your reader honours |
| Reader | `FileReader(format=...)` when it decodes the format; otherwise implement `Reader.read` | implement `Reader.read` |

A format that decodes a whole file from one byte stream (binary, images,
NumPy) extends the `FileStream*` ladder in `common/` instead. The bases open
and decompress each file, retry, apply column, limit and partition pushdown,
and append partition and `path` columns. The format implements:

1. `_read_stream(stream, path)` on its `FileStreamReader`, yielding the data
   columns.
2. `create_reader` on its `FileStreamScanner`, using `_reader_kwargs()`.
3. `_infer_file_schema` and `create_scanner` on its `FileStreamDatasourceV2`,
   using `_scanner_kwargs()`.

`_infer_file_schema` can return `None` if the column types are not known before
decoding, as for images of different sizes. The first block that is read then
sets the schema. Partition columns get their types from `field_types`.

A format with many small files, such as images, can set `num_threads_per_task`
on its reader. One read task then reads that many files at the same time. If
each file yields one table, rows keep the manifest's order.

A format whose every file holds the same number of rows also mixes
`FixedRowsPerFileMetadata` into its reader, so `count()` opens no file.

Wire it up in `read_api.py` under the `use_datasource_v2` branch of the
matching `read_*` function, which calls `_read_datasource_v2(datasource, ...)`.
A file format then gets parallel listing, extension filtering,
`ignore_missing_paths`, `skip_paths`, schema sampling, task sizing from
`DataContext`, file shuffle and checkpoint resume for free.

Every hook's docstring says when to override it and what you gain.

## How does HiveServer2 fit?

`HiveDatasourceV2` extends `DataSourceWithMetadata`. `_HiveIndexer` emits one `hive://read` manifest entry for the complete table or query operation. `get_file_partitioner()` returns `None`, keeping this manifest as one read unit.

`infer_schema(None)` resolves the table schema on the driver through HiveServer2 (HS2) metadata, or returns the explicit Arrow schema for a query. Table reads use `_HiveTableScanner` for projection and limit pushdown; query reads use `_HiveScanner` without SQL rewriting. The scanner carries the read specification, including a connection factory that Ray can serialize, and schema to the worker, where it creates a `_HiveReader`. The factory creates separate connections for driver metadata lookup and worker data reads. The reader executes at most one HS2 data query and uses `fetchmany()` to yield Arrow tables incrementally.

Once the data connection is open, `read_hs2_batches()` attempts to cancel the operation and close any cursor and the connection in `finally`. This covers completion, errors, and early generator closure. Cleanup is best effort. Closing a Dataset iterator can force the streaming executor to stop the read worker while it's fetching rows. That forced stop can bypass the reader's `finally`, even when the caller closes the iterator normally. Abrupt worker termination can also prevent `finally` from running, so immediate server cancellation or explicit cursor and connection cleanup isn't guaranteed.

## How does Delta Lake fit?

`DeltaDatasourceV2` extends `DataSourceWithMetadata`, because a Delta table's data files are the ones its transaction log names at a version, not whatever the table directory holds. `read_delta` uses it when `use_datasource_v2` is set, as `read_parquet` does. It doesn't fall back to the V1 reader: `check_delta_table_is_readable()` raises for what it can't read yet (column mapping and deletion vectors, with V1's errors), and `check_delta_scan_options()` for PyArrow scan options that would change what is read.

`read_delta` opens the table once, on the driver (`open_delta_table()`), because `deltalake` has no metadata-only load. It pins the version, takes the schema and partition columns, and puts the `add` actions in the object store: only those of the files `partition_filters` select (`delta_partition_filters.py`: one Ray expression over the log's typed partition values, with filter values cast by PyArrow, so V1 and V2 read the same files). `DeltaFileIndexer` gets a picklable `DeltaTableSnapshot` holding a reference to them (it reloads the pinned version if they're lost) and lists them in the `ListFiles` task, leaving out the files whose per-file statistics in the log rule out the pushed-down predicate (`delta_file_pruning.py`, conservative: anything unprovable keeps the file). It extends `FooterFileIndexer`, which reads each file's footer, so listing rows are row-group runs and `OnlineBinPacker` groups them as for Parquet; `as_whole_file_indexer()` returns a log-based `DeltaWholeFileIndexer` for metadata-only reads, which carries each file's row count from the log so `count()` reads no footers.

The data files are Parquet, so `DeltaScanner` is a `ParquetScanner` and reuses its row-group reads, projection and predicate pushdown. It changes where partition values come from: the `add` actions in the log, not the file paths. A path can't always give them. The Delta protocol doesn't require `key=value` directories at all, and when a writer uses them, a null value and the string `"__HIVE_DEFAULT_PARTITION__"` are both written as `grp=__HIVE_DEFAULT_PARTITION__`, while the log keeps them apart. So the listing prunes files on the log's values (`DeltaPartitionPruner` instead of a path-based pruner) and puts them in each manifest's `__delta_partition_values` column, which `OnlineBinPacker` carries to `DeltaFileReader`, the `ParquetFileReader` that adds them to the rows. Everything is read through a filesystem rooted at the table directory with paths relative to it, as `DeltaTable.to_pyarrow_dataset` does: the `filesystem` argument, or the one `deltalake` builds from `storage_options`.
