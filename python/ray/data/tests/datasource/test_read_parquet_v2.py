"""Integration-ish tests for ``read_parquet()`` on the DataSourceV2 path.

These tests exercise planning-time behavior: schema inference,
``ListFiles → ReadFiles`` attachment to the logical plan, and
unsupported-option gating. They call ``ray.data.read_parquet`` which
triggers Ray auto-init, so they live alongside the other datasource
integration tests rather than under ``tests/unit/``.
"""

import copy
import dataclasses
import datetime
import json
import logging
import math
import os
from dataclasses import dataclass, fields
from pathlib import Path
from typing import Iterator, cast

import fsspec
import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
import pytest
from pyarrow.fs import FSSpecHandler, PyFileSystem

import ray
from ray.data._internal.arrow_block import ArrowBlockAccessor
from ray.data._internal.datasource.parquet_datasource import TensorColumnSchema
from ray.data._internal.datasource_v2.formats.parquet.footer_file_indexer import (
    FooterFileIndexer,
)
from ray.data._internal.datasource_v2.formats.parquet.parquet_datasource_v2 import (
    ParquetDatasourceV2,
)
from ray.data._internal.datasource_v2.formats.parquet.parquet_file_reader import (
    ParquetFileReader,
)
from ray.data._internal.datasource_v2.formats.parquet.parquet_scanner import (
    ParquetScanner,
)
from ray.data._internal.datasource_v2.interfaces.file_manifest import FileManifest
from ray.data._internal.datasource_v2.interfaces.pushdown import SupportsLimitPushdown
from ray.data._internal.execution.operators.map_operator import (
    get_safe_default_logical_memory,
)
from ray.data._internal.experimental.execution.operators.actor_pool_map_operator import (  # noqa: E501
    ExperimentalActorPoolMapOperator,
)
from ray.data._internal.logical.operators import ListFiles, ReadFiles
from ray.data._internal.planner.plan_list_files_op import plan_list_files_op
from ray.data.aggregate import Max, Min, Sum
from ray.data.checkpoint import CheckpointConfig
from ray.data.context import DataContext
from ray.data.datasource import FileShuffleConfig
from ray.data.datasource.partitioning import Partitioning, PartitionStyle
from ray.data.expressions import Expr, col


def _write(path, table):
    pq.write_table(table, str(path))


def _native_filter(table: pa.Table, expr: Expr) -> pa.Table:
    # The per-block filter an in-memory ``Dataset.filter(expr=...)`` runs,
    # without a Ray Data execution: each one costs over a second in CI, and
    # this file runs close to its Bazel timeout.
    return ArrowBlockAccessor(table).filter(expr)


# ``test_path_predicate_preserves_native_semantics`` in
# ``unit/datasource_v2/test_file_indexer.py`` covers suffix, prefix and
# two-column concatenation in the path-predicate evaluator. This checks the
# read wiring with the two-column form, which needs both partition values.
@pytest.mark.parametrize("merge_schema", [False, True])
def test_partition_string_concatenation_matches_native_filter(
    tmp_path, restore_ctx, merge_schema
):
    # Every path also carries ``year=invalid``, which the predicate doesn't
    # use: filtering must not convert it, and the physical ``year`` column
    # decides its type.
    source_rows = []
    for country, ids in [("US", [1, 2]), ("CA", [3, 4])]:
        path = tmp_path / f"country={country}" / "suffix=!" / "year=invalid"
        path.mkdir(parents=True)
        _write(path / "data.parquet", pa.table({"id": ids, "year": [2024] * len(ids)}))
        source_rows.extend(
            {"id": identifier, "country": country, "suffix": "!"} for identifier in ids
        )
    predicate = (col("country") + col("suffix")) == "US!"
    restore_ctx.use_datasource_v2 = True
    schema = ray.data.read_parquet(str(tmp_path), merge_schema=merge_schema).schema()
    assert schema.base_schema.field("year").type == pa.int64()
    expected = (
        _native_filter(pa.Table.from_pylist(source_rows), predicate)
        .select(["id"])
        .to_pylist()
    )
    assert sorted(expected, key=lambda row: row["id"]) == [{"id": 1}, {"id": 2}]

    def read():
        return ray.data.read_parquet(str(tmp_path), merge_schema=merge_schema).filter(
            expr=predicate
        )

    actual = read().select_columns(["id"]).take_all()
    assert sorted(actual, key=lambda row: row["id"]) == sorted(
        expected, key=lambda row: row["id"]
    )
    assert read().select_columns([]).count() == len(expected)
    limited = read().select_columns(["id"]).limit(1).take_all()
    assert len(limited) == 1
    assert limited[0] in expected


@pytest.mark.parametrize("merge_schema", [False, True])
@pytest.mark.parametrize("explicit_type", [False, True])
def test_partition_conversion_error_includes_file_path(
    tmp_path, restore_ctx, merge_schema, explicit_type
):
    path = tmp_path / "year=invalid" / "data.parquet"
    path.parent.mkdir()
    _write(path, pa.table({"id": [1], "year": [2024]}))
    restore_ctx.use_datasource_v2 = True
    partitioning = Partitioning(
        PartitionStyle.HIVE, field_types={"year": int} if explicit_type else {}
    )
    error_type = ValueError if explicit_type else pa.ArrowInvalid
    with pytest.raises(error_type, match="year=invalid") as error:
        ray.data.read_parquet(
            str(path), partitioning=partitioning, merge_schema=merge_schema
        ).filter(expr=col("year") == 2024).take_all()
    assert str(path) in str(error.value)


@pytest.fixture
def mixed_root_parquet(tmp_path):
    root = tmp_path / "root.parquet"
    pq.write_table(
        pa.table({"id": [-1, -2], "year": ["2024", "2023"], "value": [1.5, 2.5]}),
        root,
        row_group_size=1,
    )
    partitions = []
    for month in range(1, 7):
        for shard in range(3):
            path = tmp_path / f"year=2024/month={month:02d}" / f"part-{shard}.parquet"
            path.parent.mkdir(parents=True, exist_ok=True)
            start = month * 10000 + shard * 100
            pq.write_table(
                pa.table(
                    {
                        "id": list(range(start, start + 100)),
                        "value": [float(index) for index in range(100)],
                    }
                ),
                path,
                row_group_size=25,
            )
            partitions.append(str(path))
    return str(root), partitions


# The default schema sample is the first 16 paths. Position 14 puts the root
# file inside the sample but not first. Root first (position 0) and root last
# (position 18, outside the sample, with and without ``merge_schema``) run in
# ``test_mixed_root_small_chunks_shuffle_filter_projection_limit``, which makes
# the same full-read assertions; the schema sample takes the paths in the
# caller's order, before any shuffle.
def test_mixed_root_partition_filter_is_independent_of_sample_order(
    mixed_root_parquet, restore_ctx
):
    from ray.data.expressions import col

    root, paths = mixed_root_parquet
    paths = list(paths)
    paths.insert(14, root)
    restore_ctx.use_datasource_v2 = True
    ds = ray.data.read_parquet(paths)
    expected = {-1} | {
        month * 10000 + shard * 100 + index
        for month in range(1, 7)
        for shard in range(3)
        for index in range(100)
    }
    rows = ds.filter(expr=col("year") == "2024").take_all()
    assert len(rows) == 1801
    assert {row["id"] for row in rows} == expected
    assert all(row["year"] == "2024" for row in rows)


# 1801 is every matching row: a listing limit that counted the root file's
# non-matching row would stop one file early and return 1800. The prelisted
# (``merge_schema=True``) listing counts footer rows toward the limit with the
# same code, so it runs only that discriminating limit. An early stop past an
# unproven root file is in
# ``test_root_physical_partition_filter_does_not_stop_listing_early``.
@pytest.mark.parametrize(
    "limit, merge_schema",
    [(0, False), (1, False), (1801, False), (1801, True)],
)
def test_mixed_root_filter_limit_and_projection(
    mixed_root_parquet, restore_ctx, limit, merge_schema
):
    from ray.data.expressions import col

    root, partitions = mixed_root_parquet
    restore_ctx.use_datasource_v2 = True
    ds = ray.data.read_parquet([root, *partitions], merge_schema=merge_schema).filter(
        expr=col("year") == "2024"
    )
    rows = ds.select_columns(["id"]).limit(limit).take_all()
    assert len(rows) == min(limit, 1801)
    assert all(row["id"] != -2 and set(row) == {"id"} for row in rows)


@pytest.mark.parametrize("merge_schema", [False, True])
def test_mixed_root_empty_projection_count(
    mixed_root_parquet, restore_ctx, merge_schema
):
    from ray.data.expressions import col

    root, partitions = mixed_root_parquet
    restore_ctx.use_datasource_v2 = True
    ds = ray.data.read_parquet([root, *partitions], merge_schema=merge_schema)
    assert ds.count() == 1802
    assert ds.filter(expr=col("year") == "2024").select_columns([]).count() == 1801


# The root file's position only matters to the default 16-file schema sample,
# not to ``merge_schema=True``. These cases also stand in for root positions 0
# and 18 of ``test_mixed_root_partition_filter_is_independent_of_sample_order``.
# ``limit(60)`` is pushed into the scanner, after the row-group shuffle, and
# spans several shuffled runs across files.
@pytest.mark.parametrize(
    "root_first, merge_schema", [(False, False), (True, False), (False, True)]
)
def test_mixed_root_small_chunks_shuffle_filter_projection_limit(
    mixed_root_parquet, restore_ctx, monkeypatch, root_first, merge_schema
):
    root, partitions = mixed_root_parquet
    paths = [root, *partitions] if root_first else [*partitions, root]
    restore_ctx.use_datasource_v2 = True
    monkeypatch.setattr(restore_ctx, "small_shuffle_chunk_size", 1)
    monkeypatch.setattr(restore_ctx.execution_options, "preserve_order", True)

    def read():
        return ray.data.read_parquet(
            paths,
            merge_schema=merge_schema,
            shuffle=FileShuffleConfig(
                seed=7, reseed_after_execution=False, small_chunks_shuffle=True
            ),
        ).filter(expr=col("year") == "2024")

    rows = read().take_all()
    expected = {-1} | {
        month * 10000 + shard * 100 + index
        for month in range(1, 7)
        for shard in range(3)
        for index in range(100)
    }
    assert len(rows) == len(expected)
    assert {row["id"] for row in rows} == expected
    assert all(row["year"] == "2024" for row in rows)
    # The seed is fixed and order preserved, so the pushed-down limit must
    # return the first rows of the full shuffled read above, across runs.
    actual = read().select_columns(["id"]).limit(60).take_all()
    assert actual == [{"id": row["id"]} for row in rows[:60]]


@pytest.mark.parametrize("merge_schema", [False, True])
def test_root_physical_partition_filter_does_not_stop_listing_early(
    tmp_path, restore_ctx, monkeypatch, merge_schema
):
    from ray.data.expressions import col

    root = tmp_path / "root.parquet"
    partition = tmp_path / "year=2024" / "data.parquet"
    partition.parent.mkdir()
    pq.write_table(
        pa.table({"id": list(range(100)), "year": ["2024"] + ["2023"] * 99}),
        root,
        row_group_size=100,
    )
    pq.write_table(pa.table({"id": list(range(100, 120))}), partition)
    restore_ctx.use_datasource_v2 = True
    ctx = DataContext.get_current()
    previous_order = ctx.execution_options.preserve_order
    monkeypatch.setenv("RAY_DATA_PARQUET_FOOTER_NUM_ACTORS", "1")
    monkeypatch.setenv("RAY_DATA_PARQUET_FOOTER_BATCH_SIZE", "1")
    monkeypatch.setenv("RAY_DATA_PARQUET_FOOTER_MAX_INFLIGHT_BATCHES", "1")
    ctx.execution_options.preserve_order = True
    try:
        rows = (
            ray.data.read_parquet(
                [str(root), str(partition)], merge_schema=merge_schema
            )
            .filter(expr=col("year") == "2024")
            .limit(10)
            .take_all()
        )
        assert len(rows) == 10
        assert all(row["year"] == "2024" for row in rows)
        assert all(row["id"] == 0 or row["id"] >= 100 for row in rows)
    finally:
        ctx.execution_options.preserve_order = previous_order


# Every pair of values of the three options runs together. The unit test
# ``test_tensor_reader_preserves_projected_partition_values`` covers the
# filtered and unfiltered tensor reads in the reader itself.
@pytest.mark.parametrize(
    "columns, filtered, merge_schema",
    [
        (["year"], False, False),
        (["year"], True, True),
        (["id", "year"], True, False),
        (["id", "year"], False, True),
    ],
)
def test_tensor_partition_projection(
    tmp_path, restore_ctx, columns, filtered, merge_schema
):
    from ray.data._internal.tensor_extensions.arrow import ArrowTensorTypeV2
    from ray.data.expressions import col

    for index, year in enumerate(["2023", "2024"]):
        path = tmp_path / f"year={year}" / "data.parquet"
        path.parent.mkdir()
        tensor = pa.ExtensionArray.from_storage(
            ArrowTensorTypeV2((1,), pa.int64()),
            pa.array([[index]], type=pa.large_list(pa.int64())),
        )
        _write(path, pa.table({"id": [index], "tensor": tensor}))

    restore_ctx.use_datasource_v2 = True
    ds = ray.data.read_parquet(str(tmp_path), merge_schema=merge_schema)
    if filtered:
        ds = ds.filter(expr=col("year") == "2024")
    rows = ds.select_columns(columns).take_all()
    expected = [
        {name: value for name, value in row.items() if name in columns}
        for row in [{"id": 0, "year": "2023"}, {"id": 1, "year": "2024"}]
        if not filtered or row["year"] == "2024"
    ]
    assert sorted(rows, key=lambda row: row["year"]) == expected


@pytest.mark.parametrize("predicate", ["equal", "null"])
def test_typed_partition_filter_preserves_unpartitioned_root(
    tmp_path, restore_ctx, predicate
):
    from ray.data.datasource.partitioning import Partitioning, PartitionStyle
    from ray.data.expressions import col

    root = tmp_path / "root.parquet"
    partition = tmp_path / "year=2024" / "data.parquet"
    partition.parent.mkdir()
    table = (
        pa.table({"id": [-1, -2], "year": ["2024", "2023"]})
        if predicate == "equal"
        else pa.table({"id": [-1, -2]})
    )
    pq.write_table(table, root)
    pq.write_table(pa.table({"id": [1, 2]}), partition)
    restore_ctx.use_datasource_v2 = True
    condition = col("year") == 2024 if predicate == "equal" else col("year").is_null()
    rows = (
        ray.data.read_parquet(
            [str(root), str(partition)],
            schema=pa.schema([("id", pa.int64()), ("year", pa.int64())]),
            partitioning=Partitioning(
                PartitionStyle.HIVE, field_names=["year"], field_types={"year": int}
            ),
        )
        .filter(expr=condition)
        .take_all()
    )
    assert sorted(row["id"] for row in rows) == (
        [-1, 1, 2] if predicate == "equal" else [-2, -1]
    )


@pytest.fixture
def restore_ctx():
    ctx = DataContext.get_current()
    original = ctx.use_datasource_v2
    try:
        yield ctx
    finally:
        ctx.use_datasource_v2 = original


def test_v2_flag_default():
    # The default is driven by ``DEFAULT_USE_DATASOURCE_V2``. Asserting
    # either direction here would be brittle, so just check that the
    # default is a bool.
    ctx = DataContext()
    assert isinstance(ctx.use_datasource_v2, bool)


def test_read_parquet_builds_list_files_read_files_chain(tmp_path, restore_ctx):
    f = tmp_path / "data.parquet"
    _write(f, pa.table({"a": [1, 2, 3], "b": ["x", "y", "z"]}))

    restore_ctx.use_datasource_v2 = True
    ds = ray.data.read_parquet(str(tmp_path))

    assert isinstance(ds._logical_plan.dag, ReadFiles)
    assert isinstance(ds._logical_plan.dag.input_dependencies[0], ListFiles)
    schema = ds.schema()
    assert schema is not None
    assert "a" in schema.names
    assert "b" in schema.names


@pytest.mark.parametrize(
    "actor_only,count_pushdown,num_files,expected_num_blocks",
    [
        # Parquet's bin packer needs the whole listing: one block.
        (False, False, 20, 1),
        (True, False, 20, 1),
        # The count pushdown drops the partitioner. Classic: one block per
        # path, up to 200. Actor-only: at least 256 paths per block.
        (False, True, 20, 20),
        (False, True, 300, 200),
        (True, True, 20, 1),
        (True, True, 300, 2),
    ],
)
def test_read_parquet_v2_list_files_workers_follow_listing_blocks(
    tmp_path, restore_ctx, actor_only, count_pushdown, num_files, expected_num_blocks
):
    # Tasks: one per block, unsized. Actor-only: a pool of 1 up to one actor
    # per block.
    paths = []
    for i in range(num_files):
        path = tmp_path / f"{i}.parquet"
        _write(path, pa.table({"a": [i]}))
        paths.append(str(path))
    restore_ctx.use_datasource_v2 = True
    list_files = ray.data.read_parquet(paths)._logical_plan.dag.input_dependencies[0]
    assert isinstance(list_files, ListFiles)
    if count_pushdown:
        # The listing ``PushdownCountFiles`` builds for ``count()``.
        whole_file_indexer = list_files.file_indexer.as_whole_file_indexer()
        assert whole_file_indexer is not None
        list_files = dataclasses.replace(
            list_files, file_partitioner=None, file_indexer=whole_file_indexer
        )
    data_context = copy.copy(DataContext.get_current())
    data_context._actor_only_backend_override = actor_only

    list_files_op = plan_list_files_op(list_files, [], data_context)

    assert (
        list_files_op.input_dependencies[0].num_outputs_total() == expected_num_blocks
    )
    if actor_only:
        assert isinstance(list_files_op, ExperimentalActorPoolMapOperator)
        assert list_files_op.actor_pool.min_size() == 1
        assert list_files_op.actor_pool.max_size() == expected_num_blocks
    else:
        assert not isinstance(list_files_op, ExperimentalActorPoolMapOperator)
        assert list_files_op.get_max_concurrency_limit() is None


@pytest.mark.parametrize("as_list", [False, True])
def test_read_parquet_list_files_keeps_caller_source_paths(
    tmp_path, restore_ctx, as_list
):
    # Lineage tracking reads ``ListFiles.source_paths``. ``paths`` holds the
    # resolved paths, which lose the URI scheme.
    _write(tmp_path / "data.parquet", pa.table({"a": [1, 2, 3]}))
    uri = f"file://{tmp_path}"

    restore_ctx.use_datasource_v2 = True
    ds = ray.data.read_parquet([uri] if as_list else uri)

    list_files_op = ds._logical_plan.dag.input_dependencies[0]
    assert isinstance(list_files_op, ListFiles)
    assert list_files_op.paths == [str(tmp_path)]
    assert list_files_op.source_paths == [uri]


def test_read_parquet_tracks_tensor_columns_for_predicate_pushdown(
    tmp_path, restore_ctx
):
    f = tmp_path / "tensor.parquet"
    _write(
        f,
        pa.table(
            {
                "id": [1, 2],
                "tensor": [
                    np.array([10], dtype=np.int64).tobytes(),
                    np.array([20], dtype=np.int64).tobytes(),
                ],
            }
        ),
    )
    restore_ctx.use_datasource_v2 = True
    tensor_column_schema: TensorColumnSchema = {"tensor": (np.dtype(np.int64), (1,))}

    ds = ray.data.read_parquet(str(f), tensor_column_schema=tensor_column_schema)
    read_op = ds._logical_plan.dag
    assert isinstance(read_op, ReadFiles)
    assert read_op.block_udf_modified_columns == {"tensor"}

    ds_with_custom_udf = ray.data.read_parquet(
        str(f),
        tensor_column_schema=tensor_column_schema,
        _block_udf=lambda table: table,
    )
    read_op_with_custom_udf = ds_with_custom_udf._logical_plan.dag
    assert isinstance(read_op_with_custom_udf, ReadFiles)
    assert read_op_with_custom_udf.block_udf_modified_columns is None


def test_read_parquet_v2_hive_partitioned(tmp_path, restore_ctx):
    for p in ["a", "b"]:
        d = tmp_path / f"color={p}"
        d.mkdir()
        _write(d / "data.parquet", pa.table({"x": [1, 2]}))

    restore_ctx.use_datasource_v2 = True
    ds = ray.data.read_parquet(str(tmp_path))
    schema = ds.schema()
    assert "x" in schema.names
    assert "color" in schema.names


@pytest.mark.parametrize("datasource_v2", [True], indirect=True)
def test_read_parquet_v2_include_paths(tmp_path, datasource_v2):
    _write(tmp_path / "data.parquet", pa.table({"a": [1]}))

    ds = ray.data.read_parquet(str(tmp_path), include_paths=True)
    assert "path" in ds.schema().names


@pytest.mark.parametrize("datasource_v2", [True], indirect=True)
@pytest.mark.parametrize(
    ("merge_schema", "physical_columns"),
    [
        pytest.param(False, (), id="sampled-no-physical"),
        pytest.param(False, ("source_file",), id="sampled-physical"),
        pytest.param(True, ("source_file",), id="merged-physical"),
    ],
)
def test_read_parquet_v2_custom_path_column_preserves_file_column(
    tmp_path, datasource_v2, merge_schema, physical_columns
):
    first = tmp_path / "first.parquet"
    second = tmp_path / "second.parquet"
    for path, identifier, value, physical in (
        (first, 1, "original-first", 1),
        (second, 2, "original-second", "physical"),
    ):
        columns = {"id": [identifier], "path": [value]}
        columns.update({name: [physical] for name in physical_columns})
        _write(path, pa.table(columns))

    ds = ray.data.read_parquet(
        str(tmp_path), include_paths="source_file", merge_schema=merge_schema
    )

    expected = [
        {"id": 1, "path": "original-first", "source_file": str(first)},
        {"id": 2, "path": "original-second", "source_file": str(second)},
    ]
    # Filter before any action can materialize the unfiltered Dataset.
    filtered = ds.filter(expr=col("source_file") == str(first))
    assert filtered.select_columns(["source_file"]).take_all() == [
        {"source_file": str(first)}
    ]
    assert ds.schema().names == ["id", "path", "source_file"]
    assert ds.schema().base_schema.field("source_file").type == pa.string()
    batch = cast(pa.Table, ds.take_batch(batch_format="pyarrow"))
    assert batch.column_names == ds.schema().names
    assert sorted(batch.to_pylist(), key=lambda row: row["id"]) == expected


@pytest.mark.parametrize("datasource_v2", [True], indirect=True)
@pytest.mark.parametrize(
    ("include_paths", "path_name"),
    [
        pytest.param(True, "path", id="boolean"),
        pytest.param("source_file", "source_file", id="custom"),
    ],
)
def test_read_parquet_v2_path_overrides_only_file_column(
    tmp_path, datasource_v2, include_paths, path_name
):
    first = tmp_path / "first.parquet"
    second = tmp_path / "second.parquet"
    _write(first, pa.table({path_name: [1, 2]}))
    _write(second, pa.table({path_name: ["physical"]}))

    ds = ray.data.read_parquet(
        str(tmp_path), include_paths=include_paths, merge_schema=True
    )
    assert ds.schema().names == [path_name]
    assert ds.schema().base_schema.field(path_name).type == pa.string()
    expected = [str(first), str(first), str(second)]
    for read in (ds, ds.select_columns([path_name])):
        assert sorted(row[path_name] for row in read.take_all()) == expected


@pytest.mark.parametrize("datasource_v2", [True], indirect=True)
@pytest.mark.parametrize(
    "merge_schema",
    [pytest.param(False, id="sampled"), pytest.param(True, id="merged")],
)
def test_read_parquet_v2_path_does_not_hide_other_schema_conflicts(
    tmp_path, datasource_v2, merge_schema
):
    _write(tmp_path / "first.parquet", pa.table({"source_file": [1], "id": [1]}))
    _write(
        tmp_path / "second.parquet",
        pa.table({"source_file": ["physical"], "id": ["incompatible"]}),
    )

    with pytest.raises(pa.ArrowTypeError, match="id"):
        ray.data.read_parquet(
            str(tmp_path), include_paths="source_file", merge_schema=merge_schema
        )


def test_custom_path_column_rejects_partition_name(tmp_path):
    partition_dir = tmp_path / "year=2024"
    partition_dir.mkdir()
    path = partition_dir / "data.parquet"
    _write(path, pa.table({"id": [1]}))
    datasource = ParquetDatasourceV2(
        [str(tmp_path)],
        include_paths="year",
        partitioning=Partitioning(PartitionStyle.HIVE),
    )
    sample = FileManifest.construct_manifest(
        paths=[str(path)], sizes=[path.stat().st_size], chunk_metadatas=[None]
    )
    schema = datasource.infer_schema(sample)
    with pytest.raises(ValueError, match="conflicts with a partition column"):
        datasource.create_scanner(
            schema, partitioning=datasource.resolve_partitioning(sample)
        )
    scanner = datasource.create_scanner(schema)
    with pytest.raises(ValueError, match="conflicts with a partition column"):
        list(scanner.create_reader().read(sample))


@pytest.mark.parametrize("datasource_v2", [True], indirect=True)
@pytest.mark.parametrize(
    "merge_schema",
    [pytest.param(False, id="sampled"), pytest.param(True, id="merged")],
)
def test_read_parquet_v2_include_row_hash(tmp_path, datasource_v2, merge_schema):
    _write(tmp_path / "first.parquet", pa.table({"id": [1], "row_hash": [1]}))
    _write(tmp_path / "second.parquet", pa.table({"id": [2], "row_hash": ["physical"]}))

    ds = ray.data.read_parquet(
        str(tmp_path), include_row_hash=True, merge_schema=merge_schema
    )
    assert ds.schema().base_schema.field("row_hash").type == pa.uint64()
    batch = cast(pa.Table, ds.take_batch(batch_format="pyarrow"))
    assert batch.schema.field("row_hash").type == pa.uint64()
    assert sorted(batch["id"].to_pylist()) == [1, 2]


def test_read_parquet_v2_columns_applies_select_columns(tmp_path, restore_ctx):
    from ray.data._internal.logical.operators.map_operator import Project

    _write(tmp_path / "data.parquet", pa.table({"a": [1], "b": [2]}))

    restore_ctx.use_datasource_v2 = True
    with pytest.warns(DeprecationWarning, match="`columns=` on `read_parquet`"):
        ds = ray.data.read_parquet(str(tmp_path), columns=["a"])

    # ``columns=`` is applied via ``ds.select_columns([...])``, which
    # wraps the ReadFiles op in a Project node.
    dag = ds._logical_plan.dag
    assert isinstance(dag, Project)
    assert [expr.name for expr in dag.exprs] == ["a"]
    assert isinstance(dag.input_dependencies[0], ReadFiles)
    assert ds.take_all() == [{"a": 1}]


@pytest.mark.parametrize("datasource_v2", [True], indirect=True)
@pytest.mark.parametrize(
    ("kwargs", "error", "message"),
    [
        pytest.param(
            {"columns": "ab"},
            TypeError,
            r"`columns` must be a list of strings\.",
            id="columns-string",
        ),
        pytest.param(
            {"include_paths": ""}, ValueError, "must be nonempty", id="empty-path-name"
        ),
        pytest.param(
            {"include_paths": "row_hash", "include_row_hash": True},
            ValueError,
            "conflicts with `row_hash`",
            id="row-hash",
        ),
        pytest.param(
            {"include_paths": "__bsp_stub"},
            ValueError,
            "reserved column",
            id="reserved",
        ),
    ],
)
def test_read_parquet_v2_rejects_invalid_columns(
    tmp_path, datasource_v2, kwargs, error, message
):
    with pytest.raises(error, match=message):
        ray.data.read_parquet(str(tmp_path), **kwargs)


# ``read_parquet`` applies ``columns=`` with ``select_columns`` after the read
# is built, whatever ``merge_schema`` is; this case runs the ``merge_schema``
# read and ``test_read_parquet_v2_columns_applies_select_columns`` the default.
def test_read_parquet_v2_columns_with_include_paths_preserves_path(
    tmp_path, restore_ctx
):
    from ray.data._internal.logical.operators.map_operator import Project

    _write(tmp_path / "data.parquet", pa.table({"a": [1], "b": [2]}))

    restore_ctx.use_datasource_v2 = True
    with pytest.warns(DeprecationWarning, match="`columns=` on `read_parquet`"):
        ds = ray.data.read_parquet(
            str(tmp_path),
            columns=["a"],
            include_paths=True,
            merge_schema=True,
        )

    dag = ds._logical_plan.dag
    assert isinstance(dag, Project)
    # V1 ``columns=[...]`` retained ``"path"`` implicitly when
    # ``include_paths=True``; the V2 path appends it to keep that
    # behavior.
    assert [expr.name for expr in dag.exprs] == ["a", "path"]
    assert ds.take_all() == [{"a": 1, "path": str(tmp_path / "data.parquet")}]


class _FailFirstCallHandler(FSSpecHandler):
    """Local filesystem whose first call to each listing or open method raises."""

    def __init__(self):
        super().__init__(fsspec.filesystem("file"))
        self._failed_methods = set()

    def _fail_first_call(self, method: str):
        if method not in self._failed_methods:
            self._failed_methods.add(method)
            raise OSError(f"Transient error in {method}")

    def get_file_info(self, paths):
        self._fail_first_call("get_file_info")
        return super().get_file_info(paths)

    def get_file_info_selector(self, selector):
        self._fail_first_call("get_file_info_selector")
        return super().get_file_info_selector(selector)

    def open_input_file(self, path):
        self._fail_first_call("open_input_file")
        return super().open_input_file(path)


def test_read_parquet_v2_retries_transient_filesystem_errors(
    tmp_path, restore_data_context
):
    _write(tmp_path / "data.parquet", pa.table({"a": [1, 2, 3]}))

    restore_data_context.use_datasource_v2 = True
    restore_data_context.retried_io_errors.append("Transient error")
    filesystem = PyFileSystem(_FailFirstCallHandler())

    ds = ray.data.read_parquet(str(tmp_path), filesystem=filesystem)

    assert sorted(row["a"] for row in ds.take_all()) == [1, 2, 3]


def test_read_parquet_v2_filter_raises(tmp_path, restore_ctx):
    import pyarrow.dataset as pds

    _write(tmp_path / "data.parquet", pa.table({"a": [1, 2, 3]}))

    restore_ctx.use_datasource_v2 = True
    with pytest.raises(ValueError, match="`filter=` on `read_parquet`"):
        ray.data.read_parquet(str(tmp_path), filter=pds.field("a") > 1)


def test_read_parquet_v2_dataset_kwargs_rejects_partitioning(tmp_path, restore_ctx):
    _write(tmp_path / "data.parquet", pa.table({"a": [1]}))

    restore_ctx.use_datasource_v2 = True
    with pytest.warns(DeprecationWarning, match="`dataset_kwargs`"):
        with pytest.raises(
            ValueError, match="'partitioning' parameter isn't supported"
        ):
            ray.data.read_parquet(
                str(tmp_path), dataset_kwargs={"partitioning": "hive"}
            )


def test_read_parquet_v2_dataset_kwargs_rejects_filters(tmp_path, restore_ctx):
    _write(tmp_path / "data.parquet", pa.table({"a": [1]}))

    restore_ctx.use_datasource_v2 = True
    with pytest.warns(DeprecationWarning, match="`dataset_kwargs`"):
        with pytest.raises(ValueError, match="Row filtering via 'filters'"):
            ray.data.read_parquet(
                str(tmp_path), dataset_kwargs={"filters": [("a", ">", 0)]}
            )


def test_read_parquet_v2_dataset_kwargs_threads_through_to_scanner(
    tmp_path, restore_ctx
):
    _write(tmp_path / "data.parquet", pa.table({"a": [1, 2, 3]}))

    restore_ctx.use_datasource_v2 = True
    with pytest.warns(DeprecationWarning, match="`dataset_kwargs`"):
        ds = ray.data.read_parquet(
            str(tmp_path),
            dataset_kwargs={
                "coerce_int96_timestamp_unit": "ms",
                "read_dictionary": ["a"],
            },
        )

    # ``read_dictionary`` is renamed to ``dictionary_columns`` to match
    # ``pds.ParquetFileFormat``; ``coerce_int96_timestamp_unit`` passes
    # through unchanged.
    read_files_op = ds._logical_plan.dag
    assert isinstance(read_files_op, ReadFiles)
    assert isinstance(read_files_op.scanner, ParquetScanner)
    assert read_files_op.scanner.parquet_format_kwargs == {
        "coerce_int96_timestamp_unit": "ms",
        "dictionary_columns": ["a"],
    }


def test_read_parquet_v2_empty_dir_raises(tmp_path, restore_ctx):
    restore_ctx.use_datasource_v2 = True
    with pytest.raises(ValueError, match="no files found"):
        ray.data.read_parquet(str(tmp_path))


def _rows(ds):
    return sorted(r["a"] for r in ds.take_all())


def test_read_parquet_v2_missing_path_raises_without_flag(tmp_path, restore_ctx):
    restore_ctx.use_datasource_v2 = True
    real = tmp_path / "a.parquet"
    _write(real, pa.table({"a": [1, 2]}))
    missing = str(tmp_path / "gone.parquet")

    with pytest.raises(FileNotFoundError):
        ray.data.read_parquet([str(real), missing]).take_all()


def test_read_parquet_v2_ignore_missing_paths(tmp_path, restore_ctx):
    restore_ctx.use_datasource_v2 = True
    real = tmp_path / "a.parquet"
    _write(real, pa.table({"a": [1, 2]}))
    missing = str(tmp_path / "gone.parquet")

    ds = ray.data.read_parquet([str(real), missing], ignore_missing_paths=True)
    assert _rows(ds) == [1, 2]


def test_read_parquet_v2_skip_paths_drops_existing_file(tmp_path, restore_ctx):
    restore_ctx.use_datasource_v2 = True
    a = tmp_path / "a.parquet"
    b = tmp_path / "b.parquet"
    _write(a, pa.table({"a": [1, 2]}))
    _write(b, pa.table({"a": [3, 4]}))

    ds = ray.data.read_parquet([str(a), str(b)], skip_paths=[str(b)])
    assert _rows(ds) == [1, 2]


@pytest.mark.parametrize("as_path", [str, Path], ids=["str", "pathlib"])
def test_read_parquet_v2_skip_paths_accepts_single_path(tmp_path, as_path):
    # A bare str or Path is one path, not an iterable of paths. The datasource
    # resolves ``skip_paths`` on construction, so this needs no read.
    a = str(tmp_path / "a.parquet")
    b = tmp_path / "b.parquet"
    as_list = ParquetDatasourceV2(paths=[a], skip_paths=[str(b)]).skip_paths
    assert len(as_list) == 1
    single = ParquetDatasourceV2(paths=[a], skip_paths=as_path(b)).skip_paths
    assert single == as_list


def test_read_parquet_v2_skip_paths_drops_missing_without_ignore(tmp_path, restore_ctx):
    # ``skip_paths`` excludes a named path before the existence check, so a
    # missing entry is dropped even without ``ignore_missing_paths``.
    restore_ctx.use_datasource_v2 = True
    a = tmp_path / "a.parquet"
    _write(a, pa.table({"a": [1, 2]}))
    missing = str(tmp_path / "gone.parquet")

    ds = ray.data.read_parquet([str(a), missing], skip_paths=[missing])
    assert _rows(ds) == [1, 2]


def test_read_parquet_v2_skip_paths_excludes_file_under_directory(
    tmp_path, restore_ctx
):
    restore_ctx.use_datasource_v2 = True
    a = tmp_path / "a.parquet"
    b = tmp_path / "b.parquet"
    _write(a, pa.table({"a": [1, 2]}))
    _write(b, pa.table({"a": [3, 4]}))

    ds = ray.data.read_parquet([str(tmp_path)], skip_paths=[str(a)])
    assert _rows(ds) == [3, 4]


@pytest.mark.parametrize("datasource_v2", [False], indirect=True)
@pytest.mark.parametrize(
    ("kwargs", "message"),
    [
        pytest.param({"ignore_missing_paths": True}, "V2 datasource", id="ignore"),
        pytest.param({"skip_paths": ["unused"]}, "V2 datasource", id="skip"),
        pytest.param(
            {"include_paths": "source_file"}, "requires DataSourceV2", id="path"
        ),
    ],
)
def test_read_parquet_v1_rejects_new_params(tmp_path, datasource_v2, kwargs, message):
    with pytest.raises(NotImplementedError, match=message):
        ray.data.read_parquet(str(tmp_path), **kwargs)


def test_read_parquet_v1_empty_skip_paths_is_noop(tmp_path, restore_ctx):
    # An empty ``skip_paths`` requests nothing, so it must not trip the V1
    # guard even though V1 doesn't implement the parameter.
    restore_ctx.use_datasource_v2 = False
    a = tmp_path / "a.parquet"
    _write(a, pa.table({"a": [1, 2]}))

    ds = ray.data.read_parquet([str(a)], skip_paths=[])
    assert _rows(ds) == [1, 2]


def test_read_parquet_v2_reads_duplicated_paths(tmp_path, restore_ctx):
    # ``read_parquet([path] * k)`` deliberately multiplies the data; every
    # copy must be read (DATA-3723 regression: the bin packer unioned the
    # copies' row-group runs into one, silently dropping the repeats).
    # Several row groups so the footer indexer emits chunked runs, and a
    # small file so all copies pack into the same bin.
    table = pa.table({"x": list(range(1000))})
    path = tmp_path / "data.parquet"
    pq.write_table(table, path, row_group_size=100)

    restore_ctx.use_datasource_v2 = True
    ds = ray.data.read_parquet([str(path)] * 3)
    assert sorted(r["x"] for r in ds.take_all()) == sorted(list(range(1000)) * 3)
    assert ds.count() == 3 * 1000


def test_read_parquet_v2_uses_footer_indexer_with_bin_packer(tmp_path, restore_ctx):
    """With the footer indexer on, ``ListFiles`` pairs it with the bin packer.

    The packer sizes read units from footer stats, so ``override_num_blocks``
    no longer drives a partitioner bucket count for Parquet. The global
    ``DataContext`` must still not be mutated.
    """
    from ray.data._internal.datasource_v2.common.online_bin_packer import (
        OnlineBinPacker,
    )

    _write(tmp_path / "data.parquet", pa.table({"a": [1, 2, 3]}))

    restore_ctx.use_datasource_v2 = True
    original = restore_ctx.read_op_min_num_blocks
    ds = ray.data.read_parquet(str(tmp_path), override_num_blocks=7)

    list_files_op = ds._logical_plan.dag.input_dependencies[0]
    assert isinstance(list_files_op, ListFiles)
    assert isinstance(list_files_op.file_indexer, FooterFileIndexer)
    # The packer *is* the partitioner now: listing discovers row groups, the
    # partitioner groups them into read units.
    assert isinstance(list_files_op.file_partitioner, OnlineBinPacker)
    assert restore_ctx.read_op_min_num_blocks == original


def _physical_row_groups(directory):
    """``(path, rg_id)`` pairs and total rows from parquet footers on disk."""
    pairs = []
    total_rows = 0
    for path in sorted(directory.glob("*.parquet")):
        parquet_file = pq.ParquetFile(path)
        total_rows += parquet_file.metadata.num_rows
        pairs.extend((str(path), i) for i in range(parquet_file.num_row_groups))
    return pairs, total_rows


def _row_group_pairs(manifests):
    """Expand each listing/bin row into ``(path, rg_id)`` pairs plus row count."""
    pairs = []
    total_rows = 0
    for manifest in manifests:
        for path, md in zip(manifest.paths, manifest.file_chunk_metadatas):
            assert md is not None and "unit_ids" in md, (
                "FooterFileIndexer must emit row-group runs as FileChunk rows; "
                "without them OnlineBinPacker packs whole files"
            )
            pairs.extend((str(path), int(rg_id)) for rg_id in md["unit_ids"])
            total_rows += int(md["num_rows"])
    return sorted(pairs), total_rows


# 1 TiB: larger than any fixture row group, so coalescing merges a whole file
# and packing with this cap puts every run in one shared bin.
_UNLIMITED_BYTES = 1 << 40


# Two files of four 5-row groups. Coalescing happens in the indexer, so each
# case lists the files once and packs that listing with every packer setting
# whose outcome it decides: ``(max_bin_bytes, split_coalesced, expected_bins)``.
@pytest.mark.parametrize(
    "coalesce_bytes, packings",
    [
        # listing 8: f0:[0][1][2][3] f1:[0][1][2][3]
        pytest.param(
            0,
            [
                # bins 1: [ f0:0-3 | f1:0-3 ]
                (_UNLIMITED_BYTES, False, 1),
                # bins 8: [f0:0][f0:1][f0:2][f0:3] [f1:0][f1:1][f1:2][f1:3]
                (1, False, 8),
            ],
            id="uncoalesced",
        ),
        # listing 2: f0:[0 1 2 3] f1:[0 1 2 3]
        pytest.param(
            _UNLIMITED_BYTES,
            [
                # bins 1: [ f0:0-3 | f1:0-3 ]
                (_UNLIMITED_BYTES, False, 1),
                # bins 2: [f0:0-3] [f1:0-3]
                (1, False, 2),
                # bins 8: [f0:0][f0:1][f0:2][f0:3] [f1:0][f1:1][f1:2][f1:3]
                (1, True, 8),
            ],
            id="coalesced",
        ),
    ],
)
def test_footer_indexer_feeds_online_bin_packer(tmp_path, coalesce_bytes, packings):
    """Listing rows from ``FooterFileIndexer`` are what ``OnlineBinPacker`` packs.

    The indexer emits one manifest row per row-group run; the packer groups
    those runs into read units. Coalescing happens in the indexer, splitting
    coalesced runs back at physical boundaries happens in the packer.
    """
    from pyarrow.fs import LocalFileSystem

    from ray.data._internal.datasource_v2.common.online_bin_packer import (
        OnlineBinPacker,
    )

    _write_row_groups(tmp_path, num_files=2, rows_per_file=20, row_group_size=5)
    physical, physical_rows = _physical_row_groups(tmp_path)
    assert physical_rows == 40

    indexer = FooterFileIndexer(
        ignore_missing_paths=False,
        num_workers=1,
        coalesce_bytes=coalesce_bytes,
        footer_batch_size=2,
    )
    listed = list(
        indexer.list_files(
            pa.array([str(tmp_path)]),
            filesystem=LocalFileSystem(),
            preserve_order=True,
        )
    )
    listed_pairs, listed_rows = _row_group_pairs(listed)
    # Uncoalesced: one listing row per row group. Coalesced: one per file.
    assert sum(len(manifest) for manifest in listed) == (2 if coalesce_bytes else 8)
    assert listed_pairs == physical
    assert listed_rows == physical_rows

    for max_bin_bytes, split_coalesced, expected_bins in packings:
        packer = OnlineBinPacker(max_bin_bytes, split_coalesced=split_coalesced)
        bins = []
        for manifest in listed:
            packer.add_input(manifest)
            while packer.has_partition():
                bins.append(packer.next_partition())
        packer.finalize()
        while packer.has_partition():
            bins.append(packer.next_partition())

        packed_pairs, packed_rows = _row_group_pairs(bins)
        case = (max_bin_bytes, split_coalesced)
        assert len(bins) == expected_bins, case
        assert packed_pairs == physical, case
        assert packed_rows == physical_rows, case


def _write_row_groups(path, *, num_files, rows_per_file, row_group_size):
    """Write ``num_files`` parquet files, each split into several row groups."""
    for i in range(num_files):
        pq.write_table(
            pa.table({"a": list(range(rows_per_file))}),
            str(path / f"f{i}.parquet"),
            row_group_size=row_group_size,
        )


@pytest.fixture
def tag_task_memory():
    """A block udf adding the ``memory`` its read task was assigned as a column."""

    def tag_memory(table):
        # The planner probes the udf on the driver, where nothing is assigned.
        try:
            memory = ray.get_runtime_context().get_assigned_resources().get("memory")
        except AssertionError:
            memory = None
        return table.append_column(
            "memory", pa.array([memory] * len(table), type=pa.float64())
        )

    return tag_memory


def test_read_task_requests_its_bin_estimate(
    tmp_path, restore_ctx, monkeypatch, tag_task_memory
):
    """Each read task requests its bin's estimate as memory, below the safe default
    it requested before; with a one-byte cap every row group is its own bin."""
    _write_row_groups(tmp_path, num_files=2, rows_per_file=400, row_group_size=100)
    monkeypatch.setenv("RAY_DATA_PARQUET_BIN_PACKING_BYTES", "1")
    restore_ctx.use_datasource_v2 = True

    ds = ray.data.read_parquet(str(tmp_path), _block_udf=tag_task_memory)
    memory = [row["memory"] for row in ds.take_all()]
    assert len(memory) == 800
    safe_default = get_safe_default_logical_memory({"num_cpus": 1})
    assert all(m is not None and 0 < m < safe_default for m in memory)


@pytest.mark.parametrize("datasource_v2", [True], indirect=True)
def test_read_task_memory_estimate_disabled(tmp_path, datasource_v2, tag_task_memory):
    """With the flag off, a read task requests no memory."""
    _write_row_groups(tmp_path, num_files=1, rows_per_file=100, row_group_size=100)
    DataContext.get_current().read_task_memory_estimate_enabled = False

    ds = ray.data.read_parquet(str(tmp_path), _block_udf=tag_task_memory)
    assert [row["memory"] for row in ds.take_all()] == [None] * 100


def _optimized_count_plan(ds):
    """The plan ``Dataset.count()`` executes, without executing it.

    ``Dataset.count()`` builds this internally and never exposes it, so tests
    reconstruct it to assert on the optimizer's output.
    """
    from ray.data._internal.logical.interfaces import LogicalPlan
    from ray.data._internal.logical.operators.count_operator import Count
    from ray.data._internal.logical.operators.map_operator import Project
    from ray.data._internal.logical.optimizers import LogicalOptimizer

    count_op = Count(
        input_dependencies=[
            Project(exprs=[], input_dependencies=[ds._logical_plan.dag])
        ]
    )
    return LogicalOptimizer().optimize(LogicalPlan(count_op, ds.context))


def _walk(op):
    yield op
    for child in op.input_dependencies:
        yield from _walk(child)


def test_count_pushdown_replaces_footer_indexer(tmp_path, restore_ctx):
    """An unfiltered ``count()`` must not run the footer indexer.

    ``FooterFileIndexer`` subclasses ``NonSamplingFileIndexer`` but overrides
    ``list_files``, so it footer-sweeps every file during listing -- the exact
    IO this rule exists to defer into the parallel count pass -- and emits one
    manifest row per row-group run, which would count each file once per run.
    """
    from ray.data._internal.datasource_v2.common.non_sampling_file_indexer import (
        NonSamplingFileIndexer,
    )
    from ray.data._internal.logical.operators.map_operator import MapBatches

    _write(tmp_path / "data.parquet", pa.table({"a": [1, 2, 3]}))

    restore_ctx.use_datasource_v2 = True
    ds = ray.data.read_parquet(str(tmp_path))
    list_files_before = ds._logical_plan.dag.input_dependencies[0]
    assert isinstance(list_files_before, ListFiles)
    assert isinstance(list_files_before.file_indexer, FooterFileIndexer)

    dag = _optimized_count_plan(ds).dag

    assert isinstance(dag, MapBatches)
    assert not any(isinstance(op, ReadFiles) for op in _walk(dag))

    (list_files_op,) = [op for op in _walk(dag) if isinstance(op, ListFiles)]
    # Exact type: an ``isinstance`` check is precisely what let the footer
    # indexer through before.
    assert type(list_files_op.file_indexer) is NonSamplingFileIndexer
    assert list_files_op.file_partitioner is None


@pytest.mark.parametrize(
    "read_kwargs", [{}, {"include_paths": True}], ids=["plain", "include_paths"]
)
def test_count_pushdown_preserves_list_files_fields(tmp_path, restore_ctx, read_kwargs):
    _write(tmp_path / "data.parquet", pa.table({"a": [1, 2, 3]}))

    restore_ctx.use_datasource_v2 = True
    ds = ray.data.read_parquet(str(tmp_path), **read_kwargs)
    original = ds._logical_plan.dag.input_dependencies[0]
    assert isinstance(original, ListFiles)

    (rebuilt,) = [
        op for op in _walk(_optimized_count_plan(ds).dag) if isinstance(op, ListFiles)
    ]

    assert rebuilt.paths == original.paths
    assert rebuilt.source_paths == original.source_paths
    assert rebuilt.file_extensions == original.file_extensions
    assert rebuilt.partition_filter is original.partition_filter


@pytest.mark.parametrize("case", ["predicate", "limit"])
def test_count_pushdown_declines_row_reducing_reads(tmp_path, restore_ctx, case):
    """A row-reducing pushdown makes footer ``num_rows`` an overcount."""
    from ray.data.expressions import col

    _write(tmp_path / "data.parquet", pa.table({"a": [1, 2, 3, 4]}))

    restore_ctx.use_datasource_v2 = True
    # The decline is a plan decision, so both listings check the plan; the
    # count runs once, on the ``merge_schema`` read left in ``ds``.
    for merge_schema in [False, True]:
        ds = ray.data.read_parquet(str(tmp_path), merge_schema=merge_schema)
        ds = ds.filter(expr=col("a") > 2) if case == "predicate" else ds.limit(2)
        count_plan = _optimized_count_plan(ds).dag
        assert any(isinstance(op, ReadFiles) for op in _walk(count_plan)), merge_schema
    assert ds.count() == 2


@pytest.mark.parametrize(
    "num_files,rows_per_file,row_group_size",
    [(1, 10, None), (3, 100, 10), (4, 1000, 250)],
    ids=["single_file", "multi_file_many_row_groups", "multi_file_large"],
)
def test_count_matches_rows(
    tmp_path, restore_ctx, num_files, rows_per_file, row_group_size
):
    """End-to-end count correctness, including multi-row-group files.

    Regression guard for over-counting: the footer indexer emits one manifest
    row per row-group run, so a multi-row-group file would otherwise be counted
    once per run.
    """
    _write_row_groups(
        tmp_path,
        num_files=num_files,
        rows_per_file=rows_per_file,
        row_group_size=row_group_size,
    )

    restore_ctx.use_datasource_v2 = True

    assert ray.data.read_parquet(str(tmp_path)).count() == num_files * rows_per_file


def test_filtered_count_reads_only_partial_runs(tmp_path, restore_ctx, monkeypatch):
    """Runs the footers settle, nulls and folder columns included, are not read;
    only the rest are."""
    # f000..f003 hold ids 0..399, 100 per file in row groups of 50. The same
    # files sit in folders too: half=0 holds f000 and f001, half=1 the rest.
    flat = tmp_path / "flat"
    flat.mkdir()
    hive = tmp_path / "hive"
    for i in range(4):
        name = f"f{i:03d}.parquet"
        ids = pa.table({"id": list(range(i * 100, i * 100 + 100))})
        pq.write_table(ids, str(flat / name), row_group_size=50)
        folder = hive / f"half={i // 2}"
        folder.mkdir(parents=True, exist_ok=True)
        (folder / name).write_bytes((flat / name).read_bytes())
    restore_ctx.use_datasource_v2 = True
    trace_path = tmp_path / "worker-reads.jsonl"
    original_create_scanner = ParquetDatasourceV2.create_scanner

    @dataclass(frozen=True)
    class RecordingScanner(ParquetScanner):
        def create_reader(self) -> ParquetFileReader:
            reader = super().create_reader()
            # Trace the manifest a scan is about to open. Answered runs never
            # reach ``_get_fragments_to_read``, so a recorded path was read.
            original_fragments = reader._get_fragments_to_read

            def traced_fragments(dataset, manifest):
                rows = [
                    {
                        "path": str(path),
                        "unit_ids": sorted(int(unit) for unit in metadata["unit_ids"]),
                    }
                    for path, metadata in zip(
                        manifest.paths, manifest.file_chunk_metadatas
                    )
                ]
                with open(trace_path, "a", encoding="utf-8") as trace:
                    trace.write(json.dumps(rows) + "\n")
                return original_fragments(dataset, manifest)

            reader._get_fragments_to_read = traced_fragments
            return reader

    def create_scanner(datasource, schema, filesystem=None, **options):
        scanner = original_create_scanner(datasource, schema, filesystem, **options)
        return RecordingScanner(
            **{field.name: getattr(scanner, field.name) for field in fields(scanner)}
        )

    monkeypatch.setattr(ParquetDatasourceV2, "create_scanner", create_scanner)

    # Every surviving run is fully matched: count() must not open any file.
    all_matched = ray.data.read_parquet(str(flat)).filter(expr=col("id") >= 200)
    assert all_matched.count() == 200
    assert not trace_path.exists()

    # f2's first row group is partial; f3 is fully matched and must be skipped.
    partial = ray.data.read_parquet(str(flat)).filter(expr=col("id") >= 225)
    assert partial.count() == 175

    records = [json.loads(line) for line in trace_path.read_text().splitlines()]
    # f2 mixes a partial row group (0) and a matched one (1). The packer keeps
    # the priced matched run in its own row, so row group 1 and all of f3 are
    # answered from their footers and only f2's partial row group 0 is read.
    assert [row for record in records for row in record] == [
        {"path": str(flat / "f002.parquet"), "unit_ids": [0]}
    ]

    # A normal read answers nothing from footers, so each file stays one
    # manifest row and the reader scans its row groups together instead of
    # reopening the file.
    trace_path.unlink()
    normal = ray.data.read_parquet(str(flat)).filter(expr=col("id") >= 225)
    assert len(normal.take_all()) == 175
    records = [json.loads(line) for line in trace_path.read_text().splitlines()]
    assert sorted(
        (row["path"], tuple(row["unit_ids"])) for record in records for row in record
    ) == [
        (str(flat / "f002.parquet"), (0, 1)),
        (str(flat / "f003.parquet"), (0, 1)),
    ]

    # A filter on a folder column alone is answered from footers too.
    trace_path.unlink()
    by_folder = ray.data.read_parquet(str(hive)).filter(expr=col("half") == "1")
    assert by_folder.count() == 200
    assert not trace_path.exists()

    # With a data filter too, only the partial row group is read. Every row in
    # half=1 passes ``id >= 25``, so only the folder filter keeps it out.
    both = ray.data.read_parquet(str(hive)).filter(
        expr=(col("half") == "0") & (col("id") >= 25)
    )
    assert both.count() == 175
    records = [json.loads(line) for line in trace_path.read_text().splitlines()]
    assert [row for record in records for row in record] == [
        {"path": str(hive / "half=0" / "f000.parquet"), "unit_ids": [0]}
    ]

    # Ids 0..99 in row groups of 50, with ids 0 and 50 null. PyArrow prunes no
    # row group with a null unless its min equals its max.
    nulls = tmp_path / "nulls"
    nulls.mkdir()
    ids = pa.array([None if i % 50 == 0 else i for i in range(100)], pa.int64())
    pq.write_table(pa.table({"id": ids}), str(nulls / "f.parquet"), row_group_size=50)
    trace_path.unlink()
    with_nulls = ray.data.read_parquet(str(nulls))
    assert with_nulls.filter(expr=col("id") >= 50).count() == 49
    assert with_nulls.filter(expr=col("id").is_null()).count() == 2
    assert not trace_path.exists()

    # A normal read skips row group 0: none of its rows match.
    assert len(with_nulls.filter(expr=col("id") >= 50).take_all()) == 49
    records = [json.loads(line) for line in trace_path.read_text().splitlines()]
    assert [row for record in records for row in record] == [
        {"path": str(nulls / "f.parquet"), "unit_ids": [1]}
    ]

    # Grouping by a folder column needs only row counts from files whose folders
    # supply it. root.parquet stores ``year`` itself, so it is read.
    folders = tmp_path / "folders"
    (folders / "year=2024").mkdir(parents=True)
    pq.write_table(
        pa.table({"id": range(100)}),
        str(folders / "year=2024" / "f.parquet"),
        row_group_size=50,
    )
    pq.write_table(
        pa.table({"id": range(100), "year": ["2022"] * 100}),
        str(folders / "root.parquet"),
        row_group_size=50,
    )
    root, in_folder = str(folders / "root.parquet"), str(
        folders / "year=2024/f.parquet"
    )

    def counts_and_reads(ds):
        trace_path.unlink(missing_ok=True)
        counts = sorted(
            (row["year"], row["count()"])
            for row in ds.groupby("year").count().take_all()
        )
        lines = trace_path.read_text().splitlines()
        reads = sorted(
            (row["path"], tuple(row["unit_ids"]))
            for line in lines
            for row in json.loads(line)
        )
        return counts, reads

    filtered = ray.data.read_parquet(str(folders)).filter(expr=col("id") >= 25)
    assert counts_and_reads(filtered) == (
        [("2022", 75), ("2024", 75)],
        [(root, (0, 1)), (in_folder, (0,))],
    )
    assert counts_and_reads(ray.data.read_parquet(str(folders))) == (
        [("2022", 100), ("2024", 100)],
        [(root, (0, 1))],
    )
    restore_ctx.execution_options.preserve_order = True
    ordered = ray.data.read_parquet(str(folders)).filter(expr=col("id") >= 25)
    years = [row["year"] for row in ordered.select_columns(["year"]).take_all()]
    assert years == ["2022"] * 75 + ["2024"] * 75


@pytest.mark.parametrize(
    "predicate",
    [
        col("x").is_in([5, None]),
        col("x").not_in([5]),
        ~(col("x") >= 60),
        (col("x") >= 0) & col("s").is_not_null(),
        col("f") >= 0,
    ],
    ids=["is_in_keeps_null", "not_in_keeps_null", "not", "two_null_columns", "nan"],
)
def test_footer_decisions_on_nulls_and_nan_match_the_filter(
    tmp_path, restore_ctx, predicate
):
    """Row groups with nulls are pruned and counted from footers. Which rows a
    null or NaN keeps depends on the predicate, so compare with the filter run
    in memory."""
    rows = range(100)
    table = pa.table(
        {
            "x": pa.array(
                [None if i % 10 == 3 or 40 <= i < 60 else i for i in rows], pa.int64()
            ),
            "s": [None if i % 7 == 0 else f"s{i:03d}" for i in rows],
            "f": [
                None if i % 9 == 0 else math.nan if i % 11 == 0 else float(i)
                for i in rows
            ],
        }
    )
    pq.write_table(table, str(tmp_path / "data.parquet"), row_group_size=20)
    restore_ctx.use_datasource_v2 = True

    expected = ray.data.from_arrow(table).filter(expr=predicate)
    ds = ray.data.read_parquet(str(tmp_path)).filter(expr=predicate)

    assert ds.count() == expected.count()
    assert sorted(map(repr, ds.take_all())) == sorted(map(repr, expected.take_all()))


def test_count_pushdown_honors_skip_paths(tmp_path, restore_ctx):
    """The rebuilt indexer must keep ``skip_paths``, or the skipped file's rows
    are counted even though reading the dataset excludes them."""
    a = tmp_path / "a.parquet"
    b = tmp_path / "b.parquet"
    _write(a, pa.table({"a": [1, 2]}))
    _write(b, pa.table({"a": [3, 4, 5]}))

    restore_ctx.use_datasource_v2 = True
    ds = ray.data.read_parquet([str(a), str(b)], skip_paths=[str(b)])

    assert ds.count() == 2


def test_count_pushdown_skip_paths_tolerates_missing_path(tmp_path, restore_ctx):
    """``skip_paths`` drops a named path before the existence check, so a
    skipped-but-missing path must not fail a pushed-down ``count()``."""
    a = tmp_path / "a.parquet"
    _write(a, pa.table({"a": [1, 2]}))
    missing = str(tmp_path / "gone.parquet")

    restore_ctx.use_datasource_v2 = True
    ds = ray.data.read_parquet([str(a), missing], skip_paths=[missing])

    assert ds.count() == 2


def _break_data_pages(path, row_groups):
    """Overwrite the start of every data page in ``row_groups`` but keep the
    footer, so only reading those row groups' rows fails."""
    metadata = pq.read_metadata(str(path))
    data = bytearray(path.read_bytes())
    for row_group in row_groups:
        for column in range(metadata.num_columns):
            offset = metadata.row_group(row_group).column(column).data_page_offset
            data[offset : offset + 8] = b"\xff" * 8
    path.write_bytes(data)


@pytest.mark.parametrize("datasource_v2", [True], indirect=True)
def test_min_max_pushdown_answers_from_row_group_statistics(tmp_path, datasource_v2):
    """Row groups whose statistics give the min, max and nulls aren't read."""
    table = pa.table(
        {
            "i": pa.array([3, None, -1, 5, 0, 7], pa.int64()),
            "u": pa.array([0, 2**32 - 1, 5, None, 9, 1], pa.uint32()),
            # The last row group is all NaN, which statistics skip, so it's read.
            "f": pa.array([0.0, 2.5, -0.0, None, float("nan"), float("nan")]),
            # NaN next to numbers: statistics skip it, as Ray's min and max do.
            "f_some_nan": [float("nan"), 1.5, -2.0, None, 3.0, 0.5],
            "b": [True, None, False, True, True, True],
            "d": [datetime.date(2024, 1, day) for day in range(6, 0, -1)],
            "ts": pa.array(
                [1, 1_700_000_000_123_456_789, -5, None, 0, 2],
                pa.timestamp("ns", tz="UTC"),
            ),
            "t": pa.array([1, 86_399_999_999_999, 5, 6, None, 0], pa.time64("ns")),
            "all_null_first": pa.array([None, None, 1, 2, 3, 4], pa.int32()),
            # Its max is past year 9999, which has no Python value, so only its
            # min is aggregated.
            "far_date": pa.array([0, 3_000_000, 1, 2, 3, 4], pa.date32()),
        }
    )
    clean, broken = tmp_path / "clean", tmp_path / "broken"
    for directory in (clean, broken):
        directory.mkdir()
        pq.write_table(
            table,
            str(directory / "data.parquet"),
            row_group_size=2,
            use_dictionary=False,
        )
        _write(directory / "empty.parquet", table.slice(0, 0))
    _break_data_pages(broken / "data.parquet", row_groups=range(2))
    aggs = [
        agg
        for name in table.column_names
        if name != "far_date"
        for agg in (
            Min(name),
            Max(name),
            Min(name, ignore_nulls=False, alias_name=f"min_{name}_with_nulls"),
        )
    ] + [Min("far_date")]

    ds = ray.data.read_parquet(str(broken))

    with pytest.raises(OSError, match="data.parquet"):
        ds.sum("i")
    expected = ray.data.read_parquet(str(clean)).materialize().aggregate(*aggs)
    assert ds.aggregate(*aggs) == expected

    # Under a filter only the fully matched row groups, the two broken ones,
    # come from statistics. The last is partly matched, so it is read.
    in_range = col("d") >= datetime.date(2024, 1, 2)
    expected = (
        ray.data.read_parquet(str(clean))
        .materialize()
        .filter(expr=in_range)
        .aggregate(Min("i"), Max("i"))
    )
    assert ds.filter(expr=in_range).aggregate(Min("i"), Max("i")) == expected


@pytest.mark.parametrize(
    "tables",
    [
        # An int32 footer row, not cast to float64, would give int64 results.
        pytest.param(
            {"int32.parquet": pa.table({"x": pa.array([-7, 5], pa.int32())})},
            id="other_type",
        ),
        pytest.param(
            {
                "x.parquet": pa.table({"x": [-7.0, 5.0]}),
                "no_x.parquet": pa.table({"y": [1]}),
            },
            id="missing_column",
        ),
    ],
)
@pytest.mark.parametrize("datasource_v2", [True], indirect=True)
def test_min_max_pushdown_matches_a_full_read(tmp_path, datasource_v2, tables):
    """A file storing the column as another type, or not at all, gives what a
    full read gives."""
    clean, broken = tmp_path / "clean", tmp_path / "broken"
    for directory in (clean, broken):
        directory.mkdir()
        for name, table in tables.items():
            pq.write_table(table, str(directory / name), use_dictionary=False)
    # A file without ``x`` is still read, but none of its pages are.
    for name in tables:
        _break_data_pages(broken / name, row_groups=[0])
    aggs = [Min("x"), Max("x"), Min("x", ignore_nulls=False, alias_name="min_null")]
    schema = pa.schema([("x", pa.float64())])

    ds = ray.data.read_parquet(str(broken), schema=schema)
    full = ray.data.read_parquet(str(clean), schema=schema).materialize()

    pd.testing.assert_frame_equal(
        ds.groupby(None).aggregate(*aggs).to_pandas(),
        full.groupby(None).aggregate(*aggs).to_pandas(),
    )


@pytest.mark.parametrize(
    "aggregate",
    [
        pytest.param(
            lambda ds: ds.groupby(None).aggregate(Min("x"), Sum("x")),
            id="other_aggregate",
        ),
        pytest.param(lambda ds: ds.groupby("s").min("x"), id="group_by"),
        pytest.param(lambda ds: ds.limit(1).groupby(None).min("x"), id="limit"),
        pytest.param(lambda ds: ds.groupby(None).max("s"), id="string"),
    ],
)
@pytest.mark.parametrize("datasource_v2", [True], indirect=True)
def test_min_max_pushdown_declines(tmp_path, datasource_v2, aggregate):
    """Aggregates statistics can't answer exactly read the rows."""
    path = tmp_path / "data.parquet"
    pq.write_table(
        pa.table({"x": [1, 2], "s": ["a", "b"]}), str(path), use_dictionary=False
    )
    _break_data_pages(path, row_groups=[0])

    with pytest.raises(OSError, match="data.parquet"):
        aggregate(ray.data.read_parquet(str(path))).take_all()


def test_merge_schema_discovers_column_after_default_sample(tmp_path, restore_ctx):
    from ray.data.expressions import col

    for i in range(17):
        if i == 16:
            table = pa.table({"id": [i], "new_feature": ["latest"]})
            table = table.cast(
                pa.schema(
                    [
                        pa.field("id", pa.int64()),
                        pa.field("new_feature", pa.string(), nullable=False),
                    ]
                )
            )
        else:
            table = pa.table({"id": [i]})
        _write(tmp_path / f"f{i:02d}.parquet", table)

    restore_ctx.use_datasource_v2 = True
    bounded = ray.data.read_parquet(str(tmp_path))
    merged = ray.data.read_parquet(str(tmp_path), merge_schema=True)

    assert "new_feature" not in bounded.schema().names
    assert "new_feature" in merged.schema().names
    list_files = merged._logical_plan.dag.input_dependencies[0]
    assert isinstance(list_files, ListFiles)
    assert list_files.prelisted_file_infos is not None
    assert sum(len(block) for block in list_files.prelisted_file_infos) == 17

    rows = sorted(merged.take_all(), key=lambda row: row["id"])
    assert all(row["new_feature"] is None for row in rows[:16])
    assert rows[16]["new_feature"] == "latest"
    assert merged.filter(expr=col("new_feature") == "latest").select_columns(
        ["id", "new_feature"]
    ).take_all() == [{"id": 16, "new_feature": "latest"}]


def test_merge_schema_warns_for_large_candidate_set(
    tmp_path, restore_ctx, monkeypatch, caplog
):
    import importlib

    first = tmp_path / "a.parquet"
    second = tmp_path / "b.parquet"
    _write(first, pa.table({"id": [1]}))
    _write(second, pa.table({"id": [2]}))

    restore_ctx.use_datasource_v2 = True
    read_api = importlib.import_module("ray.data.read_api")
    monkeypatch.setattr(read_api, "_FULL_SCHEMA_INFERENCE_WARNING_FILE_COUNT", 1)
    # Ray's logger hierarchy can stop propagation before caplog's root handler.
    monkeypatch.setattr(read_api.logger, "handlers", [caplog.handler])
    monkeypatch.setattr(read_api.logger, "propagate", False)

    with caplog.at_level(logging.WARNING, logger="ray.data.read_api"):
        ray.data.read_parquet([str(first), str(second)], merge_schema=True)

    messages = [
        record.getMessage()
        for record in caplog.records
        if record.name == "ray.data.read_api"
        and "candidate files" in record.getMessage()
    ]
    assert len(messages) == 1
    assert "2 candidate files" in messages[0]


def test_merge_schema_null_fills_nested_struct_field(tmp_path, restore_ctx):
    old_schema = pa.schema(
        [
            pa.field("id", pa.int64()),
            pa.field(
                "nested",
                pa.struct([pa.field("a", pa.int64(), nullable=False)]),
                nullable=False,
            ),
        ]
    )
    new_schema = pa.schema(
        [
            pa.field("id", pa.int64()),
            pa.field(
                "nested",
                pa.struct(
                    [
                        pa.field("a", pa.int64(), nullable=False),
                        pa.field("late", pa.string(), nullable=True),
                    ]
                ),
                nullable=False,
            ),
        ]
    )
    _write(
        tmp_path / "a.parquet",
        pa.Table.from_pylist([{"id": 1, "nested": {"a": 1}}], schema=old_schema),
    )
    _write(
        tmp_path / "b.parquet",
        pa.Table.from_pylist(
            [{"id": 2, "nested": {"a": 2, "late": "value"}}],
            schema=new_schema,
        ),
    )

    restore_ctx.use_datasource_v2 = True
    ds = ray.data.read_parquet(str(tmp_path), merge_schema=True)

    bounded = ray.data.read_parquet(str(tmp_path))
    assert ds.schema().base_schema == bounded.schema().base_schema
    rows = sorted(ds.take_all(), key=lambda row: row["id"])
    assert rows[0]["nested"]["late"] is None
    assert rows[1]["nested"]["late"] == "value"


def test_read_parquet_v2_drops_nested_fields_outside_inferred_schema(
    tmp_path, restore_ctx
):
    old_schema = pa.schema(
        [
            pa.field("id", pa.int64()),
            pa.field(
                "nested",
                pa.struct([pa.field("a", pa.int64())]),
            ),
        ]
    )
    expanded_schema = pa.schema(
        [
            pa.field("id", pa.int64()),
            pa.field(
                "nested",
                pa.struct(
                    [
                        pa.field("a", pa.int64()),
                        pa.field("late", pa.string()),
                    ]
                ),
            ),
        ]
    )
    for i in range(16):
        _write(
            tmp_path / f"f{i:02d}.parquet",
            pa.Table.from_pylist([{"id": i, "nested": {"a": i}}], schema=old_schema),
        )
    _write(
        tmp_path / "f16.parquet",
        pa.Table.from_pylist(
            [{"id": 16, "nested": {"a": 16, "late": "value"}}],
            schema=expanded_schema,
        ),
    )

    restore_ctx.use_datasource_v2 = True
    ds = ray.data.read_parquet(str(tmp_path))

    assert [field.name for field in ds.schema().base_schema.field("nested").type] == [
        "a"
    ]
    rows = sorted(ds.take_all(), key=lambda row: row["id"])
    assert len(rows) == 17
    assert rows[-1]["nested"] == {"a": 16}


def test_read_parquet_v2_fallback_preserves_int96_timestamp_coercion(
    tmp_path, restore_ctx
):
    from datetime import datetime

    target_schema = pa.schema(
        [
            pa.field("id", pa.int64()),
            pa.field("nested", pa.struct([pa.field("x", pa.int64())])),
            pa.field("timestamp", pa.timestamp("ms")),
        ]
    )
    expanded_schema = pa.schema(
        [
            pa.field("id", pa.int64()),
            pa.field(
                "nested",
                pa.struct([pa.field("x", pa.int64()), pa.field("extra", pa.string())]),
            ),
            pa.field("timestamp", pa.timestamp("ms")),
        ]
    )
    timestamp = datetime(1500, 1, 1)
    for i in range(2):
        if i == 1:
            table = pa.Table.from_pylist(
                [
                    {
                        "id": i,
                        "nested": {"x": i, "extra": "late"},
                        "timestamp": timestamp,
                    }
                ],
                schema=expanded_schema,
            )
        else:
            table = pa.Table.from_pylist(
                [{"id": i, "nested": {"x": i}, "timestamp": timestamp}],
                schema=target_schema,
            )
        pq.write_table(
            table,
            str(tmp_path / f"f{i}.parquet"),
            use_deprecated_int96_timestamps=True,
        )

    restore_ctx.use_datasource_v2 = True
    with pytest.warns(DeprecationWarning, match="`dataset_kwargs`"):
        ds = ray.data.read_parquet(
            [str(tmp_path / "f0.parquet"), str(tmp_path / "f1.parquet")],
            schema=target_schema,
            dataset_kwargs={"coerce_int96_timestamp_unit": "ms"},
        )

    rows = sorted(ds.take_all(), key=lambda row: row["id"])
    assert len(rows) == 2
    assert rows[-1]["nested"] == {"x": 1}
    assert rows[-1]["timestamp"] == timestamp


def test_merge_schema_fails_on_incompatible_file_outside_sample(tmp_path, restore_ctx):
    for i in range(16):
        _write(tmp_path / f"f{i:02d}.parquet", pa.table({"id": [i]}))
    _write(
        tmp_path / "f16.parquet",
        pa.table({"id": pa.array([["bad"]], type=pa.list_(pa.string()))}),
    )

    restore_ctx.use_datasource_v2 = True
    assert ray.data.read_parquet(str(tmp_path)).schema().names == ["id"]
    with pytest.raises(pa.ArrowTypeError, match="f16.parquet"):
        ray.data.read_parquet(str(tmp_path), merge_schema=True)


def test_merge_schema_prelisted_chunks_preserve_arrow_buffers(
    tmp_path, restore_ctx, monkeypatch
):
    from ray.data._internal.datasource_v2.common import listing_utils

    monkeypatch.setattr(listing_utils, "DEFAULT_SCHEMA_FILE_INFO_BLOCK_SIZE", 1)
    first = tmp_path / "a.parquet"
    second = tmp_path / "b.parquet"
    _write(first, pa.table({"id": [1]}))
    _write(second, pa.table({"id": [2], "later": [3]}))

    original_sample_files = listing_utils.sample_files
    discovered_file_info_tables = []

    def capture_discovered_file_infos(*args, **kwargs):
        manifest = original_sample_files(*args, **kwargs)
        if kwargs.get("max_files") is None:
            discovered_file_info_tables.append(
                cast(pa.Table, manifest.as_block()).select(["__path", "__file_size"])
            )
        return manifest

    monkeypatch.setattr(listing_utils, "sample_files", capture_discovered_file_infos)

    restore_ctx.use_datasource_v2 = True
    ds = ray.data.read_parquet([str(first), str(second)], merge_schema=True, num_cpus=0)
    list_files = ds._logical_plan.dag.input_dependencies[0]
    assert isinstance(list_files, ListFiles)
    assert list_files.prelisted_file_infos is not None
    blocks = list_files.prelisted_file_infos
    source = discovered_file_info_tables[0]

    assert len(blocks) == 2
    assert all(block.schema == source.schema for block in blocks)
    assert [path for block in blocks for path in block["__path"].to_pylist()] == source[
        "__path"
    ].to_pylist()

    def buffer_addresses(table):
        return {
            buffer.address
            for column in table.columns
            for chunk in column.chunks
            for buffer in chunk.buffers()
            if buffer is not None
        }

    retained_buffer_addresses = set().union(
        *(buffer_addresses(block) for block in blocks)
    )
    assert buffer_addresses(source).isdisjoint(retained_buffer_addresses)


def test_merge_schema_prelisted_listing_skips_checkpointed_row_group(
    tmp_path, restore_ctx
):
    from pyarrow.fs import LocalFileSystem

    from ray.data._internal.datasource_v2.common.listing_utils import (
        list_files_for_each_block,
    )
    from ray.data._internal.datasource_v2.interfaces.file_manifest import FileManifest
    from ray.data._internal.datasource_v2.interfaces.read_units import (
        EXCLUDED_READ_UNIT_IDS_KWARG_NAME,
    )
    from ray.data._internal.execution.interfaces.task_context import TaskContext

    path = tmp_path / "data.parquet"
    pq.write_table(pa.table({"id": [1, 2, 3, 4]}), path, row_group_size=2)

    restore_ctx.use_datasource_v2 = True
    ds = ray.data.read_parquet(str(path), merge_schema=True)
    list_files = ds._logical_plan.dag.input_dependencies[0]
    assert isinstance(list_files, ListFiles)
    assert list_files.prelisted_file_infos is not None
    context = TaskContext(
        task_idx=0,
        op_name="ListFiles",
        kwargs={EXCLUDED_READ_UNIT_IDS_KWARG_NAME: {f"{path}#rg0"}},
    )

    blocks = list(
        list_files_for_each_block(
            list_files.prelisted_file_infos,
            context,
            indexer=list_files.file_indexer,
            filesystem=LocalFileSystem(),
            prelisted_file_infos=True,
            preserve_order=True,
        )
    )
    assert isinstance(ds._logical_plan.dag, ReadFiles)
    reader = ds._logical_plan.dag.scanner.create_reader()
    rows = [
        row
        for block in blocks
        for table in reader.read(FileManifest(block))
        for row in table.to_pylist()
    ]

    assert rows == [{"id": 3}, {"id": 4}]


def test_merge_schema_file_shuffle_spans_prelisted_blocks(
    tmp_path, restore_ctx, monkeypatch
):
    import numpy as np

    from ray.data._internal.datasource_v2.common import listing_utils
    from ray.data.datasource.file_based_datasource import FileShuffleConfig

    monkeypatch.setattr(listing_utils, "DEFAULT_SCHEMA_FILE_INFO_BLOCK_SIZE", 2)
    monkeypatch.setattr(restore_ctx.execution_options, "preserve_order", True)
    for i in range(8):
        _write(tmp_path / f"f{i:02d}.parquet", pa.table({"id": [i]}))

    restore_ctx.use_datasource_v2 = True
    ds = ray.data.read_parquet(
        str(tmp_path),
        merge_schema=True,
        shuffle=FileShuffleConfig(seed=42, reseed_after_execution=False),
    )
    list_files = ds._logical_plan.dag.input_dependencies[0]
    assert isinstance(list_files, ListFiles)
    assert list_files.prelisted_file_infos is not None
    assert len(list_files.prelisted_file_infos) == 4

    assert [row["id"] for row in ds.take_all()] == np.random.default_rng(
        42
    ).permutation(8).tolist()


def test_merge_schema_checkpoint_resume_filters_completed_rows(
    tmp_path, restore_ctx, monkeypatch
):
    from pyarrow.fs import LocalFileSystem

    from ray.data.checkpoint import CheckpointConfig
    from ray.data.expressions import col

    input_path = tmp_path / "input"
    input_path.mkdir()
    output_path = tmp_path / "output"
    pq.write_table(
        pa.table({"id": [0, 1, 2, 3]}), input_path / "data.parquet", row_group_size=2
    )
    monkeypatch.setattr(
        restore_ctx,
        "checkpoint_config",
        CheckpointConfig(
            id_column="id",
            checkpoint_path=str(tmp_path / "checkpoint"),
            override_filesystem=LocalFileSystem(),
            delete_checkpoint_on_success=False,
        ),
    )
    restore_ctx.use_datasource_v2 = True

    first = ray.data.read_parquet(str(input_path), merge_schema=True)
    first.filter(expr=col("id") < 2).map(
        lambda row: {**row, "run": "first"}
    ).write_parquet(str(output_path))

    resumed = ray.data.read_parquet(str(input_path), merge_schema=True)
    resumed.map(lambda row: {**row, "run": "resumed"}).write_parquet(str(output_path))

    rows = sorted(
        pq.read_table(str(output_path)).to_pylist(), key=lambda row: row["id"]
    )
    assert rows == [
        {"id": 0, "run": "first"},
        {"id": 1, "run": "first"},
        {"id": 2, "run": "resumed"},
        {"id": 3, "run": "resumed"},
    ]


def test_merge_schema_null_fills_with_extension_column(tmp_path, restore_ctx):
    import numpy as np

    if not hasattr(pa, "FixedShapeTensorArray"):
        pytest.skip("PyArrow fixed-shape tensor extension is unavailable")

    for i in range(17):
        data = {
            "id": pa.array([i]),
            "tensor": pa.FixedShapeTensorArray.from_numpy_ndarray(
                np.array([[i]], dtype=np.int64)
            ),
        }
        if i == 16:
            data["new_feature"] = pa.array(["latest"])
        _write(tmp_path / f"f{i:02d}.parquet", pa.table(data))

    restore_ctx.use_datasource_v2 = True
    ds = ray.data.read_parquet(str(tmp_path), merge_schema=True)

    assert "new_feature" in ds.schema().names
    rows = sorted(ds.take_all(), key=lambda row: row["id"])
    assert all(row["new_feature"] is None for row in rows[:16])
    assert rows[16]["new_feature"] == "latest"


@pytest.mark.parametrize("tensor_kind", ["native", "ray_v2"])
def test_merge_schema_arrow_null_fills_new_extension_column(
    tmp_path, restore_ctx, tensor_kind
):
    import numpy as np

    for i in range(17):
        data = {"id": pa.array([i])}
        if i == 16:
            if tensor_kind == "native":
                if not hasattr(pa, "FixedShapeTensorArray"):
                    pytest.skip("PyArrow fixed-shape tensor extension is unavailable")
                data["tensor"] = pa.FixedShapeTensorArray.from_numpy_ndarray(
                    np.array([[i]], dtype=np.int64)
                )
            else:
                from ray.data._internal.tensor_extensions.arrow import ArrowTensorTypeV2

                data["tensor"] = pa.ExtensionArray.from_storage(
                    ArrowTensorTypeV2((1,), pa.int64()),
                    pa.array([[i]], type=pa.large_list(pa.int64())),
                )
        _write(tmp_path / f"f{i:02d}.parquet", pa.table(data))

    restore_ctx.use_datasource_v2 = True
    ds = ray.data.read_parquet(str(tmp_path), merge_schema=True)

    assert isinstance(
        ds.schema().base_schema.field("tensor").type, pa.BaseExtensionType
    )
    id_is_null = []
    for batch in ds.iter_batches(batch_format="pyarrow"):
        batch = cast(pa.Table, batch)
        id_is_null.extend(
            zip(
                batch.column("id").to_pylist(),
                batch.column("tensor").is_null().to_pylist(),
            )
        )
    assert sorted(id_is_null) == [(i, i < 16) for i in range(17)]


def test_merge_schema_excludes_files_appended_after_planning(tmp_path, restore_ctx):
    _write(tmp_path / "a.parquet", pa.table({"id": [1]}))

    restore_ctx.use_datasource_v2 = True
    ds = ray.data.read_parquet(str(tmp_path), merge_schema=True)
    # Lineage keeps the planned candidates too. The restored plan is a copy of
    # ``ds``'s, so reading it covers reading ``ds``.
    restored = ray.data.Dataset.deserialize_lineage(ds.serialize_lineage())
    _write(tmp_path / "b.parquet", pa.table({"id": [2], "later": [3]}))

    assert ds.schema().names == ["id"]
    assert ds.count() == 1
    assert [row["id"] for row in restored.take_all()] == [1]


def test_merge_schema_applies_initial_path_filters(tmp_path, restore_ctx):
    keep = tmp_path / "keep.parquet"
    skip = tmp_path / "skip.parquet"
    missing = tmp_path / "missing.parquet"
    _write(keep, pa.table({"id": [1]}))
    _write(skip, pa.table({"id": [2], "skipped_column": [3]}))

    restore_ctx.use_datasource_v2 = True
    ds = ray.data.read_parquet(
        [str(keep), str(skip), str(missing)],
        merge_schema=True,
        skip_paths=[str(skip)],
        ignore_missing_paths=True,
    )

    assert ds.schema().names == ["id"]
    assert [row["id"] for row in ds.take_all()] == [1]


def test_merge_schema_partition_filtered_count(tmp_path, restore_ctx):
    from ray.data.expressions import col

    for year, count in (("2024", 2), ("2025", 3)):
        part = tmp_path / f"year={year}"
        part.mkdir()
        _write(part / "data.parquet", pa.table({"id": list(range(count))}))

    restore_ctx.use_datasource_v2 = True
    ds = ray.data.read_parquet(str(tmp_path), merge_schema=True)
    assert ds.count() == 5
    assert ds.filter(expr=col("year") == "2025").count() == 3


def test_merge_schema_rejects_schema_override_and_v1(tmp_path, restore_ctx):
    path = tmp_path / "a.parquet"
    _write(path, pa.table({"id": [1]}))

    restore_ctx.use_datasource_v2 = True
    with pytest.raises(ValueError, match="cannot be combined"):
        ray.data.read_parquet(
            str(path), schema=pa.schema([("id", pa.int64())]), merge_schema=True
        )

    restore_ctx.use_datasource_v2 = False
    with pytest.raises(NotImplementedError, match="requires the V2 datasource"):
        ray.data.read_parquet(str(path), merge_schema=True)


def _write_typed_partition_files(root, style: PartitionStyle, arrow_type=pa.int64()):
    paths = []
    for year, ids in [(2023, [0, 1, 2, 3]), (2024, [4, 5, 6, 7])]:
        directory = root / (
            f"year={year}" if style == PartitionStyle.HIVE else str(year)
        )
        directory.mkdir(parents=True)
        path = directory / "data.parquet"
        _write(
            path,
            pa.table({"id": ids, "year": pa.array([year] * 4, type=arrow_type)}),
        )
        paths.append(str(path))
    return paths


# The style decides how a path is parsed and the type what its value is cast
# to; the two are independent, so each style runs with one of the types.
@pytest.mark.parametrize(
    "style, arrow_type",
    [(PartitionStyle.HIVE, pa.int32()), (PartitionStyle.DIRECTORY, pa.int64())],
    ids=["hive-int32", "directory-int64"],
)
def test_partition_predicate_matches_memory_logical_schema(
    tmp_path, restore_ctx, style, arrow_type
):
    restore_ctx.use_datasource_v2 = True
    paths = _write_typed_partition_files(tmp_path, style, arrow_type)
    partitioning = Partitioning(style, base_dir=str(tmp_path), field_names=["year"])

    def read():
        return ray.data.read_parquet(
            paths, partitioning=partitioning, override_num_blocks=2
        )

    source_schema = read().schema()
    assert source_schema is not None
    schema = source_schema.base_schema
    assert isinstance(schema, pa.Schema)
    assert schema.field("year").type == arrow_type
    # The rows the files hold, in the read's logical schema: what an in-memory
    # dataset of the same data would filter.
    table = pa.Table.from_pylist(
        [{"id": i, "year": 2023 if i < 4 else 2024} for i in range(8)], schema=schema
    )

    expected = [{"id": i, "year": 2024} for i in [4, 5, 6, 7]]
    for expr in [col("year") == 2024, col("year") > 2023]:
        memory_rows = sorted(
            _native_filter(table, expr).to_pylist(), key=lambda row: row["id"]
        )
        file_rows = sorted(
            read().filter(expr=expr).take_all(), key=lambda row: row["id"]
        )
        assert memory_rows == expected, expr
        assert file_rows == expected, expr
    assert partitioning.field_types == {}


# Both files fall in the schema sample, so path order can only change which
# file a listing limit reaches first: only ``limit`` runs in both orders. The
# bare partition predicate with an ``id`` projection is
# ``test_partition_logical_type_prunes_before_worker_read[True-False]``, and a
# predicate that prunes every file is
# ``test_partition_logical_type_count_and_empty_projection``.
@pytest.mark.parametrize(
    "operation, expected_ids, reverse_paths",
    [
        ("and", [6, 7], False),
        ("or", [0, 4, 5, 6, 7], False),
        ("limit", [4, 5], False),
        ("limit", [4, 5], True),
    ],
)
def test_partition_logical_type_with_projection_filters_and_limit(
    tmp_path, restore_ctx, operation, expected_ids, reverse_paths
):
    restore_ctx.use_datasource_v2 = True
    paths = _write_typed_partition_files(tmp_path, PartitionStyle.HIVE)
    # Exercise multiple manifest rows for each file.
    for path in paths:
        table = pq.read_table(path, partitioning=None)
        pq.write_table(table, path, row_group_size=2)
    if reverse_paths:
        paths.reverse()
    ds = ray.data.read_parquet(
        paths,
        partitioning=Partitioning(PartitionStyle.HIVE, field_names=["year"]),
        override_num_blocks=2,
    )
    predicate = col("year") == 2024
    if operation == "and":
        predicate = predicate & (col("id") > 5)
    elif operation == "or":
        predicate = predicate | (col("id") == 0)
    ds = ds.filter(expr=predicate).select_columns(["id"])
    if operation == "limit":
        # Limit's row choice is unordered; require the right count and partition.
        rows = ds.limit(2).take_all()
        assert len(rows) == 2
        assert all(row["id"] in [4, 5, 6, 7] for row in rows)
    else:
        assert sorted(row["id"] for row in ds.take_all()) == expected_ids


def test_partition_logical_type_count_and_empty_projection(tmp_path, restore_ctx):
    restore_ctx.use_datasource_v2 = True
    paths = _write_typed_partition_files(tmp_path, PartitionStyle.HIVE)

    def read():
        return ray.data.read_parquet(
            paths, partitioning=Partitioning(PartitionStyle.HIVE), override_num_blocks=2
        )

    # ``count()`` already projects to no columns, so ``select_columns([])``
    # before it would run the same plan again.
    assert read().filter(expr=col("year") == 2024).count() == 4
    assert read().filter(expr=col("year") == 2025).select_columns([]).count() == 0


# Listing pruning drops a file wherever it sits, so path order only matters to
# the unpruned case, where ``limit(2)`` decides how far the read goes.
@pytest.mark.parametrize(
    "listing_pruning, reverse_paths", [(True, False), (False, False), (False, True)]
)
def test_partition_logical_type_prunes_before_worker_read(
    tmp_path, restore_ctx, monkeypatch, listing_pruning, reverse_paths
):
    restore_ctx.use_datasource_v2 = True
    root = tmp_path / "input"
    paths = _write_typed_partition_files(root, PartitionStyle.HIVE)
    matching_path = paths[1]
    if reverse_paths:
        paths.reverse()
    trace_path = str(tmp_path / "worker-reads.jsonl")
    original_create_scanner = ParquetDatasourceV2.create_scanner

    @dataclass(frozen=True)
    class RecordingScanner(ParquetScanner):
        def pushed_partition_pruner(self):
            return super().pushed_partition_pruner() if listing_pruning else None

        def create_reader(self) -> ParquetFileReader:
            reader = super().create_reader()
            original_read = reader.read

            def traced_read(input_split: FileManifest) -> Iterator[pa.Table]:
                import inspect

                with open(trace_path, "a", encoding="utf-8") as trace:
                    trace.write(
                        json.dumps(
                            {
                                "paths": input_split.paths.tolist(),
                                "pid": os.getpid(),
                                "source": str(
                                    Path(inspect.getfile(ParquetFileReader)).resolve()
                                ),
                            }
                        )
                        + "\n"
                    )
                yield from original_read(input_split)

            reader.read = traced_read
            return reader

    def create_scanner(datasource, schema, filesystem=None, **options):
        scanner = original_create_scanner(datasource, schema, filesystem, **options)
        return RecordingScanner(
            **{field.name: getattr(scanner, field.name) for field in fields(scanner)}
        )

    monkeypatch.setattr(ParquetDatasourceV2, "create_scanner", create_scanner)
    ds = (
        ray.data.read_parquet(
            paths, partitioning=Partitioning(PartitionStyle.HIVE), override_num_blocks=2
        )
        .filter(expr=col("year") == 2024)
        .select_columns(["id"])
    )
    if not listing_pruning:
        ds = ds.limit(2)
    rows = ds.take_all()
    assert len(rows) == (4 if listing_pruning else 2)
    assert all(row["id"] in [4, 5, 6, 7] for row in rows)
    with open(trace_path, encoding="utf-8") as trace:
        records = [json.loads(line) for line in trace]
    assert records
    assert {path for record in records for path in record["paths"]} == {matching_path}
    assert all(record["pid"] != os.getpid() for record in records)
    assert all(
        record["source"].endswith(
            "python/ray/data/_internal/datasource_v2/formats/parquet/parquet_file_reader.py"
        )
        for record in records
    )


@pytest.mark.parametrize("change", ["type", "value"])
def test_post_block_udf_partition_filter_matches_memory(tmp_path, restore_ctx, change):
    restore_ctx.use_datasource_v2 = True
    paths = _write_typed_partition_files(tmp_path, PartitionStyle.HIVE)

    def transform(table):
        year = table["year"]
        values = (
            year.cast(pa.string())
            if change == "type"
            else pc.call_function("subtract", [pa.scalar(4047), year])
        )
        return table.set_column(table.schema.get_field_index("year"), "year", values)

    def read():
        return ray.data.read_parquet(
            paths,
            partitioning=Partitioning(PartitionStyle.HIVE, field_names=["year"]),
            _block_udf=transform,
            override_num_blocks=2,
        )

    schema = read().schema().base_schema
    assert isinstance(schema, pa.Schema)
    assert schema.field("year").type == (
        pa.string() if change == "type" else pa.int64()
    )
    # The rows the files hold, through the same udf: what an in-memory dataset
    # of the read's output would filter.
    table = transform(
        pa.table({"id": list(range(8)), "year": [2023] * 4 + [2024] * 4})
    ).cast(schema)
    expr = col("year") == ("2024" if change == "type" else 2024)
    expected_ids = [4, 5, 6, 7] if change == "type" else [0, 1, 2, 3]
    expected = _native_filter(table, expr)
    assert sorted(expected["id"].to_pylist()) == expected_ids
    assert (
        sorted(row["id"] for row in table.filter(expr.to_pyarrow()).to_pylist())
        == expected_ids
    )

    # Each operation starts from a fresh plan.
    def actual():
        return read().filter(expr=expr)

    assert sorted(actual().take_all(), key=lambda row: row["id"]) == sorted(
        expected.to_pylist(), key=lambda row: row["id"]
    )
    rows = actual().select_columns(["id"]).limit(2).take_all()
    assert len(rows) == 2
    assert all(row["id"] in expected_ids for row in rows)
    assert actual().count() == expected.num_rows == 4


@pytest.mark.parametrize("year", [2024, 2025])
def test_prelisted_partition_filter_uses_logical_types(tmp_path, restore_ctx, year):
    restore_ctx.use_datasource_v2 = True
    paths = _write_typed_partition_files(tmp_path, PartitionStyle.HIVE)
    ds = ray.data.read_parquet(
        paths,
        merge_schema=True,
        partitioning=Partitioning(PartitionStyle.HIVE, field_names=["year"]),
        override_num_blocks=2,
    )
    listing = ds._logical_plan.dag.input_dependencies[0]
    assert isinstance(listing, ListFiles)
    assert listing.prelisted_file_infos is not None
    filtered = ds.filter(expr=col("year") == year).select_columns(["id"])
    expected_ids = [4, 5, 6, 7] if year == 2024 else []
    all_rows = filtered.take_all()
    assert sorted(row["id"] for row in all_rows) == expected_ids

    # Keep the prelisted Limit path covered as well as the complete result set,
    # including a limit over a listing where every file is pruned.
    rows = filtered.limit(2).take_all()
    assert len(rows) == min(2, len(expected_ids))
    assert all(row["id"] in expected_ids for row in rows)


@pytest.mark.parametrize(
    "shuffle, listing_limited",
    [
        (None, True),
        ("files", True),
        (FileShuffleConfig(seed=0), True),
        (FileShuffleConfig(seed=0, small_chunks_shuffle=True), False),
    ],
    ids=["no_shuffle", "files", "file_shuffle_config", "small_chunks_shuffle"],
)
def test_small_chunks_shuffle_keeps_limit_out_of_listing(
    tmp_path, restore_ctx, shuffle, listing_limited
):
    """Listing stops early *before* the row-group shuffle, so a listing limit
    would shrink the shuffle pool to the first files listed. Only the scanner,
    which reads already-shuffled manifests, may take the limit."""
    from ray.data._internal.logical.optimizers import LogicalOptimizer

    _write_row_groups(tmp_path, num_files=4, rows_per_file=20, row_group_size=5)
    restore_ctx.use_datasource_v2 = True

    ds = ray.data.read_parquet(str(tmp_path), shuffle=shuffle).limit(7)
    ops = list(_walk(LogicalOptimizer().optimize(ds._logical_plan).dag))

    (list_files,) = [op for op in ops if isinstance(op, ListFiles)]
    (read_files,) = [op for op in ops if isinstance(op, ReadFiles)]
    scanner = read_files.scanner
    assert isinstance(scanner, SupportsLimitPushdown)
    assert scanner.pushed_limit() == 7
    assert list_files.limit == (7 if listing_limited else None)


# This test shuts Ray down and starts its own cluster, so it runs last: any
# test after it would pay to start Ray again.
@pytest.mark.parametrize("datasource_v2", [True], indirect=True)
def test_count_pushdown_preserves_environment_and_placement(
    tmp_path, ray_start_cluster, shutdown_only, datasource_v2
):
    from ray.data._internal.logical.operators.map_operator import MapBatches
    from ray.util.placement_group import placement_group, remove_placement_group
    from ray.util.scheduling_strategies import PlacementGroupSchedulingStrategy

    ray.shutdown()
    cluster = ray_start_cluster
    cluster.add_node(num_cpus=0, object_store_memory=100_000_000, labels={"z": "1"})
    cluster.add_node(num_cpus=2, object_store_memory=100_000_000)
    cluster.wait_for_nodes()
    ray.init(address=cluster.address)
    driver_pid = os.getpid()

    class TargetNodeHandler(FSSpecHandler):
        def open_input_file(self, path):
            if os.getpid() != driver_pid:
                assert os.environ.get("COUNT_TEST") == "1"
            return super().open_input_file(path)

    _write(tmp_path / "data.parquet", pa.table({"a": [1, 2, 3]}))
    path = str(tmp_path)
    fs = PyFileSystem(TargetNodeHandler(fsspec.filesystem("file")))
    env = {"env_vars": {"COUNT_TEST": "1"}}
    pg = placement_group([{"CPU": 0.1}])
    try:
        ray.get(pg.ready(), timeout=20)
        strategy = PlacementGroupSchedulingStrategy(pg, placement_group_bundle_index=0)
        fallback = [{"label_selector": {"z": "1"}}]
        location = {"label_selector": {"z": "missing"}, "fallback_strategy": fallback}
        datasets = []
        for cpu_args, expected_cpus, options in (
            ({}, 0.5, {"scheduling_strategy": "SPREAD"}),
            ({"num_cpus": None}, 0, location),
            ({"num_cpus": 0.1}, 0.1, {"scheduling_strategy": strategy}),
            ({"num_cpus": 1}, 0.5, {"scheduling_strategy": "SPREAD"}),
        ):
            opts = {**options, **cpu_args, "num_gpus": 1, "runtime_env": env}
            dataset = ray.data.read_parquet(path, filesystem=fs, ray_remote_args=opts)
            count_op = _optimized_count_plan(dataset).dag
            assert isinstance(count_op, MapBatches)
            expected = {**opts, "num_cpus": expected_cpus}
            del expected["num_gpus"]
            assert count_op.ray_remote_args == expected
            datasets.append(dataset)
        assert [dataset.count() for dataset in datasets[1:3]] == [3, 3]
    finally:
        remove_placement_group(pg)


@pytest.fixture
def clustered_parquet(tmp_path):
    """Three files of two 10-row row groups each, with ``k`` ascending across
    them (f0: 0-19, f1: 20-39, f2: 40-59), and f3 whose ``k`` is all null."""
    for i in range(3):
        keys = list(range(i * 20, i * 20 + 20))
        table = pa.table({"k": keys, "f": [float(key) for key in keys]})
        pq.write_table(table, str(tmp_path / f"f{i}.parquet"), row_group_size=10)
    nulls = pa.table({"k": pa.nulls(10, pa.int64()), "f": [0.0] * 10})
    pq.write_table(nulls, str(tmp_path / "f3.parquet"))
    return str(tmp_path)


def _listed_row_groups(ds) -> list:
    """The ``(file, row group)`` pairs the optimized plan's listing emits."""
    from ray.data._internal.logical.optimizers import LogicalOptimizer

    plan = LogicalOptimizer().optimize(ds._logical_plan)
    (list_files,) = [op for op in _walk(plan.dag) if isinstance(op, ListFiles)]
    indexer = list_files.file_indexer
    if list_files.top_n is not None:
        indexer = indexer.with_top_n(list_files.top_n)
    manifests = indexer.list_files(
        pa.array(list_files.paths),
        filesystem=list_files.filesystem,
        predicate=list_files.predicate,
        projected_columns=list_files.projected_columns,
    )
    return sorted(
        (os.path.basename(str(path)), int(unit))
        for manifest in manifests
        for path, metadata in zip(manifest.paths, manifest.file_chunk_metadatas)
        for unit in metadata["unit_ids"]
    )


def _no_config(ctx, path):
    pass


_ALL_ROW_GROUPS = [(f"f{i}.parquet", rg) for i in range(3) for rg in range(2)] + [
    ("f3.parquet", 0)
]


@pytest.mark.parametrize("datasource_v2", [True], indirect=True)
@pytest.mark.parametrize(
    "top_n, configure, expected_listed, expected_keys",
    [
        pytest.param(
            lambda ds: ds.sort("k", descending=True).limit(5),
            _no_config,
            # The all-null row group has no min or max, so it is always listed.
            [("f2.parquet", 1), ("f3.parquet", 0)],
            [59, 58, 57, 56, 55],
            id="descending",
        ),
        pytest.param(
            lambda ds: ds.sort("k").limit(5),
            _no_config,
            [("f0.parquet", 0), ("f3.parquet", 0)],
            [0, 1, 2, 3, 4],
            id="ascending",
        ),
        pytest.param(
            lambda ds: ds.sort("k", descending=True).limit(15),
            _no_config,
            [("f2.parquet", 0), ("f2.parquet", 1), ("f3.parquet", 0)],
            list(range(59, 44, -1)),
            id="limit_spans_row_groups",
        ),
        pytest.param(
            lambda ds: ds.sort(["k", "f"], descending=True).limit(5),
            _no_config,
            [("f2.parquet", 1), ("f3.parquet", 0)],
            [59, 58, 57, 56, 55],
            id="first_of_two_sort_columns",
        ),
        pytest.param(
            # Row group 30-39 passes the filter in part, so its rows aren't
            # counted and 20-29 is needed to hold five rows.
            lambda ds: ds.filter(expr=col("k") < 35)
            .sort("k", descending=True)
            .limit(5),
            _no_config,
            [("f1.parquet", 0), ("f1.parquet", 1)],
            [34, 33, 32, 31, 30],
            id="filter_counts_only_fully_matched_row_groups",
        ),
        pytest.param(
            lambda ds: ds.sort("k", descending=True).limit(100),
            _no_config,
            _ALL_ROW_GROUPS,
            list(range(59, -1, -1)) + [None] * 10,
            id="limit_above_row_count",
        ),
        pytest.param(
            # Footer bounds skip NaN, which a sort still places.
            lambda ds: ds.sort("f", descending=True).limit(5).select_columns(["k"]),
            _no_config,
            _ALL_ROW_GROUPS,
            [59, 58, 57, 56, 55],
            id="float_key_is_not_pruned",
        ),
        pytest.param(
            lambda ds: ds.map_batches(lambda batch: batch)
            .sort("k", descending=True)
            .limit(5),
            _no_config,
            _ALL_ROW_GROUPS,
            [59, 58, 57, 56, 55],
            id="map_below_sort_is_not_pruned",
        ),
        pytest.param(
            lambda ds: ds.sort("k", descending=True).limit(5),
            lambda ctx, path: setattr(ctx.execution_options, "preserve_order", True),
            _ALL_ROW_GROUPS,
            [59, 58, 57, 56, 55],
            id="preserve_order_is_not_pruned",
        ),
        pytest.param(
            # A read task that fails may drop rows the listing counted.
            lambda ds: ds.sort("k", descending=True).limit(5),
            lambda ctx, path: setattr(ctx, "max_errored_blocks", 1),
            _ALL_ROW_GROUPS,
            [59, 58, 57, 56, 55],
            id="max_errored_blocks_is_not_pruned",
        ),
        pytest.param(
            # A checkpoint filters finished rows out after the read.
            lambda ds: ds.sort("k", descending=True).limit(5),
            lambda ctx, path: setattr(
                ctx,
                "checkpoint_config",
                CheckpointConfig(id_column="k", checkpoint_path=path + "-checkpoint"),
            ),
            _ALL_ROW_GROUPS,
            [59, 58, 57, 56, 55],
            id="checkpoint_is_not_pruned",
        ),
    ],
)
def test_top_n_lists_only_row_groups_it_may_need(
    clustered_parquet,
    datasource_v2,
    restore_data_context,
    top_n,
    configure,
    expected_listed,
    expected_keys,
):
    configure(restore_data_context, clustered_parquet)
    ds = top_n(ray.data.read_parquet(clustered_parquet))

    assert _listed_row_groups(ds) == expected_listed
    assert [row["k"] for row in ds.take_all()] == expected_keys


@pytest.mark.parametrize("datasource_v2", [True], indirect=True)
def test_top_n_reads_row_group_whose_bounds_python_cannot_hold(tmp_path, datasource_v2):
    """A date past year 9999 has no Python value, so its row group has no
    bounds to prune by and is read."""
    far_future = 2932897  # 10000-01-01 as days since the epoch
    for name, days in [("far.parquet", [far_future, 1]), ("near.parquet", [5, 6])]:
        _write(tmp_path / name, pa.table({"k": pa.array(days, pa.date32())}))

    ds = ray.data.read_parquet(str(tmp_path)).sort("k", descending=True).limit(2)
    keys = ds.to_arrow_refs()
    assert pa.concat_tables(ray.get(keys))["k"].cast(pa.int32()).to_pylist() == [
        far_future,
        6,
    ]


if __name__ == "__main__":
    import sys

    sys.exit(pytest.main([__file__, "-xvs"]))
