"""ORC-specific contracts; generic scanner/packer behavior is tested alongside them."""

import logging
from collections import Counter
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast
from unittest.mock import Mock

import pyarrow as pa
import pyarrow.dataset as ds
import pytest
from pyarrow import orc
from pyarrow.fs import LocalFileSystem

from ray.data._internal.arrow_block import _BATCH_SIZE_PRESERVING_STUB_COL_NAME
from ray.data._internal.datasource_v2.common.synthesized_columns import PathColumn
from ray.data._internal.datasource_v2.formats.orc import orc_metadata as metadata
from ray.data._internal.datasource_v2.formats.orc.orc_batch_size_estimator import (
    _file_tail_message_type,
)
from ray.data._internal.datasource_v2.formats.orc.orc_scanner import OrcScanner
from ray.data._internal.datasource_v2.formats.orc.orc_stripe_indexer import (
    OrcStripeIndexer,
)
from ray.data._internal.datasource_v2.interfaces.file_indexer import FileInfo
from ray.data._internal.datasource_v2.interfaces.file_manifest import FileChunk
from ray.data._internal.object_extensions.arrow import ArrowPythonObjectArray
from ray.data._internal.untrusted_unpickling import guard_iterator
from ray.data.datasource.file_based_datasource import FileShuffleConfig
from ray.data.datasource.partitioning import Partitioning, PartitionStyle
from ray.data.expressions import col


@pytest.fixture
def case(tmp_path):
    path = tmp_path / "data.orc"
    table = pa.table({"id": range(16), "label": [str(i) for i in range(16)]})
    with orc.ORCWriter(str(path), stripe_size=1, batch_size=7) as writer:
        for start, rows in ((0, 5), (5, 7), (12, 4)):
            writer.write(table.slice(start, rows))
    return SimpleNamespace(
        path=path,
        size=path.stat().st_size,
        schema=table.schema,
        indexer=OrcStripeIndexer(ignore_missing_paths=True, min_split_size=0),
    )


@pytest.fixture
def selected(case):
    """Two actual manifest rows for stripes 0 and 2 of the same file."""
    return next(
        case.indexer.list_files(
            pa.array([str(case.path)]),
            filesystem=LocalFileSystem(),
            excluded_read_unit_ids={metadata.orc_read_unit_id(str(case.path), 1)},
        )
    )


@pytest.mark.parametrize(
    "filename,nrows,stripes",
    [
        pytest.param("empty.orc", 0, [], id="empty"),
        pytest.param("no-index.orc", 16, [(5, 0), (7, 5), (4, 12)], id="no-index"),
    ],
)
def test_footer_omits_optional_zero_fields(filename, nrows, stripes):
    path = Path(__file__).parent / "data" / filename
    native = orc.ORCFile(str(path))
    tail = cast(
        Any, _file_tail_message_type().FromString(native.reader.serialized_file_tail())
    )
    assert native.nrows == nrows
    assert tail.footer.HasField("number_of_rows") is bool(nrows)
    assert all(not stripe.HasField("index_length") for stripe in tail.footer.stripes)
    layout = metadata.read_orc_metadata(str(path), None)
    assert layout.stripes is not None
    assert [
        (stripe.num_rows, stripe.row_offset) for stripe in layout.stripes
    ] == stripes
    assert sum(stripe.size_bytes for stripe in layout.stripes) == native.content_length
    indexer = OrcStripeIndexer(ignore_missing_paths=False, min_split_size=0)
    manifest = next(
        indexer.list_files(pa.array([str(path)]), filesystem=LocalFileSystem())
    )
    assert len(manifest) == max(1, len(stripes))
    reader = OrcScanner(schema=native.schema).create_reader()
    assert [row for batch in reader.read(manifest) for row in batch.to_pylist()] == [
        {"id": i, "label": str(i)} for i in range(nrows)
    ]


@pytest.mark.parametrize(
    "columns,budget,reason",
    [
        pytest.param([], 1024, "unavailable", id="no-physical-columns"),
        pytest.param(["id"], 1, "over budget", id="large-stripe"),
    ],
)
def test_stripe_size_fallback_or_reject_resume(
    case, columns, budget, reason, caplog, propagate_logs
):
    indexer = OrcStripeIndexer(
        ignore_missing_paths=False, min_split_size=0, max_decoded_stripe_bytes=budget
    )
    paths = pa.array([str(case.path)] * 2)
    kwargs = dict(filesystem=LocalFileSystem(), projected_columns=columns)
    with caplog.at_level(logging.INFO, logger="ray.data"):
        manifests = list(indexer.list_files(paths, **kwargs))
    assert [m.file_chunk_metadatas.tolist() for m in manifests] == [[None], [None]]
    assert sum(reason in message for message in caplog.messages) == 1
    with pytest.raises(RuntimeError, match="Cannot safely resume"):
        list(
            indexer.list_files(
                paths,
                **kwargs,
                excluded_read_unit_ids={metadata.orc_read_unit_id(str(case.path), 1)},
            )
        )


def test_small_file_skips_stripe_listing_and_decode(case, monkeypatch):
    indexer = OrcStripeIndexer(ignore_missing_paths=False)
    paths = pa.array([str(case.path)])
    monkeypatch.setattr(orc, "ORCFile", Mock(side_effect=AssertionError("footer read")))
    manifest = next(indexer.list_files(paths, filesystem=LocalFileSystem()))
    reader = OrcScanner(
        schema=case.schema, predicate=col("id") >= 12, limit=2
    ).create_reader()
    assert pa.concat_tables(list(reader.read(manifest)))["id"].to_pylist() == [12, 13]


@pytest.mark.parametrize(
    "size", [pytest.param(None, id="unknown-size"), pytest.param(1, id="no-layout")]
)
def test_missing_layout_rejects_stripe_resume(case, size, monkeypatch):
    path = str(case.path)
    monkeypatch.setattr(orc, "ORCFile", lambda _: SimpleNamespace(nrows=16))
    manifests = case.indexer.list_files_from_file_infos(
        [FileInfo(path, size)],
        filesystem=LocalFileSystem(),
        excluded_read_unit_ids={metadata.orc_read_unit_id(path, 1)},
    )
    with pytest.raises(RuntimeError, match="Cannot resume ORC stripes without layout"):
        list(manifests)


def test_corrupt_footer_fails_and_closes_input(case):
    source = pa.BufferReader(case.path.read_bytes()[:8])
    with pytest.raises((pa.ArrowInvalid, OSError), match="data.orc"):
        metadata.read_orc_metadata(
            str(case.path), SimpleNamespace(open_input_file=lambda _: source)
        )
    assert source.closed

    owner = orc.ORCFile(str(case.path))
    data = owner.reader.serialized_file_tail()
    mutations = (
        lambda footer: footer.stripes[0].ClearField("number_of_rows"),
        lambda footer: setattr(footer.stripes[1], "offset", footer.stripes[0].offset),
    )
    for mutate in mutations:
        tail = cast(Any, _file_tail_message_type().FromString(data))
        mutate(tail.footer)
        reader = cast(
            orc.ORCFile,
            SimpleNamespace(
                nrows=16,
                nstripes=3,
                reader=SimpleNamespace(serialized_file_tail=tail.SerializeToString),
            ),
        )
        with pytest.raises(pa.ArrowInvalid, match="data.orc"):
            metadata.read_orc_layout(reader, str(case.path), case.size)


def test_stripe_partition_only_schema_keeps_declared_columns(case, selected):
    scanner = OrcScanner(
        schema=pa.schema([("year", pa.int32())]),
        batch_size=2,
        partitioning=Partitioning(PartitionStyle.HIVE, field_names=["year"]),
        synthesized_columns=(PathColumn(),),
    )
    table = pa.concat_tables(list(scanner.create_reader().read(selected)))
    assert table.schema == scanner.read_schema()
    assert table.to_pylist() == [
        {"year": None, "path": str(case.path)} for _ in range(9)
    ]
    reader = scanner.prune_columns([]).create_reader()
    empty = pa.concat_tables(list(reader.read(selected)))
    assert empty.column_names == [_BATCH_SIZE_PRESERVING_STUB_COL_NAME]
    assert empty.num_rows == 9


def test_unpartitioned_stripes_keep_physical_columns_for_empty_schema(selected):
    scanner = OrcScanner(schema=pa.schema([]))
    table = pa.concat_tables(list(scanner.create_reader().read(selected)))
    assert table.to_pylist() == [
        {"id": i, "label": str(i)} for i in (*range(5), *range(12, 16))
    ]


def test_stripe_filter_cannot_hide_a_pickled_column(case, selected, monkeypatch):
    # A decoder may return an extension array built outside the read guard.
    objects = ArrowPythonObjectArray.from_objects([None])
    batch = pa.record_batch([pa.array([0]), objects], names=["id", "label"])
    monkeypatch.setattr(orc.ORCFile, "read_stripe", lambda *a, **kw: batch)
    reader = OrcScanner(schema=case.schema, predicate=col("id") > 100).create_reader()
    with pytest.raises(ValueError, match="arrow_pickled_object"):
        list(guard_iterator(lambda: reader.read(selected)))


@pytest.mark.parametrize(
    "limit,expected_chunks",
    [pytest.param(1, [None], id="whole"), pytest.param(6, [(0,), (1,)], id="stripes")],
)
def test_listing_limit_stops_before_later_invalid_footer(case, limit, expected_chunks):
    invalid = case.path.with_name("invalid.orc")
    invalid.write_bytes(b"invalid ORC")
    infos = [
        FileInfo(str(case.path), case.size),
        FileInfo(str(invalid), invalid.stat().st_size),
    ]
    listings = (
        lambda **kwargs: case.indexer.list_files_from_file_infos(infos, **kwargs),
        lambda **kwargs: case.indexer.list_files(
            pa.array([info.path for info in infos]), **kwargs
        ),
    )
    for list_files in listings:
        assert list(list_files(filesystem=LocalFileSystem(), limit=0)) == []
        kwargs = dict(filesystem=LocalFileSystem(), limit=limit)
        manifests = list(list_files(**kwargs))
        assert [
            None if chunk is None else FileChunk.from_metadata(chunk).unit_ids
            for manifest in manifests
            for chunk in manifest.file_chunk_metadatas
        ] == expected_chunks
        with pytest.raises((pa.ArrowInvalid, OSError), match="invalid.orc"):
            list(list_files(**kwargs, predicate=col("id") > 0))


@pytest.mark.parametrize(
    "seed", [pytest.param(0, id="fixed"), pytest.param(None, id="auto")]
)
def test_prelisted_shuffle_excludes_files_before_shuffling(case, seed):
    paths = [case.path.parent / f"{name}.orc" for name in "abcd"]
    for path in paths:
        path.write_bytes(case.path.read_bytes())
    inputs = paths + [paths[0]]
    infos = [FileInfo(str(path), case.size) for path in inputs]
    excluded = {str(paths[1]), metadata.orc_read_unit_id(str(paths[0]), 1)}
    kwargs = dict(
        filesystem=LocalFileSystem(),
        shuffle_config=FileShuffleConfig(seed=seed),
        excluded_read_unit_ids=excluded,
    )

    def rows(manifests):
        return [
            (str(path), FileChunk.from_metadata(chunk).unit_ids)
            for manifest in manifests
            for path, chunk in zip(manifest.paths, manifest.file_chunk_metadatas)
        ]

    listed = rows(case.indexer.list_files(pa.array([str(p) for p in inputs]), **kwargs))
    prelisted = rows(case.indexer.list_files_from_file_infos(infos, **kwargs))
    assert prelisted == listed
    assert rows(case.indexer.list_files_from_file_infos(infos, **kwargs)) == prelisted
    expected = [
        (str(path), (index,))
        for path in inputs
        if path != paths[1]
        for index in range(3)
        if (path, index) != (paths[0], 1)
    ]
    assert Counter(listed) == Counter(expected)
    assert (
        rows(case.indexer.list_files_from_file_infos(infos, limit=6, **kwargs))
        == listed[:2]
    )


def test_unordered_listing_replay_is_stable(case):
    import threading

    other = case.path.with_name("other.orc")
    other.write_bytes(case.path.read_bytes())
    paths = [str(case.path), str(other), str(case.path)]
    ready = threading.Event()

    class DelayedFS(LocalFileSystem):
        def get_file_info(self, path):
            if path == delayed:
                assert ready.wait(timeout=3)
            else:
                ready.set()
            return super().get_file_info(path)

    expected = [(path, (stripe,)) for path in paths for stripe in range(3)]
    for delayed in paths[:2]:
        ready.clear()
        manifests = case.indexer.list_files(pa.array(paths), filesystem=DelayedFS())
        assert [
            (str(p), tuple(chunk["unit_ids"]))
            for m in manifests
            for p, chunk in zip(m.paths, m.file_chunk_metadatas)
        ] == expected


def test_stripe_positions_filter_and_retry(
    case, selected, monkeypatch, restore_data_context
):
    predicate = (col("id") == 1) | (col("id") == 3) | (col("id") >= 12)
    reader = OrcScanner(
        schema=case.schema, batch_size=2, predicate=predicate
    ).create_reader()
    original, failed = reader._iter_stripe_tables, False

    def flaky(*args):
        nonlocal failed
        for i, table in enumerate(original(*args)):
            if i == 1 and not failed:
                failed = True
                raise OSError("transient ORC")
            yield table

    monkeypatch.setattr(reader, "_iter_stripe_tables", flaky)
    restore_data_context.retried_io_errors = ["transient ORC"]
    monkeypatch.setattr("ray.data._internal.util.time.sleep", lambda _: None)
    batches = list(
        reader._read_fragment_batches(
            ds.dataset(str(case.path), format="orc"),
            dict(columns=None, filter=predicate.to_pyarrow(), batch_size=2),
            selected,
        )
    )
    assert failed
    assert pa.concat_tables([batch for batch, _ in batches])["id"].to_pylist() == [
        1,
        3,
        12,
        13,
        14,
        15,
    ]
    assert [
        (pos.unit.index, pos.unit_start_row, pos.rows_before, pos.unit.num_rows)
        for _, pos in batches
    ] == [(0, 0, 0, 5), (0, 0, 1, 5), (2, 12, 0, 4), (2, 12, 2, 4)]
    assert all(
        pos.unit.id == metadata.orc_read_unit_id(str(case.path), pos.unit.index)
        for _, pos in batches
    )


@pytest.fixture
def tracked_stripe_input(case, selected, monkeypatch, restore_data_context):
    restore_data_context.retried_io_errors = ["transient ORC"]
    monkeypatch.setattr("ray.data._internal.util.time.sleep", lambda _: None)

    def create(limit=None):
        source = pa.BufferReader(case.path.read_bytes())
        opened = Mock(return_value=source)

        class TrackedFS(LocalFileSystem):
            def open_input_file(self, path):
                return opened(path)

        reader = OrcScanner(
            schema=case.schema, batch_size=2, limit=limit, filesystem=TrackedFS()
        ).create_reader()
        return reader.read(selected), source, opened

    return create


def test_stripe_open_retry_and_reuse(tracked_stripe_input):
    batches, source, opened = tracked_stripe_input()
    opened.side_effect = [OSError("transient ORC"), source]
    assert sum(batch.num_rows for batch in batches) == 9
    assert opened.call_count == 2 and source.closed


def test_stripe_limit_and_early_close_close_input(tracked_stripe_input):
    batches, source, opened = tracked_stripe_input()
    next(batches)
    batches.close()
    assert opened.call_count == 1 and source.closed
    batches, source, opened = tracked_stripe_input(limit=1)
    assert sum(batch.num_rows for batch in batches) == 1
    assert opened.call_count == 1 and source.closed
    batches, _, opened = tracked_stripe_input(limit=0)
    assert list(batches) == []
    opened.assert_not_called()


def test_stripe_decoder_error_closes_input(tracked_stripe_input, monkeypatch):
    batches, source, opened = tracked_stripe_input()
    monkeypatch.delattr(orc.ORCFile, "read_stripe")
    with pytest.raises(RuntimeError, match="Cannot read ORC stripe.*data.orc"):
        list(batches)
    assert opened.call_count == 1 and source.closed


if __name__ == "__main__":
    import sys

    sys.exit(pytest.main(["-q", __file__]))
