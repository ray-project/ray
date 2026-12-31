"""End-to-end reads through the footer-based Parquet chunking path.

Drives ``FooterFileIndexer`` via ``ray.data.read_parquet``, covering
predicate / limit / projection push-down, and the fault tolerance of the
``FooterReaderActor`` pool. The pure-logic pieces
(coalescing, bin packing) are unit-tested in
``python/ray/data/tests/unit/datasource_v2/test_online_bin_packer.py``.
"""

import pytest

# ---------------------------------------------------------------------------
# End-to-end through ray.data.read_parquet (footer path)
# ---------------------------------------------------------------------------

_N_PER_FILE = 400
_N_FILES = 3


@pytest.fixture(params=["0", "1", "100"], ids=["actors", "both", "inline"])
def footer_parquet(request, tmp_path, monkeypatch):
    """Write a small multi-row-group Parquet dataset."""
    import pyarrow as pa
    import pyarrow.parquet as pq

    from ray.data.context import DataContext

    monkeypatch.setenv("RAY_DATA_PARQUET_FOOTER_NUM_ACTORS", "2")
    monkeypatch.setenv("RAY_DATA_PARQUET_FOOTER_BATCH_SIZE", "2")
    monkeypatch.setenv("RAY_DATA_PARQUET_FOOTER_MAX_INLINE_FILES", request.param)

    ctx = DataContext.get_current()
    prev_v2 = ctx.use_datasource_v2
    ctx.use_datasource_v2 = True

    for f in range(_N_FILES):
        start = f * _N_PER_FILE
        table = pa.table(
            {
                "id": list(range(start, start + _N_PER_FILE)),
                "val": [f"v{i}" for i in range(_N_PER_FILE)],
            }
        )
        pq.write_table(table, str(tmp_path / f"part_{f}.parquet"), row_group_size=100)

    try:
        yield str(tmp_path)
    finally:
        ctx.use_datasource_v2 = prev_v2


def test_e2e_footer_read_matches_expected(footer_parquet):
    import ray

    total = _N_PER_FILE * _N_FILES
    ds = ray.data.read_parquet(footer_parquet)
    assert ds.count() == total
    assert sorted(r["id"] for r in ds.take_all()) == list(range(total))


@pytest.mark.parametrize(
    "op, expected",
    [
        pytest.param(lambda ds: ds.filter(expr="id < 50").count(), 50, id="filter"),
        pytest.param(lambda ds: ds.limit(10).count(), 10, id="limit"),
        pytest.param(
            lambda ds: ds.select_columns(["id"]).schema().names,
            ["id"],
            id="projection",
        ),
    ],
)
def test_e2e_footer_pushdowns(footer_parquet, op, expected):
    import ray

    assert op(ray.data.read_parquet(footer_parquet)) == expected


# Filter and limit push down together: the limit stops listing early once the
# ``num_rows`` of *fully matched* row groups reaches it, so that classification
# has to be exact. Nulls are the interesting case -- Parquet min/max statistics
# are computed over non-null values only, so a group whose non-null values all
# satisfy the filter looks fully matched by bounds alone while its null rows do
# not survive. Deliberately lopsided at 10 survivors per 100 rows: the stop is
# evaluated per file, so a fixture with a small shortfall can pass by luck when
# the last file's overshoot covers the deficit.
_NULL_FILES = 20
_NULL_ROWS_PER_FILE = 100
_NULL_TOTAL_SURVIVORS = _NULL_FILES * 10


@pytest.fixture(params=["0", "1", "100"], ids=["actors", "both", "inline"])
def nullable_parquet(request, tmp_path, monkeypatch):
    """Multi-file, multi-row-group data whose filtered column holds nulls."""
    import pyarrow as pa
    import pyarrow.parquet as pq

    from ray.data.context import DataContext

    monkeypatch.setenv("RAY_DATA_PARQUET_FOOTER_NUM_ACTORS", "2")
    monkeypatch.setenv("RAY_DATA_PARQUET_FOOTER_BATCH_SIZE", "2")
    monkeypatch.setenv("RAY_DATA_PARQUET_FOOTER_MAX_INLINE_FILES", request.param)

    ctx = DataContext.get_current()
    prev_v2 = ctx.use_datasource_v2
    ctx.use_datasource_v2 = True

    for f in range(_NULL_FILES):
        ids = [
            3 + f * 1000 + i if i % 10 == 0 else None
            for i in range(_NULL_ROWS_PER_FILE)
        ]
        pq.write_table(
            pa.table({"id": pa.array(ids, pa.int64())}),
            str(tmp_path / f"part_{f}.parquet"),
            row_group_size=25,
        )

    try:
        yield str(tmp_path)
    finally:
        ctx.use_datasource_v2 = prev_v2


@pytest.mark.parametrize(
    "limit", [1, 10, 100, _NULL_TOTAL_SURVIVORS, 10 * _NULL_TOTAL_SURVIVORS]
)
def test_e2e_filter_then_limit_with_nulls(nullable_parquet, limit):
    """``filter(...).limit(n)`` delivers ``n`` rows whenever ``n`` survivors exist.

    If nulls were ever counted as survivors, listing would stop short and
    ``Limit`` would return fewer rows than asked for, with no error.
    """
    import ray
    from ray.data.expressions import col

    ds = ray.data.read_parquet(nullable_parquet)
    rows = ds.filter(expr=col("id") > 2).limit(limit).take_all()

    assert len(rows) == min(limit, _NULL_TOTAL_SURVIVORS)
    assert all(r["id"] is not None and r["id"] > 2 for r in rows)


# ---------------------------------------------------------------------------
# Row-group shuffle (FileShuffleConfig.small_chunks_shuffle)
# ---------------------------------------------------------------------------

_ROWS_PER_RG = 100


def _row_group_shuffle_ids(path):
    # Calls the OSS ``read_parquet``: in RayTurbo ``ray.data.read_parquet`` is
    # the Anyscale implementation, which doesn't go through ``FooterFileIndexer``.
    from ray.data.datasource.file_based_datasource import FileShuffleConfig
    from ray.data.read_api import read_parquet

    shuffle = FileShuffleConfig(
        seed=7, reseed_after_execution=False, small_chunks_shuffle=True
    )
    return [r["id"] for r in read_parquet(path, shuffle=shuffle).take_all()]


def test_e2e_row_group_shuffle_mixes_files(footer_parquet, monkeypatch):
    from ray.data.context import DataContext

    # One run per row group, and every run oversized for a bin so each becomes
    # its own read task. With ``preserve_order`` the output then follows the
    # shuffled run order exactly.
    monkeypatch.setenv("RAY_DATA_PARQUET_BIN_PACKING_BYTES", "1")
    ctx = DataContext.get_current()
    monkeypatch.setattr(ctx, "small_shuffle_chunk_size", 1)
    monkeypatch.setattr(ctx.execution_options, "preserve_order", True)

    ids = _row_group_shuffle_ids(footer_parquet)

    assert sorted(ids) == list(range(_N_PER_FILE * _N_FILES))
    assert ids == _row_group_shuffle_ids(footer_parquet)
    runs = [ids[i : i + _ROWS_PER_RG] for i in range(0, len(ids), _ROWS_PER_RG)]
    # Row groups move as intact units...
    assert all(
        run[0] % _ROWS_PER_RG == 0 and run == list(range(run[0], run[0] + len(run)))
        for run in runs
    )
    # ...but runs of one file no longer arrive back to back.
    files = [run[0] // _N_PER_FILE for run in runs]
    assert sum(a != b for a, b in zip(files, files[1:])) > _N_FILES - 1


# ---------------------------------------------------------------------------
# Fault tolerance of FooterReader actors
# ---------------------------------------------------------------------------


def test_read_footers_actor_returns_all_file_chunks_after_actor_death(footer_parquet):
    import os
    import signal

    from pyarrow.fs import LocalFileSystem

    import ray
    from ray.data._internal.datasource_v2.formats.parquet.footer_reader import (
        FooterReaderActor,
    )
    from ray.data._internal.datasource_v2.interfaces.file_indexer import FileInfo

    paths = [
        os.path.join(footer_parquet, name)
        for name in sorted(os.listdir(footer_parquet))
    ]
    file_infos = [FileInfo(path=p, size=os.path.getsize(p)) for p in paths]

    actor = FooterReaderActor.remote(LocalFileSystem())
    # ``ActorProxy`` stubs don't model the built-in ``__ray_call__``.
    # pyrefly: ignore[missing-attribute]
    pid: int = ray.get(actor.__ray_call__.remote(lambda self: os.getpid()))

    # Backpressure keeps the generator at most one batch ahead of the caller, so
    # it can't finish before the kill. The actor dies after the caller consumed
    # the first batch, and the retry must not repeat it.
    # pyrefly: ignore[missing-attribute]
    gen = actor.read_footers.options(_generator_backpressure_num_objects=1).remote(
        file_infos
    )
    chunked_files = list(ray.get(next(gen)))
    os.kill(pid, signal.SIGKILL)
    for ref in gen:
        chunked_files.extend(ray.get(ref))

    assert [chunked.file.path for chunked in chunked_files] == paths
    assert sum(
        row_group.num_rows
        for chunked in chunked_files
        for row_group in chunked.row_groups
    ) == (_N_PER_FILE * _N_FILES)


if __name__ == "__main__":
    import sys

    sys.exit(pytest.main(["-v", __file__]))
