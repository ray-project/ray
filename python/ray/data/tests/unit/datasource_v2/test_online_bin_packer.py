from typing import Any, Callable, Optional

import pytest

from ray.data._internal.datasource_v2.common.online_bin_packer import OnlineBinPacker
from ray.data._internal.datasource_v2.interfaces.file_manifest import (
    ChunkMetadata,
    FileChunk,
    FileManifest,
)
from ray.data.block import BlockAccessor
from ray.data.context import DataContext


def _run(
    ids: tuple[int, ...],
    size: int,
    rows: int = 10,
    fully_matched: bool = True,
    unit_sizes: tuple[int, ...] = (),
    unit_rows: tuple[int, ...] = (),
    memory: Optional[int] = None,
    matched_rows: Optional[int] = None,
) -> ChunkMetadata:
    return FileChunk(
        unit_ids=ids,
        num_rows=rows,
        size_bytes=size,
        fully_matched=fully_matched,
        unit_sizes=unit_sizes,
        unit_rows=unit_rows,
        peak_decoded_memory_bytes=memory,
        matched_rows=matched_rows,
    ).to_metadata()


def _units(path: str, sizes: list[int]) -> FileManifest:
    """A file listed as one single-unit run per size, in unit order."""
    return _file(path, sum(sizes), [_run((i,), s) for i, s in enumerate(sizes)])


def _file(path: str, size: int, runs: list[ChunkMetadata]) -> FileManifest:
    return FileManifest.construct_manifest(
        paths=[path] * len(runs), sizes=[size] * len(runs), chunk_metadatas=list(runs)
    )


def _whole(path: str, size: Optional[int]) -> FileManifest:
    """A file listed whole: one row with no chunk metadata."""
    return FileManifest.construct_manifest(
        paths=[path], sizes=[size], chunk_metadatas=[None]
    )


def _manifest_map(manifest: FileManifest) -> dict[str, Optional[list[int]]]:
    """A sealed bin's manifest as ``{path: sorted unit ids}``; ``None`` = whole file."""
    return {
        str(path): None if meta is None else sorted(meta["unit_ids"])
        for path, meta in zip(manifest.paths, manifest.file_chunk_metadatas)
    }


def _pack(
    manifests: list[FileManifest],
    max_bin_bytes: int,
    per_bin: Callable[[FileManifest], Any] = _manifest_map,
    **kwargs: Any,
) -> list[Any]:
    packer = OnlineBinPacker(max_bin_bytes, **kwargs)
    bins = []
    for manifest in manifests:
        packer.add_input(manifest)
        while packer.has_partition():
            bins.append(per_bin(packer.next_partition()))
    packer.finalize()
    while packer.has_partition():
        bins.append(per_bin(packer.next_partition()))
    return bins


def _consumer_memory_bytes(manifest: FileManifest) -> Optional[int]:
    """What a bin tells its read task to request, read off the block's metadata."""
    accessor = BlockAccessor.for_block(manifest.as_block())
    return accessor.get_metadata().consumer_memory_bytes


def _pairs(bins: list[dict[str, Optional[list[int]]]]) -> list[tuple[str, int]]:
    """All ``(path, unit_id)`` pairs across bins, sorted."""
    return sorted((p, i) for b in bins for p, ids in b.items() for i in ids or ())


@pytest.mark.parametrize(
    "files, max_bin, expected_bins",
    [
        pytest.param(
            [_units("a", [10]), _units("b", [10])],
            1000,
            [{"a": [0], "b": [0]}],
            id="light-colours-share-a-bin",
        ),
        pytest.param(
            [_units("a", [500])],
            100,
            [{"a": [0]}],
            id="oversize-unit-gets-own-bin",
        ),
    ],
)
def test_packer_placement(
    files: list[FileManifest],
    max_bin: int,
    expected_bins: list[dict[str, Optional[list[int]]]],
) -> None:
    assert _pack(files, max_bin) == expected_bins


def test_packer_heavy_colour_spans_multiple_bins() -> None:
    # A file far heavier than one bin spills into several bins (exact split point
    # depends on the light->heavy threshold, so assert coverage, not layout).
    bins = _pack([_units("a", [100] * 4)], max_bin_bytes=100)
    assert len(bins) == 4
    assert _pairs(bins) == [("a", i) for i in range(4)]


def test_full_heavy_bin_is_sealed_immediately() -> None:
    packer = OnlineBinPacker(max_bin_bytes=100)

    # The first two units are light and fill a shared bin, which seals
    # immediately. The third makes this colour heavy and exactly fills its
    # dedicated bin, which must also seal for early scheduling.
    packer.add_input(_units("a", [60, 40, 100]))
    assert _manifest_map(packer.next_partition()) == {"a": [0, 1]}
    assert _manifest_map(packer.next_partition()) == {"a": [2]}
    assert not packer.has_partition()

    packer.finalize()
    assert not packer.has_partition()


@pytest.mark.parametrize("split_coalesced", [False, True])
def test_packer_covers_every_unit_exactly_once(split_coalesced: bool) -> None:
    files = [_units("a", [30] * 4), _units("b", [30] * 3)]
    pairs = _pairs(_pack(files, max_bin_bytes=100, split_coalesced=split_coalesced))
    expected = sorted([("a", i) for i in range(4)] + [("b", i) for i in range(3)])
    assert pairs == expected
    assert len(pairs) == len(set(pairs))  # no duplicates


def _rows(manifest: FileManifest) -> list[tuple[str, Optional[list[int]]]]:
    """A manifest's rows as ``(path, sorted unit ids)``; ``None`` = whole file."""
    return [
        (str(path), None if meta is None else sorted(meta["unit_ids"]))
        for path, meta in zip(manifest.paths, manifest.file_chunk_metadatas)
    ]


def _set_preserve_order(monkeypatch: pytest.MonkeyPatch, preserve_order: bool) -> None:
    # The packer reads ordering from the DataContext on its first input.
    monkeypatch.setattr(
        DataContext.get_current().execution_options, "preserve_order", preserve_order
    )


def test_duplicated_file_keeps_one_row_per_copy() -> None:
    # The same path listed twice (``read_parquet([p, p])``): both copies land
    # in one bin, but their runs overlap, so the bin keeps one row per copy
    # instead of unioning them into one — the reader scans each row, so no
    # copy is silently dropped.
    packer = OnlineBinPacker(max_bin_bytes=1000)
    packer.add_input(_units("a", [10, 10]))
    packer.add_input(_units("a", [10, 10]))
    packer.finalize()

    manifest = packer.next_partition()
    assert not packer.has_partition()
    assert _rows(manifest) == [("a", [0, 1]), ("a", [0, 1])]


@pytest.mark.parametrize(
    "manifests, max_bin_bytes, expected_bins",
    [
        pytest.param(
            # All three fit in one bin, but the second copy of ``a`` starts a
            # new bin instead of merging with the first ahead of ``b``.
            [_units("a", [10, 10]), _units("b", [10]), _units("a", [10, 10])],
            1000,
            [[("a", [0, 1]), ("b", [0])], [("a", [0, 1])]],
            id="repeated-path",
        ),
        pytest.param(
            # The second copy's unit 0 starts a new bin instead of joining the
            # first copy's unit 2, which would read unit 0 first.
            [_units("a", [10, 10, 10]), _units("a", [10, 10, 10])],
            20,
            [[("a", [0, 1])], [("a", [2])], [("a", [0, 1])], [("a", [2])]],
            id="consecutive-repeated-path",
        ),
        pytest.param(
            # The first bin seals full, so the second copy of ``a`` opens a
            # fresh bin that ``c`` still joins: a file only seals the bin it
            # repeats in.
            [_units("a", [10]), _units("b", [10]), _units("a", [10]), _units("c", [5])],
            20,
            [[("a", [0]), ("b", [0])], [("a", [0]), ("c", [0])]],
            id="path-repeated-after-seal",
        ),
        pytest.param(
            # A whole-file row after a run keeps its place within the bin.
            [_units("a", [10]), _whole("b", 10)],
            1000,
            [[("a", [0]), ("b", None)]],
            id="run-then-whole-file",
        ),
    ],
)
def test_preserve_order_keeps_rows_in_listing_order(
    manifests: list[FileManifest],
    max_bin_bytes: int,
    expected_bins: list[list[tuple[str, Optional[list[int]]]]],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _set_preserve_order(monkeypatch, True)
    packer = OnlineBinPacker(max_bin_bytes=max_bin_bytes)
    for manifest in manifests:
        packer.add_input(manifest)
    packer.finalize()

    bins = []
    while packer.has_partition():
        bins.append(_rows(packer.next_partition()))
    assert bins == expected_bins


@pytest.mark.parametrize("split_coalesced", [False, True])
def test_packer_preserves_unit_multiplicity_of_duplicated_files(
    split_coalesced: bool,
) -> None:
    # A file listed k times must have every unit id covered exactly k times
    # across all manifest rows, with no id repeated inside a row: the reader
    # scans a row's unit ids once, so an id duplicated within a row is a
    # silently dropped copy. The copies are small enough that several land in
    # the same bin, where unioning a file's runs into one row would do
    # exactly that.
    packer = OnlineBinPacker(max_bin_bytes=100, split_coalesced=split_coalesced)
    for manifest in [_units("a", [10, 10])] * 3 + [_units("b", [10, 10, 10])] * 2:
        packer.add_input(manifest)
    packer.finalize()

    pairs = []
    while packer.has_partition():
        for path, ids in _rows(packer.next_partition()):
            assert ids is None or len(ids) == len(set(ids)), (path, ids)
            pairs.extend((path, i) for i in ids or ())
    expected = sorted(
        [("a", i) for i in range(2)] * 3 + [("b", i) for i in range(3)] * 2
    )
    assert sorted(pairs) == expected


def test_bin_to_manifest_merges_runs_by_stub() -> None:
    # A stubbed run gets its own row and the rest merge into one, so a copy is
    # opened once no matter how many row groups alternate. A matched run that
    # costs nothing but has no ``matched_rows`` is read with the rest.
    packer = OnlineBinPacker(max_bin_bytes=1000)
    packer.add_input(
        _file(
            "a",
            400,
            [
                _run((2,), 0, rows=20, matched_rows=20),
                _run((0,), 10, rows=5, fully_matched=False),
                _run((1,), 0, rows=15, matched_rows=15),
                _run((3,), 0, rows=4),
                _run((4,), 30, rows=7, fully_matched=False),
            ],
        )
    )
    packer.finalize()

    manifest = packer.next_partition()
    assert not packer.has_partition()
    chunks = [FileChunk.from_metadata(md) for md in manifest.file_chunk_metadatas]
    assert [(c.unit_ids, c.num_rows, c.size_bytes, c.matched_rows) for c in chunks] == [
        ((1, 2), 35, 0, 35),
        ((0, 3, 4), 16, 40, None),
    ]


def test_split_coalesced_is_noop_without_coalescing() -> None:
    # With every run a single unit, the split flag must not change the packing.
    files = [_units("a", [40] * 3), _units("b", [40] * 2)]
    assert _pack(files, 100, split_coalesced=False) == _pack(
        files, 100, split_coalesced=True
    )


def test_split_coalesced_prefers_bin_that_fits_largest_prefix() -> None:
    # Set up shared bins with 30 and 65 bytes free, respectively. The coalesced
    # run has three 30-byte units: the first bin fits one exactly, while the
    # second bin fits two with 5 bytes remaining.
    coalesced = _run(
        (0, 1, 2), 90, rows=30, unit_sizes=(30, 30, 30), unit_rows=(10, 10, 10)
    )
    bins = _pack(
        [_units("a", [70]), _units("b", [35]), _file("c", 90, [coalesced])],
        max_bin_bytes=100,
        split_coalesced=True,
    )

    # Prefer the bin that can swallow c's first two units; the remaining unit
    # then fills the other bin.
    assert bins == [
        {"a": [0], "c": [2]},
        {"b": [0], "c": [0, 1]},
    ]


def test_split_coalesced_splits_oversize_run_at_boundaries() -> None:
    # A run (units 0..2) that can't fit whole in a 50-byte bin is cut at unit
    # boundaries; every unit still appears exactly once.
    coalesced = _run(
        (0, 1, 2), 90, rows=30, unit_sizes=(30, 30, 30), unit_rows=(10, 10, 10)
    )
    bins = _pack([_file("a", 90, [coalesced])], max_bin_bytes=50, split_coalesced=True)
    assert _pairs(bins) == [("a", 0), ("a", 1), ("a", 2)]
    assert len(bins) >= 2  # 90 bytes across 50-byte bins


def test_oversize_coalesced_run_fills_shared_bin() -> None:
    # "big" is the file's first run, so it has not reached the per-file
    # isolation threshold. Because this run is splittable, its 40-byte first
    # unit fills the space left by "light" (100 - 60).
    coalesced = _run((0, 1), 120, rows=12, unit_sizes=(40, 80), unit_rows=(4, 8))
    bins = _pack(
        [_units("light", [60]), _file("big", 120, [coalesced])],
        max_bin_bytes=100,
        split_coalesced=True,
    )

    assert bins == [{"light": [0], "big": [0]}, {"big": [1]}]


def test_whole_file_rows_pack_by_file_size() -> None:
    # Rows with no chunk metadata (a plain listing) are indivisible items
    # sized by the file, and come out of the packer as whole-file rows again.
    # A file of unknown size (e.g. HTTP without ``Content-Length``) gets a bin
    # of its own.
    packer = OnlineBinPacker(max_bin_bytes=100)
    bins = []
    for manifest in [
        _whole("big", 150),
        _whole("a", 60),
        _whole("unknown", None),
        _whole("b", 30),
    ]:
        packer.add_input(manifest)
        while packer.has_partition():
            bins.append(packer.next_partition())
    packer.finalize()
    while packer.has_partition():
        bins.append(packer.next_partition())

    assert [_manifest_map(b) for b in bins] == [
        {"big": None},
        {"unknown": None},
        {"a": None, "b": None},
    ]
    assert bins[1].known_file_sizes == [None]
    assert dict(zip(bins[2].paths, bins[2].file_sizes)) == {"a": 60, "b": 30}


@pytest.mark.parametrize("preserve_order", [False, True])
def test_packed_run_rows_keep_on_disk_file_size(
    preserve_order: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    # A packed row's ``__file_size`` is still the on-disk size the listing gave
    # it; the run's bytes live in its chunk metadata.
    packer = OnlineBinPacker(max_bin_bytes=100)
    _set_preserve_order(monkeypatch, preserve_order)
    packer.add_input(_file("f", 1000, [_run((0,), 60), _run((1,), 30)]))
    packer.finalize()
    manifest = packer.next_partition()

    assert list(manifest.file_sizes) == [1000]
    assert manifest.file_chunk_metadatas[0]["size_bytes"] == 90


@pytest.mark.parametrize(
    "isolate_heavy_files, expected_num_bins",
    [
        # Once each file turns heavy, the heavy pool seals its bin on every file
        # switch, so the interleaved tail becomes half-full single-file bins.
        pytest.param(True, 6, id="isolated-heavy-files-shred-interleaved-input"),
        # Row-group shuffle mode: everything packs into full, mixed-file bins.
        pytest.param(False, 4, id="shared-pool-keeps-interleaved-input-mixed"),
    ],
)
def test_interleaved_heavy_files(
    isolate_heavy_files: bool, expected_num_bins: int
) -> None:
    # Row-group runs of two heavy files arriving interleaved, as a row-group
    # shuffle emits them: a0, b0, a1, b1, ...
    manifests = [
        _file(path, 200, [_run((i,), 50)]) for i in range(4) for path in ("a", "b")
    ]

    bins = _pack(manifests, max_bin_bytes=100, isolate_heavy_files=isolate_heavy_files)

    assert len(bins) == expected_num_bins
    assert _pairs(bins) == [(p, i) for p in ("a", "b") for i in range(4)]
    if not isolate_heavy_files:
        assert all(set(b) == {"a", "b"} for b in bins)


@pytest.mark.parametrize("max_bin", [1, 50, 1000])
@pytest.mark.parametrize("split_coalesced", [False, True])
def test_bin_of_runs_requests_its_memory_estimates(
    max_bin: int, split_coalesced: bool
) -> None:
    # Whatever the layout, a bin asks its read task for its runs' memory
    # estimates, here twice their bytes: the 500-byte run over a 50-byte cap gets
    # a bin of its own and asks for 1000, and a split coalesced run's pieces ask
    # for their share.
    def units(path: str, sizes: list[int]) -> FileManifest:
        runs = [_run((i,), s, memory=2 * s) for i, s in enumerate(sizes)]
        return _file(path, sum(sizes), runs)

    coalesced = _run(
        (0, 1, 2), 90, unit_sizes=(30, 30, 30), unit_rows=(3, 3, 4), memory=180
    )
    files = [
        units("a", [30, 30, 30]),
        units("b", [500]),
        units("c", [10]),
        _file("d", 90, [coalesced]),
    ]
    bins = _pack(
        files,
        max_bin_bytes=max_bin,
        per_bin=lambda b: b,
        split_coalesced=split_coalesced,
    )
    totals = [sum(c["size_bytes"] for c in b.file_chunk_metadatas) for b in bins]
    assert [_consumer_memory_bytes(b) for b in bins] == [2 * t for t in totals]
    assert sum(totals) == 690


def test_bin_without_memory_estimates_requests_nothing() -> None:
    # A whole-file row's bytes are its on-disk size, and a run from an indexer
    # other than Parquet's carries no estimate, so the read task keeps its
    # default request.
    whole = FileManifest.construct_manifest(
        paths=["w"], sizes=[40], chunk_metadatas=[None]
    )
    for manifest in (whole, _units("u", [30])):
        bins = _pack([manifest], max_bin_bytes=100, per_bin=_consumer_memory_bytes)
        assert bins == [None]


def test_concat_drops_memory_estimate() -> None:
    """Neither manifest's estimate describes the merged rows."""
    manifests = [
        FileManifest.construct_manifest(
            paths=[path],
            sizes=[40],
            chunk_metadatas=[None],
            consumer_memory_bytes=memory,
        )
        for path, memory in (("a", 100), ("b", 200))
    ]
    merged = FileManifest.concat(manifests)
    assert list(merged.paths) == ["a", "b"]
    assert _consumer_memory_bytes(merged) is None


def _with_extra(manifest: FileManifest, values: list[str]) -> FileManifest:
    """``manifest`` plus a source-specific column, one value per row."""
    import pyarrow as pa

    block = manifest.as_block()
    assert isinstance(block, pa.Table)
    return FileManifest(block.append_column("__src", pa.array(values)))


def test_source_columns_survive_packing() -> None:
    """A source's own manifest columns reach the bin, aligned with their rows.

    Iceberg puts each file's delete files and partition values in columns like
    these; losing them in the packer would lose the read.
    """
    packer = OnlineBinPacker(100)
    packer.add_input(
        _with_extra(
            FileManifest.construct_manifest(
                paths=["a", "b"], sizes=[40, 40], chunk_metadatas=[None, None]
            ),
            ["a-state", "b-state"],
        )
    )
    packer.finalize()

    bins = []
    while packer.has_partition():
        bins.append(packer.next_partition())

    paths = [str(path) for manifest in bins for path in manifest.paths]
    state = [
        value for manifest in bins for value in manifest.as_block()["__src"].to_pylist()
    ]
    assert dict(zip(paths, state)) == {"a": "a-state", "b": "b-state"}


@pytest.mark.parametrize("preserve_order", [False, True])
def test_source_columns_survive_a_split_run(
    preserve_order: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Splitting a file's run at unit boundaries copies its columns to each piece."""
    packer = OnlineBinPacker(100, split_coalesced=True)
    _set_preserve_order(monkeypatch, preserve_order)
    packer.add_input(
        _with_extra(
            _file(
                "f",
                300,
                [_run((0, 1, 2), 300, unit_sizes=(100, 100, 100), unit_rows=(1, 1, 1))],
            ),
            ["f-state"],
        )
    )
    packer.finalize()

    bins = []
    while packer.has_partition():
        bins.append(packer.next_partition())

    assert len(bins) == 3
    for manifest in bins:
        assert manifest.as_block()["__src"].to_pylist() == ["f-state"]


@pytest.mark.parametrize("preserve_order", [False, True])
def test_bin_spanning_two_inputs_keeps_source_columns(
    preserve_order: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A bin holding rows from two ``add_input`` calls keeps each row's columns."""
    packer = OnlineBinPacker(100)
    _set_preserve_order(monkeypatch, preserve_order)
    for path in ["a", "b"]:
        packer.add_input(
            _with_extra(
                FileManifest.construct_manifest(
                    paths=[path], sizes=[40], chunk_metadatas=[None]
                ),
                [f"{path}-state"],
            )
        )
    packer.finalize()

    manifest = packer.next_partition()
    assert not packer.has_partition()
    assert list(manifest.paths) == ["a", "b"]
    column = manifest.as_block()["__src"]
    assert column.to_pylist() == ["a-state", "b-state"]
    assert column.num_chunks == 1


def test_manifest_without_source_columns_is_unchanged() -> None:
    """The common case: three required columns in, three out."""
    packer = OnlineBinPacker(100)
    packer.add_input(
        FileManifest.construct_manifest(paths=["a"], sizes=[40], chunk_metadatas=[None])
    )
    packer.finalize()

    manifest = packer.next_partition()
    assert manifest.extra_columns is None


@pytest.mark.parametrize("split_coalesced", [False, True])
def test_packed_runs_carry_their_memory_estimates(split_coalesced: bool) -> None:
    # A bin's run sums its pieces' memory estimates, and a split coalesced run's
    # pieces share its estimate by their bytes; here memory is twice the bytes.
    coalesced = _run(
        (0, 1, 2), 90, unit_sizes=(30, 30, 30), unit_rows=(3, 3, 4), memory=180
    )
    packer = OnlineBinPacker(max_bin_bytes=50, split_coalesced=split_coalesced)
    packer.add_input(_file("a", 1000, [coalesced, _run((3,), 20, memory=40)]))
    packer.finalize()
    chunks = []
    while packer.has_partition():
        chunks.extend(packer.next_partition().file_chunk_metadatas)
    assert all(c["peak_decoded_memory_bytes"] == 2 * c["size_bytes"] for c in chunks)
    assert sum(c["peak_decoded_memory_bytes"] for c in chunks) == 220


if __name__ == "__main__":
    import sys

    sys.exit(pytest.main(["-v", __file__]))
