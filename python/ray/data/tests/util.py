import functools
import io
import os
import tempfile
from contextlib import contextmanager
from fractions import Fraction
from typing import Any, Callable, Iterable, List, Optional, Sequence

import numpy as np
import pandas as pd

import ray
from ray.data._internal.execution.interfaces.physical_operator import (
    DataOpTask,
    MetadataOpTask,
    PhysicalOperator,
    RefBundle,
    TaskPullRequest,
)
from ray.data._internal.execution.metadata_fetcher import (
    InlineMetadataFetcher,
    ThreadedMetadataFetcher,
)
from ray.data._internal.execution.operators.map_transformer import (
    BlockMapTransformFn,
    MapTransformCallable,
    MapTransformer,
)
from ray.data._internal.output_buffer import OutputBlockSizeOption
from ray.data.block import Block
from ray.data.expressions import Expr


def snappy_compress(data: bytes) -> bytes:
    """Return ``data`` in the Snappy stream format V1 and V2 read."""
    import pytest

    snappy = pytest.importorskip("snappy")
    out = io.BytesIO()
    snappy.stream_compress(io.BytesIO(data), out)
    return out.getvalue()


@ray.remote
class Counter:
    def __init__(self):
        self.count = 0

    def increment(self):
        self.count += 1

    def get(self):
        return self.count

    def reset(self):
        self.count = 0


@contextmanager
def gen_bin_files(n):
    with tempfile.TemporaryDirectory() as temp_dir:
        paths = []
        for i in range(n):
            path = os.path.join(temp_dir, f"{i}.bin")
            paths.append(path)
            with open(path, "wb") as fp:
                to_write = str(i) * 500
                fp.write(to_write.encode())
        yield (temp_dir, paths)


def video_decode_skip_reason(
    *, cuda: bool = False, modules: Iterable[str] = ()
) -> Optional[str]:
    """Why the video decoding tests can't run here, or ``None`` if they can.

    For ``pytest.mark.skipif``: a module-level ``pytest.importorskip`` raises
    instead of skipping when Bazel runs the test file as a script.

    Args:
        cuda: Whether the tests decode on a CUDA GPU.
        modules: Modules the tests need besides torch, torchcodec and PyAV.

    Returns:
        The reason to skip, or ``None``.
    """
    import importlib.util

    needed = ("torch", "torchcodec", "av", *modules)
    missing = [name for name in needed if importlib.util.find_spec(name) is None]
    if missing:
        return f"Needs {', '.join(missing)}."
    if cuda:
        import torch
        import torchcodec
        from packaging.version import Version

        from ray.data._internal.video_decode import MIN_CUDA_TORCHCODEC_VERSION

        if not torch.cuda.is_available():
            return "Needs a CUDA GPU."
        if Version(torchcodec.__version__).release < MIN_CUDA_TORCHCODEC_VERSION:
            return "Decoding on CUDA needs a newer torchcodec."
    return None


class CountingBytesIO(io.BytesIO):
    """A file object that counts the bytes read from it."""

    bytes_read = 0

    def read(self, size=-1):
        data = super().read(size)
        self.bytes_read += len(data)
        return data


def write_video(
    path: str,
    frames: np.ndarray,
    *,
    fps: int = 30,
    codec: str = "libx264",
    pix_fmt: str = "yuv420p",
    options: Optional[dict] = None,
    time_base: Optional[Fraction] = None,
    start_times: Optional[Sequence[float]] = None,
) -> None:
    """Encode ``frames``, an ``(N, H, W, 3)`` uint8 RGB array, with PyAV.

    With ``time_base``, the frames are timestamped on that clock instead of
    PyAV's default. ``start_times``, which needs ``time_base``, gives when each
    frame starts, in seconds, instead of every ``1 / fps``.
    """
    import av

    with av.open(path, mode="w") as container:
        stream = container.add_stream(codec, rate=fps, options=options or {})
        stream.codec_context.height, stream.codec_context.width = frames.shape[1:3]
        stream.codec_context.pix_fmt = pix_fmt
        if time_base:
            stream.codec_context.time_base = time_base
        for i, image in enumerate(frames):
            frame = av.VideoFrame.from_ndarray(image, format="rgb24")
            if time_base:
                start = i / fps if start_times is None else start_times[i]
                frame.time_base, frame.pts = time_base, round(start / time_base)
            container.mux(stream.encode(frame))
        container.mux(stream.encode())


# Codecs for the GPU decoding tests, as (PyAV encoder, encoder options).
GPU_TEST_CODECS = {
    "h264": ("libx264", None),
    # A keyframe every 30 frames, with open GOPs: when a seek lands on one of
    # these keyframes, NVDEC loses it (meta-pytorch/torchcodec#1896).
    "hevc_open_gop": (
        "libx265",
        {
            "x265-params": "keyint=30:min-keyint=30:open-gop=1:bframes=4:"
            "b-adapt=0:scenecut=0:log-level=error"
        },
    ),
}


def write_gradient_video(
    path: str,
    num_frames: int,
    *,
    height: int,
    width: int,
    fps: int,
    codec: str = "libx264",
    options: Optional[dict] = None,
    pix_fmt: str = "yuv420p",
) -> None:
    """Encode a video with every hue in each frame: red rises across, green
    down, and blue rises and falls 8 levels a frame over each 30 frames, so a
    frame shifted by one stands out."""
    y, x = np.mgrid[0:height, 0:width]
    frames = []
    for i in range(num_frames):
        step = i % 30 if (i // 30) % 2 == 0 else 29 - i % 30
        blue = np.full_like(x, 8 * step)
        frames.append(
            np.stack([x * 255 // (width - 1), y * 255 // (height - 1), blue], -1)
        )
    write_video(
        path,
        np.stack(frames).astype(np.uint8),
        fps=fps,
        codec=codec,
        pix_fmt=pix_fmt,
        options=options,
    )


def column_udf(col, udf):
    @functools.wraps(udf)
    def wraps(row):
        return {col: udf(row[col])}

    return wraps


def column_udf_class(col, udf):
    class UDFClass:
        def __call__(self, row):
            return {col: udf(row[col])}

    return UDFClass


# Ex: named_values("id", [1, 2, 3])
# Ex: named_values(["id", "id2"], [(1, 1), (2, 2), (3, 3)])
def named_values(col_names, tuples):
    output = []
    if isinstance(col_names, list):
        for t in tuples:
            output.append(dict(zip(col_names, t)))
    else:
        for t in tuples:
            output.append({col_names: t})
    return output


def extract_values(col_name, tuples):
    return [t[col_name] for t in tuples]


def assert_exprs_equal(actual: List[Expr], expected: List[Expr]):
    """Assert two expression lists match element-wise.

    ``Expr`` overloads ``==`` to build a comparison expression (e.g.
    ``col("a") == 5``), so it can't be used to compare exprs for equality;
    use ``structurally_equals`` instead.
    """
    actual_names = [e.name for e in actual]
    expected_names = [e.name for e in expected]
    assert len(actual) == len(expected), (actual_names, expected_names)
    assert all(a.structurally_equals(b) for a, b in zip(actual, expected)), (
        actual_names,
        expected_names,
    )


def fetcher_has_pending_work(fetcher: ThreadedMetadataFetcher) -> bool:
    """Whether a ``ThreadedMetadataFetcher`` still has a submitted pair to emit
    or a postponed done-callback to fire. Test-only poll helper (peeks at the
    fetcher's internals); call from the same thread that drives the fetcher."""
    return any(fetcher._fifos.values()) or bool(fetcher._drained_tasks)


def emit_and_fire_done_callbacks(fetcher: ThreadedMetadataFetcher) -> list:
    """Run both of a fetcher's executor-thread steps and return their combined
    failures, without routing them in between (tests that don't reconstruct)."""
    return fetcher.emit_ready() + fetcher.fire_done_callbacks()


def run_op_tasks_sync(op: PhysicalOperator, only_existing=False):
    """Run tasks of a PhysicalOperator synchronously.

    By default, this function will run until the op no longer has any active tasks.
    If only_existing is True, this function will only run the currently existing tasks.
    """
    tasks = op.get_active_tasks()
    while tasks:
        ref_to_task = {task.get_waitable(): task for task in tasks}
        ready, _ = ray.wait(
            [task.get_waitable() for task in tasks],
            num_returns=len(tasks),
            fetch_local=False,
            timeout=0.1,
        )

        for ref in ready:
            task = ref_to_task[ref]
            if isinstance(task, DataOpTask):
                # Read all currently available output from the streaming generator
                task.on_data_ready(
                    max_to_read=TaskPullRequest.inf(),
                    metadata_fetcher=InlineMetadataFetcher(),
                )
                # Only remove the task when the generator has been fully exhausted
                if task.has_finished:
                    tasks.remove(task)
            else:
                assert isinstance(task, MetadataOpTask)
                task.on_task_finished()
                tasks.remove(task)

        # NOTE: If only existing tasks need to be handled skip refreshing list
        #       of outstanding tasks
        if only_existing:
            pass
        else:
            tasks = op.get_active_tasks()


def run_one_op_task(op):
    """Run one task of a PhysicalOperator."""
    tasks = op.get_active_tasks()

    while tasks:
        waitable_to_tasks = {task.get_waitable(): task for task in tasks}

        # Block, until 1 task is ready
        ready, _ = ray.wait(
            list(waitable_to_tasks.keys()), num_returns=1, fetch_local=False
        )

        task = waitable_to_tasks[ready[0]]
        # Reset tasks to track just 1 task
        tasks = [task]

        if isinstance(task, DataOpTask):
            task.on_data_ready(
                max_to_read=TaskPullRequest.inf(),
                metadata_fetcher=InlineMetadataFetcher(),
            )
            if task.has_finished:
                tasks.remove(task)
        else:
            assert isinstance(task, MetadataOpTask)
            task.on_task_finished()
            tasks.remove(task)


def _get_blocks(bundle: RefBundle, output_list: List[Block]):
    for block_ref in bundle.block_refs:
        output_list.append(list(ray.get(block_ref)["id"]))


def _mul2_transform(block_iter: Iterable[Block], ctx) -> Iterable[Block]:
    for block in block_iter:
        yield pd.DataFrame({"id": [b * 2 for b in block["id"]]})


def create_map_transformer_from_block_fn(
    block_fn: MapTransformCallable[Block, Block],
    init_fn: Optional[Callable[[], None]] = None,
    output_block_size_option: Optional[OutputBlockSizeOption] = None,
    disable_block_shaping: bool = False,
):
    """Create a MapTransformer from a single block-based transform function.

    This method should only be used for testing and legacy compatibility.
    """
    return MapTransformer(
        [
            BlockMapTransformFn(
                block_fn,
                output_block_size_option=output_block_size_option,
                disable_block_shaping=disable_block_shaping,
            ),
        ],
        init_fn=init_fn,
    )


def _take_outputs(op: PhysicalOperator) -> List[Any]:
    output = []
    while op.has_next():
        ref = op.get_next()
        assert ref.owns_blocks, ref
        _get_blocks(ref, output)
    return output
