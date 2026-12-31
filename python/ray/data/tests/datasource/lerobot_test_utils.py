"""Build minimal LeRobot v3 datasets on disk for the ``read_lerobot`` tests.

Shared by ``test_lerobot.py`` and the GPU tests in ``test_lerobot_gpu.py``.
"""

import json
import os
from functools import partial
from typing import Any, Callable, Dict, List, Optional, Tuple

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

FPS = 10
FRAME_H, FRAME_W, FRAME_C = 4, 4, 3


def create_video(path: str, num_frames: int, fps: int = FPS) -> None:
    """Write a tiny mp4 video with solid-colored frames."""
    import av  # pyrefly: ignore[missing-import]

    os.makedirs(os.path.dirname(path), exist_ok=True)
    container = av.open(path, mode="w")
    stream = container.add_stream("mpeg4", rate=fps)
    stream.width = FRAME_W
    stream.height = FRAME_H
    stream.pix_fmt = "yuv420p"

    for i in range(num_frames):
        img = np.full(
            (FRAME_H, FRAME_W, FRAME_C), fill_value=(i * 25) % 256, dtype=np.uint8
        )
        frame = av.VideoFrame.from_ndarray(img, format="rgb24")
        for packet in stream.encode(frame):
            container.mux(packet)

    for packet in stream.encode():
        container.mux(packet)
    container.close()


def png_bytes(value: int) -> bytes:
    """Encode a tiny solid-color frame to PNG bytes (for image-camera datasets)."""
    import io

    from PIL import Image

    img = np.full((FRAME_H, FRAME_W, FRAME_C), value % 256, dtype=np.uint8)
    buf = io.BytesIO()
    Image.fromarray(img).save(buf, format="PNG")
    return buf.getvalue()


def create_lerobot_dataset(
    root: str,
    num_episodes: int = 3,
    frames_per_episode: int = 5,
    has_video: bool = True,
    image_camera: bool = False,
    multidimensional_feature: bool = False,
    multidimensional_extension: bool = False,
    frame_shape: Tuple[int, int, int] = (FRAME_H, FRAME_W, FRAME_C),
    video_writer: Optional[Callable[[str, int], None]] = None,
    one_video_file: bool = False,
) -> str:
    """Create a minimal LeRobot v3 dataset directory structure.

    A camera is stored either as mp4 video (``has_video=True``, the default) or
    as encoded-image structs (``dtype: image``) inside the data parquet
    (``image_camera=True``, no ``videos/`` tree); the two are mutually
    exclusive. Pass ``has_video=False`` for a dataset with no camera at all.

    ``video_writer(path, num_frames)`` writes a video whose frames have
    ``frame_shape``; the default writes tiny solid-color MPEG-4. Each episode
    gets its own video file, or, with ``one_video_file``, the episodes follow
    one another in one file, as in a real LeRobot v3 dataset.

    Returns the root path.
    """
    if has_video and image_camera:
        raise ValueError(
            "has_video and image_camera are mutually exclusive: a camera is "
            "stored as mp4 video or as in-parquet images, not both. For an "
            "image-camera dataset pass has_video=False, image_camera=True."
        )
    if multidimensional_extension and not multidimensional_feature:
        raise ValueError(
            "multidimensional_extension requires multidimensional_feature=True."
        )
    os.makedirs(root, exist_ok=True)
    total_frames = num_episodes * frames_per_episode

    # -- meta/info.json --
    features = {
        "index": {"dtype": "int64", "shape": [1]},
        "episode_index": {"dtype": "int64", "shape": [1]},
        "frame_index": {"dtype": "int64", "shape": [1]},
        "timestamp": {"dtype": "float64", "shape": [1]},
        "task_index": {"dtype": "int64", "shape": [1]},
        "action": {"dtype": "float32", "shape": [2]},
        "state": {"dtype": "float32", "shape": [2]},
    }
    info = {
        "codebase_version": "v3.0",
        "total_frames": total_frames,
        "total_episodes": num_episodes,
        "total_tasks": 1,
        "fps": FPS,
        # Note that the zero padded integers are derived from how lerobot datasets are written.
        "data_path": "data/chunk-{chunk_index:03d}/file-{file_index:03d}.parquet",
        "features": features,
    }
    if has_video:
        features["observation.image"] = {
            "dtype": "video",
            "shape": list(frame_shape),
        }
        info[
            "video_path"
        ] = "videos/{video_key}/chunk-{chunk_index:03d}/file-{file_index:03d}.mp4"
    if image_camera:
        features["observation.image"] = {
            "dtype": "image",
            "shape": [FRAME_H, FRAME_W, FRAME_C],
        }
    if multidimensional_feature:
        features["matrix"] = {"dtype": "float32", "shape": [2, 2]}

    meta_dir = os.path.join(root, "meta")
    os.makedirs(meta_dir, exist_ok=True)
    with open(os.path.join(meta_dir, "info.json"), "w") as f:
        json.dump(info, f)

    # -- meta/stats.json --
    stats: Dict[str, Dict[str, Any]] = {
        "action": {"mean": [0.0, 0.0], "std": [1.0, 1.0]},
        "state": {"mean": [0.0, 0.0], "std": [1.0, 1.0]},
    }
    if multidimensional_feature:
        stats["matrix"] = {
            "mean": [[0.0, 0.0], [0.0, 0.0]],
            "std": [[1.0, 1.0], [1.0, 1.0]],
        }
    with open(os.path.join(meta_dir, "stats.json"), "w") as f:
        json.dump(stats, f)

    # -- meta/tasks.parquet --
    # lerobot expects task names as the DataFrame *index* (named "task")
    # with `task_index` as a column.  Write via pandas so the index round-
    # trips through parquet correctly.
    tasks_df = pd.DataFrame(
        {"task_index": [0]},
        index=pd.Index(["test_task"], name="task"),
    )
    tasks_df.to_parquet(os.path.join(meta_dir, "tasks.parquet"))

    # -- meta/episodes/chunk-000/*.parquet --
    ep_dir = os.path.join(meta_dir, "episodes", "chunk-000")
    os.makedirs(ep_dir, exist_ok=True)

    ep_data: Dict[str, List[Any]] = {
        "episode_index": list(range(num_episodes)),
        "length": [frames_per_episode] * num_episodes,
        # lerobot v3's authoritative per-episode global frame range -- a running
        # counter aligned with the data `index` column (0..total_frames).
        "dataset_from_index": [i * frames_per_episode for i in range(num_episodes)],
        "dataset_to_index": [(i + 1) * frames_per_episode for i in range(num_episodes)],
        "data/chunk_index": [0] * num_episodes,
        "data/file_index": [0] * num_episodes,
    }
    if has_video:
        ep_data["videos/observation.image/chunk_index"] = [0] * num_episodes
        if one_video_file:
            ep_data["videos/observation.image/file_index"] = [0] * num_episodes
            ep_data["videos/observation.image/from_timestamp"] = [
                i * frames_per_episode / FPS for i in range(num_episodes)
            ]
        else:
            ep_data["videos/observation.image/file_index"] = list(range(num_episodes))
            ep_data["videos/observation.image/from_timestamp"] = [0.0] * num_episodes

    episodes_table = pa.table(ep_data)
    pq.write_table(episodes_table, os.path.join(ep_dir, "episodes-000.parquet"))

    # -- data/chunk-000/file-000.parquet --
    data_dir = os.path.join(root, "data", "chunk-000")
    os.makedirs(data_dir, exist_ok=True)

    indices = list(range(total_frames))
    ep_indices = []
    frame_indices = []
    timestamps = []
    for ep in range(num_episodes):
        for fr in range(frames_per_episode):
            ep_indices.append(ep)
            frame_indices.append(fr)
            timestamps.append(fr / FPS)

    data_table = pa.table(
        {
            "index": pa.array(indices, type=pa.int64()),
            "episode_index": pa.array(ep_indices, type=pa.int64()),
            "frame_index": pa.array(frame_indices, type=pa.int64()),
            "timestamp": pa.array(timestamps, type=pa.float64()),
            "task_index": pa.array([0] * total_frames, type=pa.int64()),
            "action": [
                np.array([float(i), float(i + 1)], dtype=np.float32) for i in indices
            ],
            "state": [
                np.array([float(i) * 0.1, float(i) * 0.2], dtype=np.float32)
                for i in indices
            ],
        }
    )
    if image_camera:
        # Camera frames live in the parquet as HF Image structs (bytes + path).
        data_table = data_table.append_column(
            "observation.image",
            pa.array(
                [{"bytes": png_bytes(i), "path": None} for i in indices],
                type=pa.struct([("bytes", pa.binary()), ("path", pa.string())]),
            ),
        )
    if multidimensional_feature:
        matrix_values = [
            [[float(i), float(i + 1)], [float(i + 2), float(i + 3)]] for i in indices
        ]
        if multidimensional_extension:
            from datasets import Array2D

            matrix_type = Array2D(shape=(2, 2), dtype="float32")()
            matrix_storage = pa.array(matrix_values, type=matrix_type.storage_type)
            matrix_column = pa.ExtensionArray.from_storage(matrix_type, matrix_storage)
        else:
            matrix_column = pa.array(
                matrix_values,
                type=pa.list_(pa.list_(pa.float32(), 2), 2),
            )
        data_table = data_table.append_column(
            "matrix",
            matrix_column,
        )
    pq.write_table(data_table, os.path.join(data_dir, "file-000.parquet"))

    # -- videos/ --
    if has_video:
        if video_writer is None:
            video_writer = partial(create_video, fps=FPS)
        video_dir = os.path.join(root, "videos", "observation.image", "chunk-000")
        os.makedirs(video_dir, exist_ok=True)
        if one_video_file:
            video_writer(os.path.join(video_dir, "file-000.mp4"), total_frames)
        else:
            for ep in range(num_episodes):
                video_path = os.path.join(video_dir, f"file-{ep:03d}.mp4")
                video_writer(video_path, frames_per_episode)

    return root
