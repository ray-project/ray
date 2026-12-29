---
myst:
  html_meta:
    description: "Read video files and LeRobot datasets with Ray Data, and decode them on the GPUs' hardware video decoders (NVDEC) instead of the CPUs."
---

(working_with_video)=

# Working with video

This guide shows you how to read video with Ray Data, and how to decode it on the GPUs' hardware video decoders (NVDEC) instead of on the CPUs. Decoding video is CPU-intensive, so moving it to the GPUs frees the CPUs for the rest of the work.

(reading_videos)=

## Read video frames

Call {func}`~ray.data.read_videos` to read video files into a dataset with one row per frame. Each row has a `frame` column, an `(H, W, 3)` uint8 RGB array, and a `frame_index` column, the frame's index in its video.

```python
import ray

ds = ray.data.read_videos(
    "s3://anonymous@ray-example-data/basketball.mp4",
    include_timestamps=True,
    fps=5,
    resize=(240, 320),
)
```

`include_timestamps=True` adds each frame's start and end time in seconds as a `frame_timestamp` column. `fps` keeps about that many frames per second, and `frame_index` stays the frame's index in the original video. `resize` takes `(height, width)`. To add each file's path as a `path` column, pass `include_paths=True`.

To read a LeRobot v3 dataset, with its camera frames joined to the rows of its parquet data, call {func}`~ray.data.read_lerobot`.

(decoding_videos_on_gpus)=

## Decode on GPUs

To decode on the GPUs, pass `decode_device="cuda"` and reserve a GPU for each read task with `num_gpus`:

```python
import ray

ds = ray.data.read_videos(
    "s3://anonymous@ray-example-data/basketball.mp4",
    decode_device="cuda",
    num_gpus=0.25,
)
```

`num_gpus=0.25` runs four read tasks on each GPU. Read tasks reuse their workers, so each worker initializes CUDA once; an idle worker keeps 400 to 500 MiB of GPU memory, and `max_calls=1` releases it after every task. `count()` takes the number of frames from the file without decoding them. `fps` sampling and `resize` run on the GPU, so only the frames you keep are copied to host memory. The rows and columns are the same as with CPU decoding. The frames differ from CPU-decoded frames by a few levels per pixel, because the two convert YUV to RGB differently.

{func}`~ray.data.read_lerobot` takes the same `decode_device` and `num_gpus` arguments:

```python
import ray

ds = ray.data.read_lerobot(
    "s3://anonymous@ray-example-data/lerobot/libero-mini",
    decode_device="cuda",
    num_gpus=0.25,
)
```

If a GPU can't decode a video, the read raises an error that names the cause and the fix. It doesn't fall back to the CPU.

:::{note}
`read_videos` decodes on GPUs only with the DataSourceV2 reader, the default. If you set `DataContext.use_datasource_v2` to `False`, `decode_device="cuda"` raises an error.
:::

(decoding_videos_in_udfs)=

## Decode in a GPU UDF

If your model runs on a GPU, decode each video on that GPU inside {meth}`~ray.data.Dataset.map_batches` with {func}`~ray.data.util.video.decode_video`. The frames go from the hardware decoder to your model without a copy through host memory. `decode_video` takes the encoded video as bytes, a local path, or a seekable file object, and returns the columns `read_videos` returns, as tensors on the GPU.

```python
import threading

import numpy as np
import ray
import torch
from ray.data.util.video import decode_video


class EmbedVideos:
    def __init__(self):
        # Replace this with your model.
        self.model = torch.nn.Identity()
        self.model_lock = threading.Lock()

    def __call__(self, batch):
        embeddings = []
        for video in batch["bytes"]:
            frames = decode_video(video, fps=2, resize=(224, 224))
            # Frames are (N, H, W, 3) uint8 tensors on the GPU.
            x = frames["frame"].permute(0, 3, 1, 2).float() / 255
            # Calls decode in parallel, but run the model one at a time.
            with self.model_lock, torch.inference_mode():
                embeddings.append(self.model(x).mean(dim=(0, 2, 3)).cpu())
        return {"embedding": np.stack(embeddings)}


ds = ray.data.read_binary_files(
    "s3://anonymous@ray-example-data/basketball.mp4"
).map_batches(
    EmbedVideos,
    batch_size=8,
    num_gpus=1,
    compute=ray.data.ActorPoolStrategy(
        size=1,
        max_concurrent_calls_per_actor=4,
        enable_true_multi_threading=True,
    ),
)
```

Decoding one video at a time leaves most of the GPU's video decoding capacity idle. This example runs four calls at once in one actor, so four videos decode in parallel and share one copy of the model. Four actors per GPU also decode in parallel, but each one loads its own copy of the model. The calls run in threads, so hold a lock around the model and any other state they share.

Ray Data merges small blocks to fill a batch, and runs the batches within a block in order. To keep all four calls busy, give each actor at least four full batches, spread over at least four blocks. Each extra call also uses GPU memory for its decoder and frames, so lower `max_concurrent_calls_per_actor` if the GPU runs out of memory.

`decode_video` returns every frame it keeps at once, so bound its memory with `fps`, `resize`, or a time window, `start_seconds` and `end_seconds`. Windows that share an edge never share a frame, so you can split a long recording into windows and decode them in parallel. For constant frame rate video whose header counts its frames, as in most MP4, each window reads only the header and the frames near the window; variable frame rate video, MKV, WebM and MPEG-TS are read whole for each window.

(gpu_video_decoding_requirements)=

## Set up GPU decoding

Ray Data decodes video on GPUs with [torchcodec](https://github.com/meta-pytorch/torchcodec). To decode on GPUs, do the following:

1. Install torchcodec 0.14 or later, built for your CUDA version, for example `pip install torchcodec --index-url https://download.pytorch.org/whl/cu130`. torchcodec loads FFmpeg's libraries, so install FFmpeg too. See [torchcodec's installation instructions](https://github.com/meta-pytorch/torchcodec).
1. For `read_lerobot`, install lerobot 0.7 or later. Earlier releases cap torchcodec below 0.14.
1. In a container, set `NVIDIA_DRIVER_CAPABILITIES` to include `video`. Otherwise the process can't load NVIDIA's video decoding library, `libnvcuvid`.
1. Check that your GPUs can decode your videos' codec, profile, bit depth, and chroma format in [NVIDIA's codec support matrix](https://developer.nvidia.com/video-encode-and-decode-gpu-support-matrix-new). For example, the NVIDIA L4 decodes H.264 only with 4:2:0 chroma.

If your recordings are MPEG-TS files, such as `.ts` or `.m2ts`, and use B-frames, decoding them on GPUs or with `decode_video` raises an error, because [torchcodec returns the wrong frames for them](https://github.com/meta-pytorch/torchcodec/issues/1893). Convert them to MP4 first, which doesn't need re-encoding: `ffmpeg -i video.ts -c copy video.mp4`.

## Handle bad files at scale

By default, one video that fails to decode, such as a corrupt file or one your GPUs can't decode, fails the whole dataset. To let a bounded number of read tasks fail and keep going, set `max_errored_blocks` on the {class}`~ray.data.DataContext`. To learn more, see {ref}`execution_configurations`.

```python
import ray

# Tolerate up to 10 blocks with errors.
ray.data.DataContext.get_current().max_errored_blocks = 10
```

:::{note}
`read_videos` reads each file whole into host memory before decoding it, on the CPU and on GPUs. For recordings of many gigabytes, split them into shorter files.
:::
