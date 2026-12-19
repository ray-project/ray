"""Compatibility shim over lerobot's torchcodec video decoding.

The datasource decodes frames by calling lerobot's ``decode_video_frames_torchcodec``
with a decoder cache. lerobot's own cache opens every file on the CPU and
without credentials, so this module supplies one (:func:`_cache_cls`) when
either matters:

- Credentials: explicit ``storage_options`` reach ``fsspec.open``. When lerobot
  threads ``storage_options`` through natively (huggingface/lerobot#3669) this
  part is obsolete. We do not auto-switch to the native parameter -- that would
  let dead code linger unnoticed. Instead a tripwire test
  (``test_lerobot_compat_shim_still_needed`` in test_lerobot.py) fails the
  moment lerobot gains native support.
- GPU decoding: with ``device="cuda"``, decoders open on the task's GPU through
  ``video_decode.open_decoder``, which raises instead of falling back to the
  CPU, and :class:`_KeyframeSafeDecoder` re-decodes the keyframes NVDEC can
  lose.

Decoders open as lerobot's own cache opens them, in approximate seek mode with
channels-first frames, so only the frames requested are read.

NOTE(Artur): Once lerobot threads ``storage_options`` natively, remove the
credentials part.
"""

from __future__ import annotations

from typing import Any, BinaryIO, Dict, List, Optional, cast

from ray.data._internal import video_decode


class _KeyframeSafeDecoder:
    """A CUDA decoder whose ``get_frames_at``, the call lerobot decodes with,
    decodes each run of consecutive frames from the frame before it, so NVDEC
    keeps the open-GOP keyframes it can lose on a seek. Everything else is the
    wrapped decoder's.

    TODO: Remove once torchcodec fixes
    https://github.com/meta-pytorch/torchcodec/issues/1896.
    """

    def __init__(self, decoder: Any):
        self._decoder = decoder

    def __getattr__(self, name: str) -> Any:
        return getattr(self._decoder, name)

    def get_frames_at(self, indices: List[int]) -> Any:
        return video_decode.get_frames_in_runs(self._decoder, list(indices))


def _cache_cls():
    from lerobot.datasets.video_utils import VideoDecoderCache

    class _RayVideoDecoderCache(VideoDecoderCache):
        def __init__(self, storage_options: Optional[Dict[str, Any]], device: str):
            super().__init__()
            self._storage_options = dict(storage_options or {})
            self._device = device

        def get_decoder(self, video_path, storage_options=None):
            import fsspec

            opts = self._storage_options or dict(storage_options or {})
            video_path = str(video_path)
            with self._lock:
                if video_path not in self._cache:
                    # One path opens one file, not the list `OpenFiles` gives.
                    file_handle = cast(
                        BinaryIO, fsspec.open(video_path, **opts).__enter__()
                    )
                    try:
                        decoder = video_decode.open_decoder(
                            file_handle,
                            device=self._device,
                            seek_mode="approximate",
                            dimension_order="NCHW",
                        )
                    except Exception:
                        file_handle.close()
                        raise
                    if self._device == "cuda":
                        decoder = _KeyframeSafeDecoder(decoder)
                    self._cache[video_path] = (decoder, file_handle)
                return self._cache[video_path][0]

        def clear(self):
            # The base cache drops its decoder references but does not close the
            # fsspec file handles we opened in get_decoder; close them here to
            # avoid leaking a file descriptor per decoded video file.
            with self._lock:
                for entry in self._cache.values():
                    handle = entry[1] if isinstance(entry, tuple) else None
                    if handle is not None:
                        try:
                            handle.close()
                        except Exception:
                            pass
                self._cache.clear()

    return _RayVideoDecoderCache


def new_decoder_cache(
    storage_options: Optional[Dict[str, Any]] = None, device: str = "cpu"
):
    storage_options = dict(storage_options or {})
    if storage_options or device != "cpu":
        return _cache_cls()(storage_options, device)
    from lerobot.datasets.video_utils import VideoDecoderCache

    return VideoDecoderCache()
