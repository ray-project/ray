"""Image decoding helpers shared by datasources."""

import io
from typing import Optional, Tuple

import numpy as np

# Allowlist of PIL plugins the reader is permitted to decode with. PIL selects a
# plugin by file signature, not by extension, so without this a payload named
# e.g. ``a.jpg`` can still be routed to a dangerous plugin (the EPS plugin shells
# out to Ghostscript). Restricting to these raster formats keeps untrusted bytes
# away from such parsers. Keep in sync with ``_FILE_EXTENSIONS``.
_ALLOWED_PIL_FORMATS = ["PNG", "JPEG", "TIFF", "BMP", "GIF"]


def decode_image(
    data: bytes,
    path: str,
    size: Optional[Tuple[int, int]] = None,
    mode: Optional[str] = None,
) -> np.ndarray:
    """Decode one image file into an array, as ``read_images`` returns it.

    Args:
        data: The file's bytes.
        path: The file's path, for error messages.
        size: ``(height, width)`` to resize to with bilinear resampling, or
            ``None`` to keep the image's size.
        mode: Pillow mode to convert to, or ``None`` to keep the image's mode.

    Returns:
        The pixels: ``(height, width)`` for a single-band mode such as ``L``,
        ``(height, width, bands)`` otherwise.
    """
    from PIL import Image, UnidentifiedImageError

    try:
        image = Image.open(io.BytesIO(data), formats=_ALLOWED_PIL_FORMATS)
    except UnidentifiedImageError as e:
        raise ValueError(
            f"PIL couldn't load image file at path '{path}'. Ray Data only "
            f"decodes these image formats: {_ALLOWED_PIL_FORMATS}."
        ) from e

    if size is not None and image.size != tuple(reversed(size)):
        height, width = size
        # pyrefly: ignore[missing-attribute]  # Pillow sets this at import time
        image = image.resize((width, height), resample=Image.BILINEAR)
    if mode is not None and image.mode != mode:
        image = image.convert(mode)

    return np.asarray(image)


def decoded_image_spec(
    size: Optional[Tuple[int, int]], mode: Optional[str]
) -> Optional[Tuple[Tuple[int, ...], np.dtype]]:
    """Return the shape and dtype of a decoded image without opening a file.

    If ``size`` or ``mode`` is not given return None.

    Args:
        size: ``(height, width)`` that images are resized to, or ``None``.
        mode: Pillow mode that images are converted to, or ``None``.

    Returns:
        ``(shape, dtype)``, for example ``((224, 224, 3), uint8)`` for
        ``size=(224, 224)`` and ``mode="RGB"``. ``None`` if ``size`` or
        ``mode`` is ``None``, or if Pillow doesn't know ``mode``.
    """
    if size is None or mode is None:
        return None
    from PIL import Image

    try:
        # Make a 1x1 image in this mode to get its bands and dtype.
        probe = np.asarray(Image.new(mode, (1, 1)))
    except ValueError:
        return None
    height, width = size
    return (height, width) + probe.shape[2:], probe.dtype
