"""Shared photo shrinking for athlete images.

The app shows photos at most 300 pt wide (tap-to-enlarge view), i.e. ~600 px on
a 2x phone screen, so anything bigger is wasted storage. Photos are scaled so
their SHORT side is at most MAX_SHORT_SIDE (the app crops to a square/circle),
re-encoded as JPEG, EXIF rotation applied and metadata stripped.
"""
from io import BytesIO

from PIL import Image, ImageOps

MAX_SHORT_SIDE = 600
JPEG_QUALITY = 80
ALREADY_SMALL_BYTES = 150_000  # skip re-encoding files that are already small enough


def needs_shrink(data: bytes) -> bool:
    try:
        with Image.open(BytesIO(data)) as im:
            return min(im.size) > MAX_SHORT_SIDE or len(data) > ALREADY_SMALL_BYTES
    except Exception:
        return False  # not an image we can read - leave it alone


def shrink_image(data: bytes) -> bytes:
    """Return a JPEG no larger than needed for the app."""
    with Image.open(BytesIO(data)) as im:
        im = ImageOps.exif_transpose(im)
        if im.mode in ("RGBA", "LA", "P"):
            im = im.convert("RGBA")
            bg = Image.new("RGB", im.size, (255, 255, 255))
            bg.paste(im, mask=im.split()[-1])
            im = bg
        elif im.mode != "RGB":
            im = im.convert("RGB")
        w, h = im.size
        short = min(w, h)
        if short > MAX_SHORT_SIDE:
            scale = MAX_SHORT_SIDE / short
            im = im.resize((max(1, round(w * scale)), max(1, round(h * scale))), Image.LANCZOS)
        out = BytesIO()
        im.save(out, format="JPEG", quality=JPEG_QUALITY, optimize=True, progressive=True)
        return out.getvalue()
