"""Make a 256x256 thumbnail of an uploaded image with Pillow.

No planted bug: this is the idiomatic Pillow thumbnailer, unmodified. Pillow's
decompression-bomb guard limits the pixel count, not memory, and below twice
Image.MAX_IMAGE_PIXELS (~179M pixels) it only warns. A 13000x13000 RGBA PNG
(642 KB, see samples.huge_png) passes the check and decodes to ~645 MB, so a
worker with a 512 MB limit runs out of memory. Verified on Pillow 13.0.0.
"""
import hashlib
import io

from PIL import Image

REFINE_UNITS = False


def run(payload: bytes) -> dict:
    img = Image.open(io.BytesIO(payload))
    original = img.size
    img.thumbnail((256, 256))
    out = io.BytesIO()
    img.save(out, format="PNG")
    return {"original": original, "thumbnail": img.size, "sha256": hashlib.sha256(out.getvalue()).hexdigest()[:12]}


def split(payload: bytes) -> list[bytes]:
    # An image is one unit: removing PNG chunks breaks it rather than shrinking the crash.
    return [payload]


def join(units: list[bytes]) -> bytes:
    return b"".join(units)
