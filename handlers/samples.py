"""Generate realistic good files and the poison files that crash each handler.

Used by the demo traffic generator and by the tests.
"""
import io
import random
import struct
import zipfile
import zlib

from handlers import telemetry

_USERS = ["alice.smith", "bob", "carol_j", "dave.k", "erin"]
_LEVELS = ["INFO", "INFO", "INFO", "WARN", "ERROR", "DEBUG"]


def log_file(lines: int = 2000, seed: int = 0) -> bytes:
    rng = random.Random(seed)
    out = []
    for i in range(lines):
        user = rng.choice(_USERS)
        action = rng.choice(["login", "logout", "upload", "delete"])
        out.append(f"2026-12-19T10:{i // 60 % 60:02d}:{i % 60:02d}Z {rng.choice(_LEVELS)} user={user}@example.com action={action} latency_ms={rng.randint(1, 900)}\n")
    return "".join(out).encode()


def poison_log_file(lines: int = 2000, seed: int = 0) -> bytes:
    """A normal log with one line holding a long token and no '@'."""
    good = log_file(lines, seed).splitlines(keepends=True)
    bad = b"2026-12-19T11:00:00Z WARN user=" + b"a" * 48 + b" action=login\n"
    good.insert(len(good) // 2, bad)
    return b"".join(good)


def archive_file(members: int = 5, seed: int = 0) -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as zf:
        for i in range(members):
            zf.writestr(f"docs/report_{i}.txt", log_file(200, seed + i))
    return buf.getvalue()


def zip_bomb(expanded_mb: int = 1024, members: int = 4, seed: int = 0) -> bytes:
    """Normal members plus one that inflates to expanded_mb of zeros."""
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as zf:
        for i in range(members):
            zf.writestr(f"docs/report_{i}.txt", log_file(200, seed + i))
            if i == members // 2:
                chunk = b"\0" * (1 << 20)
                with zf.open("docs/backup.bin", "w", force_zip64=True) as f:
                    for _ in range(expanded_mb):
                        f.write(chunk)
    return buf.getvalue()


def _reading(value: float) -> bytes:
    return struct.pack("<BHd", 1, 8, value)


def _blob_ref(offset: int, size: int) -> bytes:
    return struct.pack("<BHQI", 7, 12, offset, size)


def telemetry_file(readings: int = 500, seed: int = 0) -> bytes:
    rng = random.Random(seed)
    units = [_reading(rng.uniform(15, 35)) for _ in range(readings)]
    # A valid blob ref pointing at the packet header.
    units.insert(readings // 3, _blob_ref(0, 4))
    return telemetry.join(units)


def poison_telemetry_file(readings: int = 500, seed: int = 0) -> bytes:
    """A packet whose blob ref points 16 TiB past the buffer."""
    units = telemetry.split(telemetry_file(readings, seed))
    units.insert(len(units) // 2, _blob_ref(1 << 44, 64))
    return telemetry.join(units)


def _png(width: int, height: int, row) -> bytes:
    """A valid RGBA PNG built row by row, so a huge image is never held in memory."""
    def chunk(tag, data):
        return struct.pack(">I", len(data)) + tag + data + struct.pack(">I", zlib.crc32(tag + data) & 0xFFFFFFFF)
    comp = zlib.compressobj(9)
    idat = b"".join(comp.compress(b"\x00" + row(y)) for y in range(height)) + comp.flush()
    ihdr = struct.pack(">IIBBBBB", width, height, 8, 6, 0, 0, 0)
    return b"\x89PNG\r\n\x1a\n" + chunk(b"IHDR", ihdr) + chunk(b"IDAT", idat) + chunk(b"IEND", b"")


def image_file(size: int = 640, seed: int = 0) -> bytes:
    rng = random.Random(seed)
    r, g, b = rng.randrange(256), rng.randrange(256), rng.randrange(256)
    return _png(size, size * 3 // 4, lambda y: bytes((r, (g + y) % 256, b, 255)) * size)


def huge_png(side: int = 13000) -> bytes:
    """~640 KB on disk, ~645 MB decoded: under Pillow's bomb error threshold, so it only warns."""
    blank = b"\x00" * (side * 4)
    return _png(side, side, lambda y: blank)


GOOD = {"logs.parse": log_file, "archive.scan": archive_file, "telemetry.decode": telemetry_file,
        "images.thumbnail": image_file}
POISON = {"logs.parse": poison_log_file, "archive.scan": zip_bomb, "telemetry.decode": poison_telemetry_file,
          "images.thumbnail": huge_png}
