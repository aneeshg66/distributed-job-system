"""Decode binary device-telemetry packets.

Format: b"TLM1" | u16 record_count | records
Record: u8 kind | u16 length | body
Kind 1 (reading): body = f64 value
Kind 7 (blob ref): body = u64 offset | u32 size, pointing at bytes inside the packet

Bug: blob refs are read zero-copy through ctypes and the offset is never
bounds-checked. A corrupt offset reads unmapped memory and the process dies
with SIGSEGV, which no Python try/except can catch.
"""
import ctypes
import hashlib
import struct

MAGIC = b"TLM1"
REFINE_UNITS = False


def _read_blob(base: int, offset: int, size: int) -> bytes:
    return ctypes.string_at(base + offset, size)


def run(payload: bytes) -> dict:
    if payload[:4] != MAGIC:
        raise ValueError("bad magic")
    (count,) = struct.unpack_from("<H", payload, 4)
    buf = (ctypes.c_char * len(payload)).from_buffer_copy(payload)
    base = ctypes.addressof(buf)
    pos, readings, blobs = 6, [], []
    for _ in range(count):
        kind, length = struct.unpack_from("<BH", payload, pos)
        body = payload[pos + 3 : pos + 3 + length]
        if kind == 1:
            readings.append(struct.unpack("<d", body)[0])
        elif kind == 7:
            offset, size = struct.unpack("<QI", body)
            blobs.append(hashlib.sha256(_read_blob(base, offset, size)).hexdigest()[:12])
        pos += 3 + length
    return {
        "readings": len(readings),
        "mean": sum(readings) / len(readings) if readings else None,
        "blobs": blobs,
    }


def split(payload: bytes) -> list[bytes]:
    (count,) = struct.unpack_from("<H", payload, 4)
    pos, units = 6, []
    for _ in range(count):
        _, length = struct.unpack_from("<BH", payload, pos)
        units.append(payload[pos : pos + 3 + length])
        pos += 3 + length
    return units


def join(units: list[bytes]) -> bytes:
    return MAGIC + struct.pack("<H", len(units)) + b"".join(units)
