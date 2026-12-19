"""Scan an uploaded zip archive: count members and lines, hash every member.

Bug: each member is read fully into memory with ZipFile.read. A zip bomb (a
small archive that expands to gigabytes) exhausts the worker's memory and the
process is killed.
"""
import hashlib
import io
import zipfile

REFINE_UNITS = False


def run(payload: bytes) -> dict:
    members = []
    with zipfile.ZipFile(io.BytesIO(payload)) as zf:
        for info in zf.infolist():
            data = zf.read(info)
            members.append({
                "name": info.filename,
                "bytes": len(data),
                "lines": data.count(b"\n"),
                "sha256": hashlib.sha256(data).hexdigest(),
            })
    return {"members": len(members), "total_bytes": sum(m["bytes"] for m in members)}


# A unit is one member's raw local record (header + compressed data), copied
# without decompressing, so a bomb can be minimized without detonating it.
_SEP = b"\x00DJS-ZIP-UNIT\x00"


def split(payload: bytes) -> list[bytes]:
    with zipfile.ZipFile(io.BytesIO(payload)) as zf:
        infos = sorted(zf.infolist(), key=lambda i: i.header_offset)
        ends = [i.header_offset for i in infos[1:]] + [zf.start_dir]
        units = []
        for info, end in zip(infos, ends):
            record = payload[info.header_offset:end]
            meta = f"{info.filename}\n{info.compress_type}\n{info.CRC}\n{info.compress_size}\n{info.file_size}".encode()
            units.append(meta + _SEP + record)
        return units


def join(units: list[bytes]) -> bytes:
    buf = io.BytesIO()
    zf = zipfile.ZipFile(buf, "w")
    for unit in units:
        meta, record = unit.split(_SEP, 1)
        name, ctype, crc, csize, fsize = meta.decode().split("\n")
        info = zipfile.ZipInfo(name)
        info.compress_type = int(ctype)
        info.CRC, info.compress_size, info.file_size = int(crc), int(csize), int(fsize)
        info.header_offset = buf.tell()
        buf.write(record)
        zf.filelist.append(info)
        zf.NameToInfo[name] = info
    zf.start_dir = buf.tell()
    zf.close()
    return buf.getvalue()
