"""Real child processes, real crashes. Kept small so the suite runs in seconds."""
import io
import sys
import zipfile

import pytest

from common import sandbox
from handlers import archive, samples, telemetry


@pytest.mark.parametrize("handler", sorted(samples.GOOD))
def test_good_files_succeed(handler):
    out = sandbox.run(handler, samples.GOOD[handler](), timeout_s=10, mem_mb=256)
    assert out.kind == "ok", out.stderr_tail
    assert out.signature is None
    assert out.result


def test_redos_hang_is_a_timeout_with_a_stack():
    out = sandbox.run("logs.parse", samples.poison_log_file(lines=100), timeout_s=1.5, mem_mb=256)
    assert out.kind == "timeout"
    assert out.signature == "timeout@handlers.logs:run"
    assert any("logs.py" in f for f in out.stack)


def test_zip_bomb_is_oom():
    out = sandbox.run("archive.scan", samples.zip_bomb(expanded_mb=300), timeout_s=20, mem_mb=150)
    assert out.kind == "oom"
    assert out.signature.startswith("oom@")


@pytest.mark.skipif(sys.platform == "win32", reason="Windows ctypes turns access violations into OSError")
def test_bad_offset_is_a_real_segfault():
    out = sandbox.run("telemetry.decode", samples.poison_telemetry_file(), timeout_s=5, mem_mb=256)
    assert out.kind == "segv"
    assert out.signature == "segv@handlers.telemetry:_read_blob"


def test_external_kill_is_killed():
    out = sandbox.run("logs.parse", samples.poison_log_file(lines=100), timeout_s=10, mem_mb=256, kill_after_s=0.3)
    assert out.kind == "killed"
    assert out.is_crash


def test_handler_exception_is_error_not_crash():
    out = sandbox.run("telemetry.decode", b"NOPE", timeout_s=5, mem_mb=256)
    assert out.kind == "error"
    assert not out.is_crash
    assert out.signature == "error@handlers.telemetry:run[ValueError]"


def test_archive_split_join_round_trip_without_decompressing():
    original = samples.archive_file(members=4)
    rebuilt = archive.join(archive.split(original))
    with zipfile.ZipFile(io.BytesIO(original)) as a, zipfile.ZipFile(io.BytesIO(rebuilt)) as b:
        assert [(i.filename, a.read(i)) for i in a.infolist()] == [(i.filename, b.read(i)) for i in b.infolist()]
    subset = archive.join(archive.split(original)[1:3])
    with zipfile.ZipFile(io.BytesIO(subset)) as z:
        assert z.namelist() == ["docs/report_1.txt", "docs/report_2.txt"]


def test_telemetry_split_join_round_trip():
    data = samples.telemetry_file(readings=20)
    assert telemetry.join(telemetry.split(data)) == data
