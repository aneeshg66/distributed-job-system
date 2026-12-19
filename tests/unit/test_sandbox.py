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


MODES = ["spawn"] + (["fork"] if sandbox.FORK_AVAILABLE else [])


@pytest.mark.parametrize("mode", MODES)
def test_every_crash_kind_is_classified_the_same_in_each_mode(mode):
    assert sandbox.run("logs.parse", samples.log_file(50), timeout_s=10, mem_mb=256, mode=mode).kind == "ok"
    hang = sandbox.run("logs.parse", samples.poison_log_file(lines=50), timeout_s=1.5, mem_mb=256, mode=mode)
    assert hang.signature == "timeout@handlers.logs:run"
    bomb = sandbox.run("archive.scan", samples.zip_bomb(expanded_mb=300), timeout_s=20, mem_mb=150, mode=mode)
    assert bomb.kind == "oom"
    err = sandbox.run("telemetry.decode", b"NOPE", timeout_s=5, mem_mb=256, mode=mode)
    assert err.signature == "error@handlers.telemetry:run[ValueError]"
    killed = sandbox.run("logs.parse", samples.poison_log_file(lines=50), timeout_s=10, mem_mb=256,
                         kill_after_s=0.3, mode=mode)
    assert killed.kind == "killed"


@pytest.mark.skipif(not sandbox.FORK_AVAILABLE, reason="fork server is Linux-only")
def test_fork_server_survives_a_segfault_and_keeps_serving():
    first = sandbox.run("telemetry.decode", samples.poison_telemetry_file(), timeout_s=5, mem_mb=256, mode="fork")
    assert first.signature == "segv@handlers.telemetry:_read_blob"
    for _ in range(20):  # many fast jobs: exercises the pid/exit lines arriving together
        assert sandbox.run("telemetry.decode", samples.telemetry_file(10), timeout_s=5, mem_mb=256,
                           mode="fork").kind == "ok"


@pytest.mark.skipif(not sandbox.FORK_AVAILABLE, reason="fork server is Linux-only")
def test_fork_server_restarts_when_handler_code_changes(monkeypatch):
    sandbox.run("telemetry.decode", samples.telemetry_file(10), mode="fork")
    first = sandbox._fork_server
    monkeypatch.setattr(sandbox, "_code_version", lambda: first.version + 1)
    sandbox.run("telemetry.decode", samples.telemetry_file(10), mode="fork")
    assert sandbox._fork_server is not first


def test_unmodified_pillow_thumbnailer_runs_out_of_memory_on_a_small_png():
    bomb = samples.huge_png()
    assert len(bomb) < 1024 * 1024  # under 1 MB on disk
    out = sandbox.run("images.thumbnail", bomb, timeout_s=30, mem_mb=512)
    assert out.kind == "oom"
    assert out.signature.startswith("oom@")
