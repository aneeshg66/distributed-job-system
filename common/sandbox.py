"""Run a handler in an isolated child process and classify how it ended.

The same function backs normal execution on fleet workers, confirmation runs
on canary workers and every probe the minimizer makes, so all three agree on
what "the same crash" means.

Outcome kinds:
    ok        handler returned
    error     handler raised (an ordinary bug, not a worker-killer)
    timeout   still running at the deadline; killed
    oom       over the memory cap (watchdog kill or MemoryError)
    segv      died on a fatal signal / access violation
    killed    died for a reason we can't attribute (e.g. external SIGKILL)
    lost      the whole worker vanished mid-job (assigned by the manager's reaper)
"""
import json
import os
import re
import select
import signal
import subprocess
import sys
import tempfile
import threading
import time
from dataclasses import asdict, dataclass, field
from pathlib import Path

import psutil

ROOT = Path(__file__).resolve().parents[1]
CRASH_KINDS = frozenset({"timeout", "oom", "segv", "killed", "lost"})

_POLL_S = 0.02
_STACK_DUMP_GRACE_S = 0.25
# POSIX fatal signals, and Windows NTSTATUS codes for access violation / stack overflow.
_SEGV_CODES = {-signal.SIGSEGV, -signal.SIGABRT, -getattr(signal, "SIGBUS", 10), -signal.SIGILL, -signal.SIGFPE,
               0xC0000005, 0xC00000FD}
_FRAME_RE = re.compile(r'File "(?P<file>[^"]+)", line (?P<line>\d+) in (?P<func>\S+)')


@dataclass
class Outcome:
    kind: str
    signature: str | None = None
    exit_code: int | None = None
    duration_ms: int = 0
    peak_rss_mb: float = 0.0
    error: str | None = None
    stack: list[str] = field(default_factory=list)
    stderr_tail: str = ""
    result: dict | None = None

    @property
    def is_crash(self) -> bool:
        return self.kind in CRASH_KINDS

    def to_dict(self) -> dict:
        return asdict(self)


def _faulthandler_frames(stderr: str) -> list[str]:
    """Frames from the first dumped stack, most recent call first."""
    block = stderr.split("most recent call first", 1)
    if len(block) < 2:
        return []
    frames = []
    for line in block[1].splitlines()[1:]:
        m = _FRAME_RE.search(line)
        if not m:
            if frames:
                break
            continue
        frames.append(f"{m['file']}:{m['line']}:{m['func']}")
    return frames


def signature_for(kind: str, handler: str, frames: list[str]) -> str:
    """kind@module:function of the innermost frame in handler code.

    Line numbers are left out so the signature survives unrelated edits.
    """
    for frame in frames:
        path, _, func = frame.rsplit(":", 2)
        p = Path(path)
        if p.parent.name == "handlers":
            return f"{kind}@handlers.{p.stem}:{func}"
    return f"{kind}@{handler}"


def _rss_mb(proc: psutil.Process | None) -> float:
    if proc is None:
        return 0.0
    try:
        return proc.memory_info().rss / (1024 * 1024)
    except (psutil.NoSuchProcess, psutil.AccessDenied):
        return 0.0


def _child_env() -> dict:
    env = os.environ.copy()
    env["PYTHONPATH"] = str(ROOT) + os.pathsep + env.get("PYTHONPATH", "")
    return env


class _Spawned:
    """A fresh interpreter per job: works everywhere, costs an interpreter start per job."""

    def __init__(self, handler, payload_path, result_path, stderr_path, hang_dump_s, mem_mb):
        self._err = open(stderr_path, "wb")
        cmd = [sys.executable, "-m", "common.executor", handler, payload_path, result_path, str(hang_dump_s),
               str(mem_mb)]
        self._p = subprocess.Popen(cmd, cwd=str(ROOT), env=_child_env(), stdout=subprocess.DEVNULL, stderr=self._err)
        self.pid = self._p.pid

    def wait(self, timeout):
        try:
            return self._p.wait(timeout)
        except subprocess.TimeoutExpired:
            return None

    def signal(self, sig):
        self._p.send_signal(sig)

    def close(self):
        self._err.close()


class _ForkServer:
    """Client for common.forkserver. Reads raw bytes with its own line buffer: a fast job's
    {"pid"} and {"exit"} lines can arrive in one read, and a buffered readline would hide
    the second from select()."""

    def __init__(self):
        self.version = _code_version()
        self._p = subprocess.Popen([sys.executable, "-m", "common.forkserver"], cwd=str(ROOT), env=_child_env(),
                                   stdin=subprocess.PIPE, stdout=subprocess.PIPE, bufsize=0)
        self._buf = b""

    def alive(self) -> bool:
        return self._p.poll() is None and self.version == _code_version()

    def _line(self, timeout):
        deadline = time.monotonic() + timeout
        fd = self._p.stdout.fileno()
        while b"\n" not in self._buf:
            remaining = deadline - time.monotonic()
            if remaining <= 0 or not select.select([fd], [], [], remaining)[0]:
                return None
            chunk = os.read(fd, 4096)
            if not chunk:
                raise RuntimeError("fork server exited")
            self._buf += chunk
        line, self._buf = self._buf.split(b"\n", 1)
        return json.loads(line)

    def submit(self, req: dict) -> int:
        self._p.stdin.write(json.dumps(req).encode() + b"\n")
        msg = self._line(10)
        if msg is None:
            raise RuntimeError("fork server did not start the job")
        return msg["pid"]

    def wait_exit(self, timeout):
        msg = self._line(timeout)
        return None if msg is None else msg["exit"]

    def close(self):
        self._p.kill()
        self._p.wait()


class _Forked:
    """A child forked from the warm fork server: same isolation, no interpreter start."""

    def __init__(self, server, handler, payload_path, result_path, stderr_path, hang_dump_s, mem_mb):
        self._server = server
        self.pid = server.submit({"handler": handler, "payload_path": payload_path, "result_path": result_path,
                                  "stderr_path": stderr_path, "hang_dump_s": hang_dump_s, "mem_mb": mem_mb})

    def wait(self, timeout):
        return self._server.wait_exit(timeout)

    def signal(self, sig):
        try:
            os.kill(self.pid, sig)
        except ProcessLookupError:
            pass

    def close(self):
        pass


FORK_AVAILABLE = sys.platform.startswith("linux") and hasattr(os, "fork")
DEFAULT_MODE = os.getenv("SANDBOX_MODE") or ("fork" if FORK_AVAILABLE else "spawn")
_fork_lock = threading.Lock()  # the fork server runs one job at a time
_fork_server: _ForkServer | None = None


def _code_version() -> float:
    """Newest mtime of the code a forked child runs; a change restarts the warm server."""
    files = list((ROOT / "handlers").glob("*.py")) + [ROOT / "common" / "executor.py"]
    return max(f.stat().st_mtime for f in files)


def _get_fork_server() -> _ForkServer:
    global _fork_server
    if _fork_server is None or not _fork_server.alive():
        if _fork_server is not None:
            _fork_server.close()
        _fork_server = _ForkServer()
    return _fork_server


def run(handler: str, payload: bytes, timeout_s: float = 10.0, mem_mb: int = 512,
        on_tick=None, kill_after_s: float | None = None, mode: str | None = None) -> Outcome:
    """Run handler(payload) in a child process.

    mode "spawn" starts a fresh interpreter; "fork" forks from a warm fork
    server (Linux; much cheaper per job). Both isolate the job in its own process.
    on_tick is called about every 0.5s while the child runs (heartbeats).
    kill_after_s SIGKILLs the child at that time; chaos testing uses it to
    imitate a flaky host.
    """
    mode = mode or DEFAULT_MODE
    if mode == "fork":
        with _fork_lock:
            try:
                return _run(handler, payload, timeout_s, mem_mb, on_tick, kill_after_s, _get_fork_server())
            except RuntimeError:
                global _fork_server
                _fork_server = None  # dead server: start a fresh one next time, run this job spawned
    return _run(handler, payload, timeout_s, mem_mb, on_tick, kill_after_s, None)


def _run(handler, payload, timeout_s, mem_mb, on_tick, kill_after_s, server) -> Outcome:
    with tempfile.TemporaryDirectory(prefix="djs-") as tmp:
        payload_path = os.path.join(tmp, "payload")
        result_path = os.path.join(tmp, "result.json")
        stderr_path = os.path.join(tmp, "stderr")
        with open(payload_path, "wb") as f:
            f.write(payload)
        hang_dump_s = max(timeout_s - _STACK_DUMP_GRACE_S, 0.05)
        args = (handler, payload_path, result_path, stderr_path, hang_dump_s, mem_mb)

        start = time.monotonic()
        peak = 0.0
        forced = None
        last_tick = start
        child = _Forked(server, *args) if server else _Spawned(*args)
        try:
            try:
                proc = psutil.Process(child.pid)
            except psutil.NoSuchProcess:
                proc = None  # already finished
            code = child.wait(0)
            while code is None:
                now = time.monotonic()
                peak = max(peak, _rss_mb(proc))
                if peak > mem_mb:
                    forced = "oom"
                elif now - start > timeout_s:
                    forced = "timeout"
                elif kill_after_s is not None and now - start > kill_after_s:
                    forced = "killed"
                if forced:
                    if forced == "oom" and hasattr(signal, "SIGUSR1"):
                        child.signal(signal.SIGUSR1)  # ask faulthandler for a stack first
                        time.sleep(_STACK_DUMP_GRACE_S)
                    child.signal(signal.SIGKILL if hasattr(signal, "SIGKILL") else signal.SIGTERM)
                    code = child.wait(10)
                    break
                if on_tick and now - last_tick >= 0.5:
                    on_tick()
                    last_tick = now
                code = child.wait(_POLL_S)
        finally:
            child.close()
        duration_ms = int((time.monotonic() - start) * 1000)
        stderr = Path(stderr_path).read_text(errors="replace")
        result = None
        if os.path.exists(result_path):
            with open(result_path) as f:
                result = json.load(f)

    out = Outcome(kind="killed", exit_code=code, duration_ms=duration_ms, peak_rss_mb=round(peak, 1),
                  stderr_tail=stderr[-2000:])
    if forced:
        out.kind = forced
        out.stack = _faulthandler_frames(stderr)
    elif result is not None:
        out.kind = {"ok": "ok", "error": "error", "oom": "oom"}[result["status"]]
        out.result = result.get("result")
        out.error = result.get("error")
        out.stack = result.get("frames", [])
    elif code in _SEGV_CODES:
        out.kind = "segv"
        out.stack = _faulthandler_frames(stderr)
    if out.kind != "ok":
        out.signature = signature_for(out.kind, handler, out.stack)
    if out.kind == "error":
        # Same bug, same exception type: include it so two different errors don't merge.
        out.signature += f"[{(out.error or '').split(':', 1)[0]}]"
    return out
