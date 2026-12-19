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
import signal
import subprocess
import sys
import tempfile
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


def _rss_mb(proc: psutil.Process) -> float:
    try:
        return proc.memory_info().rss / (1024 * 1024)
    except (psutil.NoSuchProcess, psutil.AccessDenied):
        return 0.0


def run(handler: str, payload: bytes, timeout_s: float = 10.0, mem_mb: int = 512,
        on_tick=None, kill_after_s: float | None = None) -> Outcome:
    """Run handler(payload) in a child process.

    on_tick is called about every 0.5s while the child runs (heartbeats).
    kill_after_s SIGKILLs the child at that time; chaos testing uses it to
    imitate a flaky host.
    """
    with tempfile.TemporaryDirectory(prefix="djs-") as tmp:
        payload_path = os.path.join(tmp, "payload")
        result_path = os.path.join(tmp, "result.json")
        stderr_path = os.path.join(tmp, "stderr")
        with open(payload_path, "wb") as f:
            f.write(payload)
        env = os.environ.copy()
        env["PYTHONPATH"] = str(ROOT) + os.pathsep + env.get("PYTHONPATH", "")
        hang_dump_s = max(timeout_s - _STACK_DUMP_GRACE_S, 0.05)
        cmd = [sys.executable, "-m", "common.executor", handler, payload_path, result_path, str(hang_dump_s), str(mem_mb)]

        start = time.monotonic()
        peak = 0.0
        forced = None
        last_tick = start
        with open(stderr_path, "wb") as err:
            child = subprocess.Popen(cmd, cwd=str(ROOT), env=env, stdout=subprocess.DEVNULL, stderr=err)
            proc = psutil.Process(child.pid)
            while child.poll() is None:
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
                        child.send_signal(signal.SIGUSR1)  # ask faulthandler for a stack first
                        time.sleep(_STACK_DUMP_GRACE_S)
                    child.kill()
                    child.wait()
                    break
                if on_tick and now - last_tick >= 0.5:
                    on_tick()
                    last_tick = now
                time.sleep(_POLL_S)
        duration_ms = int((time.monotonic() - start) * 1000)
        code = child.returncode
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
