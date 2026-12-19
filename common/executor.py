"""Child process that runs one handler on one payload.

Started by common.sandbox; never imported by the worker. Communicates through
files so a crash can't leave a pipe half written:
    argv: handler payload_path result_path hang_dump_s mem_mb
    exit 0 ok, 3 handler raised, 4 MemoryError, anything else = crash.

faulthandler writes the Python stack to stderr on SIGSEGV, before a timeout
kill (dump_traceback_later) and on SIGUSR1 (sent by the memory watchdog), so
even crashes that skip Python's exception machinery leave a stack behind.
"""
import faulthandler
import json
import signal
import sys
import traceback

EXIT_OK, EXIT_ERROR, EXIT_OOM = 0, 3, 4


def _frames(tb) -> list[str]:
    return [f"{f.filename}:{f.lineno}:{f.name}" for f in reversed(traceback.extract_tb(tb))]


def main() -> int:
    handler, payload_path, result_path, hang_dump_s, mem_mb = sys.argv[1:6]
    faulthandler.enable()
    if hasattr(signal, "SIGUSR1"):
        faulthandler.register(signal.SIGUSR1, all_threads=False)
    if float(hang_dump_s) > 0:
        faulthandler.dump_traceback_later(float(hang_dump_s), exit=False)
    try:
        import resource

        limit = int(mem_mb) * 1024 * 1024
        resource.setrlimit(resource.RLIMIT_AS, (limit, limit))
    except (ImportError, ValueError, OSError):
        pass  # Windows: the sandbox's RSS watchdog is the only limit

    from handlers import load

    with open(payload_path, "rb") as f:
        payload = f.read()
    try:
        result = load(handler).run(payload)
        out, code = {"status": "ok", "result": result}, EXIT_OK
    except MemoryError as e:
        out, code = {"status": "oom", "error": repr(e), "frames": _frames(e.__traceback__)}, EXIT_OOM
    except Exception as e:
        out = {"status": "error", "error": f"{type(e).__name__}: {e}"[:500], "frames": _frames(e.__traceback__)}
        code = EXIT_ERROR
    faulthandler.cancel_dump_traceback_later()
    with open(result_path, "w") as f:
        json.dump(out, f, default=str)
    return code


if __name__ == "__main__":
    sys.exit(main())
