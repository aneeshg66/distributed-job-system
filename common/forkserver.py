"""Fork server: a warm, single-threaded process that forks one child per job.

Starting a Python interpreter and importing the handlers costs tens of
milliseconds per job. This process pays it once, then os.fork()s a child for
each job: the child is still a separate process (a segfault or OOM kills only
it), but it starts with everything already imported.

It is its own process rather than part of the worker because the worker runs
threads (OpenTelemetry exporters), and forking a multi-threaded process is
unsafe. Protocol, one JSON object per line on stdin/stdout:

    -> {"handler", "payload_path", "result_path", "stderr_path", "hang_dump_s", "mem_mb"}
    <- {"pid": int}          as soon as the child is forked
    <- {"exit": int}         when it ends (negative = killed by that signal)

Linux only; common.sandbox falls back to spawning a fresh interpreter elsewhere.
"""
import json
import os
import sys


def _child(req: dict) -> int:
    from common import executor

    # Never let a handler's prints reach the protocol pipe; stderr goes to the job's file
    # so faulthandler's crash stacks land where the sandbox reads them.
    devnull = os.open(os.devnull, os.O_RDWR)
    os.dup2(devnull, 0)
    os.dup2(devnull, 1)
    err = os.open(req["stderr_path"], os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    os.dup2(err, 2)
    return executor.execute(req["handler"], req["payload_path"], req["result_path"],
                            float(req["hang_dump_s"]), int(req["mem_mb"]))


def serve():
    import handlers
    from common import executor  # noqa: F401  (warm import)

    for name in handlers.REGISTRY:
        handlers.load(name)
    out = sys.stdout
    for line in sys.stdin:
        req = json.loads(line)
        pid = os.fork()
        if pid == 0:
            code = 70
            try:
                code = _child(req)
            finally:
                os._exit(code)
        out.write(json.dumps({"pid": pid}) + "\n")
        out.flush()
        _, status = os.waitpid(pid, 0)
        out.write(json.dumps({"exit": os.waitstatus_to_exitcode(status)}) + "\n")
        out.flush()


if __name__ == "__main__":
    serve()
