"""Sandbox throughput: how much does isolating every job in its own process cost?

    python bench/throughput.py [jobs]

Runs the same good files through common.sandbox.run in each available mode
and prints jobs/second and per-job latency. "inline" runs the handler in this
process with no isolation, the floor to compare against.
"""
import statistics
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from common import sandbox  # noqa: E402
from handlers import load, samples  # noqa: E402

WORKLOADS = {
    "tiny (telemetry, 5 KB)": ("telemetry.decode", samples.telemetry_file(readings=500)),
    "typical (log file, 160 KB)": ("logs.parse", samples.log_file(lines=2000)),
}


def measure(mode: str, handler: str, payload: bytes, jobs: int) -> dict:
    latencies = []
    start = time.perf_counter()
    for _ in range(jobs):
        t = time.perf_counter()
        if mode == "inline":
            load(handler).run(payload)
        else:
            out = sandbox.run(handler, payload, timeout_s=10, mem_mb=512, mode=mode)
            assert out.kind == "ok", out
        latencies.append((time.perf_counter() - t) * 1000)
    total = time.perf_counter() - start
    return {"jobs_per_s": round(jobs / total, 1), "p50_ms": round(statistics.median(latencies), 1),
            "p95_ms": round(sorted(latencies)[int(len(latencies) * 0.95) - 1], 1)}


def main():
    jobs = int(sys.argv[1]) if len(sys.argv) > 1 else 100
    modes = ["inline", "spawn"] + (["fork"] if sandbox.FORK_AVAILABLE else [])
    for name, (handler, payload) in WORKLOADS.items():
        print(name)
        for mode in modes:
            measure(mode, handler, payload, 3)  # warm up (starts the fork server once)
            print(f"  {mode:7s} {measure(mode, handler, payload, jobs)}", flush=True)


if __name__ == "__main__":
    main()
