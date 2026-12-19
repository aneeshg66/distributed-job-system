"""Mixed traffic against a running stack: mostly good files, a few poison ones.

    docker compose up -d --build
    python demo.py                 # 60 good files + 3 poison (one per bug)
    python demo.py --good 200 --copies 3

The fleet includes host-flaky, which kills 30% of whatever it runs. The demo
then checks the two things that matter:
    * every poison file ended up quarantined, and no innocent file did;
    * how many fleet crashes each poison file caused before it was stopped
      (a plain retry counter would allow MAX_ATTEMPTS).
"""
import argparse
import base64
import os
import random
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import requests

sys.path.insert(0, str(Path(__file__).resolve().parent))
from handlers import samples  # noqa: E402

API = os.getenv("MANAGER_API", "http://localhost:8000")
HEADERS = {"X-API-Key": os.getenv("ADMIN_API_KEY", "")} if os.getenv("ADMIN_API_KEY") else {}


def submit(handler: str, data: bytes) -> int:
    r = requests.post(f"{API}/jobs", json={"handler": handler, "payload_b64": base64.b64encode(data).decode()},
                      headers=HEADERS, timeout=30)
    r.raise_for_status()
    return r.json()["job_id"]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--good", type=int, default=60)
    ap.add_argument("--copies", type=int, default=1, help="extra re-uploads of each poison file")
    ap.add_argument("--timeout", type=int, default=600)
    ap.add_argument("--keep", action="store_true", help="don't clear existing jobs first")
    args = ap.parse_args()

    if not args.keep:
        requests.post(f"{API}/jobs/clear", headers=HEADERS, timeout=10)

    rng = random.Random(42)
    handlers = sorted(samples.GOOD)
    work = [(h, samples.GOOD[h](seed=i), False) for i, h in enumerate(rng.choice(handlers) for _ in range(args.good))]
    poison = {h: samples.POISON[h]() for h in handlers}
    for h, data in poison.items():
        work.insert(rng.randrange(len(work) + 1), (h, data, True))
    print(f"submitting {len(work)} files ({len(poison)} poison) to {API}")
    with ThreadPoolExecutor(8) as pool:
        ids = list(pool.map(lambda w: (submit(w[0], w[1]), w[0], w[2]), work))
    poison_ids = {job_id for job_id, _, is_poison in ids if is_poison}

    # Re-uploads of the same bad files arrive after the first copies are caught.
    start = time.time()
    copies_submitted = False
    while time.time() - start < args.timeout:
        stats = requests.get(f"{API}/stats", headers=HEADERS, timeout=10).json()
        done = stats["completed_jobs"] + stats["quarantined_jobs"] + stats["failed_jobs"]
        print(f"\r{time.time() - start:5.0f}s  completed {stats['completed_jobs']:4d}  quarantined "
              f"{stats['quarantined_jobs']:2d}  pending {stats['pending_jobs']:3d}  running {stats['running_jobs']:2d}",
              end="", flush=True)
        if not copies_submitted and args.copies and stats["quarantined_jobs"] >= len(poison):
            for h, data in poison.items():
                for _ in range(args.copies):
                    poison_ids.add(submit(h, data))
            copies_submitted = True
        elif done >= stats["total_jobs"] and (copies_submitted or not args.copies):
            break
        time.sleep(2)
    print()

    jobs = requests.get(f"{API}/jobs/progress", headers=HEADERS, timeout=10).json()
    by_id = {j["id"]: j for j in jobs}
    caught = sorted(i for i in poison_ids if by_id[i]["status"] == "quarantined")
    wrongly = sorted(j["id"] for j in jobs if j["status"] == "quarantined" and j["id"] not in poison_ids)
    unfinished = sorted(j["id"] for j in jobs if j["status"] in ("pending", "running"))
    stats = requests.get(f"{API}/stats", headers=HEADERS, timeout=10).json()

    print(f"poison files quarantined:   {len(caught)}/{len(poison_ids)}")
    print(f"innocent files quarantined: {len(wrongly)} {wrongly or ''}")
    print(f"good files completed:       {stats['completed_jobs']}")
    print(f"unfinished:                 {len(unfinished)} {unfinished[:10] or ''}")
    print(f"fleet crashes per poison file: {stats['fleet_crashes_per_poison_job']} "
          f"(retry-only would be up to {stats['retry_only_fleet_crashes_per_poison_job']})")
    retried = [j for j in jobs if j["attempts"] > 1 and j["id"] not in poison_ids]
    print(f"innocent files that needed a retry (flaky host): {len(retried)}")
    for inc in requests.get(f"{API}/incidents", headers=HEADERS, timeout=10).json():
        if inc["duplicate_of"]:
            size = f"blocked at submission, copy of job {inc['duplicate_of']}"
        elif inc["minimized_size"]:
            size = f"{inc['original_size']} -> {inc['minimized_size']} bytes"
        else:
            size = "triage in progress"
        print(f"  job {inc['job_id']:4d} {inc['handler']:17s} {inc['triage_status']:9s} {inc['signature'] or '':40s} {size}")
    ok = len(caught) == len(poison_ids) and not wrongly and not unfinished
    print("RESULT:", "PASS" if ok else "FAIL")
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
