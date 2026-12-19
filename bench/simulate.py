"""Fleet simulation: retry counters vs the attribution model, on the same traffic.

Every simulated attempt runs on a host with a background crash rate (most
hosts healthy, some flaky). A poison job crashes with probability q and
leaves a stack signature for its bug; a host fault kills the job with no
stack (sometimes with a random one). Policies:

    counter-k   retry on a random fleet host until success or k crashes
                (SQS maxReceiveCount, RabbitMQ delivery-limit, Sidekiq's 3)
    attribution the manager's real model (manager.attribution.assess), with
                host baselines over a sliding window, suspects re-run on a
                canary host, and convicted signatures blocked on first crash

Both policies see identical random draws per (job, attempt), so differences
come from the policy, not the dice.

    python bench/simulate.py            # writes bench/results.json and docs/bench/*.png
"""
import json
import random
import sys
from collections import deque
from dataclasses import asdict, dataclass, field
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from manager.attribution import Attempt, Config, HostBaseline, assess, is_stack_signature  # noqa: E402

CANARY = "canary-0"


@dataclass(frozen=True)
class Scenario:
    jobs: int = 20_000
    hosts: int = 20
    flaky_hosts: int = 3
    healthy_rate: float = 0.005  # background crash rate of a healthy host
    flaky_rate: float = 0.20
    poison_rate: float = 0.005
    poison_q: float = 1.0  # P(poison crashes | attempt)
    bug_classes: int = 8  # poison jobs share bugs, so signatures repeat
    random_stack_frac: float = 0.2  # host faults that still leave a (random) stack
    window: int = 500  # attempts per host kept for baselines
    seed: int = 7


@dataclass
class Metrics:
    poison: int = 0
    poison_quarantined: int = 0
    innocent: int = 0
    innocent_quarantined: int = 0
    fleet_poison_crashes: int = 0  # fleet attempts a poison input crashed
    attempts: int = 0
    canary_attempts: int = 0
    extra: dict = field(default_factory=dict)

    def summary(self) -> dict:
        per10k = 10_000 / max(self.innocent, 1)
        return {
            "poison_recall": round(self.poison_quarantined / max(self.poison, 1), 4),
            "innocent_quarantined_per_10k": round(self.innocent_quarantined * per10k, 2),
            "fleet_crashes_per_poison_job": round(self.fleet_poison_crashes / max(self.poison, 1), 3),
            "attempts_per_job": round(self.attempts / max(self.poison + self.innocent, 1), 4),
            "canary_attempts_per_1k_jobs": round(self.canary_attempts * 1000 / max(self.poison + self.innocent, 1), 2),
        }


class World:
    """Hosts, jobs and the shared random draws both policies consume."""

    def __init__(self, s: Scenario):
        self.s = s
        rng = random.Random(s.seed)
        self.hosts = [f"host-{i}" for i in range(s.hosts)]
        self.rate = {h: (s.flaky_rate if i < s.flaky_hosts else s.healthy_rate) for i, h in enumerate(self.hosts)}
        self.rate[CANARY] = s.healthy_rate
        self.jobs = [(rng.random() < s.poison_rate, rng.randrange(s.bug_classes)) for _ in range(s.jobs)]
        self._seed = s.seed

    def draw(self, job: int, attempt: int, host: str):
        """Outcome of one attempt, identical for every policy given (job, attempt, host)."""
        r = random.Random(f"{self._seed}:{job}:{attempt}:{host}")
        poison, bug = self.jobs[job]
        if r.random() < self.rate[host]:
            if r.random() < self.s.random_stack_frac:
                return "segv", f"segv@lib.native:frame{r.randrange(500)}", False
            return "killed", "killed@handler", False
        if poison and r.random() < self.s.poison_q:
            return "segv", f"segv@handlers.parser:bug{bug}", True
        return "ok", None, False

    def fleet_host(self, job: int, attempt: int) -> str:
        return self.hosts[random.Random(f"{self._seed}:host:{job}:{attempt}").randrange(len(self.hosts))]


def run_counter(world: World, k: int, max_attempts: int = 20) -> Metrics:
    m = Metrics()
    for j, (poison, _) in enumerate(world.jobs):
        crashes = 0
        for a in range(1, max_attempts + 1):
            kind, _, poison_crash = world.draw(j, a, world.fleet_host(j, a))
            m.attempts += 1
            m.fleet_poison_crashes += poison_crash
            if kind == "ok":
                break
            crashes += 1
            if crashes >= k:
                m.poison_quarantined += poison
                m.innocent_quarantined += not poison
                break
        m.poison += poison
        m.innocent += not poison
    return m


class Baselines:
    """Per-host sliding window of (job, crashed), minus convicted jobs, like _host_baselines."""

    def __init__(self, window: int):
        self.window = window
        self.log: dict[str, deque] = {}
        self.convicted: set[int] = set()

    def add(self, host, job, crashed, stack):
        self.log.setdefault(host, deque(maxlen=self.window)).append((job, crashed, stack))

    def for_hosts(self, hosts, exclude_job) -> dict[str, HostBaseline]:
        out = {}
        for h in hosts:
            entries = [e for e in self.log.get(h, ()) if e[0] != exclude_job and e[0] not in self.convicted]
            out[h] = HostBaseline(len(entries), sum(e[1] for e in entries), sum(e[1] and e[2] for e in entries))
        return out


def run_attribution(world: World, cfg: Config = Config()) -> Metrics:
    m = Metrics()
    base = Baselines(world.s.window)
    known: set[str] = set()
    for j, (poison, _) in enumerate(world.jobs):
        attempts: list[Attempt] = []
        pool = "main"
        while True:
            a = len(attempts) + 1
            host = CANARY if pool == "canary" else world.fleet_host(j, a)
            kind, sig, poison_crash = world.draw(j, a, host)
            m.attempts += 1
            m.canary_attempts += pool == "canary"
            if pool == "main":
                m.fleet_poison_crashes += poison_crash
            attempts.append(Attempt(host, kind, sig, pool=pool))
            verdict = assess(attempts, base.for_hosts({x.host for x in attempts}, j), cfg, frozenset(known))
            for x in attempts[-1:]:
                base.add(x.host, j, x.kind != "ok", is_stack_signature(x.signature))
            if verdict.action in ("retry", "canary"):
                pool = "main" if verdict.action == "retry" else "canary"
                continue
            if verdict.action == "quarantine":
                m.poison_quarantined += poison
                m.innocent_quarantined += not poison
                base.convicted.add(j)
                # Only evidence-based convictions teach a signature; the attempt-limit
                # backstop can convict an unlucky innocent job with a random host-fault stack.
                if is_stack_signature(sig) and verdict.posterior >= cfg.quarantine_p:
                    known.add(sig)
            break
        m.poison += poison
        m.innocent += not poison
    return m


POLICIES = {
    "Retry counter, k=3": lambda w: run_counter(w, 3),
    "Retry counter, k=5": lambda w: run_counter(w, 5),
    "Attribution (this system)": run_attribution,
}


def sweep(param: str, values, **fixed) -> dict:
    rows = []
    for v in values:
        world = World(Scenario(**{**fixed, param: v}))
        row = {"value": v}
        for name, policy in POLICIES.items():
            row[name] = policy(world).summary()
        rows.append(row)
        print(f"  {param}={v}: " + " | ".join(
            f"{n.split(' (')[0]}: FP/10k={r['innocent_quarantined_per_10k']} fleet/poison={r['fleet_crashes_per_poison_job']} "
            f"recall={r['poison_recall']}" for n, r in row.items() if n != "value"), flush=True)
    return {"param": param, "fixed": fixed, "rows": rows}


def main():
    results = {"default_scenario": asdict(Scenario()), "sweeps": {}}
    print("flaky host crash rate (3 of 20 hosts flaky):")
    results["sweeps"]["flaky_rate"] = sweep("flaky_rate", [0.0, 0.1, 0.2, 0.3, 0.4, 0.5])
    print("share of hosts that are flaky (each crashing 30%):")
    results["sweeps"]["flaky_hosts"] = sweep("flaky_hosts", [0, 2, 4, 6, 8, 10], flaky_rate=0.3)
    print("poison determinism, P(crash) per attempt:")
    results["sweeps"]["poison_q"] = sweep("poison_q", [1.0, 0.9, 0.75, 0.5, 0.3], poison_rate=0.02)
    out = ROOT / "bench" / "results.json"
    out.write_text(json.dumps(results, indent=1))
    print(f"wrote {out}")


if __name__ == "__main__":
    main()
