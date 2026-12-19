"""Decide whether a crash was caused by the job or by the machine it ran on.

Retry counters (SQS maxReceiveCount, Sidekiq's "3 crashes in 72h") treat every
crash as equal evidence. That convicts innocent jobs that happened to run on a
dying host, and it lets a real poison job crash the fleet N times before it is
stopped.

This module keeps Bayesian odds that a job is poison, updated once per attempt:

    crash on host h:   LR = q / p_h
    success on host h: LR = (1 - q) / (1 - p_h)

q is P(crash | poison) (< 1 so flaky poison still converges) and p_h is host
h's background crash rate, measured from *other* jobs over a recent window
(Beta-smoothed, so a new host starts near the fleet prior). A crash on a
healthy host is strong evidence; a crash on a host where everything crashes is
almost none. Two more rules:

    * a crash whose stack signature matches an earlier crash of the same job
      multiplies the odds by signature_lr: random infra faults don't keep
      landing in the same function (signatures without a stack frame never
      match, see is_stack_signature);
    * a crash flagged infra_suspected carries no evidence at all: it left no
      stack, and other jobs on the same host died the same traceless way at
      the same moment (the manager decides this; see _host_burst).

The result picks the job's next step: finish, retry on the fleet, re-run on the
isolated canary pool, quarantine, or fail.
"""
from dataclasses import dataclass, field

CRASH_KINDS = frozenset({"timeout", "oom", "segv", "killed", "lost"})


@dataclass(frozen=True)
class Config:
    prior: float = 0.01
    q: float = 0.9
    signature_lr: float = 5.0
    alpha: float = 1.0  # Beta(alpha, beta) prior on a host's crash rate: mean 5%
    beta: float = 19.0
    suspect_p: float = 0.1
    quarantine_p: float = 0.9
    min_crashes: int = 2
    max_attempts: int = 5


@dataclass(frozen=True)
class Attempt:
    host: str
    kind: str
    signature: str | None = None
    infra_suspected: bool = False
    pool: str = "main"


@dataclass(frozen=True)
class HostBaseline:
    """Attempts and crashes on one host in the window, excluding the job being judged."""

    attempts: int = 0
    crashes: int = 0

    def crash_rate(self, cfg: Config) -> float:
        rate = (self.crashes + cfg.alpha) / (self.attempts + cfg.alpha + cfg.beta)
        return min(max(rate, 0.001), 0.95)


@dataclass(frozen=True)
class Evidence:
    attempt: int
    host: str
    kind: str
    likelihood_ratio: float
    note: str


@dataclass
class Verdict:
    action: str  # complete | retry | canary | quarantine | fail
    posterior: float
    reason: str
    crashes: int
    evidence: list[Evidence] = field(default_factory=list)


def is_stack_signature(signature: str | None) -> bool:
    """kind@module:function came from a real stack; kind@handler is a fallback with no frames.

    Only stack signatures are evidence that two crashes are the same bug: every
    external SIGKILL of a logs.parse job reads "killed@logs.parse".
    """
    return bool(signature) and ":" in signature.split("@", 1)[-1]


def _posterior(attempts: list[Attempt], baselines: dict[str, HostBaseline], cfg: Config):
    odds = cfg.prior / (1 - cfg.prior)
    evidence = []
    seen_signatures = set()
    for i, a in enumerate(attempts, start=1):
        p_h = baselines.get(a.host, HostBaseline()).crash_rate(cfg)
        if a.kind == "ok":
            lr, note = (1 - cfg.q) / (1 - p_h), f"succeeded on {a.host}"
        elif a.kind not in CRASH_KINDS:
            lr, note = 1.0, "handler raised an exception: ordinary failure, no poison evidence"
        elif a.infra_suspected:
            lr, note = 1.0, f"{a.host} lost other jobs at the same moment: blamed on the host"
        else:
            lr = cfg.q / p_h
            note = f"{a.kind} on {a.host} (host background crash rate {p_h:.1%})"
            if a.signature in seen_signatures:
                lr *= cfg.signature_lr
                note += f"; same signature as an earlier crash x{cfg.signature_lr:g}"
        if is_stack_signature(a.signature) and a.kind in CRASH_KINDS and not a.infra_suspected:
            seen_signatures.add(a.signature)
        odds *= lr
        evidence.append(Evidence(i, a.host, a.kind, round(lr, 3), note))
    return odds / (1 + odds), evidence


def assess(attempts: list[Attempt], baselines: dict[str, HostBaseline], cfg: Config = Config(),
           known_poison_signatures: frozenset[str] = frozenset()) -> Verdict:
    """Judge a job after its latest attempt (attempts in order, latest last)."""
    if not attempts:
        raise ValueError("assess needs at least one attempt")
    posterior, evidence = _posterior(attempts, baselines, cfg)
    last = attempts[-1]
    crashes = sum(1 for a in attempts if a.kind in CRASH_KINDS)

    def verdict(action, reason):
        return Verdict(action, round(posterior, 4), reason, crashes, evidence)

    if last.kind == "ok":
        return verdict("complete", "succeeded")
    if last.kind not in CRASH_KINDS:
        if len(attempts) >= cfg.max_attempts:
            return verdict("fail", f"raised on {len(attempts)} attempts")
        return verdict("retry", "handler raised; ordinary retry")
    if (is_stack_signature(last.signature) and last.signature in known_poison_signatures
            and not last.infra_suspected):
        return verdict("quarantine", f"crash matches already-quarantined signature {last.signature}")
    if posterior >= cfg.quarantine_p and crashes >= cfg.min_crashes:
        return verdict("quarantine", f"P(poison) = {posterior:.2f} after {crashes} crashes")
    if len(attempts) >= cfg.max_attempts:
        return verdict("quarantine", f"attempt limit {cfg.max_attempts} reached (P(poison) = {posterior:.2f})")
    if posterior >= cfg.suspect_p:
        return verdict("canary", f"P(poison) = {posterior:.2f}: re-run in isolation, off the fleet")
    return verdict("retry", f"P(poison) = {posterior:.2f}: crash looks like the host, retry on the fleet")
