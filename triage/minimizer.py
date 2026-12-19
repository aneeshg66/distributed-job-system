"""Shrink a crashing payload to a small input that crashes the same way.

Zeller's ddmin, run over the handler's own units (log lines, zip members,
telemetry records) so every candidate is still a well-formed file; then, for
handlers whose units are free text, a second ddmin pass over the bytes of each
surviving unit. A candidate counts as "still failing" only if the sandbox
reports the same outcome kind *and* the same stack signature, so the minimizer
can't drift onto a different bug.

Every probe is a real execution in the sandbox, so the search has a budget on
probes and on wall-clock time; when it runs out the smallest failing input
found so far is returned.

Intermittent crashes: the original input is run twice first. If it doesn't
crash both times, every candidate gets up to `flaky_repeats` runs and counts
as failing if any of them crashes, so one lucky run can't send ddmin the
wrong way.
"""
import hashlib
import time
from dataclasses import dataclass

from common import sandbox
from handlers import load


@dataclass
class MinimizeResult:
    reproduced: bool
    payload: bytes
    original_size: int
    probes: int
    elapsed_s: float
    exhausted_budget: bool
    signature: str | None = None
    kind: str | None = None
    flaky: bool = False

    @property
    def reduction(self) -> float:
        return 1 - len(self.payload) / self.original_size if self.original_size else 0.0


class _Budget(Exception):
    pass


class _Oracle:
    def __init__(self, handler, kind, signature, timeout_s, mem_mb, max_probes, deadline, run=sandbox.run):
        self.handler, self.kind, self.signature = handler, kind, signature
        self.timeout_s, self.mem_mb = timeout_s, mem_mb
        self.max_probes, self.deadline = max_probes, deadline
        self.probes = 0
        self.repeats = 1
        self._cache: dict[str, bool] = {}
        self._run = run

    def probe(self, payload: bytes) -> bool:
        """One uncached run."""
        if self.probes >= self.max_probes or time.monotonic() > self.deadline:
            raise _Budget
        self.probes += 1
        out = self._run(self.handler, payload, timeout_s=self.timeout_s, mem_mb=self.mem_mb)
        return out.kind == self.kind and out.signature == self.signature

    def __call__(self, payload: bytes) -> bool:
        key = hashlib.sha256(payload).hexdigest()
        if key not in self._cache:
            self._cache[key] = any(self.probe(payload) for _ in range(self.repeats))
        return self._cache[key]


def ddmin(units: list, fails) -> list:
    """Return a 1-minimal sublist of units for which fails(sublist) is True.

    fails(units) must be True on entry. fails may raise to stop early; the
    caller then keeps the last list that was confirmed failing.
    """
    n = 2
    while len(units) >= 2:
        size = len(units) / n
        chunks = [units[int(i * size):int((i + 1) * size)] for i in range(n)]
        for chunk in chunks:
            if chunk and fails(chunk):
                units, n = chunk, 2
                break
        else:
            for i in range(n):
                complement = [u for j, c in enumerate(chunks) if j != i for u in c]
                if complement and fails(complement):
                    units, n = complement, max(n - 1, 2)
                    break
            else:
                if n >= len(units):
                    break
                n = min(n * 2, len(units))
    return units


def minimize(handler: str, payload: bytes, kind: str, signature: str, timeout_s: float = 2.0,
             mem_mb: int = 256, max_probes: int = 150, budget_s: float = 180.0, run=sandbox.run,
             flaky_repeats: int = 3) -> MinimizeResult:
    module = load(handler)
    start = time.monotonic()
    oracle = _Oracle(handler, kind, signature, timeout_s, mem_mb, max_probes, start + budget_s, run)
    best = payload

    def finish(reproduced, exhausted):
        return MinimizeResult(reproduced, best, len(payload), oracle.probes, round(time.monotonic() - start, 2),
                              exhausted, signature, kind, oracle.repeats > 1)

    try:
        hits = [oracle.probe(payload) for _ in range(2)]
        if not all(hits):
            oracle.repeats = flaky_repeats
            if not any(hits) and not any(oracle.probe(payload) for _ in range(flaky_repeats - 1)):
                return finish(False, False)
        units = module.split(payload)

        def fails_units(candidate):
            nonlocal best
            data = module.join(candidate)
            if oracle(data):
                if len(data) < len(best):
                    best = data
                return True
            return False

        units = ddmin(units, fails_units)
        if module.REFINE_UNITS:
            for i in range(len(units)):
                def fails_bytes(chars, i=i):
                    return fails_units(units[:i] + [bytes(chars)] + units[i + 1:])
                units[i] = bytes(ddmin(list(units[i]), fails_bytes))
    except _Budget:
        return finish(True, True)
    return finish(True, False)
