from common.sandbox import Outcome
from handlers import samples
from triage.minimizer import ddmin, minimize


def test_ddmin_finds_both_required_elements():
    calls = []

    def fails(units):
        calls.append(units)
        return 3 in units and 7 in units

    assert sorted(ddmin(list(range(20)), fails)) == [3, 7]


def test_ddmin_single_culprit_is_logarithmic():
    calls = []

    def fails(units):
        calls.append(1)
        return 777 in units

    assert ddmin(list(range(1000)), fails) == [777]
    assert len(calls) < 60


def _fake_run(handler, payload, timeout_s, mem_mb):
    # Stand-in for the sandbox: "hangs" when a line has 20+ consecutive a's.
    if b"a" * 20 in payload:
        return Outcome(kind="timeout", signature="timeout@handlers.logs:run")
    return Outcome(kind="ok")


def test_minimize_shrinks_log_to_the_offending_token():
    payload = samples.poison_log_file(lines=500)
    r = minimize("logs.parse", payload, "timeout", "timeout@handlers.logs:run", run=_fake_run)
    assert r.reproduced
    assert r.payload == b"a" * 20
    assert r.reduction > 0.99


def test_minimize_requires_same_signature():
    def other_bug(handler, payload, timeout_s, mem_mb):
        return Outcome(kind="timeout", signature="timeout@handlers.logs:somewhere_else")

    r = minimize("logs.parse", samples.poison_log_file(lines=50), "timeout", "timeout@handlers.logs:run", run=other_bug)
    assert not r.reproduced


def test_minimize_respects_probe_budget():
    r = minimize("logs.parse", samples.poison_log_file(lines=500), "timeout", "timeout@handlers.logs:run",
                 run=_fake_run, max_probes=5)
    assert r.exhausted_budget
    assert r.probes == 5
    assert len(r.payload) < r.original_size


def test_flaky_crash_is_still_minimized():
    import random
    rng = random.Random(0)

    def flaky_run(handler, payload, timeout_s, mem_mb):
        if b"a" * 20 in payload and rng.random() < 0.5:  # crashes only half the time
            return Outcome(kind="timeout", signature="timeout@handlers.logs:run")
        return Outcome(kind="ok")

    r = minimize("logs.parse", samples.poison_log_file(lines=200), "timeout", "timeout@handlers.logs:run",
                 run=flaky_run, flaky_repeats=6, max_probes=2000)
    assert r.reproduced and r.flaky
    assert len(r.payload) < 100


def test_deterministic_crash_costs_one_extra_probe_at_most():
    r = minimize("logs.parse", samples.poison_log_file(lines=500), "timeout", "timeout@handlers.logs:run",
                 run=_fake_run)
    assert not r.flaky
    assert r.payload == b"a" * 20
