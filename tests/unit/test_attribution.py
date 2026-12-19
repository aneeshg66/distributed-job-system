from manager.attribution import Attempt, Config, HostBaseline, assess

HEALTHY = HostBaseline(attempts=200, crashes=1)  # ~1% background crash rate
FLAKY = HostBaseline(attempts=200, crashes=60)  # ~30%
BASELINES = {"host-a": HEALTHY, "host-b": HEALTHY, "host-bad": FLAKY, "canary-1": HostBaseline()}
SIG = "segv@handlers.telemetry:_read_blob"


def test_success_completes():
    v = assess([Attempt("host-a", "ok")], BASELINES)
    assert v.action == "complete"


def test_one_crash_on_healthy_host_goes_to_canary_not_back_to_fleet():
    v = assess([Attempt("host-a", "segv", SIG)], BASELINES)
    assert v.action == "canary"
    assert 0.1 <= v.posterior < 0.9


def test_matching_crash_on_canary_quarantines():
    v = assess([Attempt("host-a", "segv", SIG), Attempt("canary-1", "segv", SIG, pool="canary")], BASELINES)
    assert v.action == "quarantine"
    assert v.posterior >= 0.9
    assert "same signature" in v.evidence[-1].note


def test_crash_on_flaky_host_is_weak_evidence():
    v = assess([Attempt("host-bad", "killed")], BASELINES)
    assert v.action == "retry"
    assert v.posterior < 0.1


def test_innocent_job_cleared_after_canary_success():
    attempts = [Attempt("host-bad", "killed"), Attempt("host-bad", "killed"), Attempt("canary-1", "ok", pool="canary")]
    v = assess(attempts, BASELINES)
    assert v.action == "complete"
    assert v.posterior < 0.05


def test_host_burst_crash_carries_no_evidence():
    v = assess([Attempt("host-a", "lost", infra_suspected=True)], BASELINES)
    assert v.evidence[0].likelihood_ratio == 1.0
    assert v.action == "retry"


def test_known_signature_quarantines_on_first_crash():
    v = assess([Attempt("host-a", "segv", SIG)], BASELINES, known_poison_signatures=frozenset({SIG}))
    assert v.action == "quarantine"


def test_known_signature_ignored_when_host_burst():
    v = assess([Attempt("host-a", "segv", SIG, infra_suspected=True)], BASELINES,
               known_poison_signatures=frozenset({SIG}))
    assert v.action != "quarantine"


def test_ordinary_exceptions_retry_then_fail_and_never_quarantine():
    cfg = Config(max_attempts=3)
    attempts = [Attempt("host-a", "error", "error@handlers.logs:run[ValueError]")]
    assert assess(attempts, BASELINES, cfg).action == "retry"
    assert assess(attempts * 3, BASELINES, cfg).action == "fail"


def test_attempt_limit_is_a_safety_net():
    cfg = Config(max_attempts=3)
    attempts = [Attempt("host-bad", "killed")] * 3
    v = assess(attempts, BASELINES, cfg)
    assert v.action == "quarantine"
    assert "attempt limit" in v.reason


def test_flaky_poison_still_converges():
    attempts = [
        Attempt("host-a", "timeout", "timeout@handlers.logs:run"),
        Attempt("canary-1", "ok", pool="canary"),
        Attempt("canary-1", "timeout", "timeout@handlers.logs:run", pool="canary"),
        Attempt("canary-1", "timeout", "timeout@handlers.logs:run", pool="canary"),
    ]
    assert assess(attempts, BASELINES, Config(max_attempts=10)).action == "quarantine"


def test_new_host_starts_at_prior_crash_rate():
    assert abs(HostBaseline().crash_rate(Config()) - 0.05) < 1e-9


def test_signatures_without_a_stack_never_count_as_a_match():
    weak = "killed@logs.parse"
    two_kills = [Attempt("host-a", "killed", weak), Attempt("canary-1", "killed", weak, pool="canary")]
    two_segvs = [Attempt("host-a", "segv", SIG), Attempt("canary-1", "segv", SIG, pool="canary")]
    assert assess(two_kills, BASELINES).posterior < assess(two_segvs, BASELINES).posterior
    assert "same signature" not in assess(two_kills, BASELINES).evidence[-1].note


def test_known_weak_signature_does_not_quarantine():
    v = assess([Attempt("host-a", "killed", "killed@logs.parse")], BASELINES,
               known_poison_signatures=frozenset({"killed@logs.parse"}))
    assert v.action == "canary"


def test_stack_crash_on_a_host_that_only_kills_jobs_is_still_strong_evidence():
    # host-killer SIGKILLs 30% of its jobs, but almost never crashes inside handler code.
    killer = {"host-killer": HostBaseline(attempts=200, crashes=60, stack_crashes=1)}
    v = assess([Attempt("host-killer", "segv", SIG)], killer)
    assert v.action == "canary"
    # A traceless kill there is still treated as the host's fault.
    assert assess([Attempt("host-killer", "killed", "killed@telemetry.decode")], killer).action == "retry"


def test_host_that_produces_random_stack_crashes_still_discounts_them():
    noisy = {"host-noisy": HostBaseline(attempts=200, crashes=60, stack_crashes=55)}
    assert assess([Attempt("host-noisy", "segv", SIG)], noisy).action == "retry"


def test_two_unrelated_stacks_are_not_enough_to_convict():
    attempts = [Attempt("host-a", "segv", "segv@lib.native:frame1"),
                Attempt("canary-1", "segv", "segv@lib.native:frame2", pool="canary")]
    v = assess(attempts, BASELINES)
    assert v.posterior >= 0.9 and v.action == "canary"


def test_traceless_poison_is_convicted_by_repeated_canary_crashes():
    attempts = [Attempt("host-a", "killed", "killed@archive.scan"),
                Attempt("canary-1", "killed", "killed@archive.scan", pool="canary"),
                Attempt("canary-1", "killed", "killed@archive.scan", pool="canary")]
    v = assess(attempts, BASELINES)
    assert v.action == "quarantine" and "in isolation" in v.reason
