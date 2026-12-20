"""The agent loop against a scripted model (no API key, no network)."""
import base64
import copy

from common.sandbox import Outcome
from triage import agent as agent_mod
from triage.agent import TriageAgent, verify_regression_test
from triage.llm import AllProvidersUnavailable, Reply, ToolCall

SIG = "timeout@handlers.logs:run"
INCIDENT = {
    "job_id": 7,
    "handler": "logs.parse",
    "signature": SIG,
    "reason": "P(poison) = 0.98 after 2 crashes",
    "evidence": [{"note": "timeout on host-a (host background crash rate 1.0%)"}],
    "attempts": [{"attempt": 1, "host": "host-a", "pool": "main", "kind": "timeout", "signature": SIG, "stack": []}],
    "original_size": 158000,
    "minimized_payload_b64": base64.b64encode(b"Z W usaaaaaaaaaaaaaaaaaaaaaaa").decode(),
}
REPORT = {"summary": "ReDoS in EMAIL_RE", "root_cause": "nested quantifier", "trigger": "long token without @",
          "fix": "use a linear pattern", "regression_test": "def test_x(): assert False", "confidence": "high",
          "patch": [{"path": "handlers/logs.py", "old": "a", "new": "b"}]}


def _ok_fix(handler, patch, test):
    return True, "2 passed", "--- a/handlers/logs.py\n+++ b/handlers/logs.py\n"


def call(id_, name, args):
    return ToolCall(id_, name, args, "{}")


def tools(*calls):
    return Reply("tool_use", "", list(calls), "fake")


class FakeLLM:
    def __init__(self, replies):
        self.replies = list(replies)
        self.requests = []
        self.calls = {}
        self.events = []

    def complete(self, system, messages, tools, max_tokens=16000):
        self.requests.append(copy.deepcopy(messages))
        reply = self.replies.pop(0)
        if isinstance(reply, Exception):
            raise reply
        self.calls["fake"] = self.calls.get("fake", 0) + 1
        return reply


def _fake_run(handler, payload, timeout_s, mem_mb):
    return Outcome(kind="timeout", signature=SIG, duration_ms=3000)


def last_results(llm, request_no):
    return llm.requests[request_no][-1]["results"]


def test_agent_runs_sandbox_then_submits_verified_report():
    llm = FakeLLM([
        tools(call("t1", "run_in_sandbox", {"payload_text": "a" * 30, "hypothesis": "hangs"})),
        tools(call("t2", "submit_report", REPORT)),
    ])
    result = TriageAgent(llm, run=_fake_run, verify_fix=_ok_fix, verify=lambda test, sig: (True, "1 failed")).investigate(INCIDENT)
    assert result.test_verified
    assert result.report["summary"] == "ReDoS in EMAIL_RE"
    assert result.regression_test == REPORT["regression_test"]
    assert result.sandbox_runs == 1
    assert result.provider_calls == {"fake": 2}
    first = last_results(llm, 1)[0]
    assert first["id"] == "t1" and SIG in first["content"] and not first["is_error"]
    assert "Source of handlers/logs.py" in llm.requests[0][0]["content"]


def test_unverified_test_is_sent_back_for_revision():
    llm = FakeLLM([tools(call("t1", "submit_report", REPORT)), tools(call("t2", "submit_report", REPORT))])
    verdicts = iter([(False, "test passed"), (True, "1 failed")])
    result = TriageAgent(llm, run=_fake_run, verify_fix=_ok_fix, verify=lambda t, s: next(verdicts)).investigate(INCIDENT)
    assert result.test_verified
    rejected = last_results(llm, 1)[0]
    assert rejected["is_error"] and "rejected" in rejected["content"]


def test_incomplete_report_is_rejected():
    partial = {k: v for k, v in REPORT.items() if k != "fix"}
    llm = FakeLLM([tools(call("t1", "submit_report", partial)), tools(call("t2", "submit_report", REPORT))])
    result = TriageAgent(llm, run=_fake_run, verify_fix=_ok_fix, verify=lambda t, s: (True, "")).investigate(INCIDENT)
    assert "missing fix" in last_results(llm, 1)[0]["content"]
    assert result.report["fix"] == REPORT["fix"]


def test_invalid_json_arguments_are_reported_back():
    llm = FakeLLM([
        tools(ToolCall("t1", "run_in_sandbox", None, "{payload_text: oops")),
        tools(call("t2", "submit_report", REPORT)),
    ])
    TriageAgent(llm, run=_fake_run, verify_fix=_ok_fix, verify=lambda t, s: (True, "")).investigate(INCIDENT)
    bad = last_results(llm, 1)[0]
    assert bad["is_error"] and "not valid JSON" in bad["content"]


def test_sandbox_run_limit_is_enforced(monkeypatch):
    monkeypatch.setattr(agent_mod, "MAX_SANDBOX_RUNS", 1)
    run = {"payload_text": "x", "hypothesis": "h"}
    llm = FakeLLM([
        tools(call("t1", "run_in_sandbox", run), call("t2", "run_in_sandbox", run)),
        tools(call("t3", "submit_report", REPORT)),
    ])
    result = TriageAgent(llm, run=_fake_run, verify_fix=_ok_fix, verify=lambda t, s: (True, "")).investigate(INCIDENT)
    assert result.sandbox_runs == 1
    second = last_results(llm, 1)[1]
    assert second["is_error"] and "limit" in second["content"]


def test_source_reads_are_confined():
    llm = FakeLLM([tools(call("t1", "read_source", {"path": "../.env"})), tools(call("t2", "submit_report", REPORT))])
    TriageAgent(llm, run=_fake_run, verify_fix=_ok_fix, verify=lambda t, s: (True, "")).investigate(INCIDENT)
    assert last_results(llm, 1)[0]["is_error"]


def test_plain_text_reply_gets_nudged_toward_tools():
    llm = FakeLLM([Reply("end", "I think it's the regex.", [], "fake"), tools(call("t1", "submit_report", REPORT))])
    TriageAgent(llm, run=_fake_run, verify_fix=_ok_fix, verify=lambda t, s: (True, "")).investigate(INCIDENT)
    assert "submit_report" in llm.requests[1][-1]["content"]


def test_refusal_ends_without_report():
    llm = FakeLLM([Reply("refusal", "", [], "fake")])
    result = TriageAgent(llm, run=_fake_run, verify_fix=_ok_fix).investigate(INCIDENT)
    assert result.report is None and not result.test_verified


def test_no_provider_available_ends_cleanly():
    llm = FakeLLM([AllProvidersUnavailable("all providers rate limited")])
    result = TriageAgent(llm, run=_fake_run, verify_fix=_ok_fix).investigate(INCIDENT)
    assert result.report is None and result.deferred
    assert any("rate limited" in n for n in result.transcript_notes)


def test_verifier_runs_pytest_for_real():
    failing = (
        "from common import sandbox\n"
        "def test_repro():\n"
        "    out = sandbox.run('telemetry.decode', b'NOPE', timeout_s=5, mem_mb=256)\n"
        "    assert out.kind == 'ok', out.signature\n"
    )
    ok, output = verify_regression_test(failing, "error@handlers.telemetry:run[ValueError]")
    assert ok, output
    ok, output = verify_regression_test("def test_fine():\n    assert True\n", "anything")
    assert not ok and "exit code 0" in output
    ok, output = verify_regression_test(failing, "segv@somewhere:else")
    assert not ok and "does not contain" in output


def test_report_only_counts_this_incidents_provider_activity():
    llm = FakeLLM([tools(call("t1", "submit_report", REPORT))])
    llm.events = ["groq cooling down 600s: from an earlier incident"]
    llm.calls = {"fake": 5}
    result = TriageAgent(llm, run=_fake_run, verify_fix=_ok_fix, verify=lambda t, s: (True, "")).investigate(INCIDENT)
    assert result.provider_calls == {"fake": 1}
    assert not any("earlier incident" in n for n in result.transcript_notes)


def test_brief_fits_a_free_tier_budget():
    from triage import llm as llm_mod
    from triage.agent import SYSTEM, TOOLS, _brief

    incident = {**INCIDENT, "attempts": INCIDENT["attempts"] * 5,
                "minimized_payload_b64": base64.b64encode(bytes(range(256)) * 400).decode()}
    tokens = llm_mod.estimate_tokens(SYSTEM, [{"role": "user", "content": _brief(incident)}], TOOLS)
    assert tokens < 4000, tokens


def test_cut_off_reply_is_recovered():
    llm = FakeLLM([Reply("max_tokens", "Let me think about the regex and", [], "fake"),
                   tools(call("t1", "submit_report", REPORT))])
    result = TriageAgent(llm, run=_fake_run, verify_fix=_ok_fix, verify=lambda t, s: (True, "")).investigate(INCIDENT)
    assert result.test_verified
    assert "cut off" in llm.requests[1][-1]["content"]


def test_verifier_ignores_signatures_in_comments():
    # A real agent did this: wrong handler name, but the signature appeared in a comment,
    # which pytest echoes when the test fails.
    sneaky = (
        "from common import sandbox\n"
        "def test_repro():\n"
        "    out = sandbox.run('handlers.telemetry', b'NOPE', timeout_s=5, mem_mb=256)\n"
        "    # Before the fix this crashes with: segv@handlers.telemetry:_read_blob\n"
        "    assert out.kind == 'ok', out.signature\n"
    )
    ok, output = verify_regression_test(sneaky, "segv@handlers.telemetry:_read_blob")
    assert not ok
    assert "telemetry.decode" in output  # tells the model the valid handler names


def test_fix_is_deployed_runs_the_test_against_current_code():
    from triage.agent import fix_is_deployed

    assert fix_is_deployed("def test_ok():\n    assert True\n")[0]
    deployed, output = fix_is_deployed(
        "from common import sandbox\n"
        "def test_repro():\n"
        "    assert sandbox.run('telemetry.decode', b'NOPE', timeout_s=5, mem_mb=256).kind == 'ok'\n")
    assert not deployed and "1 failed" in output


def test_rejected_patch_is_sent_back_for_revision():
    llm = FakeLLM([tools(call("t1", "submit_report", REPORT)), tools(call("t2", "submit_report", REPORT))])
    fixes = iter([(False, "these checks fail: result changed", "diff"), (True, "2 passed", "the diff")])
    result = TriageAgent(llm, run=_fake_run, verify=lambda t, s: (True, ""),
                         verify_fix=lambda h, p, t: next(fixes)).investigate(INCIDENT)
    rejected = last_results(llm, 1)[0]
    assert rejected["is_error"] and "patch was rejected" in rejected["content"] and "result changed" in rejected["content"]
    assert result.test_verified and result.fix_verified
    assert result.report["patch_diff"] == "the diff" and result.report["fix_verified"]


def test_fix_never_verified_still_keeps_the_verified_test(monkeypatch):
    monkeypatch.setattr(agent_mod, "MAX_REPORT_REVISIONS", 1)
    llm = FakeLLM([tools(call("t1", "submit_report", REPORT)), tools(call("t2", "submit_report", REPORT))])
    result = TriageAgent(llm, run=_fake_run, verify=lambda t, s: (True, ""),
                         verify_fix=lambda h, p, t: (False, "still crashes", "diff")).investigate(INCIDENT)
    assert result.test_verified and not result.fix_verified
    assert not result.report["fix_verified"]
    assert "fix never verified" in result.transcript_notes


def test_report_without_patch_is_rejected():
    no_patch = {k: v for k, v in REPORT.items() if k != "patch"}
    llm = FakeLLM([tools(call("t1", "submit_report", no_patch)), tools(call("t2", "submit_report", REPORT))])
    TriageAgent(llm, run=_fake_run, verify=lambda t, s: (True, ""), verify_fix=_ok_fix).investigate(INCIDENT)
    assert "missing patch" in last_results(llm, 1)[0]["content"]


# The fix verifier for real: a scratch copy of the code, real sandbox runs, no model.
REDOS_TEST = (
    "from common import sandbox\n"
    "def test_repro():\n"
    "    out = sandbox.run('logs.parse', b'Z W us' + b'a' * 40, timeout_s=2, mem_mb=512)\n"
    "    assert out.kind == 'ok', out.signature\n"
)
EMAIL_RE = r'rb"(?P<email>([a-zA-Z0-9_]+\.?)+@[a-zA-Z0-9]+\.[a-z]{2,})"'


def test_verify_fix_accepts_a_real_fix_and_leaves_the_checkout_alone():
    from pathlib import Path

    from triage.agent import ROOT, verify_fix

    before = (ROOT / "handlers/logs.py").read_text(encoding="utf-8")
    linear = r'rb"(?P<email>[a-zA-Z0-9_]+(?:\.[a-zA-Z0-9_]+)*@[a-zA-Z0-9]+\.[a-z]{2,})"'
    ok, output, diff = verify_fix("logs.parse", [{"path": "handlers/logs.py", "old": EMAIL_RE, "new": linear}],
                                  REDOS_TEST, timeout_s=60)
    assert ok, output
    assert diff.startswith("--- a/handlers/logs.py") and "+EMAIL_RE" in diff
    assert Path(ROOT / "handlers/logs.py").read_text(encoding="utf-8") == before


def test_verify_fix_rejects_a_fix_that_changes_normal_results():
    from triage.agent import verify_fix

    ok, output, _ = verify_fix("logs.parse", [{"path": "handlers/logs.py", "old": EMAIL_RE,
                                               "new": r'rb"(?P<email>zz@zz\.zz)"'}], REDOS_TEST, timeout_s=60)
    assert not ok and "result changed" in output


def test_verify_fix_rejects_a_fix_that_does_not_fix_the_crash():
    from triage.agent import verify_fix

    ok, output, _ = verify_fix("logs.parse", [{"path": "handlers/logs.py", "old": "malformed = 0",
                                               "new": "malformed = 0  # no-op"}], REDOS_TEST, timeout_s=60)
    assert not ok and "timeout@handlers.logs:run" in output


def test_patches_are_confined_to_handler_modules(tmp_path):
    import pytest

    from triage.agent import apply_patch

    (tmp_path / "handlers").mkdir()
    (tmp_path / "handlers" / "logs.py").write_text("x = 1\n", encoding="utf-8")
    (tmp_path / "handlers" / "samples.py").write_text("x = 1\n", encoding="utf-8")
    for path in ("common/sandbox.py", "../logs.py", "handlers/samples.py", "handlers/../logs.py"):
        with pytest.raises(ValueError):
            apply_patch(tmp_path, [{"path": path, "old": "x = 1", "new": "x = 2"}])
    with pytest.raises(ValueError, match="exactly once"):
        apply_patch(tmp_path, [{"path": "handlers/logs.py", "old": "y", "new": "z"}])
    assert "+x = 2" in apply_patch(tmp_path, [{"path": "handlers/logs.py", "old": "x = 1", "new": "x = 2"}])


def test_large_inputs_can_be_rerun_or_built_in_code():
    # A 650 KB input can't be typed into a tool call; the model reruns it or writes code that builds it.
    big = b"\x89PNG" + bytes(5000)
    incident = {**INCIDENT, "minimized_payload_b64": base64.b64encode(big).decode()}
    seen = []

    def run(handler, payload, timeout_s, mem_mb):
        seen.append(payload)
        return Outcome(kind="timeout", signature=SIG, duration_ms=3000)

    llm = FakeLLM([
        tools(call("t1", "run_in_sandbox", {"use_minimized_input": True, "hypothesis": "h"}),
              call("t2", "run_in_sandbox", {"payload_python": "PAYLOAD = b'ab' * 3", "hypothesis": "h"}),
              call("t3", "run_in_sandbox", {"payload_python": "PAYLOAD = 'not bytes'", "hypothesis": "h"}),
              call("t4", "run_in_sandbox", {"payload_text": "x", "use_minimized_input": True, "hypothesis": "h"})),
        tools(call("t5", "submit_report", REPORT)),
    ])
    TriageAgent(llm, run=run, verify=lambda t, s: (True, ""), verify_fix=_ok_fix).investigate(incident)
    assert seen == [big, b"ababab"]
    results = last_results(llm, 1)
    assert "too large to retype" in llm.requests[0][0]["content"]
    assert results[2]["is_error"] and "must assign bytes" in results[2]["content"]
    assert results[3]["is_error"] and "exactly one" in results[3]["content"]


def test_payload_python_has_a_time_limit(monkeypatch):
    import pytest

    from triage.agent import build_payload

    monkeypatch.setattr(agent_mod, "_BUILD_TIMEOUT_S", 1)
    with pytest.raises(ValueError, match="did not finish"):
        build_payload("while True: pass")
