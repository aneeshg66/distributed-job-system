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
          "fix": "use a linear pattern", "regression_test": "def test_x(): assert False", "confidence": "high"}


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
    result = TriageAgent(llm, run=_fake_run, verify=lambda test, sig: (True, "1 failed")).investigate(INCIDENT)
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
    result = TriageAgent(llm, run=_fake_run, verify=lambda t, s: next(verdicts)).investigate(INCIDENT)
    assert result.test_verified
    rejected = last_results(llm, 1)[0]
    assert rejected["is_error"] and "rejected" in rejected["content"]


def test_incomplete_report_is_rejected():
    partial = {k: v for k, v in REPORT.items() if k != "fix"}
    llm = FakeLLM([tools(call("t1", "submit_report", partial)), tools(call("t2", "submit_report", REPORT))])
    result = TriageAgent(llm, run=_fake_run, verify=lambda t, s: (True, "")).investigate(INCIDENT)
    assert "missing fix" in last_results(llm, 1)[0]["content"]
    assert result.report["fix"] == REPORT["fix"]


def test_invalid_json_arguments_are_reported_back():
    llm = FakeLLM([
        tools(ToolCall("t1", "run_in_sandbox", None, "{payload_text: oops")),
        tools(call("t2", "submit_report", REPORT)),
    ])
    TriageAgent(llm, run=_fake_run, verify=lambda t, s: (True, "")).investigate(INCIDENT)
    bad = last_results(llm, 1)[0]
    assert bad["is_error"] and "not valid JSON" in bad["content"]


def test_sandbox_run_limit_is_enforced(monkeypatch):
    monkeypatch.setattr(agent_mod, "MAX_SANDBOX_RUNS", 1)
    run = {"payload_text": "x", "hypothesis": "h"}
    llm = FakeLLM([
        tools(call("t1", "run_in_sandbox", run), call("t2", "run_in_sandbox", run)),
        tools(call("t3", "submit_report", REPORT)),
    ])
    result = TriageAgent(llm, run=_fake_run, verify=lambda t, s: (True, "")).investigate(INCIDENT)
    assert result.sandbox_runs == 1
    second = last_results(llm, 1)[1]
    assert second["is_error"] and "limit" in second["content"]


def test_source_reads_are_confined():
    llm = FakeLLM([tools(call("t1", "read_source", {"path": "../.env"})), tools(call("t2", "submit_report", REPORT))])
    TriageAgent(llm, run=_fake_run, verify=lambda t, s: (True, "")).investigate(INCIDENT)
    assert last_results(llm, 1)[0]["is_error"]


def test_plain_text_reply_gets_nudged_toward_tools():
    llm = FakeLLM([Reply("end", "I think it's the regex.", [], "fake"), tools(call("t1", "submit_report", REPORT))])
    TriageAgent(llm, run=_fake_run, verify=lambda t, s: (True, "")).investigate(INCIDENT)
    assert "submit_report" in llm.requests[1][-1]["content"]


def test_refusal_ends_without_report():
    llm = FakeLLM([Reply("refusal", "", [], "fake")])
    result = TriageAgent(llm, run=_fake_run).investigate(INCIDENT)
    assert result.report is None and not result.test_verified


def test_no_provider_available_ends_cleanly():
    llm = FakeLLM([AllProvidersUnavailable("all providers rate limited")])
    result = TriageAgent(llm, run=_fake_run).investigate(INCIDENT)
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
    result = TriageAgent(llm, run=_fake_run, verify=lambda t, s: (True, "")).investigate(INCIDENT)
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
    result = TriageAgent(llm, run=_fake_run, verify=lambda t, s: (True, "")).investigate(INCIDENT)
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
