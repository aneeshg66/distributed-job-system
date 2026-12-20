"""Provider rotation and the neutral <-> provider message formats."""
import json

import pytest
import requests

from triage import llm
from triage.llm import (AllProvidersUnavailable, OpenAICompatible, ProviderError, Reply, Router, ToolCall,
                        from_env, parse_openai_reply, to_anthropic_messages, to_openai_messages)

TOOLS = [{"name": "run_in_sandbox", "description": "run it", "strict": True,
          "input_schema": {"type": "object", "properties": {"hypothesis": {"type": "string"}}}}]
HISTORY = [
    {"role": "user", "content": "investigate"},
    {"role": "assistant", "content": "", "tool_calls": [ToolCall("call_1", "run_in_sandbox", {"hypothesis": "h"},
                                                                 '{"hypothesis": "h"}')]},
    {"role": "tool_results", "results": [{"id": "call_1", "content": "timeout", "is_error": False}]},
]


class FakeProvider:
    def __init__(self, name, outcomes):
        self.name = name
        self.outcomes = list(outcomes)
        self.seen = []

    def complete(self, system, messages, tools, max_tokens):
        self.seen.append(len(messages))
        outcome = self.outcomes.pop(0)
        if isinstance(outcome, Exception):
            raise outcome
        return Reply("end", outcome, [], self.name)


class Clock:
    def __init__(self):
        self.t = 1000.0
        self.slept = []

    def __call__(self):
        return self.t

    def sleep(self, s):
        self.slept.append(s)
        self.t += s


def router(*providers, max_wait_s=300):
    clock = Clock()
    return Router(list(providers), max_wait_s=max_wait_s, clock=clock, sleep=clock.sleep), clock


def test_rate_limit_rotates_to_next_provider_and_sticks_with_it():
    groq = FakeProvider("groq", [ProviderError("429", cooldown_s=60)])
    gemini = FakeProvider("gemini", ["a", "b"])
    r, _ = router(groq, gemini)
    assert r.complete("s", HISTORY, TOOLS).provider == "gemini"
    assert r.complete("s", HISTORY, TOOLS).provider == "gemini"  # groq still cooling down; gemini preferred now
    assert len(groq.seen) == 1
    assert r.calls == {"gemini": 2}
    assert any("groq cooling down" in e for e in r.events)


def test_returns_to_first_provider_after_cooldown_when_current_fails():
    groq = FakeProvider("groq", [ProviderError("429", cooldown_s=60), "back on groq"])
    gemini = FakeProvider("gemini", ["gemini answers", ProviderError("429", cooldown_s=60)])
    r, clock = router(groq, gemini)
    r.complete("s", HISTORY, TOOLS)
    clock.t += 61
    assert r.complete("s", HISTORY, TOOLS).text == "back on groq"


def test_bad_key_disables_provider_for_good():
    groq = FakeProvider("groq", [ProviderError("401", permanent=True)])
    ollama = FakeProvider("ollama", ["x", "y"])
    r, clock = router(groq, ollama)
    r.complete("s", HISTORY, TOOLS)
    clock.t += 10_000
    r.complete("s", HISTORY, TOOLS)
    assert len(groq.seen) == 1


def test_waits_for_earliest_cooldown_when_all_are_limited():
    groq = FakeProvider("groq", [ProviderError("429", cooldown_s=30), "ok"])
    gemini = FakeProvider("gemini", [ProviderError("429", cooldown_s=90)])
    r, clock = router(groq, gemini)
    assert r.complete("s", HISTORY, TOOLS).text == "ok"
    assert clock.slept == [30]


def test_gives_up_after_max_wait():
    groq = FakeProvider("groq", [ProviderError("429", cooldown_s=600)])
    r, _ = router(groq, max_wait_s=60)
    with pytest.raises(AllProvidersUnavailable):
        r.complete("s", HISTORY, TOOLS)


def test_all_disabled_raises():
    r, _ = router(FakeProvider("groq", [ProviderError("401", permanent=True)]))
    with pytest.raises(AllProvidersUnavailable, match="disabled"):
        r.complete("s", HISTORY, TOOLS)


def test_conversation_survives_a_mid_investigation_switch():
    groq = FakeProvider("groq", ["turn 1", ProviderError("429", cooldown_s=60)])
    gemini = FakeProvider("gemini", ["turn 2"])
    r, _ = router(groq, gemini)
    r.complete("s", HISTORY[:1], TOOLS)
    assert r.complete("s", HISTORY, TOOLS).provider == "gemini"
    assert gemini.seen == [3]  # the whole neutral history, including groq's tool call and its result


def test_openai_message_conversion():
    out = to_openai_messages("sys", HISTORY)
    assert out[0] == {"role": "system", "content": "sys"}
    assert out[2]["tool_calls"][0]["function"] == {"name": "run_in_sandbox", "arguments": '{"hypothesis": "h"}'}
    assert out[2]["content"] == ""  # never null: some OpenRouter backends reject it
    assert out[3] == {"role": "tool", "tool_call_id": "call_1", "content": "timeout"}


def test_anthropic_message_conversion():
    out = to_anthropic_messages(HISTORY)
    assert out[1]["content"] == [{"type": "tool_use", "id": "call_1", "name": "run_in_sandbox", "input": {"hypothesis": "h"}}]
    assert out[2]["content"][0]["type"] == "tool_result" and out[2]["content"][0]["tool_use_id"] == "call_1"


def test_parse_openai_reply_with_tool_calls_and_think_tags():
    reply = parse_openai_reply({"choices": [{"finish_reason": "tool_calls", "message": {
        "content": "<think>hmm</think>Let me test.",
        "tool_calls": [{"id": "", "function": {"name": "run_in_sandbox", "arguments": '{"hypothesis": "x"}'}},
                       {"id": "b", "function": {"name": "run_in_sandbox", "arguments": "{not json"}}],
    }}]}, "groq")
    assert reply.stop == "tool_use" and reply.text == "Let me test."
    assert reply.tool_calls[0].arguments == {"hypothesis": "x"} and reply.tool_calls[0].id.startswith("call_")
    assert reply.tool_calls[1].arguments is None


def test_parse_openai_reply_finish_reasons():
    msg = {"content": "done"}
    assert parse_openai_reply({"choices": [{"finish_reason": "stop", "message": msg}]}, "x").stop == "end"
    assert parse_openai_reply({"choices": [{"finish_reason": "length", "message": msg}]}, "x").stop == "max_tokens"


class FakeResponse:
    def __init__(self, status, body=None, headers=None):
        self.status_code, self._body, self.headers = status, body, headers or {}
        self.text = json.dumps(body)

    def json(self):
        return self._body


@pytest.mark.parametrize("status,headers,permanent,cooldown", [
    (429, {"retry-after": "17"}, False, 17),
    (429, {}, False, 60),
    (401, {}, True, None),
    (402, {}, True, None),
    (503, {}, False, 30),
    (400, {}, False, 600),
])
def test_http_errors_map_to_rotation_decisions(status, headers, permanent, cooldown):
    p = OpenAICompatible("groq", "https://x/v1", "m", "key", post=lambda *a, **k: FakeResponse(status, {}, headers))
    with pytest.raises(ProviderError) as e:
        p.complete("s", HISTORY, TOOLS, 100)
    assert e.value.permanent == permanent
    if cooldown is not None:
        assert e.value.cooldown_s == cooldown


def test_connection_errors_are_retryable():
    def boom(*a, **k):
        raise requests.ConnectionError("refused")
    p = OpenAICompatible("ollama", "http://localhost:11434/v1", "qwen3:4b", post=boom)
    with pytest.raises(ProviderError) as e:
        p.complete("s", HISTORY, TOOLS, 100)
    assert not e.value.permanent


def test_request_body_is_openai_shaped_and_drops_strict():
    sent = {}

    def post(url, json, headers, timeout):
        sent.update(url=url, body=json, headers=headers)
        return FakeResponse(200, {"choices": [{"finish_reason": "stop", "message": {"content": "hi"}}]})

    OpenAICompatible("groq", "https://api.groq.com/openai/v1", "openai/gpt-oss-120b", "k", post=post).complete(
        "s", HISTORY, TOOLS, 100)
    assert sent["url"] == "https://api.groq.com/openai/v1/chat/completions"
    assert sent["headers"]["Authorization"] == "Bearer k"
    assert sent["body"]["tools"][0] == {"type": "function", "function": {
        "name": "run_in_sandbox", "description": "run it", "parameters": TOOLS[0]["input_schema"]}}


def test_from_env_uses_only_configured_providers_in_order():
    r = from_env({"GEMINI_API_KEY": "g", "GROQ_API_KEY": "q", "OLLAMA_BASE_URL": "http://h:11434/v1",
                  "GEMINI_MODEL": "gemini-custom"})
    assert r.names == ["groq", "gemini", "ollama"]
    assert r.providers[1].model == "gemini-custom"
    assert from_env({"TRIAGE_PROVIDERS": "ollama,groq", "GROQ_API_KEY": "q",
                     "OLLAMA_BASE_URL": "http://h/v1"}).names == ["ollama", "groq"]
    assert from_env({}) is None


def test_default_order_covers_every_provider():
    names = set(llm.DEFAULT_ORDER.split(","))
    assert names == set(llm.OPENAI_COMPATIBLE) | {"anthropic", "ollama"}


def test_local_model_reply_length_is_capped():
    sent = {}

    def post(url, json, headers, timeout):
        sent.update(body=json, timeout=timeout)
        return FakeResponse(200, {"choices": [{"finish_reason": "stop", "message": {"content": "hi"}}]})

    r = from_env({"OLLAMA_BASE_URL": "http://h:11434/v1"})
    r.providers[0]._post = post
    r.complete("s", HISTORY, TOOLS)
    assert sent["body"]["max_tokens"] == 2048 and sent["timeout"] == 300


def _long_history(turns=8, size=3000):
    msgs = [{"role": "user", "content": "brief " * 200}]
    for i in range(turns):
        tc = ToolCall(f"call_{i}", "run_in_sandbox", {"payload_text": "x" * size}, json.dumps({"payload_text": "x" * size}))
        msgs.append({"role": "assistant", "content": "thinking " * 100, "tool_calls": [tc]})
        msgs.append({"role": "tool_results", "results": [{"id": f"call_{i}", "content": "y" * size, "is_error": False}]})
    return msgs


def test_fit_to_budget_trims_the_middle_and_keeps_structure():
    msgs = _long_history()
    assert llm.estimate_tokens("s", msgs, TOOLS) > 5000
    fitted = llm.fit_to_budget("s", msgs, TOOLS, 5000)
    assert llm.estimate_tokens("s", fitted, TOOLS) <= 5000
    assert fitted[0] == msgs[0] and fitted[-2:] == msgs[-2:]  # brief and latest exchange untouched
    for orig, new in zip(msgs, fitted):
        assert orig["role"] == new["role"]
        assert [tc.id for tc in orig.get("tool_calls", [])] == [tc.id for tc in new.get("tool_calls", [])]
        assert [r["id"] for r in orig.get("results", [])] == [r["id"] for r in new.get("results", [])]
    trimmed = fitted[1]["tool_calls"][0]
    assert json.loads(trimmed.raw_arguments)  # still valid JSON for strict providers
    assert msgs[1]["tool_calls"][0].raw_arguments.startswith('{"payload_text"')  # original not mutated


def test_fit_to_budget_is_a_no_op_when_small():
    assert llm.fit_to_budget("s", HISTORY, TOOLS, 10_000) is HISTORY


def test_provider_budget_shrinks_the_request():
    sent = {}

    def post(url, json, headers, timeout):
        sent["body"] = json
        return FakeResponse(200, {"choices": [{"finish_reason": "stop", "message": {"content": "hi"}}]})

    p = OpenAICompatible("groq", "https://x/v1", "m", "k", post=post, max_input_tokens=5000)
    p.complete("s", _long_history(), TOOLS, 100)
    assert len(json.dumps(sent["body"])) // 4 < 6000


def test_request_too_large_rotates_without_long_cooldown():
    p = OpenAICompatible("groq", "https://x/v1", "m", "k", post=lambda *a, **k: FakeResponse(413, {}))
    with pytest.raises(ProviderError) as e:
        p.complete("s", HISTORY, TOOLS, 100)
    assert not e.value.permanent and e.value.cooldown_s == 60


def test_groq_has_a_default_budget():
    r = from_env({"GROQ_API_KEY": "q", "GEMINI_API_KEY": "g", "GROQ_MAX_INPUT_TOKENS": "4000"})
    assert r.providers[0].max_input_tokens == 4000 and r.providers[1].max_input_tokens is None


def test_gemini_signature_round_trips_and_foreign_calls_get_placeholder():
    reply = parse_openai_reply({"choices": [{"finish_reason": "tool_calls", "message": {"tool_calls": [
        {"id": "x", "type": "function", "extra_content": {"google": {"thought_signature": "SIG"}},
         "function": {"name": "run_in_sandbox", "arguments": "{}"}}]}}]}, "gemini")
    from_groq = ToolCall("call_g", "run_in_sandbox", {}, "{}")
    history = [{"role": "user", "content": "go"},
               {"role": "assistant", "content": "", "tool_calls": reply.tool_calls},
               {"role": "tool_results", "results": [{"id": reply.tool_calls[0].id, "content": "r", "is_error": False}]},
               {"role": "assistant", "content": "", "tool_calls": [from_groq, from_groq]}]
    gemini_view = to_openai_messages("s", history, thought_signatures=True)
    assert gemini_view[2]["tool_calls"][0]["extra_content"]["google"]["thought_signature"] == "SIG"
    calls = gemini_view[4]["tool_calls"]
    assert calls[0]["extra_content"]["google"]["thought_signature"] == llm.GEMINI_PLACEHOLDER_SIGNATURE
    assert "extra_content" not in calls[1]  # only the first call of a step carries one
    groq_view = to_openai_messages("s", history)
    assert all("extra_content" not in tc for m in groq_view for tc in m.get("tool_calls", []))


def test_invalid_tool_call_from_model_is_retried_quickly():
    body = {"error": {"code": "tool_use_failed", "message": "Tool call validation failed"}}
    p = OpenAICompatible("groq", "https://x/v1", "m", "k", post=lambda *a, **k: FakeResponse(400, body))
    with pytest.raises(ProviderError) as e:
        p.complete("s", HISTORY, TOOLS, 100)
    assert e.value.cooldown_s == 3


def test_groq_request_fits_its_per_minute_limit():
    sent = {}

    def post(url, json, headers, timeout):
        sent["body"] = json
        return FakeResponse(200, {"choices": [{"finish_reason": "stop", "message": {"content": "hi"}}]})

    r = from_env({"GROQ_API_KEY": "q"})
    r.providers[0]._post = post
    r.complete("s", _long_history(), TOOLS, 16000)
    body = sent["body"]
    assert body["max_tokens"] == 2500
    assert len(json.dumps(body)) // 4 + body["max_tokens"] < 8000


def test_exhausted_daily_quota_backs_off_for_an_hour():
    body = {"error": {"code": 429, "message": "You exceeded your current quota. Quota exceeded for metric: "
                                              "generate_content_free_tier_requests"}}
    p = OpenAICompatible("gemini", "https://x/v1", "m", "k", post=lambda *a, **k: FakeResponse(429, body))
    with pytest.raises(ProviderError) as e:
        p.complete("s", HISTORY, TOOLS, 100)
    assert e.value.cooldown_s == 3600 and "daily quota" in str(e.value)


def test_openrouter_only_uses_free_models_unless_allowed():
    env = {"TRIAGE_PROVIDERS": "openrouter", "OPENROUTER_API_KEY": "k"}
    assert from_env(env).providers[0].model.endswith(":free")
    assert from_env({**env, "OPENROUTER_MODEL": "z-ai/glm-5.3"}) is None
    assert from_env({**env, "OPENROUTER_MODEL": "nvidia/nemotron-3-ultra-550b-a55b:free"}) is not None
    assert from_env({**env, "OPENROUTER_MODEL": "z-ai/glm-5.3", "OPENROUTER_ALLOW_PAID": "1"}) is not None


def test_openrouter_falls_back_through_free_models_only():
    env = {"TRIAGE_PROVIDERS": "openrouter", "OPENROUTER_API_KEY": "k"}
    p = from_env(env).providers[0]
    assert p.fallback_models and all(m.endswith(":free") for m in [p.model, *p.fallback_models])
    sent = []
    p._post = lambda url, json, headers, timeout: sent.append(json) or type(
        "R", (), {"ok": True, "status_code": 200, "headers": {},
                  "json": lambda self: {"choices": [{"message": {"content": "hi"}, "finish_reason": "stop"}]}})()
    p.complete("sys", [{"role": "user", "content": "x"}], [], 100)
    assert sent[0]["models"] == [p.model, *p.fallback_models]
    assert from_env({**env, "OPENROUTER_MODEL": "a/b:free,c/d"}) is None  # one paid model in the list


def test_post_with_deadline_stops_a_reply_kept_alive_with_whitespace():
    # OpenRouter keeps a queued request open by trickling whitespace; a plain timeout never fires.
    import threading
    import time as time_mod
    from http.server import BaseHTTPRequestHandler, HTTPServer

    import pytest
    import requests as requests_mod

    from triage.llm import post_with_deadline

    class Trickle(BaseHTTPRequestHandler):
        def do_POST(self):
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            try:
                for _ in range(40):
                    self.wfile.write(b" ")
                    self.wfile.flush()
                    time_mod.sleep(0.1)
            except OSError:
                pass

        def log_message(self, *args):
            pass

    server = HTTPServer(("127.0.0.1", 0), Trickle)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    try:
        start = time_mod.monotonic()
        with pytest.raises(requests_mod.Timeout):
            post_with_deadline(f"http://127.0.0.1:{server.server_port}/", json={}, headers={}, timeout=1)
        assert time_mod.monotonic() - start < 2.5
    finally:
        server.shutdown()


def test_nvidia_turns_reasoning_off():
    # With reasoning on, live agent turns spent the whole reply budget thinking and never called a tool.
    p = from_env({"TRIAGE_PROVIDERS": "nvidia", "NVIDIA_API_KEY": "k"}).providers[0]
    sent = []
    p._post = lambda url, json, headers, timeout: sent.append(json) or type(
        "R", (), {"ok": True, "status_code": 200, "headers": {},
                  "json": lambda self: {"choices": [{"message": {"content": "hi"}, "finish_reason": "stop"}]}})()
    p.complete("sys", [{"role": "user", "content": "x"}], [], 100)
    assert sent[0]["chat_template_kwargs"] == {"enable_thinking": False}
