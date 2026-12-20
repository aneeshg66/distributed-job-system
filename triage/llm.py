"""Tool-using chat across interchangeable LLM providers, rotating on failure.

The agent keeps its conversation in a neutral format, so any provider can
take the next turn, even mid-investigation:

    {"role": "user", "content": str}
    {"role": "assistant", "content": str, "tool_calls": [ToolCall, ...]}
    {"role": "tool_results", "results": [{"id": str, "content": str, "is_error": bool}]}

Router.complete() tries providers in order, starting from the last one that
worked. A rate limit (429) or outage puts that provider on cooldown (honouring
Retry-After) and the next one answers; a bad key disables it. When every
provider is cooling down the router waits for the earliest one, up to a limit.

Providers are configured from the environment (see from_env): free cloud
tiers that speak the OpenAI chat-completions format (Groq, Cerebras, Gemini,
OpenRouter), a local Ollama model, and Claude via the Anthropic SDK.
"""
import json
import logging
import os
import re
import time
import uuid
from dataclasses import dataclass, field

import requests

log = logging.getLogger("triage.llm")


@dataclass
class ToolCall:
    id: str
    name: str
    arguments: dict | None  # None when the model produced invalid JSON
    raw_arguments: str = "{}"
    # Provider data that must be echoed back verbatim, e.g. Gemini's
    # {"google": {"thought_signature": ...}} in extra_content.
    extra: dict | None = None


@dataclass
class Reply:
    stop: str  # tool_use | end | max_tokens | refusal
    text: str = ""
    tool_calls: list[ToolCall] = field(default_factory=list)
    provider: str = ""


class ProviderError(Exception):
    def __init__(self, message: str, cooldown_s: float = 30.0, permanent: bool = False):
        super().__init__(message)
        self.cooldown_s = cooldown_s
        self.permanent = permanent


class AllProvidersUnavailable(Exception):
    pass


def _new_id() -> str:
    return f"call_{uuid.uuid4().hex[:16]}"


def _parse_arguments(raw) -> tuple[dict | None, str]:
    if isinstance(raw, dict):
        return raw, json.dumps(raw)
    raw = raw or "{}"
    try:
        value = json.loads(raw)
    except json.JSONDecodeError:
        return None, raw
    return (value if isinstance(value, dict) else None), raw


def _retry_after(headers, default: float) -> float:
    try:
        return max(float(headers.get("retry-after")), 1.0)
    except (TypeError, ValueError):
        return default


_THINK_RE = re.compile(r"<think>.*?</think>", re.DOTALL)


# ---------------- OpenAI-compatible (Groq, Cerebras, Gemini, OpenRouter, Ollama) ----------------

# Gemini 3 requires a thought signature on the first tool call of every step in
# the current turn. Calls made by another provider have none; Google documents
# this placeholder for exactly that case.
GEMINI_PLACEHOLDER_SIGNATURE = "skip_thought_signature_validator"


def _openai_tool_call(tc: ToolCall, thought_signatures: bool, first_in_step: bool) -> dict:
    out = {"id": tc.id, "type": "function", "function": {"name": tc.name, "arguments": tc.raw_arguments}}
    if not thought_signatures:
        return out  # other providers may reject Gemini's extra_content
    extra = tc.extra
    if first_in_step and not (extra or {}).get("google", {}).get("thought_signature"):
        extra = {**(extra or {}), "google": {**(extra or {}).get("google", {}),
                                             "thought_signature": GEMINI_PLACEHOLDER_SIGNATURE}}
    if extra:
        out["extra_content"] = extra
    return out


def to_openai_messages(system: str, messages: list[dict], thought_signatures: bool = False) -> list[dict]:
    out = [{"role": "system", "content": system}]
    for m in messages:
        if m["role"] == "user":
            out.append({"role": "user", "content": m["content"]})
        elif m["role"] == "assistant":
            # "" rather than null: some OpenRouter backends reject null content on tool-call turns.
            msg = {"role": "assistant", "content": m.get("content") or ""}
            if m.get("tool_calls"):
                msg["tool_calls"] = [_openai_tool_call(tc, thought_signatures, i == 0)
                                     for i, tc in enumerate(m["tool_calls"])]
            out.append(msg)
        elif m["role"] == "tool_results":
            for r in m["results"]:
                out.append({"role": "tool", "tool_call_id": r["id"], "content": r["content"]})
    return out


def to_openai_tools(tools: list[dict]) -> list[dict]:
    return [{"type": "function", "function": {"name": t["name"], "description": t["description"],
                                              "parameters": t["input_schema"]}} for t in tools]


def parse_openai_reply(data: dict, provider: str) -> Reply:
    choice = data["choices"][0]
    msg = choice.get("message") or {}
    text = _THINK_RE.sub("", msg.get("content") or "").strip()
    calls = []
    for tc in msg.get("tool_calls") or []:
        fn = tc.get("function") or {}
        args, raw = _parse_arguments(fn.get("arguments"))
        calls.append(ToolCall(_new_id(), fn.get("name", ""), args, raw, tc.get("extra_content")))
    if calls:
        stop = "tool_use"
    else:
        stop = {"length": "max_tokens", "content_filter": "refusal"}.get(choice.get("finish_reason"), "end")
    return Reply(stop, text, calls, provider)


def estimate_tokens(system: str, messages: list[dict], tools: list[dict]) -> int:
    """Rough count (~4 characters per token), good enough to stay under a provider's limit."""
    size = len(system) + len(json.dumps(tools))
    for m in messages:
        size += len(m.get("content") or "")
        size += sum(len(tc.raw_arguments) + len(tc.name) for tc in m.get("tool_calls") or [])
        size += sum(len(r["content"]) for r in m.get("results") or [])
    return size // 4


def _clip(text: str, limit: int) -> str:
    return text if len(text) <= limit else text[:limit] + f" ...[{len(text) - limit} chars trimmed]"


def fit_to_budget(system: str, messages: list[dict], tools: list[dict], budget: int) -> list[dict]:
    """Shrink a conversation to about `budget` tokens without breaking its structure.

    Only the middle of the conversation is trimmed: the opening brief (the
    evidence) and the latest exchange stay whole. Tool results, assistant text
    and old tool-call arguments are clipped, oldest first and harder each
    pass; nothing is removed, so every tool call keeps its result and the
    history stays valid for any provider.
    """
    if estimate_tokens(system, messages, tools) <= budget:
        return messages
    out = list(messages)
    for limit in (1200, 400, 120):
        for i in range(1, max(len(out) - 2, 1)):
            m = dict(out[i])
            if m.get("content"):
                m["content"] = _clip(m["content"], limit)
            if m.get("results"):
                m["results"] = [{**r, "content": _clip(r["content"], limit)} for r in m["results"]]
            if m.get("tool_calls"):
                m["tool_calls"] = [
                    tc if len(tc.raw_arguments) <= limit else
                    ToolCall(tc.id, tc.name, {"_trimmed": tc.raw_arguments[:limit]},
                             json.dumps({"_trimmed": tc.raw_arguments[:limit]}), tc.extra)
                    for tc in m["tool_calls"]
                ]
            out[i] = m
        if estimate_tokens(system, out, tools) <= budget:
            break
    return out


def post_with_deadline(url: str, json: dict, headers: dict, timeout: float) -> requests.Response:
    """requests.post with a limit on the whole request, not just on each silent gap.

    requests' timeout only fires after that long without a byte, and OpenRouter
    sends keep-alive whitespace while a busy free model queues, so a plain post
    can hang for many minutes.
    """
    deadline = time.monotonic() + timeout
    res = requests.post(url, json=json, headers=headers, timeout=timeout, stream=True)
    chunks = []
    try:
        # read1 returns whatever has arrived instead of waiting for a full buffer,
        # so the deadline is checked as each keep-alive byte comes in.
        while chunk := res.raw.read1(65536, decode_content=True):
            chunks.append(chunk)
            if time.monotonic() > deadline:
                raise requests.Timeout(f"no complete reply within {timeout:.0f}s")
    finally:
        res.close()
    res._content = b"".join(chunks)
    return res


class OpenAICompatible:
    def __init__(self, name: str, base_url: str, model: str, api_key: str = "", timeout_s: float = 120,
                 headers: dict | None = None, post=post_with_deadline, max_tokens_cap: int | None = None,
                 max_input_tokens: int | None = None, thought_signatures: bool = False,
                 fallback_models: list[str] | None = None, extra_body: dict | None = None):
        self.name, self.model = name, model
        self.extra_body = extra_body or {}
        # OpenRouter tries these in order when the first is busy (its `models` field).
        self.fallback_models = fallback_models or []
        self.url = base_url.rstrip("/") + "/chat/completions"
        self.timeout_s = timeout_s
        self.max_tokens_cap = max_tokens_cap
        self.max_input_tokens = max_input_tokens
        self.thought_signatures = thought_signatures
        self.headers = {"Content-Type": "application/json", **(headers or {})}
        if api_key:
            self.headers["Authorization"] = f"Bearer {api_key}"
        self._post = post

    def complete(self, system: str, messages: list[dict], tools: list[dict], max_tokens: int) -> Reply:
        if self.max_input_tokens:
            messages = fit_to_budget(system, messages, tools, self.max_input_tokens)
        body = {"model": self.model, "messages": to_openai_messages(system, messages, self.thought_signatures),
                "tools": to_openai_tools(tools), "tool_choice": "auto",
                "max_tokens": min(max_tokens, self.max_tokens_cap or max_tokens)}
        if self.fallback_models:
            body["models"] = [self.model, *self.fallback_models]
        body.update(self.extra_body)
        try:
            res = self._post(self.url, json=body, headers=self.headers, timeout=self.timeout_s)
        except requests.RequestException as e:
            raise ProviderError(f"{self.name}: {type(e).__name__}: {e}", cooldown_s=30) from e
        if res.status_code == 429:
            # A per-minute limit clears in seconds; an exhausted daily quota won't, and Gemini
            # sends no Retry-After for it. Back off for an hour instead of retrying each minute.
            daily = "quota" in res.text.lower() or "per day" in res.text.lower()
            raise ProviderError(f"{self.name}: {'daily quota exhausted' if daily else 'rate limited'}",
                                cooldown_s=_retry_after(res.headers, 3600 if daily else 60))
        if res.status_code in (401, 403):
            raise ProviderError(f"{self.name}: HTTP {res.status_code} (bad or missing key)", permanent=True)
        if res.status_code == 402:
            raise ProviderError(f"{self.name}: HTTP 402 (account needs billing or credits)", permanent=True)
        if res.status_code == 413:
            # Bigger than the provider allows in one request (Groq's free tier counts it against
            # tokens per minute). Waiting won't shrink it; let another provider take this turn.
            raise ProviderError(f"{self.name}: HTTP 413 request too large", cooldown_s=60)
        if res.status_code >= 500 or res.status_code == 408:
            raise ProviderError(f"{self.name}: HTTP {res.status_code}", cooldown_s=_retry_after(res.headers, 30))
        if res.status_code == 400 and ("tool_use_failed" in res.text or "validation failed" in res.text):
            # The model produced a malformed tool call and the provider rejected it
            # (Groq validates calls against the schema). Sampling again usually works.
            raise ProviderError(f"{self.name}: model produced an invalid tool call", cooldown_s=3)
        if res.status_code >= 400:
            # Usually this model/endpoint rejecting the request shape or context size:
            # retrying soon won't help, but it may work for a later, shorter conversation.
            raise ProviderError(f"{self.name}: HTTP {res.status_code}: {res.text[:300]}", cooldown_s=600)
        try:
            return parse_openai_reply(res.json(), self.name)
        except (ValueError, KeyError, IndexError) as e:
            raise ProviderError(f"{self.name}: malformed response: {e}", cooldown_s=60) from e


# ---------------- Claude (Anthropic SDK) ----------------

def to_anthropic_messages(messages: list[dict]) -> list[dict]:
    out = []
    for m in messages:
        if m["role"] == "user":
            out.append({"role": "user", "content": m["content"]})
        elif m["role"] == "assistant":
            blocks = [{"type": "text", "text": m["content"]}] if m.get("content") else []
            blocks += [{"type": "tool_use", "id": tc.id, "name": tc.name, "input": tc.arguments or {}}
                       for tc in m.get("tool_calls") or []]
            out.append({"role": "assistant", "content": blocks or [{"type": "text", "text": "(no output)"}]})
        elif m["role"] == "tool_results":
            out.append({"role": "user", "content": [
                {"type": "tool_result", "tool_use_id": r["id"], "content": r["content"], "is_error": r["is_error"]}
                for r in m["results"]
            ]})
    return out


class Claude:
    name = "anthropic"

    def __init__(self, model: str, client=None):
        import anthropic

        self._anthropic = anthropic
        self.model = model
        self.client = client or anthropic.Anthropic(max_retries=1)

    def complete(self, system: str, messages: list[dict], tools: list[dict], max_tokens: int) -> Reply:
        a = self._anthropic
        try:
            # Server-side fallback re-runs a refused request on another Claude model in the same call.
            response = self.client.beta.messages.create(
                model=self.model, max_tokens=max_tokens, system=system, tools=tools,
                messages=to_anthropic_messages(messages), output_config={"effort": "high"},
                betas=["server-side-fallback-2026-07-01"], fallbacks="default",
            )
        except a.RateLimitError as e:
            raise ProviderError(f"anthropic: rate limited", cooldown_s=_retry_after(e.response.headers, 60)) from e
        except (a.AuthenticationError, a.PermissionDeniedError) as e:
            raise ProviderError(f"anthropic: {e}", permanent=True) from e
        except a.BadRequestError as e:
            raise ProviderError(f"anthropic: {e}", cooldown_s=600) from e
        except a.APIStatusError as e:
            raise ProviderError(f"anthropic: HTTP {e.status_code}", cooldown_s=30) from e
        except a.APIConnectionError as e:
            raise ProviderError(f"anthropic: connection error", cooldown_s=30) from e
        except TypeError as e:  # the SDK raises this when no credential source resolves
            raise ProviderError(f"anthropic: {e}", permanent=True) from e
        text = "".join(b.text for b in response.content if b.type == "text")
        calls = [ToolCall(_new_id(), b.name, dict(b.input), json.dumps(b.input))
                 for b in response.content if b.type == "tool_use"]
        stop = "tool_use" if calls else {"refusal": "refusal", "max_tokens": "max_tokens"}.get(response.stop_reason, "end")
        return Reply(stop, text, calls, self.name)


# ---------------- Router ----------------

class Router:
    def __init__(self, providers: list, max_wait_s: float = 300, clock=time.monotonic, sleep=time.sleep):
        if not providers:
            raise ValueError("Router needs at least one provider")
        self.providers = providers
        self.max_wait_s = max_wait_s
        self._clock, self._sleep = clock, sleep
        self._cooldown_until: dict[str, float] = {}
        self._disabled: dict[str, str] = {}
        self._preferred = providers[0].name
        self.calls: dict[str, int] = {}
        self.events: list[str] = []

    @property
    def names(self) -> list[str]:
        return [p.name for p in self.providers]

    def _order(self):
        live = [p for p in self.providers if p.name not in self._disabled]
        return sorted(live, key=lambda p: p.name != self._preferred)  # stable: keeps config order otherwise

    def complete(self, system: str, messages: list[dict], tools: list[dict], max_tokens: int = 16000) -> Reply:
        waited = 0.0
        while True:
            live = self._order()
            if not live:
                raise AllProvidersUnavailable("every provider is disabled: " + "; ".join(self._disabled.values()))
            now = self._clock()
            for p in live:
                if self._cooldown_until.get(p.name, 0) > now:
                    continue
                try:
                    reply = p.complete(system, messages, tools, max_tokens)
                except ProviderError as e:
                    if e.permanent:
                        self._disabled[p.name] = str(e)
                        self.events.append(f"disabled {p.name}: {e}")
                    else:
                        self._cooldown_until[p.name] = self._clock() + e.cooldown_s
                        self.events.append(f"{p.name} cooling down {e.cooldown_s:.0f}s: {e}")
                    log.warning("provider %s failed, rotating: %s", p.name, e)
                    continue
                if p.name != self._preferred:
                    self.events.append(f"switched to {p.name}")
                self._preferred = p.name
                self.calls[p.name] = self.calls.get(p.name, 0) + 1
                return reply
            live = self._order()
            if not live:
                continue
            wait = min(self._cooldown_until.get(p.name, 0) for p in live) - self._clock()
            if waited + max(wait, 0) > self.max_wait_s:
                raise AllProvidersUnavailable("all providers rate limited or down: " + " | ".join(self.events[-len(live):]))
            log.info("all providers cooling down; waiting %.0fs", wait)
            self._sleep(max(wait, 0.5))
            waited += max(wait, 0.5)


# name -> (key env var, base URL, default model, input-token budget, reply-token cap).
# Free tiers change: override with <NAME>_MODEL, <NAME>_MAX_INPUT_TOKENS,
# <NAME>_MAX_TOKENS (0 = no limit) and the order with TRIAGE_PROVIDERS.
# Groq's free tier allows 8,000 tokens per minute and counts input plus the
# requested reply length against it, so one request must fit inside that.
OPENAI_COMPATIBLE = {
    "groq": ("GROQ_API_KEY", "https://api.groq.com/openai/v1", "openai/gpt-oss-120b", 5000, 2500),
    "cerebras": ("CEREBRAS_API_KEY", "https://api.cerebras.ai/v1", "gpt-oss-120b", 6000, 2000),
    "gemini": ("GEMINI_API_KEY", "https://generativelanguage.googleapis.com/v1beta/openai", "gemini-3.6-flash", 0, 0),
    # Free with an NVIDIA account (build.nvidia.com). Picked by a live agent-turn test: valid tool
    # calls in ~30s; kimi-k3.1-pro and glm-5.3-flash timed out, nemotron-3-ultra returned 400.
    # With its default reasoning on, 4 of 4 live agent turns spent the whole 4,096-token reply
    # thinking and never called a tool; with thinking off (_EXTRA_BODY) 4 of 4 called one in ~1s.
    "nvidia": ("NVIDIA_API_KEY", "https://integrate.api.nvidia.com/v1", "nvidia/nemotron-3.5-super-vl-120b-a12b", 0, 4096),
    # Not free any more for new accounts: without prepaid credits every call is a 402, which
    # disables it for the run. Kept for accounts that have credits.
    "mistral": ("MISTRAL_API_KEY", "https://api.mistral.ai/v1", "mistral-medium-latest", 0, 0),
    # Comma-separated: free models share crowded pools, so OpenRouter falls back down the list.
    "openrouter": ("OPENROUTER_API_KEY", "https://openrouter.ai/api/v1",
                   "nvidia/nemotron-3.5-super-vl:free,nvidia/nemotron-3.5-lightning:free,z-ai/glm-5.3:free", 0, 0),
}


def _paid_openrouter_model(models: str, env) -> bool:
    """OpenRouter bills per token unless the model id ends in :free. Refuse the rest unless explicitly allowed."""
    paid = any(not m.strip().endswith(":free") for m in models.split(","))
    return paid and env.get("OPENROUTER_ALLOW_PAID", "0").lower() not in ("1", "true", "yes")


# Provider-specific request fields.
_EXTRA_BODY = {"nvidia": {"chat_template_kwargs": {"enable_thinking": False}}}

DEFAULT_ORDER = "groq,cerebras,gemini,nvidia,openrouter,mistral,anthropic,ollama"


def from_env(env=os.environ) -> Router | None:
    """Build a router from every provider that has credentials, in TRIAGE_PROVIDERS order."""
    providers = []
    for name in [n.strip() for n in env.get("TRIAGE_PROVIDERS", DEFAULT_ORDER).split(",") if n.strip()]:
        model_override = env.get(f"{name.upper()}_MODEL")
        if name in OPENAI_COMPATIBLE:
            key_var, base_url, model, budget, reply_cap = OPENAI_COMPATIBLE[name]
            if name == "openrouter" and env.get(key_var) and _paid_openrouter_model(model_override or model, env):
                log.warning("openrouter skipped: %r is not a :free model (set OPENROUTER_ALLOW_PAID=1 to allow it)",
                            model_override or model)
                continue
            if env.get(key_var):
                budget = int(env.get(f"{name.upper()}_MAX_INPUT_TOKENS", budget))
                reply_cap = int(env.get(f"{name.upper()}_MAX_TOKENS", reply_cap))
                first, *fallbacks = [m.strip() for m in (model_override or model).split(",") if m.strip()]
                providers.append(OpenAICompatible(name, env.get(f"{name.upper()}_BASE_URL", base_url),
                                                  first, env[key_var], fallback_models=fallbacks,
                                                  timeout_s=float(env.get(f"{name.upper()}_TIMEOUT_S", "120")),
                                                  extra_body=_EXTRA_BODY.get(name),
                                                  max_input_tokens=budget or None, max_tokens_cap=reply_cap or None,
                                                  thought_signatures=name == "gemini"))
        elif name == "ollama":
            if env.get("OLLAMA_BASE_URL"):
                # On a laptop CPU a 4B model writes ~4 tokens/s: cap reply length so a turn
                # fails over in minutes instead of generating for an hour.
                providers.append(OpenAICompatible("ollama", env["OLLAMA_BASE_URL"], model_override or "qwen3:4b",
                                                  timeout_s=float(env.get("OLLAMA_TIMEOUT_S", "300")),
                                                  max_tokens_cap=int(env.get("OLLAMA_MAX_TOKENS", "2048"))))
        elif name == "anthropic":
            if env.get("ANTHROPIC_API_KEY"):
                providers.append(Claude(model_override or "claude-opus-5-5"))
        else:
            log.warning("unknown provider %r in TRIAGE_PROVIDERS", name)
    return Router(providers, max_wait_s=float(env.get("TRIAGE_MAX_WAIT_S", "300"))) if providers else None
