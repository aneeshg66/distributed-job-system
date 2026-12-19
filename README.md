# Query-of-Death Defense for a Distributed Job Queue

A distributed job system that notices when an *input* is what keeps crashing its workers, contains it before it takes down the fleet, shrinks it to a minimal reproduction, and hands it to an LLM agent that explains the bug and writes a regression test it has to prove fails. The agent runs on free LLM tiers and rotates between providers when one is rate limited.

## The problem

Workers that process files they don't control (uploads, attachments, partner feeds) eventually meet an input that kills them: a decompression bomb, a regex that backtracks forever, a corrupt offset that segfaults a native parser. These crashes usually leave **no exception**, because the process just dies. The queue sees a dead worker, hands the job to the next worker, and that one dies too. Google's SRE book calls this a *query of death*. One bad input can take down a whole fleet.

What exists today is retry counting: SQS `maxReceiveCount`, RabbitMQ delivery limits, Sidekiq Pro's "3 crashes in 72 hours". Counting has two failure modes:

1. **It convicts innocent jobs.** A job that happened to run on a dying host gets dead-lettered.
2. **It lets real poison crash the fleet N times** before stopping it.

And once a job is dead-lettered, a human still has to work out *which part* of a 5 MB file is the problem, with no stack trace.

## What this system does

```mermaid
flowchart LR
    U[upload] --> M[manager]
    M -- Redis stream: main --> F[fleet workers]
    F -- outcome + stack signature --> M
    M -- "suspect (P > 0.1)" --> C[canary pool]
    C -- outcome --> M
    M -- "convicted (P > 0.9)" --> Q[(incidents)]
    Q --> T[triage service]
    T -- ddmin in sandbox --> T
    T -- evidence + minimized input --> A[LLM agent]
    A <-- rotates on 429 / outage --> P[Groq / Cerebras / Gemini / OpenRouter / Ollama / Claude]
    A -- report + verified test --> Q
```

1. **Every job runs in a sandboxed child process.** It has a memory cap and a timeout, and `faulthandler` dumps the Python stack even on SIGSEGV, before a timeout kill, or before an OOM kill. Each attempt is classified (`ok`, `error`, `timeout`, `oom`, `segv`, `killed`, `lost`) and gets a stack signature such as `segv@handlers.telemetry:_read_blob`. See [common/sandbox.py](common/sandbox.py).
2. **The manager decides who's to blame: the job or the host.** It keeps Bayesian odds that each job is poison ([manager/attribution.py](manager/attribution.py)):
   - a crash on host *h* multiplies the odds by `q / p_h`;
   - a success multiplies them by `(1-q)/(1-p_h)`.

   `p_h` is the host's background crash rate, measured from *other* jobs, so a crash on a healthy host is strong evidence and a crash on a host where everything dies is almost none. On top of that, matching stack signatures across attempts multiply the odds by 5. Traceless crashes that coincide with other traceless crashes on the same host are blamed on the host.
3. **Suspects never return to the fleet.** At `P(poison) > 0.1` the job moves to a separate Redis stream that only canary workers read. A crash with the same signature there convicts it; a success clears it.
4. **Convicted jobs can't come back:**
   - a byte-identical re-upload is quarantined at submission;
   - a different file that crashes with an already-convicted stack signature is quarantined on its first crash.
5. **Triage happens off the hot path** ([triage/](triage/)):
   - **Minimization:** the input is shrunk with Zeller's **ddmin**, working over the handler's own units (log lines, zip members, telemetry records) so every candidate stays a well-formed file, then over bytes. A candidate only counts if the sandbox reports the *same kind and signature*.
   - **The agent:** an LLM agent then reads the evidence and the handler source, tests hypotheses in the same sandbox, and submits a root cause, a fix and a pytest regression test.
   - **Verification:** the test is executed and **must fail on the current code with the incident's signature**, otherwise it goes back to the agent with the pytest output.

### The agent runs on free models and rotates between them

[triage/llm.py](triage/llm.py) puts any number of providers behind one interface:
- **Free cloud tiers** that speak the OpenAI chat format: Groq, Cerebras, Gemini, OpenRouter.
- **A local Ollama model.**
- **Claude**, through the Anthropic SDK.

The agent stores its conversation in a neutral format, so **any provider can take the next turn, even mid-investigation**. The router decides who that is:
- It starts with whichever provider answered last.
- **429 (rate limited):** that provider cools down for as long as its `Retry-After` header says, and the next one answers.
- **5xx or a timeout:** a short cooldown, then the next provider.
- **Bad key:** that provider is disabled for good.
- **Everyone cooling down:** it waits for the earliest one to come back, up to a limit.

Making providers interchangeable mid-conversation took two provider-specific fixes, both found in live runs:
- **Groq's free tier counts input plus the *requested* reply length against an 8,000 tokens/minute limit, and a single request may not exceed it.** Requests to Groq are therefore trimmed: old tool results and arguments are clipped, while the opening evidence and latest exchange stay whole and every tool call keeps its result. Its reply length is also capped.
- **Gemini 3 requires a thought signature on the first tool call of each step.** Gemini's own signatures are echoed back verbatim. Calls made by another provider get the placeholder Google documents for that case, and the field is never sent to other providers.

Free models are weaker and less predictable than paid ones. That's acceptable here because their output is never trusted: invalid tool arguments, incomplete reports and tests that don't reproduce the crash all go back to the model as errors.

The LLM is deliberately kept out of every decision that runs while workers are crashing. Detection, containment and minimization are deterministic and run in milliseconds to seconds. The agent explains; it never schedules.

## Results (end-to-end run, `python demo.py --good 120 --copies 2`)

Setup: 5 workers on 4 simulated hosts, one of which (`host-flaky`) SIGKILLs 30% of whatever it runs, plus a canary worker. Traffic: 120 good files mixed with 3 poison files (one per bug), then 2 re-uploads of each poison file.

| | This system (measured) | Retry counter, max 5 (by construction, not measured) |
|---|---|---|
| Poison files quarantined | 9 / 9 | all, after 5 crashes each |
| Innocent files quarantined | **0** (3 needed a retry after flaky-host kills) | any job unlucky enough to hit 5 kills |
| Fleet crashes per poison file | **1.0** | up to 5 |
| Re-uploads that reached a worker | **0** | all |

Minimization, inside Docker:

| Bug | Original | Minimized | Sandbox runs |
|---|---|---|---|
| ReDoS in log parser (hang) | 158,398 B | **28 B** (`Z W usaaaaaaaaaaaaaaaaaaaaaaa`-style line) | 118 |
| Unchecked offset in telemetry decoder (SIGSEGV) | 5,536 B | **21 B** (one record) | 18 |
| Zip bomb in archive scanner (OOM) | 1.05 MB | the bomb member alone (the rest of the archive removed) | 6 |

### Live agent run (free tiers: Groq `gpt-oss-120b` + Gemini `gemini-3.6-flash`)

| Incident | Root cause found | Regression test | Turns | Provider calls |
|---|---|---|---|---|
| Zip bomb (OOM) | `ZipFile.read` loads a whole member into memory; stream it with `ZipFile.open` | verified | 14 | Groq 8, Gemini 6 (switched 5 times) |
| Telemetry (SIGSEGV) | `ctypes.string_at` with an unchecked offset reads unmapped memory | verified | 7 | Groq 5, Gemini 2 |
| Log parser (ReDoS) | nested quantifier `([a-zA-Z0-9_]+\.?)+` backtracks exponentially on long tokens without `@` | verified | 1 | Groq 1 |

"Verified" means the agent's pytest file was executed and failed with an assertion message containing the incident's exact crash signature. An earlier version of the verifier only searched pytest's console output. A model got a false "verified" by writing the signature in a *comment*, which pytest echoes on failure, while its test actually called a non-existent handler. The verifier now reads only the assertion message from pytest's JUnit report, and its rejection lists the valid handler names so the model can correct itself.

## The bugs it catches

The handlers in [handlers/](handlers/) are realistic file processors with deliberately unguarded bugs, standing in for the production code a query of death exploits:

| Handler | Bug | How the worker dies |
|---|---|---|
| `logs.parse` | email regex with nested quantifiers | catastrophic backtracking: hangs, killed at the deadline |
| `archive.scan` | `ZipFile.read` of each member into memory | a zip bomb exhausts memory |
| `telemetry.decode` | zero-copy `ctypes` read trusts an offset field | reads unmapped memory: SIGSEGV |

## Design decisions and trade-offs

- **Why Bayesian odds instead of a counter?** The question isn't "how many times did it crash" but "how surprising is this crash if the job is innocent". The host baseline answers that, and it adapts automatically as hosts degrade or recover.
- **Host statistics exclude suspected and convicted jobs.** Without this, a poison flood makes the healthy hosts it hits look unreliable, and its next crash gets waved through as host noise. If a suspect is later cleared, its crashes count against the host again.
- **Only traceless crashes can be blamed on a host burst.** A crash that dies at a specific frame in handler code is evidence about the input. Two different poison files crashing one host at once is normal on the canary pool, and they must not clear each other. Fallback signatures with no stack frame (`killed@logs.parse`) never count as a matching signature.
- **Fencing tokens.** Each claim increments `jobs.attempts`. A worker's report must carry that number, so a slow worker reporting after the reaper declared it lost gets a 409 instead of overwriting state.
- **Fail-safe direction.** When the rules are unsure, they retry or send the job to the canary, never quarantine. The attempt limit is a backstop that quarantines anyway, so a stubborn job can't cycle forever.
- **The agent's output is checked, not trusted:**
  - the regression test must fail with the exact signature;
  - source reads are confined to `handlers/` and `common/`;
  - sandbox runs are capped;
  - payload bytes are labelled as data in the system prompt;
  - server-side refusal fallback is enabled.

### Known limitations

- **Borderline first crashes on a flaky host.** A poison file whose *first* crash lands on a very flaky host gets weak evidence. In the demo one reached P = 0.104, just over the 0.1 canary threshold. With a flakier host it would be retried on the fleet once more before the canary sees it.
- **One canary pool.** If no canary worker is running, suspects wait. Production would autoscale the pool and alert on its queue depth.
- **Payloads live in Postgres `BYTEA` and travel base64 in JSON.** Fine at demo scale; production would use an object store and pre-signed URLs.
- **Minimizing a hang costs a full sandbox timeout per probe.** Triage uses a 3 s timeout and a budget of 150 probes / 180 s.
- **Platform differences.** On Windows, `ctypes` converts access violations into `OSError`, so the segfault case is only a real SIGSEGV on Linux (Docker and CI). The memory cap is `RLIMIT_AS` plus an RSS watchdog on Linux, and the watchdog alone on Windows.
- **The agent loop is tested against a scripted model** (`tests/unit/test_agent.py`, `tests/unit/test_llm.py`), not a live one, in CI. Rotation was verified live: a real Groq 401 disabled that provider and the conversation moved on. With no provider configured the triage service still minimizes and records "agent skipped".
- **Local models need real hardware.** On a laptop CPU (i7-1195G7, 2 GB GPU) `qwen3:4b` ran at ~4 tokens/s, far too slow for a multi-turn investigation. Replies from Ollama are capped (`OLLAMA_MAX_TOKENS`, default 2048) so it fails over quickly; use a free cloud tier for real runs.

## Running it

```bash
cp .env.example .env            # set passwords; add any free LLM key (e.g. GROQ_API_KEY) for the agent
docker compose up -d --build    # postgres, redis, manager, 5 workers, canary, triage, dashboard
python demo.py                  # mixed traffic, prints PASS/FAIL and the numbers above
```

- Dashboard: http://localhost (quarantined jobs, evidence per attempt, minimized input, agent report)
- API: http://localhost:8000/docs
- Grafana: http://localhost:3000, Prometheus: http://localhost:9090

Useful endpoints: `GET /incidents`, `GET /incidents/{job_id}` (attempts, likelihood ratios, minimized input, report), `GET /stats` (`fleet_crashes_per_poison_job`).

## Tests

```bash
pytest tests/unit                  # no services needed; real child-process crashes
docker compose up -d postgres redis
docker exec djs-postgres psql -U postgres -c "CREATE DATABASE job_system_test"
pytest tests/integration           # manager against real Postgres + Redis
```

- **Unit tests** cover the attribution math, ddmin, real sandboxed crashes (including a genuine SIGSEGV on Linux), and the agent loop against a fake client.
- **Integration tests** drive the API as workers would: canary isolation, quarantine, known-signature and identical-payload blocking, host-burst handling, fencing, the reaper, and the triage lease.
- **CI** runs both suites against Postgres and Redis service containers.

## Layout

```text
common/sandbox.py, executor.py   isolated execution, crash classification, stack signatures
handlers/                        the file processors (and their bugs), samples.py generates traffic
manager/main.py                  FastAPI: queueing (Redis Streams + SKIP LOCKED), attempts, reaper, incidents
manager/attribution.py           the poison-vs-host model (pure, unit-tested)
worker/worker.py                 supervisor: claims jobs, runs them in the sandbox, reports outcomes
triage/minimizer.py              ddmin over handler units, then bytes
triage/agent.py                  LLM agent: tools, loop, regression-test verification
triage/llm.py                    provider adapters + router that rotates on rate limits/outages
triage/service.py                claims incidents, minimizes, runs the agent
react-frontend/                  dashboard
demo.py                          end-to-end traffic + verdict
```

The queueing layer came first: Redis Streams with consumer groups for low-latency dispatch, Postgres `FOR UPDATE SKIP LOCKED` as the source of truth, a reconcile loop for lost stream messages, heartbeats, and OpenTelemetry/Prometheus/Grafana. The query-of-death defense is built on top of it.
