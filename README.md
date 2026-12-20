# Query-of-Death Defense for a Distributed Job Queue

A distributed job system that notices when an *input* is what keeps crashing its workers, contains it before it takes down the fleet, shrinks it to a minimal reproduction, and hands it to an LLM agent that explains the bug, writes a regression test it has to prove fails, and writes a code fix that is checked on a copy of the code before anyone sees it. The agent runs on free LLM tiers and rotates between providers when one is rate limited.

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
    A <-- rotates on 429 / outage --> P[Groq / Cerebras / Gemini / NVIDIA / OpenRouter / Ollama / Claude]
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
   - **The agent:** an LLM agent then reads the evidence and the handler source, tests hypotheses in the same sandbox, and submits a root cause, a pytest regression test, and the fix as exact edits to the handler code.
   - **Verification:** nothing the agent writes is trusted. Anything that fails a check goes back to it with the output, and it revises.
     - The test is executed and **must fail on the current code with the incident's signature**.
     - The patch is applied to a **scratch copy of the code**. There the same test must **pass**, and the handler's normal sample inputs must give **exactly the same results** as the current code, so the fix can't "work" by deleting behaviour.
     - A fix that passes is shown in the dashboard as a diff marked *fix verified*, ready for review and `git apply`. Nothing is applied to the running system automatically; the release loop checks again once a fix is deployed.

### The agent runs on free models and rotates between them

[triage/llm.py](triage/llm.py) puts any number of providers behind one interface:
- **Free cloud tiers** that speak the OpenAI chat format: Groq, Cerebras, Gemini, NVIDIA NIM, OpenRouter (free `:free` models only; a paid model is refused unless `OPENROUTER_ALLOW_PAID=1`, and a comma-separated list is tried in order).
- **A local Ollama model.**
- **Claude**, through the Anthropic SDK.

The agent stores its conversation in a neutral format, so **any provider can take the next turn, even mid-investigation**. The router decides who that is:
- It starts with whichever provider answered last.
- **429 (rate limited):** that provider cools down for as long as its `Retry-After` header says, and the next one answers.
- **5xx or a timeout:** a short cooldown, then the next provider.
- **Bad key:** that provider is disabled for good.
- **Everyone cooling down:** it waits for the earliest one to come back, up to a limit.

Making providers interchangeable mid-conversation took several provider-specific fixes, all found in live runs:
- **Groq's free tier counts input plus the *requested* reply length against an 8,000 tokens/minute limit, and a single request may not exceed it.** Requests to Groq are therefore trimmed: old tool results and arguments are clipped, while the opening evidence and latest exchange stay whole and every tool call keeps its result. Its reply length is also capped.
- **Gemini 3 requires a thought signature on the first tool call of each step.** Gemini's own signatures are echoed back verbatim. Calls made by another provider get the placeholder Google documents for that case, and the field is never sent to other providers.
- **NVIDIA's Nemotron spent its whole 4,096-token reply on reasoning** in 4 of 4 runs, so its thinking mode is switched off.
- **OpenRouter can keep a stalled request open by sending whitespace**, which resets an ordinary read timeout forever. Every request therefore has an overall deadline.
- **Models can't retype a 1 MB input into a tool call.** For large inputs the agent can re-run the minimized input by reference, or build an input with a short Python snippet (run in an isolated subprocess with a time and size limit). Its regression tests build large inputs in code the same way.

**When every provider is out of quota**, the incident isn't closed. It goes back to *pending* with a retry time (`TRIAGE_DEFER_S`, default 1 hour), and the next attempt reuses the saved minimization. A 429 that reports an exhausted daily quota cools that provider down for an hour instead of being retried every minute. A day of live testing used up both Groq's and Gemini's free daily quotas, which is how this path was found and verified.

Free models are weaker and less predictable than paid ones. That's acceptable here because their output is never trusted: invalid tool arguments, incomplete reports and tests that don't reproduce the crash all go back to the model as errors.

The LLM is deliberately kept out of every decision that runs while workers are crashing. Detection, containment and minimization are deterministic and run in milliseconds to seconds. The agent explains and proposes a verified fix; it never schedules, and it never changes running code.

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

### Live agent run with code fixes (free tiers: Groq, Gemini, NVIDIA, OpenRouter)

Each fix below was applied to a copy of the code, where the agent's test passed and normal sample files gave identical results.

| Incident | Fix the agent wrote | Test | Fix | Provider calls |
|---|---|---|---|---|
| Telemetry (SIGSEGV) | skip blob records whose offset + size falls outside the file | verified | verified | Gemini 6, OpenRouter 4 |
| Pillow image bomb (OOM) | lower `Image.MAX_IMAGE_PIXELS` and turn `DecompressionBombError` into a clean error | verified | verified | NVIDIA 12 |
| Zip bomb (OOM) | stream each member with `zf.open` in 64 KB chunks | verified | verified | NVIDIA 6 |
| Log parser (ReDoS) | atomic group `(?>[a-zA-Z0-9_]+\.?)+` so the regex can't backtrack | verified | verified | Groq 1, NVIDIA 12 |

The ReDoS test was rejected twice before this. The minimizer shrinks a hang until it *just* exceeds the 3 s triage limit, but the agent's tests used a 5 s limit, so the minimized input finished in time and the test passed on buggy code. The verifier was right to reject it. The brief now gives the agent the real sandbox limits and tells it to enlarge a hang trigger.

Before any model ran, the fix checker was tested on hand-written ReDoS patches: it accepted the real fix and rejected a fix that changed normal results, a change that didn't fix the crash, and an edit whose text wasn't in the file.

## Benchmark: attribution vs retry counters

[bench/simulate.py](bench/simulate.py) runs a simulated fleet of 20 hosts with 20,000 jobs per data point. Every attempt is judged by the manager's real `attribution.assess`, and the policies being compared see **identical random draws**, so differences come from the policy, not the dice. The baselines are retry counters at k=3 (Sidekiq's poison-pill rule) and k=5 (a typical `maxReceiveCount`). Re-run with `python bench/simulate.py && python bench/charts.py`.

![Fleet crashes per poison job](docs/bench/fleet_crashes.png)
![Innocent jobs wrongly quarantined](docs/bench/false_quarantines.png)
![Poison jobs caught when they crash only some of the time](docs/bench/flaky_poison.png)

| Scenario | Metric | This system | Counter k=3 | Counter k=5 |
|---|---|---|---|---|
| 3 of 20 hosts kill 30% of jobs | fleet crashes per poison job | **0.98** | 2.76 | 4.59 |
| 3 of 20 hosts kill 30% of jobs | innocent jobs quarantined / 10k | **0** | 2.5 | 0 |
| 10 of 20 hosts kill 30% of jobs | innocent jobs quarantined / 10k | **0** | 33.2 | 1.5 |
| poison crashes 50% of the time | poison caught | **46%** | 14% | 3% |
| poison crashes 90% of the time | poison caught | **89%** | 75% | 60% |
| default fleet (3 hosts at 20%) | attempts per job | **1.035** | 1.045 | 1.054 |
| default fleet | canary runs per 1,000 jobs | 12 | n/a | n/a |
| 10 of 20 hosts kill 30% of jobs | canary runs per 1,000 jobs | 41 | n/a | n/a |

**How to read it:**
- **Blast radius:** each poison job crashes the fleet about once, instead of 3–5 times, because suspects move to the canary.
- **Wrong quarantines stayed at zero across every fleet tested**, including half the fleet flaky, where k=3 quarantines 33 per 10,000 good jobs. Two rules do this:
  - **A crash is judged against how often that host produces the same *kind* of crash.** A host that SIGKILLs jobs doesn't excuse a segfault inside the parser.
  - **Conviction needs a confirmation**, not just high odds: the same stack twice, or two crashes on the canary. Two unrelated host faults can push the odds past 0.9, but they don't crash the same way twice.
- **Intermittent poison** is caught far more often, because a crash on a healthy host is strong evidence even when the next run succeeds. Inputs that crash under half the time still mostly slip through.
- **The costs:**
  - **The canary pool absorbs the uncertainty:** ~12 runs per 1,000 jobs normally, ~41 when half the fleet is flaky. Size it for that.
  - **The simulation's assumptions:** host faults are independent per attempt. Correlated failures, such as a host degrading over time, are handled in the manager by the sliding-window baseline and the burst rule, but this simulation doesn't model them.

**How the benchmark changed the design.** The first version of these results had the attribution system tying k=5 at 1.5 wrong quarantines per 10k, and a live demo where 2 of 4 poison files crashed the fleet twice. Tracing those individual cases led to the two rules above, after which the numbers in the table were re-measured.

## Closing the loop: fix, verify, release

Quarantine is not the end of an incident. In the dashboard, **"Fix deployed? Verify and release"** does this:
1. The triage service runs the incident's regression test against the code **currently deployed** in its container.
2. **If the test now passes**, the fix is live. The manager re-queues every job held for that bug: the original, byte-identical re-uploads, and other files quarantined with the same stack signature.
3. **If it still fails**, the incident is marked *fix not deployed*, with the pytest output.

Released jobs start with a clean slate: attribution only reads attempts made after the release, and the bug's signature stops counting as known poison. If a released job crashes again, the incident re-opens. "Release without verifying" exists for incidents that have no test.

Verified live: requesting a release before the fix gave *fix not deployed*. After deploying a streaming fix for the zip scanner, the same request re-queued the zip bomb and its blocked re-upload, and both completed.

## Throughput: a warm fork server per worker

Every job runs in its own process, so a crash kills only that job. Starting a Python interpreter per job is expensive, though, so on Linux each worker keeps a **fork server**: a single-threaded process that has already imported every handler and `os.fork()`s a child per job. Each job is still its own process, so a segfault kills only that child, but the child starts warm. The fork server restarts automatically when handler code changes.

Measured in the Linux container (`python bench/throughput.py`, 100 jobs):

| Workload | Spawn a new interpreter | Fork from the warm server |
|---|---|---|
| tiny job (5 KB telemetry packet) | 25 jobs/s, p50 38 ms | **192 jobs/s, p50 4.9 ms** |
| typical job (160 KB log file) | 2.0 jobs/s | 2.1 jobs/s |

The fork server removes per-job startup cost. That matters a lot for small jobs and barely for jobs dominated by real work.

## The bugs it catches

The handlers in [handlers/](handlers/) are realistic file processors. Three have deliberately unguarded bugs. The fourth is unmodified library code whose *defaults* are the bug, which is how most real queries of death happen:

| Handler | Bug | How the worker dies |
|---|---|---|
| `logs.parse` | email regex with nested quantifiers | catastrophic backtracking: hangs, killed at the deadline |
| `archive.scan` | `ZipFile.read` of each member into memory | a zip bomb exhausts memory |
| `telemetry.decode` | zero-copy `ctypes` read trusts an offset field | reads unmapped memory: SIGSEGV |
| `images.thumbnail` | **none planted**: the idiomatic `Image.open(f).thumbnail(...)` | Pillow's bomb guard limits pixel *count* and only warns below ~179M pixels, so a valid 642 KB PNG (13000×13000 RGBA) decodes to ~645 MB and the worker runs out of memory. Verified on Pillow 13.0.0. |

## Design decisions and trade-offs

- **Why Bayesian odds instead of a counter?** The question isn't "how many times did it crash" but "how surprising is this crash if the job is innocent". The host baseline answers that, and it adapts automatically as hosts degrade or recover.
- **Host statistics exclude suspected and convicted jobs.** Without this, a poison flood makes the healthy hosts it hits look unreliable, and its next crash gets waved through as host noise. If a suspect is later cleared, its crashes count against the host again.
- **Only traceless crashes can be blamed on a host burst.** A crash that dies at a specific frame in handler code is evidence about the input. Two different poison files crashing one host at once is normal on the canary pool, and they must not clear each other. Fallback signatures with no stack frame (`killed@logs.parse`) never count as a matching signature.
- **Fencing tokens.** Each claim increments `jobs.attempts`. A worker's report must carry that number, so a slow worker reporting after the reaper declared it lost gets a 409 instead of overwriting state.
- **Fail-safe direction.** When the rules are unsure, they retry or send the job to the canary, never quarantine. The attempt limit is a backstop that quarantines anyway, so a stubborn job can't cycle forever.
- **The agent's output is checked, not trusted:**
  - the regression test must fail with the exact signature;
  - its patch may only edit handler modules (not `samples.py`, which defines the normal inputs it is compared against). It is checked in a scratch copy: the test must pass and normal results must be identical. It is shown for review, never applied automatically;
  - source reads are confined to `handlers/` and `common/`;
  - sandbox runs are capped;
  - payload bytes are labelled as data in the system prompt;
  - server-side refusal fallback is enabled.

### Known limitations

- **Thresholds are hand-set, and only checked in simulation.** The prior, `q`, and the 0.1 / 0.9 thresholds were chosen by reasoning, then checked in the benchmark above, not fitted to production data.
- **One canary pool.** Suspects only ever run there. A backlog with no live canary worker is exported as `djs_canary_backlog` / `djs_canary_workers_alive`, logged, and shown as a dashboard warning, but the pool doesn't autoscale.
- **The sandbox isolates crashes, not attackers.** Separate processes with memory and time limits stop a bad input from taking down a worker. They don't stop deliberately malicious code from using the network or filesystem; that would need seccomp, gVisor or nsjail.
- **Every "host" is a container on one machine.** Real host failures (network partitions, kernel OOM-killer, clock skew) weren't tested; chaos is SIGKILL. Kubernetes nodes on a laptop would still be containers on one machine, so this wasn't attempted.
- **Payloads live in Postgres `BYTEA` and travel base64 in JSON.** Fine at demo scale; production would use an object store and pre-signed URLs. Attempt history older than `ATTEMPT_RETENTION_DAYS` (30) is purged hourly, except for incidents.
- **Minimizing a hang costs a full sandbox timeout per probe.** Triage uses a 3 s timeout and a budget of 150 probes / 180 s. When an input doesn't crash every time, each candidate gets up to 3 runs, which is slower but keeps ddmin from following a lucky run.
- **Platform differences.** On Windows, `ctypes` converts access violations into `OSError`, so the segfault case is only a real SIGSEGV on Linux (Docker and CI). The memory cap is `RLIMIT_AS` plus an RSS watchdog on Linux, and the watchdog alone on Windows.
- **The agent loop is tested against a scripted model** (`tests/unit/test_agent.py`, `tests/unit/test_llm.py`), not a live one, in CI. Rotation was verified live: a real Groq 401 disabled that provider and the conversation moved on. With no provider configured the triage service still minimizes and records "agent skipped".
- **Free tiers have daily limits.** Groq's free tier allows ~200K tokens/day and an investigation uses roughly 10–40K, so expect a handful of investigations per day per provider. Add more providers, or a paid key, for more.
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

- **Unit tests** cover the attribution math, ddmin (including intermittent crashes), real sandboxed crashes in both spawn and fork mode (including a genuine SIGSEGV and the Pillow memory blow-up), the provider router, the agent loop against a scripted model, the fix checker on real patches (one good, several bad), and a small run of the benchmark.
- **Integration tests** drive the API as workers would: canary isolation, quarantine, known-signature and identical-payload blocking, host-burst handling, fencing, the reaper, the triage lease, canary starvation, and the full release lifecycle.
- **CI** runs both suites against Postgres and Redis service containers.

## Layout

```text
common/sandbox.py, executor.py   isolated execution, crash classification, stack signatures
common/forkserver.py             warm fork server: one forked child per job (Linux)
handlers/                        the file processors (and their bugs), samples.py generates traffic
manager/main.py                  FastAPI: queueing (Redis Streams + SKIP LOCKED), attempts, reaper, incidents
manager/attribution.py           the poison-vs-host model (pure, unit-tested)
worker/worker.py                 supervisor: claims jobs, runs them in the sandbox, reports outcomes
triage/minimizer.py              ddmin over handler units, then bytes
triage/agent.py                  LLM agent: tools, loop, regression-test and fix verification
triage/llm.py                    provider adapters + router that rotates on rate limits/outages
triage/service.py                claims incidents, minimizes, runs the agent
react-frontend/                  dashboard
demo.py                          end-to-end traffic + verdict
bench/simulate.py, charts.py     fleet simulation vs retry counters, README charts
bench/throughput.py              spawn vs fork-server throughput
```

The queueing layer came first: Redis Streams with consumer groups for low-latency dispatch, Postgres `FOR UPDATE SKIP LOCKED` as the source of truth, a reconcile loop for lost stream messages, heartbeats, and OpenTelemetry/Prometheus/Grafana. The query-of-death defense is built on top of it.
