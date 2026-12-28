# Advisor

The router sees every request and every engine's metrics, so it can spot problems that neither the client nor the
model server can see alone. The advisor checks the **last 24 hours** of requests and the live engine facts, and turns
what it finds into advice. Each piece of advice says what's wrong, shows the evidence, and says how to fix it. For the
longer view, the [usage report](#usage-report) reads the last 1, 7 or 30 days on demand.

Everything is on the **Advisor** page: the advice, and the usage report with its findings. The
**Overview** shows the three most urgent pieces of advice with a link to it, and each affected model has a badge on the
**Models** page. Advice is also available from `GET /admin/insights`, and the report from `GET /admin/reports/usage`.

Model advice is per configured model: requests to a name discovered under a prefix route (`local/qwen` under
`local/*`) count for that route.

The advisor never changes anything by itself. When the router can fix a problem (a model default or override), the
advice has a button for it. The button asks you to confirm, then saves the change through the normal config path, so
it appears in config history and can be undone there.

## Rules

Every rule comes from something seen on a real deployment.

### Answer limits and failures

| Rule | Fires when | Suggested fix | One-click fix |
|---|---|---|---|
| **Runaway answers** (`runaway`) | An answer ran past 16,000 tokens, or a finished answer took over 10 minutes, with no effective cap (no `max_tokens`, or a cap above 16,000). Critical at 3 or more. | Set an output ceiling | `max_output_tokens: 8192` on the model: it lowers big client caps and adds one when missing, so it works for every client |
| **Requests timing out with no answer** (`timeouts`) | A request got no response within `response_header_seconds`. The backend was generating the whole time, usually an uncapped non-streamed runaway, so the GPU time was wasted and the tokens can't be counted. Critical at 2 or more. | Output ceiling + `stream: true` in the client | `max_output_tokens: 8192` |
| **Output ceiling cuts off complete answers** (`ceiling_tight`) | At least 2 answers in 24h stopped at the model's ceiling, **and** the model also finished complete answers of at least 75% of the ceiling (usually from before it was set), so real answers are longer than the ceiling. One cut-off alone, or cut-offs with only short complete answers, are treated as loops the ceiling rightly stopped. | Raise the ceiling to the smallest step (4k, 8k, 12k, 16k, 24k, 32k…) that fits the longest complete answer +15% **and** still finishes before `response_header_seconds` at the model's measured speed (speed × 80% of the timeout). If nothing fits, the advice is to stream instead. | `max_output_tokens: <suggested>` |
| **Answers looping until they hit the ceiling** (`ceiling_loops`) | At least 3 answers stopped at the model's ceiling **and** they outnumber the answers that finished on their own in the top 15% below it by more than 2 to 1. Real answer lengths thin out towards the top; a pile-up at the limit means loops (reasoning or repetition), not answers needing more room. Takes precedence over `ceiling_tight`. | Keep the ceiling (it stops the loops); add a mild repetition penalty; log the key's requests for a day to confirm. With a penalty already set: thinking off or lower temperature. | `repetition_penalty: 1.05` (vLLM) or `repeat_penalty: 1.1` (llama.cpp) as a default, only when every enabled backend of the model runs that engine |
| **Backend goes down after very large prompts** (`big_prompt_outages`) | At least 2 outages in 24h each started within 5 minutes of a prompt of 32,000+ tokens. Outages come from the health checks and from fast-fail records ("is down since …"), so they survive restarts. Critical at 3 or more. | Set a prompt limit 20% under the smallest prompt that preceded an outage (rounded down to 4,096s); give the host fewer slots or a smaller context | `max_prompt_tokens: <suggested>` |
| **Requests rejected by the prompt limit** (`prompt_limit`) | Requests got `context_length_exceeded` from the router's prompt limit | The client should compact or summarize its history when it gets that error | — |
| **Answers cut off at the token limit** (`length`) | At least 10% of a model's answers finished with `finish_reason: "length"` (min. 10 answers), in the router's records or in vLLM's own counters | Raise `max_tokens`, or turn thinking off | — |
| **Repetition** (`repetition`) | The engine stopped answers for repeating themselves | Mild repetition penalty | `repetition_penalty: 1.05` (vLLM) or `repeat_penalty: 1.1` (llama.cpp) as a default, only when every enabled backend of the model runs that engine |
| **Context window filling up** (`context`) | The largest request (prompt + answer) used 75% of the engine's context window (critical at 90%) | Client trims or summarizes history; cap `max_tokens` | — |
| **Client timeouts** (`client_timeout`) | A key disconnected 3 or more times at about the same duration (within 10%), after 30 seconds or more | Raise the client timeout, stream, or cap `max_tokens` | — |
| **Slow answers without streaming** (`slow_nonstream`) | At least 3 non-streamed answers from one key to one model, with a median over 60 seconds | Use `stream: true` | — |
| **Backend rejections** (`backend_errors`) | The backend returned the same 4xx error 2 or more times. Known messages get specific hints: tool calling not enabled (`--enable-auto-tool-choice --tool-call-parser …` / `--jinja`), context exceeded, unknown model name, unsupported parameter | Fix the server flags or the client | — |
| **Outage with nowhere to fail over** (`no_fallback`) | A model's only enabled backend was down in the last 24 hours and the model has no fallbacks | Add a fallback model or a second backend | — (opens Models) |
| **Outages without alerts** (`no_alerts`) | Any backend was down in the last 24 hours and alerts aren't configured | Configure alerts | — (opens Settings) |
| **Slots full / queueing** (`slots`, `queueing`) | A llama.cpp server (`slots`) or vLLM (`queueing`, `num_requests_waiting`) had requests waiting in 20% or more of the last hour's samples | More `--parallel` slots or `--max-num-seqs`, a second backend (with `max_load` on this one, mentioned only when it isn't set), `max_concurrent` to cap what the router sends, or a `max_tokens` cap | — |

### Model servers

| Rule | Fires when | Suggested fix | One-click fix |
|---|---|---|---|
| **Long prompts miss the prefix cache** (`cache_miss`) | At least 5 prompts of 16,000+ tokens in 24h, and the median share served from the prefix cache is under 30%. Uses each request's `cached_tokens` when the engine reports it (at least 5), otherwise the engine's hit rate over the last hour while it was processing prompts. | Keep the start of the prompt identical between turns: timestamps, dates and per-turn status go at the end, never in the system prompt. vLLM without per-request numbers: `--enable-prompt-tokens-details`. llama.cpp with several slots: fewer slots or `--slot-prompt-similarity`. With 2 or more backends and `affinity` off: turn on prefix affinity. | Turn on prefix affinity (with several backends) |
| **Requests preempted / KV cache nearly full** (`preemption`) | vLLM's `num_preemptions_total` rose during the last hour (critical at 10+), or the KV cache was ≥90% full in 20% of the last hour's samples (info). One piece of advice per server. | Lower `--max-num-seqs` or `--max-model-len`, raise `--gpu-memory-utilization`, set `max_concurrent` | — |
| **Generation slower than last week** (`decode_drift`) | The median decode speed of streamed answers in the last 24h is 15%+ below the 7 days before (at least 20 answers each side, 3+ baseline days). If the median prompt grew 1.5× or more, it's explained as longer contexts (info); otherwise a warning to check the host. | Check GPU temperature and clocks, other processes on the GPU, power mode | — |
| **Model server isn't restarted when it stops** (`unsupervised`) | In the last 7 days a backend refused connections for 15+ minutes at a stretch: the host answered but nothing listened, so the server process was gone and nothing restarted it. Critical with 2+ such outages, 6+ hours in total, or when it's down right now. Evidence notes a crash when answers broke off just before. Disabled (drained) backends are skipped. | Run the server under a supervisor: systemd `Restart=always`, or a container restart policy. If it was stopped on purpose, disable the backend. | — |
| **Restarts take a long time** (`cold_start`) | Restarts take a median of 5+ minutes. A restart's length is how long the server answered "loading model" (the time before that, when nothing was running, belongs to `unsupervised`); for servers that refuse connections while loading (vLLM), a refused outage under 2 hours counts whole. The condition also needs and the model has a single backend and no fallback | Add a fallback model on another host; faster storage for the weights | — (opens Models) |
| **Nothing limits how much work a shared model's server gets** (`unbounded`) | At least 20 requests from 2+ keys in 24h, a backend of the model has no `max_concurrent`, and `max_generation_seconds` is off | Set `max_concurrent` to the engine's slots (llama.cpp `--parallel`, vLLM `--max-num-seqs`) and `max_generation_seconds` in Settings | — |
| **Context window far bigger than any request** (`context_oversized`) | The engine's context is 32k+ tokens, there were 50+ requests in 24h, and the largest request (prompt + answer) in **7 days** is under 25% of it. Warning when the host also froze in the last week. | Serve with a smaller context: the ladder step at or above twice the largest request (and at least `max_prompt_tokens` + `max_output_tokens`). For llama.cpp with several slots the suggested `-c` is per slot × slots. | — |

### Answers and clients

| Rule | Fires when | Suggested fix | One-click fix |
|---|---|---|---|
| **Answers come back empty** (`empty_answers`) | At least 3 answers, and 5% of a model's answers, finished with no visible text and no tool call. The advice depends on the most common kind: thinking cut off by the token limit, reasoning followed by nothing, or fewer than 5 tokens (broken chat template / stop token). | Raise the limit or turn thinking off; fix the reasoning parser; use `--jinja` / the model's chat template | — |
| **Thinking dwarfs the answers** (`reasoning_share`) | At least 20 short answers (under 300 tokens of text) where reasoning was a median 80%+ of the generated tokens. Quiet when the model already sets `chat_template_kwargs`, `reasoning_effort` or similar. | Turn thinking off by default; clients can still turn it on | `chat_template_kwargs: {"enable_thinking": false}` as a default, only when every enabled backend runs the same local engine (vLLM or llama.cpp; a cloud API may refuse it) |
| **Tool calls aren't working** (`tool_calls`) | At least 2 of any one: answers with tool-call markup (`<tool_call>`, `[TOOL_CALLS]`…) in the text while tools were offered; `tool_choice` required but the answer was plain text; a tool call followed by the identical request from the same key within a minute | vLLM `--enable-auto-tool-choice --tool-call-parser <parser>`; llama.cpp `--jinja` | — |
| **A client retries without backing off** (`retry_storm`) | After an error, a key sent the identical request 5+ times within a minute (OpenAI SDKs retry twice on their own, so that alone doesn't count), or twice sent 5+ requests within 10 seconds of a 429 | Exponential backoff with jitter, honour `Retry-After`, give up after a few tries | — |
| **Greedy sampling on a model that loops** (`sampling`) | The model has loop advice (`repetition`, `ceiling_loops` or `runaway`) and at least half of its requests (min. 10) set `temperature: 0` | Use the model's recommended sampling in the client | — |

### Router hygiene

| Rule | Fires when | Suggested fix |
|---|---|---|
| **No recent backup** (`no_backup`) | No backup recorded, or the last one is over 7 days old. `gw backup` records each backup in `data/last-backup.json`. | `gw backup`, scheduled weekly |
| **Clocks are off** (`clock`) | A backend's `Date` header differs from the router's clock by 30+ seconds (warning), or the router's clock was changed by a minute or more while it ran (info: NTP fixing a stale boot clock) | NTP everywhere; start services after `time-sync.target` |
| **Disk space is running out** (`disk`) | The disk holding `data_dir` has under 10% or 5 GB free (critical under 3%), or the data directory's growth fills it within 14 days | Free space; turn off request logging or lower `request_log_days`; archive old usage files |
| **Some usage records couldn't be read** (`replay_skipped`) | Rows of a usage file couldn't be read at the last start (cut off by a crash, or damaged), so their usage is in no total or quota: keys near their limit may have more left than they really do | One cut-off line after a crash is expected. More: restore the file from a backup or repair the lines, then restart | — |
| **withheld_text does nothing** (`deprecated_setting`; info) | The config sets `withheld_text`, which is accepted for compatibility and has no effect | Remove it from `config.json` | — |
| **The config file can't be read** (`config_unreadable`) | `config.json` is missing or unreadable while the router runs (it keeps its loaded config, but a restart would fail) | Restore it from a backup, or fix its mount or permissions; it's picked up again within 2 seconds | — |
| **The API key file is missing** (`keys_missing`) | `data/keys.json` disappeared while keys are loaded (they keep working until a restart) | Restore it from a backup, or create/revoke any key in the UI, which writes the current keys back | — |
| **Usage records aren't all reaching disk** (`storage_errors`) | Since the router started, usage records or request logs were dropped, or writes to `data/usage` failed (critical) | Check free space and permissions of the data directory; the router log has the errors | — |
| **One key without limits uses nearly everything** (`key_limits`) | With 2+ keys active in 24h, one used over 90% of the tokens and has no `max_concurrent`, `rpm` or token quota | Set limits on that key |

Rules that suggest a parameter stay quiet once the model already sets one. "Runaway answers" and "timeouts" stop once
the model has a ceiling (or an override cap) that is **safe**: 16,000 or less, or more if the model is fast enough to
finish that many tokens within 80% of `response_header_seconds` (at 47 tok/s and 600s, up to 22,560). So raising a
ceiling on the Advisor's suggestion doesn't bring those warnings back. "Answers cut off at the token limit" ignores
cut-offs caused by the router's own ceiling, which `ceiling_tight` and `ceiling_loops` cover. For models with a
ceiling it also ignores vLLM's own length counter, which can't tell the two apart. A `max_tokens` *default* only silences them for
clients that send no cap, because a default doesn't limit clients that send a big cap themselves.

## What the advisor uses

- **Per model speed:** the median generation rate of its completed answers in the window (tokens ÷ time after the
  first token; non-streamed answers include prompt processing, so it errs slow). It sets how large a ceiling is safe.
- **Per request:** `finish` (the `finish_reason`), `max_tokens` (the output cap actually sent upstream, after the
  model's defaults and overrides), tokens, duration, status and error. See
  [observability.md](observability.md#usage-records).
- **Per request:** `cached_tokens`, `reasoning_tokens`, `no_content`, `tool_text`, `tools`,
  `tool_required`, `greedy` and `req_hash` (a hash of the prompt, to spot identical retries). Rules that depend on these fields need records containing them.
- **Per model, over a week:** a sample of streamed answers' decode speed and prompt size per day, and the largest
  request per day, rebuilt from the usage files at startup.
- **Outage log:** every backend outage of the last 7 days in `data/outages.jsonl` (start, end, how it failed, how
  long it refused connections, how long it showed "loading"). It survives router restarts: an outage still open when
  the router stopped is joined with the one it sees when it starts again.
- **Host:** free disk space where `data_dir` lives, the data directory's size (sampled hourly), the backup marker,
  and whether the clock jumped since start.
- **Per engine:** the context window (`context_len`: llama.cpp `n_ctx` from `/props`, vLLM `max_model_len` from
  `/v1/models`, refreshed every 5 minutes), vLLM finish-reason counters, llama.cpp queue history, and when the backend
  was last down.
- Records older than 24 hours don't count (except for the weekly speed baseline and largest request). After a restart the window is rebuilt from the usage files.
- The window holds at most about 200,000 requests. A router busy enough to fill it sooner covers less than 24 hours: the Advice card's subtitle and request-based advice then name the real span ("in the last 2.5 h" instead of "in 24h"), and `/admin/insights` reports it as `coverage`. Outage advice still covers the full 24 hours.

## Usage report

**Run report** on the Advisor page (or `POST /admin/reports/usage {"days": 30}`, or `llmodelrouter report` on the host)
reads the usage files on disk for the last 1, 7 or 30 days and answers, for that range:

- **Summary:** requests (per day, busiest day, active days), how many succeeded, tokens, keys and end users, and the
  most requests in flight at once.
- **What's failing:** every request that didn't get a whole answer, by why: slots full (`capacity`), backend down,
  cooling down, model disabled, client gave up, the key's own limits, prompt too long, timed out, backend error, bad
  request. Each with its count, share, the model and key with the most, and an example message.
- **Day by day:** requests per day by what happened to them.
- **Keys:** requests, tokens and their shares, success rate, median latency, requests the client gave up on, and the
  key's limits now (a key with none is flagged).
- **Models:** requests, success rate, slots, latency, time to first token as the client saw it and the engine's own,
  and queue time (p50 and p95).
- **Capacity:** for each backend, its slots, requests in flight (peak and p95), how much of the time it was busy, how
  much of that it spent at its slot limit, requests refused while it was down, and when it last answered successfully.
  The in-flight figures are kept for 12 backends (the enabled configured ones first, in URL order); past that, a
  backend still has its own requests, refusals and last success, with "—" for the rest. Servers no
  longer in the config get rows of their own for the first 12, and share an "(other)" row after that.

It runs in the background (one at a time; another run gets **409** `report_running`) and the page shows its progress.
Reading 10,000 requests takes well under a second. The last report of each range is kept in `data/reports/` (mode
0600), so the page opens with it and says how old it is; if that file is damaged or can't be read, the page says so rather than showing no report, and the next run replaces it. Running it is in the admin action log; viewers can read it.

What to keep in mind when reading it:

- A request counts as in flight from its start to its end, waiting for a slot included, measured in 1-second steps for
  a day, 2 for a week and 5 for a month.
- Percentiles are approximate (within about 5%).
- Slots (`max_concurrent`), disabled backends and key limits are as configured **now**: a change made during the range
  isn't reflected in it.
- Slots are counted the way the router enforces them: a server (or `resource_group`) shared by several
  models or aliases counts once, at the strictest `max_concurrent` set for it, and a model with a backend that has no
  limit has no slot count.
- Shadow copies (canary/shadow experiments) aren't counted as requests. Records still in the router's write queue
  when the report runs (the last second or so) aren't in it.

### Findings

The report turns what it sees into findings, shown like advice (and snoozed the same way). Where the router can make the
change, the finding has a button: it asks you to confirm, then saves through the keys API, so it shows in Activity.

| Finding | Fires when | Suggested fix | One-click fix |
|---|---|---|---|
| **A backend has stopped answering** (`report_backend_silent`) | An enabled backend hasn't answered successfully for 24 hours or more while its models were asked for. Critical. | Check the engine; disable the backend if it's gone, so its models fail over at once | — |
| **Not enough slots for the traffic** (`report_capacity`) | At least 20 requests (1% of the model's) were refused because every slot was taken, or a backend spent 10% of its busy time at its slot limit. Critical at 10%. | Add or restore a backend, raise `max_concurrent` if the GPU allows, limit the heaviest keys | — |
| **One key holds most of a busy model** (`report_key_dominates`) | On a model that refused requests for full slots (or sat at its limit), one key with no `max_concurrent` held more than half its slot time | Limit the key to half the model's slots, and give it `priority: "batch"` so interactive work goes first | `max_concurrent` (half the slots; none with a single slot) and `priority: "batch"` on the key |
| **A client keeps calling a model that can't answer** (`report_disabled_model`) | A key had 20 or more requests fail because every backend of the model is disabled (or it isn't in the config) | Point the client at an enabled model, or add a fallback | — |
| **Requests give up waiting before a slot frees** (`report_queue_short`) | Requests were refused for full slots, and the model's median answer takes longer than `queue_seconds` | A longer `queue_seconds`, or the Batch API for clients that can wait | — |
| **A client often gives up before its answer** (`report_client_gone`) | A key disconnected before the answer on more than 5% of its requests (at least 20) | Raise the client's timeout or stream; work done for abandoned requests is wasted | — |
| **No key has a limit** (`report_no_key_limits`) | Two or more keys sent requests, none has `max_concurrent` or a token quota, and requests were refused for full slots | `max_concurrent` (and `priority: "batch"`) for agents, quotas where usage needs a ceiling | — |
| **The engine is slow to start answers** (`report_slow_start`) | The model's p95 time to first token is over 30 s and mostly the engine's own (long prompts), over at least 50 answers | `max_prompt_tokens`, prefix caching, or a separate backend for long-context clients | — |

## Snoozing

**Snooze 7 days** hides a piece of advice (`POST /admin/insights/{id}/dismiss`). The Advice card lists snoozed
advice under "N snoozed", where it can be restored. Snoozes are stored in `data/insights.json`. A
file there that can't be read or parsed is logged and shown in `/admin/status` (`storage.advisor_snoozes_error`)
instead of silently starting empty, and kept as `data/insights-unreadable.json` before the next snooze replaces
it. IDs are stable,
for example `runaway:example-chat`, so a snooze keeps applying while the problem continues.

## Alerts

Add `"advice"` to `alerts.events` (Settings → Alerts → "New advice worth fixing") to be notified about new warnings
and critical advice. Each is sent at most once a day. Advice alerts are **opt-in**: an empty `events` list means
every event *except* `advice`. The router checks every 5 minutes.
