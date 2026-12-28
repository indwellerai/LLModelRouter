# Observability

## Usage records

Every proxied request produces one record, appended to `data/usage/usage-YYYY-MM.jsonl` (one JSON object per line,
one file per month):

```json
{"ts":"2026-09-26T23:41:25Z","key_id":"1234abcd","user":"alice","model":"qwen","backend":"http://192.0.2.10:8000/v1",
 "endpoint":"/chat/completions","status":200,"stream":true,"prompt_tokens":812,"completion_tokens":305,"total_tokens":1117,
 "latency_ms":6120,"ttft_ms":412,"applied":"default chat_template_kwargs","served_by":"","cost":0,"body_id":""}
```

| Field | Meaning |
|---|---|
| `id` | The request ID, also returned to the client as `X-Request-Id` and sent to the backend |
| `ts` | Start time (UTC) |
| `key_id`, `user` | Key ID and name at the time of the request |
| `end_user` | The person behind a shared key, when the client says: the `X-User` header, else Open WebUI's `X-OpenWebUI-User-Email`, `-Name` or `-Id` (sent with `ENABLE_FORWARD_USER_INFO_HEADERS=true`), else the body's OpenAI `user` field. Control characters removed, at most 128 bytes. Daily totals are kept per person too (Usage → By person, the `series` of `/admin/usage`), at most 100 people per key per day; later ones that day count as `(other)`. It's for reporting only: limits and quotas stay the key's |
| `model` | The model the client **requested** |
| `served_by` | The fallback model that answered, if it wasn't the requested one |
| `backend` | The backend URL that answered |
| `route` | The prefix route (`local/*`) that served `model` when `model` is a name discovered under it: the Advisor groups the request under that route |
| `requested` | The name the client asked for, when `model` is a prefix route (`local/*`) whose backends haven't listed that name (they pin their model, or discovery hasn't answered yet): usage is counted under the route, so made-up names can't each get an aggregate |
| `endpoint` | The path without `/v1` |
| `status` | Upstream or router HTTP status. 499 means the client gave up before a response. |
| `stream` | Whether the client asked for streaming |
| `prompt_tokens`, `completion_tokens`, `total_tokens` | From the backend's `usage` (OpenAI or Responses-API fields) |
| `finish` | The answer's `finish_reason`: `stop`, `length` (cut off at the token limit), `tool_calls`, … |
| `tokens_unknown` | `true` when the backend generated an answer but the router gave up before usage came back (`upstream timeout`), or the backend reported impossible counts (negative, or a billion or more), which are ignored. The recorded 0 tokens aren't the real cost. |
| `max_tokens` | The output cap sent upstream, after the model's defaults and overrides; missing means none |
| `estimated` | `true` when the backend reported no usage for an answer: a stream that ended before usage arrived (usually the client left; completion tokens = the generated text, reasoning and tool-call bytes ÷ 4, or the number of content events if that's more), or a whole answer without a `usage` block (completion tokens = its text ÷ 4). Prompt tokens are estimated from the request size. Quotas count the estimate. |
| `latency_ms` | Total duration |
| `ttft_ms` | Time to first token: until the first streamed event carrying generated text, reasoning or a tool call reached the client. That includes the time the credential guard held it back (a backend `api_key` is followed across events; text waits until enough has followed it, so a short answer can arrive at once at the end); before, it was the backend's time even while the guard held the text |
| `upstream_ttft_ms` | The same from the backend: when its first output arrived, held or not, timed as it arrives. Both count from the request's arrival. Generation speed (baselines, the advisor) is measured from this. Missing on older records, whose `ttft_ms` was this; a gap between the two is the guard's holding, shown in the dashboard's request timing |
| `attempt_ttft_ms` | The same first output, timed from when the serving attempt was sent: the backend's own latency, without upload, queueing, journaling or earlier failed attempts. `upstream_ttft_ms` and `ttft_ms` count from arrival (as `latency_ms` does, which generation speed is derived from). In the JSON process log with `upstream_ttft_ms` |
| `first_byte_ms` | Time until the first streamed event of any kind reached the client (the old `ttft_ms`) |
| `applied` | Model defaults or overrides that changed the request |
| `attempts` | Upstream calls made, failover included (missing = 0 or 1) |
| `attempt_errors` | Why earlier attempts failed (up to 3), when the request failed over |
| `fail` | What kind of failure `error` is: `client_gone`, `stalled`, `header_timeout`, `timeout`, `router`, `transport`, `upstream`, `protocol`, `prompt_limit`, or `partial` (relayed, but fewer choices than `n` asked for, or none at all; the only class without an `error`). A partial answer counts as failed everywhere: error counts in usage and `llmodelrouter_errors_total`, the `errors`/`ok` search filters, and the Advisor. Outcomes and advice read it rather than the message's wording; older records are classified by their wording |
| `attempt_log` | Every upstream call, in order: `backend`, `outcome` (as in `llmodelrouter_attempts_total`), `status` (HTTP; absent when nothing answered), `ms`, and `error` (as recorded under `error_detail`) |
| `trace_id` | The W3C trace ID: the client's `traceparent` when it sent a valid one, else one the router started and sent to the backend. Also in the request log line (`trace=`) and the `X-Trace-Id` response header |
| `missing_choices` | A buffered answer had fewer choices than the request's `n` asked for: relayed as it was (an engine that ignores `n`), noted here. Such an answer is `fail: partial`, counted as the `partial` outcome rather than `ok`, and the client gets `X-LLModelRouter-Partial: choices <got>/<asked>`. More than asked, or one index twice, is a 502. Rerank too: fewer results than `top_n` (or the documents, without it) is partial, with `X-LLModelRouter-Partial: results <got>/<want>`. Images too: fewer images than `n` is partial (`X-LLModelRouter-Partial: images <got>/<asked>`, and `request_tokens` charges the images delivered), more is a 502. Image streams too: the stream is complete with `n` completed-image events; one that ends after fewer is partial (no in-band error: the images that came are whole), charged for those. When more than one completed-image event carries usage, whether each is that image's own or the stream's so far isn't known: the largest counts are kept (nothing counted twice), the record is `tokens_unknown` and its cost partial, and the model's `request_tokens` per image delivered is the least charged |
| `null_finish` | A buffered chat or completions answer had a choice whose `finish_reason` was `null`, a stream chunk's in-progress value: relayed, but `fail: partial`, counted as the `partial` outcome, and the client gets `X-LLModelRouter-Partial: finish_reason null`. A missing `finish_reason` isn't partial |
| `missing_finish` | A buffered chat or completions answer had a choice without `finish_reason` (or an empty one), from a backend without `lenient_finish`: relayed, but `fail: partial`, counted as the `partial` outcome, and the client gets `X-LLModelRouter-Partial: finish_reason missing`. Streams aren't: their `[DONE]` says they ended |
| `usage_mismatch` | The backend's `total_tokens` wasn't its input plus output. Input and output are recorded as reported, `total_tokens` (and quotas) take the larger of the total and their sum, and `cost` prices only input and output, so it is partial. Also a total reported without input and output: they are estimated, and the total stays what the backend said if that is more |
| `requested_tokens` | A request refused for its size (`context_length_exceeded`): about how many tokens it needed, prompt plus output cap for a context check. Nothing was sent, so `prompt_tokens` stays 0 and the request doesn't add to input totals; earlier versions put this number in `prompt_tokens` |
| `usage_unreadable` | The backend's usage or timings had fields of the wrong type: those were left out, the valid ones counted, and the answer estimated if nothing usable was left |
| `failed_attempt_ms` | Time spent on those failed attempts: work a backend may have done for nothing (not in token counts) |
| `uncounted_attempts` | Attempts whose connection failed after the request was sent: the backend may have generated (and billed) work that isn't in the token counts or `cost` |
| `uncounted_tokens` | What those attempts are charged against the key's token quotas: what the request held, its prompt estimate plus output cap, for each. Not in `total_tokens` or `cost`. Absent for keys without token quotas. Usage totals carry it as `uncounted_tokens` beside `total_tokens` (their sum is what the quotas counted) |
| `rid` | The router's own id for the record. History pages by start time, `id`, then `rid`, so records that share a start time and a client request id are all listed |
| `tx` | A priced request's ledger transaction: the router's own id, unlike `id`, which is the client's `X-Request-Id` when it sent one |
| `request_charged` | `total_tokens` is the model's `request_tokens` for each result: an image or transcription answer that reported no usage |
| `cost_partial` | `cost` is a lower bound: a priced attempt was sent, and the request was charged a hold with no input/output split, failed attempts that may have run (`uncounted_attempts`) aren't priced, or its usage never came back, or it was charged `request_tokens`, or its usage didn't add up (`usage_mismatch`) or an image stream reported usage more than once. Regardless of the key's quotas, and also when nothing answered (`cost` 0 then means unknown, not free). Also a crash-recovered charge for priced work. Usage totals count these requests (`cost_partial` in `/admin/usage`). The UI shows "at least" |
| `header_ms` | Sending to the serving backend until its response headers |
| `slot_ms` | The `max_concurrent` units held on the serving deployment × how long they were held, from taking them to giving them back (at least 1 ms per unit): four choices (`n: 4`) hold four units. Units held for attempts on other deployments, and queueing before the units were taken, aren't in it. The Costs page's busy time |
| `upstream_id` | The serving backend's own request ID (`x-request-id`), to quote to its operators |
| `masked` | Backend keys removed from a stream where they were split across events (see security.md) |
| `media_inputs` | Images, audio clips and files in the prompt (also an image edit's images and mask, and the files of a form image edit or variation). Each counted as the model's `media_tokens` wherever the prompt was estimated (the prompt limit, the context check, quota holds, missing usage): an allowance, not a measurement |
| `tokenized`, `tokenize_failed`, `tokenize_skipped` | Prompts sent to a backend's tokenizer to be counted (`tokenizer`; at most one per request), and whether that count failed (the prompt was estimated). `tokenize_skipped`: a count was due but nothing was sent (the per-server limit busy, no time, the body budget, the key or backend refused meanwhile), estimated; before, that was a failed count. `tokenize_failures`: how many of the `tokenized` counts failed (a strict_token_count model counts each candidate for a key with token quotas, so a request may have more than one), and `tokenize_failed` is set when any failed; before, a later success cleared an earlier failure. On the log line as `tokenized=N`, `tokenize_failed` (`tokenize_failed=N` for more than one) and `tokenize_skipped` |
| `withheld_chars` | Characters cut from a streamed answer's text because they were the start of the backend's key. Nothing is cut, so new records have 0 (see security.md); kept for older records and on their log lines (`withheld=N`, JSON `withheld_chars`) |
| `picked` | Why the serving backend was chosen: `only backend`, `only available backend`, `least loaded of N (priority P)`, `spill-over: …`, `failover (attempt N)`, `fallback to M`, `probe: …` |
| `cost` | US dollars, from the answering model's `pricing` |
| `error` | The failure reason, for example `client disconnected`, `upstream stalled: no data for 5m0s`, `upstream ended the stream before finishing`, `upstream error: …` (an error event from the backend), `router shutting down: the answer was cut off`, `upstream down: the backend stopped answering health checks mid-answer`, `prompt too large: ~N tokens > max_prompt_tokens M`, `upstream timeout: no response within 10m0s`, `upstream stream: …`, `upstream sent invalid JSON …`, the last backend error, or a quota message. A backend's own error message is reduced before it's stored here and in the log: long quoted passages (where providers echo prompts or tool arguments) and anything shaped like a credential are replaced by `…`; the full answer is only in the opt-in request log. A client that hangs up after the final chunk (`finish_reason` or usage) but before `[DONE]` is not an error. One whose connection fails while that final chunk (or any content) is being written is `client disconnected` (`client_gone`), even though the backend finished: before, a final chunk carrying both content and `finish_reason` that couldn't be written was recorded as a success. |
| `body_id` | A pointer to the logged request/response, for keys with logging on |
| `cached_tokens` | Prompt tokens the engine reused from its prefix cache: `usage.prompt_tokens_details.cached_tokens` (vLLM needs `--enable-prompt-tokens-details`) or llama.cpp's `timings.cache_n`. Missing = not reported; `0` = reported, nothing reused. |
| `reasoning_tokens` | From `usage.completion_tokens_details.reasoning_tokens`, otherwise the number of streamed reasoning deltas (non-streamed: reasoning characters ÷ 4) |
| `reasoning_estimated` | `true` when `reasoning_tokens` was counted, not reported by the backend |
| `no_content` | The answer finished with no visible text and no tool call |
| `tool_text` | The visible text contained tool-call markup (`<tool_call>`, `[TOOL_CALLS]`…): the server didn't parse the tool call |
| `tools`, `tool_required` | The request offered tools; `tool_choice` was `required` or named a tool (a function, a custom tool, a Responses built-in). An `allowed_tools` choice counts only in its `required` mode |
| `greedy` | The request set `temperature: 0` |
| `req_hash` | A fingerprint of the request's `messages`/`prompt`/`input`, so identical retries from one key can be spotted. It is keyed: HMAC-SHA256 with the data directory's secret (`data/fingerprint.key`, made on first start), scoped to the API key. Without that secret it can't be computed from a guessed prompt, and the same prompt from two keys gives two fingerprints. Older records have an unkeyed FNV-1a and don't match newer ones. |

`tools`, `tool_required`, `greedy` and `req_hash` describe the request as it was sent, with the model's defaults and
overrides applied.

- **At startup** the router rebuilds its in-memory daily totals (per day, user and model) from these files, so the
  dashboards cover all history.
- **In memory** it keeps the latest 200 records for the live request log.
- **Writing** happens on a background goroutine and is flushed whenever the queue is empty. A history search flushes
  first, so results include the newest requests. Each search (and each page of one) reads every month it covers in
  full, since records are written when they settle, not in the order requests started: on a busy router, narrow
  searches to the days you need.
- **Keeping or archiving:** the files are plain JSONL. Keep them, archive old months, or load them into anything that
  reads JSON.

**Where to see usage:**

- Overview and Usage pages: charts, totals, the user × model grid, CSV export.
- Requests page: the live log and full history search.
- Admin API: `GET /admin/usage` and `GET /admin/requests`; see [api.md](api.md#usage-and-requests).

## Costs and savings

The Costs page and `GET /admin/costs` combine the per-server usage totals with the current
`machines`, and each model's cloud price: `reference_model` (a configured, priced model's `pricing`) or
`reference_pricing` ([configuration](configuration.md#machines)):

- **Machine cost:** `hourly_cost` × the hours in the range since the machine's `since` day, up to now. The cost is
  fixed: it runs around the clock, busy or idle.
- **Busy time:** the slot time each request held on the deployment that served it: its `slot_ms`, the
  `max_concurrent` units it held (one per choice) × the time it held them. Failed attempts on other
  deployments and time spent queueing aren't counted. Some older records lack `slot_ms`, so their busy
  time stays an estimate: latency less queueing and failed attempts, one slot whatever the request held, for
  requests a backend started answering (`header_ms`), and at least that time to answer. Requests running at once
  each count, so this is slot-time.
- **Busy (utilization):** busy time ÷ (hours × slots). Slots is `max_concurrent` summed over the machine's servers
  (a `resource_group` once). It shows how much of the machine's request capacity was in use, not GPU load.
- **A model's share** of a machine is its share of the machine's busy time (of its tokens, when no busy time was
  recorded). Its cost per 1M tokens is that share over its tokens.
- **Cloud equivalent:** a model's prompt and completion tokens at its cloud price. Prompt caching isn't
  counted.
- **Incomplete cost**: requests to priced models whose cost is a lower bound (`cost_partial`: failed
  attempts that may have run, usage without a split) are counted per model, per day and in the totals. Spent and
  paid then show as "≥ $X", and saved as "≤ $X".
- **Saved,** per model: cloud equivalent − paid per-token cost − machine share. The total adds up the compared
  models, minus the cost of machines that served nothing in the range. Machine time used by models without a cloud
  price isn't subtracted: there's nothing to compare it with.
- **Stored:** the per-server day totals keep only what this page needs: requests, prompt, completion and total
  tokens, per-token cost and how many requests' cost is incomplete (`cost_partial`), and busy time. Busy time is kept only there. Older month summaries still load. Their extra fields are ignored, so no month is replayed for them.
- **History:** prices and machines apply to all past usage the router has in memory (13 months). Changing a price
  changes the past figures too.
- **Totals per server:** kept by the router, and rebuilt from the usage files for earlier months. The
  first start after upgrading replays each closed month's file once, to write its summary again (format 5).

## Engine metrics

The router scrapes each server's Prometheus endpoint every 5 seconds (15 while it's healthy and idle) (see [routing.md](routing.md#health-checks-and-engine-metrics)).
The parser is written in-house and needs no Prometheus libraries.

| Snapshot field | vLLM source | llama.cpp source | SGLang source |
|---|---|---|---|
| running | `vllm:num_requests_running` | `llamacpp:requests_processing` | `sglang:num_running_reqs` |
| waiting | `vllm:num_requests_waiting` | `llamacpp:requests_deferred` | `sglang:num_queue_reqs` |
| KV cache (0–1) | `vllm:kv_cache_usage_perc` (or the older `gpu_cache_usage_perc`) | `llamacpp:kv_cache_usage_ratio` if present | `sglang:token_usage` |
| prompt / generation tok/s | change in `vllm:prompt_tokens_total` / `generation_tokens_total` over the interval | change in `llamacpp:prompt_tokens_total` / `tokens_predicted_total` | change in `sglang:prompt_tokens_total` / `generation_tokens_total` |
| decode speed per request | — | `llamacpp:predicted_tokens_seconds` | — |
| busy slots | — | `llamacpp:n_busy_slots_per_decode` (average per decode step) | — |
| total slots | — | `total_slots` from `GET /props`, every 5 min | — |
| context window | `max_model_len` from `GET /models`, every 5 min | `n_ctx` from `GET /props` | `max_model_len` from `GET /models`, when it lists it |
| prefix-cache hit rate | change in `prefix_cache_hits` ÷ change in `prefix_cache_queries` over 5 min (older names accepted) | change in `prompt_tokens_cached_total` ÷ change in (cached + `prompt_tokens_total`) over 5 min | `sglang:cache_hit_rate` (the radix cache's own rate; the mean over data-parallel ranks) |
| TTFT p50/p95, inter-token p50, queue p50 | change in histogram buckets over the last 5 min (`time_to_first_token_seconds`, `inter_token_latency_seconds`, `request_queue_time_seconds`) | — | the same from `sglang:time_to_first_token_seconds` and `inter_token_latency_seconds` (or `request_time_per_output_token_seconds`); no queue histogram |
| finished by reason | `vllm:request_success_total{finished_reason}`, since the engine started | — | — |
| preemptions | `vllm:num_preemptions_total` | — | — |
| clock skew | the server's `Date` header minus the router's clock (from answers under 1 s; differences under 2 s count as 0) | same | same |

- **Metrics spread across labels** are summed. Multi-model engines report one series per `model_name`, for example.
- **Engine restarts** are detected when a counter goes backwards. That interval is skipped instead of producing a
  negative rate.
- **Percentiles** use linear interpolation within buckets, like PromQL's `histogram_quantile`.
- **History:** one point every 15 seconds for the last hour (tok/s, running, waiting, KV cache, prefix-cache hit
  rate, preemptions), shown as sparklines and used by the [Advisor](advisor.md).
- **Loading:** a server answering 503 "Loading model" (llama.cpp while it starts) counts as down right away and is
  recorded as a restart in the outage log.
- **Enabling metrics:** vLLM exposes metrics by default on its API port. For llama.cpp, start `llama-server` with
  `--metrics`. For SGLang, start it with `--enable-metrics` (served on its API port). Servers without engine metrics
  (cloud APIs, for example) are health-checked through `/v1/models`.

**Reading the finish reasons:** a large "hit token limit" (`length`) share usually means a reasoning model spent its
`max_tokens` on thinking. Raise `max_tokens`, or set a `chat_template_kwargs.enable_thinking: false` default for that
model; see [configuration.md](configuration.md#request-parameters).

## Prometheus (`GET /metrics`)

`GET /metrics` returns the router's own counters in the Prometheus text format. It needs the `metrics_key` (read-only, opens nothing else) or admin auth; in Prometheus:

```yaml
scrape_configs:
  - job_name: llmodelrouter
    authorization: { credentials_file: /etc/prometheus/llmodelrouter-metrics-key }
    static_configs: [{ targets: ["router.lan:4000"] }]
```

| Metric | Type | Labels |
|---|---|---|
| `llmodelrouter_requests_total` | counter | `model`, `backend`, `status` (2xx/4xx/5xx) |
| `llmodelrouter_request_errors_total` | counter | `model` (includes streams that broke after a 200) |
| `llmodelrouter_tokens_total` | counter | `model`, `kind` (prompt, completion, reasoning, cached, estimated; `uncounted`: what failed attempts that may have run were charged against key quotas, `uncounted_tokens`) |
| `llmodelrouter_failovers_total` | counter | `model` (extra upstream attempts) |
| `llmodelrouter_batch_requests_total` | counter | `result`: Batch API requests: `ok`, `failed` (in the error file, expired included), `retried`, `expired` |
| `llmodelrouter_batches` | gauge | `status`: batches kept, by status |
| `llmodelrouter_batch_files_bytes` | gauge | Bytes of Batch API files stored |
| `llmodelrouter_variant_total` | counter | `model`, `result`: `canary` (requests sent to the model's canary first), `shadow_ok` and `shadow_failed` (copies sent to its shadow, by how the shadow's request ended: a stream that broke off after its 200 is `shadow_failed`), `shadow_dropped` (not sent: `shadow_max_inflight` reached, shutting down, or, the config reloaded before the copy was sent) |
| `llmodelrouter_tokenize_total` | counter | `model`, `result` (`ok`, `failed`, and `skipped`: due but never sent): prompts counted by a backend's tokenizer (`tokenizer`). `ok` and `failed` count tokenizer requests, `skipped` requests |
| `llmodelrouter_withheld_characters_total` | counter | `model` (characters cut from the end of streamed answers because they matched the start of the backend's key in legacy records, now always zero) |
| `llmodelrouter_failed_attempt_seconds_total` | counter | `model` (time spent on attempts that failed before another answered) |
| `llmodelrouter_request_seconds` | histogram | `model` |
| `llmodelrouter_ttft_seconds` | histogram | `model` (time until the client was sent the first streamed event with generated text, reasoning or a tool call; the credential guard's holding included) |
| `llmodelrouter_upstream_ttft_seconds` | histogram | `model` (the same from the serving backend, before the guard; the gap between the two is the guard's delay) |
| `llmodelrouter_attempt_ttft_seconds` | histogram | `model`, `backend` (from sending the serving attempt to the backend's first output, so one slow deployment behind a shared route shows in its own series, without upload, queueing or earlier attempts; the record's `attempt_ttft_ms`) |
| `llmodelrouter_queue_seconds` | histogram | `endpoint` (time waiting for a backend under `max_concurrent`) |
| `llmodelrouter_affinity_total` | counter | `model`, `result`: `hit` or `spill`, for models with `affinity` |
| `llmodelrouter_queue_class_seconds` | histogram | `class`: `interactive` or `batch`, the key's priority (the same wait) |
| `llmodelrouter_upstream_header_seconds` | histogram | `model` (sending to the serving backend until its headers: prompt processing for a stream, the whole answer when not streamed) |
| `llmodelrouter_responses_total` | counter | `model`, `code`: 200, 400, 401, 403, 404, 408, 413, 429, 499, 500, 502, 503, 504 exactly, others by class |
| `llmodelrouter_attempts_total` | counter | `model`, `backend`, `outcome`: `ok`, `client_error`, `auth`, `rate_limited`, `server_error`, `gateway`, `transport`, `timeout`, `protocol`, `stalled`, `client_gone`, `router`, `partial` (a buffered answer relayed with fewer choices than `n`) (every upstream attempt, failed-over ones included; an error a stream reports in-band counts as the kind it says it is: `server_error`, `rate_limited` or `client_error`, else `protocol`) |
| `llmodelrouter_usage_uncertain_total` | counter | `model`, `kind` (`estimated`: counted from the text; `unknown`: not counted; `unreadable`: the backend's usage had fields of the wrong type, counted besides the others: a provider format change shows here) |
| `llmodelrouter_streams_active` | gauge | (streams being relayed) |
| `llmodelrouter_storage_dropped_total`, `llmodelrouter_storage_write_errors_total` | counter | `store`: drops for `usage`, `request_log`, `outages`; failed writes for `usage`, `outages` (the write-error counter has the `store` label) |
| `llmodelrouter_usage_replay_skipped` | gauge | (rows in usage files the last start couldn't read, oversized or not JSON: a write cut off by a crash, or damage. Their usage isn't in the totals or in any key's quota. Also `/admin/status` `storage.replay_skipped` (rows per file) and the Advisor's `replay_skipped`. The rows stay in the file; the router never rewrites it. A month read from its summary keeps reporting them, until the file is repaired) |
| `llmodelrouter_keys_poll_age_seconds` | gauge | (seconds since `keys.json` was last checked, every 2 s; also `/admin/status` `storage.keys_poll_age_secs`. Key changes by file or CLI, revocations included, wait this long. Key and config watching are separate loops, so a stuck config reload doesn't hold it up) |
| `llmodelrouter_alerts_total` | counter | `event`, `result` (`sent`: delivered, on the first try or a retry; `failed`: all 3 tries failed, counted once per alert; `dropped`: queue full) |
| `llmodelrouter_log_dropped_total` | counter | (log lines dropped because stderr was too slow) |
| `llmodelrouter_log_write_errors_total` | counter | (log lines the output refused or wrote short: lost) |
| `llmodelrouter_inflight_requests`, `llmodelrouter_max_inflight`, `llmodelrouter_buffered_bytes` | gauge | |
| `llmodelrouter_overload_rejections_total` | counter | (`router_overloaded` answers) |
| `llmodelrouter_retry_budget` | gauge | (failover retries available now) |
| `llmodelrouter_prompt_calibrations` | gauge | (learned tokens-per-character ratios kept, one per deployment and model, a deployment being its URL, key, organization and project; at most 4,096, the oldest forgotten first) |
| `llmodelrouter_state_owners_evicted_total` | counter | (stored-state ids forgotten to stay under 100,000, the oldest of the key holding the most with `strict_state` a later request for one is refused, its creator included) |
| `llmodelrouter_config_rejected` | gauge | (1 while `config.json` on disk is a version the router refused as invalid: the previous config still runs; 0 once a valid one loads) |
| `llmodelrouter_config_unreadable` | gauge | (1 while `config.json` can't be found or read (deleted, its volume unmounted, its permissions changed; its contents are read each check, not only its metadata, so a file that exists but can't be opened counts too, and only a successful read clears it): the running config stays, but a restart would fail. Also `/admin/status` `storage.config_unreadable`, the Advisor's `config_unreadable` and a log line once a minute; 0 once it can be read) |
| `llmodelrouter_backend_inflight` | gauge | `backend` |
| `llmodelrouter_backend_up` | gauge | `backend`, `deployment`: 1 only once a health check has passed and it isn't cooling down (unknown is 0): its health state is `up`. A deployment whose model is unverified (state `model_unverified`) is 0 too; `down` and `unknown` still tell the server's own health apart |
| `llmodelrouter_rejections_total` | counter | `reason`: API requests answered before routing, by status (`auth`, `bad_request`, `not_found`, `not_allowed`, `too_large`, `timeout`, `rate_limited`, `overloaded`, `other`) |
| `llmodelrouter_backend_health` | gauge | `backend`, `deployment`, `state` (`up`, `down`, `unknown`, `cooling`, `auth_failed`: the router's key was refused, by a request (it cools down) or by a health check (it's down until a check passes); a model list the server returns for the refused key also clears it, and a 1-token test request for a backend with `auth_probe` whose provider won't list models; `model_missing`: its server answered that the deployment's model doesn't exist, and nothing has succeeded since; `model_unverified`: its server is up, but listed no models, and no list or successful request has shown this one since (not counted by `/ready`; before, this showed as `up`); `draining`: a reload removed it and requests still run on it; 1 for the current one) |
| `llmodelrouter_discovery_invalid` | gauge | `backend`, `deployment`, `reason`: 1 for a prefix route's deployment whose last discovery answer was a 200 without a usable model list (`no model list`, `data isn't a list`, `an entry without an id`, `not a JSON object`, too many models); its previous list is kept, and stops deciding after 10 minutes. The series goes once it lists models again. The log says `discovery: <url> answered 200 without a usable model list (<reason>)` when it starts and `… lists models again` when it ends |
| `llmodelrouter_server_inflight`, `llmodelrouter_server_waiting`, `llmodelrouter_server_waiting_busy`, `llmodelrouter_server_limit` | gauge | `server` (scheme, host and port): what `max_concurrent` and `max_queue_per_server` count, over every model and key on that server; the limit in effect (0 = none). `server_waiting` includes requests waiting out the server's 429, and `server_waiting_busy` counts only those. `server_inflight` counts generation units, not requests: a request asking for several sequences (`n`, `best_of`, a completions batch) holds one per sequence, as `max_concurrent` does (`backend_inflight` counts requests). A server a reload removed stays listed while requests still hold or wait for its slots. |

Labels only hold configured names: `model` is the route a request matched (a prefix route appears as `local/*`, never
the requested name), `backend` the URL from `config.json`, `deployment` a hash of URL, upstream model,
key, organization and project (one URL can be several deployments; the key itself never appears). Users, keys, prompts and request IDs never appear, so
cardinality stays bounded. Series of models and backends a config reload removes are dropped. Counters start at
zero when the router starts (usage history lives in the usage files).

Requests that waited for a backend under `max_concurrent` have `queue_ms` in their usage record (shown as "queued"
in the request details).

## Alerts

See [configuration.md](configuration.md#alerts). Alerts cover backend outages (after 15 seconds), recoveries, and
quota exhaustion, sent to a JSON webhook, ntfy, Slack, Discord or Telegram. They wait in a queue (64) for one of 4
senders; each is tried 3 times (pauses of about 2 and 8 s). One that still fails, or doesn't fit the queue, isn't
counted as sent: a backend still down is announced on a later check (after 5 minutes for a failed delivery).
`llmodelrouter_alerts_total{event,result}` counts sent, failed and dropped; failures are logged to stderr.

## Logs (stderr)

The router writes one line per request plus operational events:

```
2026/09/26 16:21:20 llmodelrouter 1.0.0 listening on :4000 — 1 models, 1 keys, data in /app/data
2026/09/26 16:25:03 alice /chat/completions qwen -> http://192.0.2.10:8000/v1 200 6120ms tokens=812/305
2026/09/26 16:40:11 health: http://192.0.2.11:8000/v1 is down: connection refused
2026/09/26 16:44:52 health: http://192.0.2.11:8000/v1 is back up
2026/09/26 16:50:00 config reloaded: 4 models
2026/09/26 16:50:02 keys reloaded: 3 keys
```

A request refused before it is routed (a missing key, a malformed body, an unknown model, an unsupported path) has
no usage record; it gets one line instead, findable by the request ID the client got:

```
2026/10/16 17:02:11 req-3f2a… reject POST "/v1/chat/completions" 404 model_not_found 1ms key=k_8c1…
```

The path is cut at 120 characters and quoted; no body or credential is logged. Rejections without a valid key
(`key=-`: 401, and the 429 a client gets once its failures are throttled) are limited to 5 lines a second, and the next line logged says how many were left out.

With `"log_format": "json"` each request line is a bare JSON object instead (`ts`, `id`, `user`, `endpoint`,
`model`, `backend`, `status`, `latency_ms`, tokens, and when set `attempts`, `error`, `ttft_ms`, `queue_ms`,
`header_ms`, `upstream_id`, `estimated`, `tokens_unknown`, `uncounted_attempts`, `served_by`); operational lines stay
text. Logging never blocks: lines are queued (4,096) and written by one goroutine, so a stuck log consumer drops
lines (`llmodelrouter_log_dropped_total`) instead of stalling requests. Queued lines are written at shutdown.

With Docker Compose: `docker compose logs -f llmodelrouter` (or `gw logs` with the helper).

## Data directory

| Path | Contents | Mode |
|---|---|---|
| `data/keys.json` | API keys (hashes, names, limits) | 0600 |
| `data/usage/usage-YYYY-MM.jsonl` | Usage records. Writing is best-effort and never delays a request: if the 16,384-record write queue is full (the disk has stopped keeping up), records are dropped; drops and write errors show in `/admin/status` (`storage`) and as the `storage_errors` advice. After a write error (a full disk) the file is reopened every 5 s until writing works again; a partial last line is ended first. Only the last 13 months are loaded into memory at startup; older files stay searchable. A line over 4 MB (or unreadable) is skipped at startup with a log line | 0600 |
| `data/sessions.json` | Admin sessions (hashes, expiry) | 0600 |
| `data/insights.json` | Snoozed advice (ID → until) | 0600 |
| `data/config-history/config-YYYYMMDD-HHMMSS[-N].json` | The last 20 config versions | 0600 (dir 0700) |
| `data/bodies/YYYY-MM-DD.jsonl` | Logged request/response bodies (opt-in per key) | 0600 (dir 0700) |
| `data/ledger.jsonl` | Holds of priced requests in flight (also every request of a key with token quotas, priced or not, so a crash can't forget what such a key used): each is synced to disk before its request is sent, and settled once its record is synced to the usage file. Past 1 MiB it is checkpointed: replaced, atomically, by just the holds still open, however many requests are in flight. Holds whose record took the usual way (the ledger couldn't take the settlement) are settled then, once that record is synced: the usage writer syncs such a record at once and tells the ledger, and the checkpoint reads no usage file (a row merely readable there frees no hold, since a power loss could take it). Holds a crash left open are charged at the next start, then the file starts over (a file with unreadable lines is kept as `data/ledger-corrupt-*.jsonl`). Its state is in `/admin/status` `storage.ledger` (`failing`, `recovery_pending`, `open_holds`, `corrupt_lines`, `last_error`; `settle_failing`, `settle_pending` and `settle_oldest_secs`: records the usage file hasn't taken yet, which also refuses priced models until a write goes through) and the metrics `llmodelrouter_ledger_failing`, `llmodelrouter_ledger_open_holds`, `llmodelrouter_ledger_settle_pending` and `llmodelrouter_ledger_settle_oldest_seconds`; `journal_bytes` and `oldest_open_secs`, with the metrics `llmodelrouter_ledger_journal_bytes` and `llmodelrouter_ledger_oldest_open_seconds`; `compact_secs`, with `llmodelrouter_ledger_compact_seconds` (how long the last checkpoint held up priced admissions); `settle_deferred`, settlements the queue had no room for (a finished request no longer waits up to a second for room: its record takes the usual way, and its hold stays open until the next start finds the record). A hold whose write failed counts as open (it may be on disk) until it is settled or withdrawn. A writer stuck in one write, sync or settlement for longer than a hold may wait (5 s) is `stalled` (`stalled_secs`: how long), counted in `llmodelrouter_ledger_failing`: priced models (and keys with token quotas) aren't served and `/ready` doesn't count them until it makes progress, logged once each way. Empty when no priced model is used | 0600 |
| `data/outages.jsonl` | Backend outages of the last 7 days (start, end, cause, time refusing connections, time loading); older entries are dropped at startup and whenever an outage is added | 0600 |
| `data/last-backup.json` | When `gw backup` last ran and the archive it wrote | as written by `gw` |

Back up `config.json` and `data/` together; see [operations.md](operations.md#backups).
