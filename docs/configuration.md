# Configuration reference

All configuration lives in one JSON file, `config.json` (override the path with `-config` or `LLMODELROUTER_CONFIG`).
API keys are kept separately in `data/keys.json`; see [keys-and-limits.md](keys-and-limits.md).

- **Hot reload:** the file is checked every 2 seconds, and valid changes apply without a restart. If an edit is
  invalid, the error is logged and the previous config stays active. `SIGHUP` and `POST /admin/reload` also reload.
- **Strict parsing:** unknown fields are rejected, so a typo such as `"modles"` fails loudly instead of being ignored. A member given twice (two `models`, a backend's `url` twice, a repeated key in `defaults`; `models` and `Models` count as the same) is rejected too, with its path.
- **Secrets from the environment:** any secret value can be written as `"env:NAME"` to read it from an environment
  variable when the file is loaded. This works for `admin_key`, `metrics_key`, `api_key`, the alert `url` and
  `telegram_token`.
- **Editing from the web interface:** saving rewrites the file as formatted JSON, so comments and custom formatting
  are lost; there are no comments in JSON anyway. `env:` references are kept exactly as written. The previous file is
  saved to config history first.
- `listen`, `data_dir`, `tls_cert`/`tls_key` and `max_connections` changes take effect after a restart; everything else applies on reload.

## Complete example

For the [quick-start mock](../README.md#quick-start), save this as `config.json` in
a fresh directory instead of running `init`. Set `LLMODELROUTER_ADMIN_KEY` to a long,
random secret in the environment of each router command. The standalone binary does
not load `.env` automatically. Run `./llmodelrouter key add me` and then
`./llmodelrouter serve`. Use the printed client key for the quick-start request.

```json
{
  "listen": "127.0.0.1:4000",
  "data_dir": "data",
  "admin_key": "env:LLMODELROUTER_ADMIN_KEY",
  "require_limits": true,
  "max_generation_seconds": 900,
  "max_request_seconds": 1200,
  "media_urls": "none",
  "models": [
    {
      "name": "qwen",
      "max_output_tokens": 8192,
      "backends": [
        { "url": "http://127.0.0.1:9000/v1", "max_concurrent": 4 }
      ]
    }
  ]
}
```

## Top-level fields

| Field | Default | Description |
|---|---|---|
| `listen` | `":4000"` | Address to listen on, for example `":4000"` or `"127.0.0.1:4100"`. Needs a restart. |
| `data_dir` | `"data"` | Where keys, usage, sessions, history and logs are stored. Relative paths are relative to the config file. Needs a restart. |
| `admin_key` | *(none)* | Password for the web interface and admin API. If empty, the admin API and web interface are disabled; the proxy still works. `llmodelrouter init` generates one. |
| `metrics_key` | *(none)* | Optional read-only key for `GET /metrics` (Prometheus), so a monitoring system doesn't need the admin key. It opens nothing else; the admin key keeps working on `/metrics`. Must differ from `admin_key`. Set in the file only (like `admin_key`): the admin API never shows or changes it. |
| `viewer_key` | *(none)* | Optional key for **read-only** dashboard access: every page and the admin API's reads, but nothing changed, no logged request bodies and no Playground ([security](security.md#admin-authentication)). Must differ from `admin_key` and `metrics_key`; `env:NAME` works. Set in the file only (like `admin_key`): the admin API never shows or changes it. Changing it ends every viewer session. Needs `admin_key` to be set. |
| `cooldown_seconds` | `30` | After a backend fails (connection error, 502/503/504, or three 500s in a row), it's tried last for this long. Allowed range 1–3600. |
| `max_body_mb` | `64` | Maximum request size. Larger requests get HTTP 413. Allowed range 1–1024. |
| `response_header_seconds` | `600` | Give up when a backend hasn't started answering after this long. The client gets **504** `upstream_timeout`, with a hint to stream or set `max_tokens`, and the request isn't retried on another backend (it would repeat the same long answer). When the time ran out before the router even had a connection to the backend (a dial or TLS handshake that hung), nothing was sent: the backend is marked failed like an unreachable one, the request goes to the next backend if there is one and time and the retry budget allow, and no quota is charged for it. A non-streamed answer only starts arriving when it's complete, so this is also the longest a non-streamed answer can take. Allowed range 1–86400. |
| `stream_idle_seconds` | `300` | Abort a response when the backend sends no data for this long (a frozen host or hung GPU); only `data:` lines count, not SSE keep-alive comments or metadata such as `event: ping`. Time spent writing to a slow client doesn't count against the backend. Allowed range 1–86400. The client gets an in-band `upstream_stalled` error and the backend goes into cooldown. Keep it above the longest prompt-processing time before the first token. |
| `request_log_days` | `7` | How long request/response bodies are kept for keys with logging on. Allowed range 1–90. |
| `queue_seconds` | `30` | How long a request waits for a slot when every backend is at its `max_concurrent`, before **503** `backends_busy`, counted from when it starts waiting. A waiting request takes whichever usable backend frees first. Allowed range 1–3600. |
| `max_busy_seconds` | `600` | The longest `Retry-After` from a backend's 429 that is honoured: for that long the backend counts as busy and requests go to others first. Allowed range 1–86400. |
| `max_attempts` | `3` | Upstream calls per request, failover included. Allowed range 1–20. |
| `max_connections` | `1024` | Client connections open at once, idle keep-alive ones included. More wait in the system's queue until one closes. Handlers outside `/v1` aren't counted by `max_inflight`, so this keeps clients that open connections and stop reading from exhausting the process (every write and flush has a 60 s deadline, armed only while writing, never while a request waits for its backend; one HTTP/2 connection runs at most 100 requests at once, and request headers are limited to 64 KB). Takes effect after a restart. Allowed range 16–1000000. For exposure beyond a LAN, still put a reverse proxy in front. |
| `batches` | — | The Batch API's limits: `max_inflight` (4), `max_file_mb` (200), `max_requests` (50000), `key_storage_mb` (1024), `max_active_per_key` (10), `max_response_mb` (16), `retention_days` (7). Keys use it only with their own `batches` setting ([batches](batches.md)). |
| `shadow_max_inflight` | `2` | Shadow requests at once, router-wide. More are dropped, not queued (`llmodelrouter_variant_total{result="shadow_dropped"}`). Allowed range 1–64 (a negative value is refused; before, it meant 2). A copy chosen before a config reload is dropped, not sent after it: the reload may have removed its rule or pointed its model elsewhere. |
| `max_inflight` | `256` | Router-wide limit on requests being proxied at once (model lists included). More get **503** `router_overloaded` with `Retry-After: 2`, before their body is read. Allowed range 1–100000. |
| `max_batch_inputs` | `2048` | The most inputs one embeddings, moderations, rerank or score request may send: embeddings or moderation inputs, rerank documents, score pairs. Each is a sequence the engine takes on, while the request holds at most the server's `max_concurrent`, so without a limit a small body could queue thousands of sequences on the engine. More get **400** `too_many_inputs` before anything is sent. A model's own `max_batch_inputs` overrides it. 0: no limit. Allowed range 0–1000000. Context checks (`max_prompt_tokens`, `context_tokens`) apply to each input of a batch on its own, however many are allowed. |
| `max_queue_per_server` | `64` | How many requests may wait at once for one server that is at its `max_concurrent`. More get **503** `backends_busy` immediately. A request waiting out the server's 429 (`Retry-After`) counts too, so a rate-limited model can't hold more of `max_inflight` than this. Allowed range 1–100000. |
| `max_buffered_mb` | `512` | Router-wide limit on bodies held in memory at once: request bodies (each kept for the whole request, for failover), the parsed request and the payload rebuilt for each attempt, non-streamed answers (buffered whole) and stream events being assembled. Whatever would go over it is refused with **503** `router_overloaded` (an in-band `router_overloaded` error once a stream has started). Allowed range 1–65536. It bounds inference buffers (and model lists, reserved as they are built), not the whole process: the usage window (up to 200,000 records), Advisor analyses (about 90 MB for a full window) and opt-in body logging come on top. Body logging separately reserves 64 MB for all captures in progress (past it a capture is truncated) and 64 MB for entries waiting to be written (past it an entry is dropped and counted). Size the container memory with these in mind: it isn't a process-memory limit (parsing, HTTP buffers and the copies made while relaying come on top too), so give the container at least twice `max_buffered_mb` plus about 500 MB. Inside a container with a memory limit the router sets Go's soft memory limit to 85% of it (unless `GOMEMLIMIT` is set), so it collects garbage harder before the limit is reached; it warns at startup when the limit is under that size, and `/admin/status` shows `memory`. The Compose file sets the limit to 2 GB (`LLMODELROUTER_MEM_LIMIT` in `.env` changes it). |
| `max_response_mb` | `64` | Largest non-streamed answer the router relays (it buffers them whole). A larger one gets **502** `upstream_response_too_large`; streams aren't limited (each event is, at 8 MB). Allowed range 1–4096. |
| `max_upload_seconds` | `300` | A request body must arrive within this long in total (and never pause for more than 30 s), so a client trickling it can't hold a slot. Over it: **408** `request_timeout`. Allowed range 1–86400. |
| `key_share` | `0.75` | The share of `max_inflight` one key **without its own `max_concurrent`** may hold at once, so a runaway client always leaves room for the others. Over it: **429** `rate_limit_exceeded`. Allowed range 0.01–1 (1 = no share limit); a value between 0 and 0.01 is refused rather than read as one request. It's a share of the whole router, not of one model's servers: a key within it can still fill a small GPU's `max_concurrent` and its queue. Where clients compete for such a server, give their keys a `max_concurrent` below the server's (see [keys-and-limits.md](keys-and-limits.md)). |
| `log_format` | `"text"` | The per-request log line: `"text"`, or `"json"` (one JSON object per line, for log pipelines). See observability.md. |
| `usage_retention_months` | `0` (keep all) | Delete monthly usage files (`data/usage/usage-YYYY-MM.jsonl`) of months that ended more than this many months ago, hourly. History search and dashboards then reach back that far at most. Allowed range 0–1200. With `1`, February's file is kept through March 31 and deleted on April 1. Only files named for a month are listed or deleted, and the data directory's path is read literally (a directory name with glob characters, such as `data[1]`, used to be read as a pattern). |
| `strict_state` | `true` | Refuse (**403** `state_not_owned`) Responses requests that refer to stored state (`previous_response_id`, `conversation`, `item_reference`) the router didn't see this API key create, not only state another key created: an id whose owner the router has forgotten (past the newest 100,000, or lost in a crash before the 2 s save) or never saw (created outside this instance, or at the provider directly) is refused to every key, its creator included, rather than allowed to every key. Set `false` to let such ids through (one user, or state made outside the router to continue); the router notes that at startup when there is more than one key. |
| `media_urls` | `public` | Which media links (`image_url`, `file_url`, `video_url`, `audio_url`; also `input_audio`/`input_video` given by `url` or by a `data` link or path) clients may send, which the backend then fetches from its own network: `public` (http/https to public hosts only), `any` (every link), or `none` (inline `data:` media only). See [security.md](security.md#what-an-api-key-can-do). If your clients link to images on your LAN, set `any` (and restrict the backend's fetching). For callers you don't control, use `none`: `public` checks links as written, not where they resolve or redirect (see the shared-deployment profile in security.md). A model's `defaults` and `overrides` are checked too, when the config loads: a link there the policy refuses rejects the config. |
| `media_url_hosts` | none | Hosts media links may name, e.g. `["images.example.com"]`: a link must name one of them or a name under one (`cdn.images.example.com`), on top of `media_urls` (with `public`, a listed private address is still refused; with `any`, the list alone decides; with `none`, no link passes). Lowercase host names or addresses only: no scheme, port, path or `*.`. Without it, the router logs a startup note that the backends' fetching must be restricted there. See [security.md](security.md#what-an-api-key-can-do). |
| `withheld_text` | — | **Deprecated, no effect.** `trim` and `error` still load; each load logs that the setting does nothing, so remove it. Before, a streamed answer whose text ended with the start of the backend's key had those characters cut (`trim`: with an SSE comment; `error`: with an in-band error); telling the client so let a caller learn the key a character at a time (principal audit C1). Now nothing is cut: a keyed backend's stream is held one key length behind and sent as written, and only a whole key is removed (see [security](security.md)). The Advisor also shows it (`deprecated_setting`, info). |
| `ready_routes` | none | Models (exact names, or a prefix route's name) that must each have a usable backend (enabled, passed a health check, not cooling down) for `GET /ready` to answer 200. Without it, any one model is enough. Use it when a load balancer should take the router out only if a model clients depend on is down. A model with a price isn't ready while usage can't be recorded: it would be refused with `usage_storage_failing`. A listed model is also ready when one of its `fallbacks` is (it answers `via_fallback`); that holds while usage can't be recorded too, when the fallback has no price (it serves the requests then). |
| `require_limits` | `true` | Refuse a config where an enabled backend has no `max_concurrent`, or `max_generation_seconds` or `max_request_seconds` is 0, so GPU limits are stated, never unlimited by omission. It also requires `media_urls` to be set (`"none"`, `"public"` or `"any"`), so which links callers may make a backend fetch is a stated choice. Set `false` for a single-user or development setup (the log then notes which limits are missing). Configurations without these limits need them added, or `"require_limits": false`, before upgrading. |
| `error_detail` | `"class"` | What is kept of a backend's error message in usage records and logs. `"summary"`: the message with long quoted passages, credentials and personal-data shapes (e-mail addresses, SSNs, card and phone numbers) removed. `"class"`: only what kind of error it was (`[class] context size exceeded`, `model does not exist`, …), never the backend's text, which can quote the prompt. A class also names the request parameters the text mentions, from a fixed list (`[class] parameter not supported: reasoning_effort`, `[class] backend error naming enable_thinking (…)`), so the record says what was refused; for the backend's own wording, use `"summary"`. The Advisor works with both. **Note:** "summary" removes only what has a recognisable shape: names and other prose a provider quotes back unquoted (e.g. "Rejected prompt: Alice Smith has …") stay in usage records and logs. "class" is the default (0.20–0.22: "summary"); set "summary" only where usage records and logs are as protected as the prompts. It covers transport and read errors too (a malformed status line can quote what the backend or a proxy sent): in "class" mode they keep only their kind (`connection refused`, `timeout`, `TLS failure`, `malformed or broken HTTP response`, …) and the configured URL. |
| `max_request_seconds` | `0` (no limit) | End a request still running after this long, counted from its arrival: queueing, failed attempts and the answer together (`max_generation_seconds` is per attempt, so a failover would otherwise start a fresh one). No attempt starts once it's spent; one running is cut off. Non-streamed answers get **504** `request_timeout`, streams an in-band `request_timeout` error; the backend isn't cooled down. Set it above `max_generation_seconds`. Allowed range 0–86400. |
| `max_generation_seconds` | `0` (no limit) | End an answer still running after this long, even while it streams: a model that loops while producing output never trips `stream_idle_seconds`. Streams get an in-band `generation_timeout` error, non-streamed answers **504** `generation_timeout`; not retried elsewhere, and the backend isn't cooled down. Allowed range 0–86400. |
| `moderation_model` | *(none)* | The model for `/v1/moderations` requests that don't name one (`model` is optional on OpenAI's API). Must be a configured model, or a name a prefix route takes. |
| `trusted_proxies` | `[]` | Reverse proxies (IPs or CIDRs, e.g. `["127.0.0.1", "10.0.0.0/8"]`) whose `X-Forwarded-For` is believed, so failed-auth throttling counts per real client. Without it the TCP peer is the client. See [security.md](security.md#throttling). |
| `tls_cert`, `tls_key` | *(none)* | PEM certificate (chain) and key files: serve HTTPS instead of HTTP. Set both or neither; relative paths are relative to the config file. Needs a restart. They are read once at start: the pair served is the one read then, and the one `healthcheck` pins. Before, the files were read twice, so a certificate rotated in between was served under the old pin, and every healthcheck failed until a restart. |
| `extra_endpoints` | `[]` | More `POST` paths below `/v1` to forward, for example `["/tokenize"]`. By default only inference endpoints are forwarded (see [api.md](api.md#client-api-v1)). Paths under `/responses/` are refused at load: the router never serves them. So are `/files`, `/batches` (and paths below them) and `/feedback`: the router answers those itself. An extra endpoint's work is counted like an image's: each success charges the model's `request_tokens`, and a key with token quotas is refused (403 `quota_unmetered`) a model without it. Its body is forwarded as sent: `max_output_tokens`, `defaults` and `overrides` don't apply (the router doesn't know what its fields mean). |
| `alerts` | *(none)* | Where to send notifications. See [Alerts](#alerts). |
| `models` | `[]` | The public model names and their backends. |
| `machines` | `[]` | The computers your self-hosted backends run on, with what each costs an hour, for the [Costs page](observability.md#costs-and-savings). See [Machines](#machines). |
| `accounting` | `"soft"` | What happens when a start (or, a journal recovery retried after a start that couldn't read it) finds part of the usage history unreadable (usage rows it can't read, or unreadable lines in the ledger's journal, which may have been holds), so token quotas may count less than was used. `"soft"`: it is reported in the log, on `/admin/status` (`accounting`) and as a banner on the Overview, and everything is served as before. `"strict"`: priced models and keys with token quotas also get **503** `accounting_degraded` until an admin acknowledges it (**Acknowledge** on the banner, or `POST /admin/accounting/ack`), after repairing the files or accepting the loss. Unpriced models, for keys without quotas, are still served. The finding is kept in `data/accounting.json`, so a restart doesn't clear it; a journal's finding is saved there before the journal is moved aside, and while it can't be, the journal stays and priced work waits. After an acknowledgement, only more unreadable rows than were accepted count as a new finding. |

## Models

| Field | Required | Description |
|---|---|---|
| `name` | yes | The name clients send as `model`. It must be unique, contain no spaces, and not be just `*`. A name ending in `*` is a **prefix route** (see below). |
| `backends` | yes | One or more backends (see below). |
| `defaults` | no | Request fields used when the client doesn't send them. See [Request parameters](#request-parameters). A name with a capital letter (or the Kelvin sign or long s) is refused in `defaults` and `overrides`: a backend decoding case-insensitively would read `"N"` as `n`, which the router doesn't count. |
| `overrides` | no | Request fields always applied, replacing the client's values. `null` removes a field. Fields the router reads are checked when the config loads: the output caps, `n`, `best_of`, `store`, and `min_tokens` (a whole number, 0 or more, and not above `max_output_tokens` or the output cap a request without its own is sent with, in `defaults` or `overrides`), so a config whose every request would be refused doesn't load. These are checked as each endpoint reads them: llama.cpp's `n_predict` and `n_cmpl` count as the cap and `n`, and a default cap below `min_tokens` is refused too (a request sending no cap would fail). The check builds that minimal request with the request path's own steps (merge, null removal, translation, each backend's ceiling, the request checks) and refuses exactly what a request would get refused for; a cap a `null` override removes no longer counts. |
| `fallbacks` | no | Other models to try, in order, when every backend fails or is disabled. They must be existing, non-prefix model names, not the model itself, and not listed twice. |
| `max_output_tokens` | no | **Output ceiling**: the longest answer allowed, in tokens. A client cap above it (`max_tokens`, `max_completion_tokens`, `max_output_tokens`) is lowered to it; a smaller cap is kept, and on chat also copied to the backend's `cap_field` when the client used the other spelling (a backend reading only `max_tokens` would otherwise ignore it); a request without a cap gets one set to it: `cap_field` on chat (see below), `max_tokens` on completions, `max_output_tokens` on the Responses API. Stops runaway answers whatever the client sends. 0 or omitted = no ceiling. Applied after defaults and overrides; shown in the request's `applied`. Llama.cpp's own spellings count too: `n_predict` is read as the cap (and `n_cmpl` as `n`) and removed before sending, so it can't lift the ceiling, the context check or a quota hold; one that disagrees with `max_tokens` (or `n`) beside it gets 400 `conflicting_parameters`, also when defaults or overrides set it (refused at load). Defaults and overrides in these spellings are translated on their own before they're merged, so they behave like `max_tokens` and `n` there (a default yields to the client, an override wins), and `n_cmpl` doesn't apply to the Responses API (as `n` doesn't). Under `require_limits` (the default), a model with a backend that declares `context_tokens` and may generate must set it: the context check sizes an uncapped answer by it. |
| `media_tokens` | no | What each image, audio clip or file in a prompt counts as, in tokens, for `max_prompt_tokens`, the context check and quota holds: an allowance, since the router can't see an image's resolution, a clip's length or a document's pages. Linked video and audio (`video_url`, `audio_url`) count too; an image edit's `images` and `mask` (JSON links, or the files of a form edit or variation), and a `data:` URL however its scheme is written (one that isn't base64 counts its text as well). Image requests are still charged `request_tokens` per image: their media count toward `media_inputs`, the prompt limit and the `media_tokens: 0` refusal, not the charge. Omitted: 1,000. Raise it for models whose media cost more (high-detail vision, long audio). 0: a key with token quotas is refused requests with media (**400** `media_unmeasured`). 0–1,000,000. |
| `request_tokens` | no | What one result of this model (an image, a transcription) counts against token quotas when the backend reports no usage, and what is held for it before it is sent. 0–10,000,000. A key with token quotas can't use a model without it for `/images/*`, `/audio/transcriptions`, `/audio/translations` or an `extra_endpoints` path (403 `quota_unmetered`). See [keys and limits](keys-and-limits.md) |
| `max_prompt_tokens` | no | **Prompt limit**: requests whose prompt is estimated above it get **400** `context_length_exceeded` ("This model's maximum context length is N tokens…", the OpenAI wording agent frameworks react to by compacting history) without reaching the backend. A fallback without the limit, or with a larger one, still takes the request. The estimate counts the prompt's text (messages, input, tools; inline images and audio count `media_tokens` each (1,000 unless set), recognised only in their own fields as base64 data (an image or file given by link, `image_url` or `file_url`, counts the same; this is an allowance, not a measurement: a large image or long document can need far more), so text that merely starts with `data:` counts in full, and tool schemas always count in full; each prompt of a legacy completions batch, and each input of an embeddings batch, on its own (quotas count a rerank's query once per document, and a text scored against a list once per item); token IDs given as numbers count exactly, one token each, never through the learned ratio) and converts it with a per-model ratio learned from the `prompt_tokens` the backend reports, starting at 4 characters per token. A backend with `tokenizer` has a text prompt counted exactly by its engine instead. Use it to protect a backend that freezes on huge prompts. 0 or omitted = no limit. |
| `max_batch_inputs` | no | This model's limit on inputs per batch request (see the top-level `max_batch_inputs`; omitted: that one, default 2048). 0: no limit. 0–1,000,000. |
| `pricing` | no | `{"input": dollars per 1M prompt tokens, "output": dollars per 1M completion tokens, "cached_input": dollars per 1M cached prompt tokens}`, for cost tracking. `cached_input` is optional (absent: the input price; `0`: free) and applies to the prompt tokens the provider reports as cached. Each value must be 0–10000. A model with an `output` price above 0 must also set `max_output_tokens`, so no request to it is unbounded (token quotas hold the cap). The price is the model's, whichever of its backends answers: backends with different prices behind one model are all costed at it, so give them models of their own when their costs should differ. |
| `cap_field` | no | The field the output ceiling adds to chat requests: `"max_tokens"` (llama.cpp, vLLM and most servers) or `"max_completion_tokens"` (OpenAI's reasoning models reject `max_tokens`). Default: decided per backend, `max_completion_tokens` for `api.openai.com` and Azure OpenAI, `max_tokens` for every other backend. A backend's own `cap_field` wins over this. Set in config.json; the web interface keeps it. |
| `stream_usage` | no | `false` stops the router adding `stream_options.include_usage` to streamed chat/completions requests, for an engine that rejects it. Token counts for those streams are then estimated (`estimated` in the record). Default `true`. Set in config.json; the web interface keeps it. |
| `reference_pricing` | no | What a comparable cloud model charges, `{"input": …, "output": …}` in dollars per 1M tokens (0–10000 each). It charges no one and needs no `max_output_tokens`: the [Costs page](observability.md#costs-and-savings) uses it to show what this model's traffic would have cost on that cloud API. `cached_input` is accepted but not used (day totals don't keep cached tokens). For a cloud model you have configured, use `reference_model` instead, so its price is kept in one place. |
| `reference_model` | no | A configured model with a `pricing` whose price is this model's cloud price on the Costs page: `"reference_model": "gpt-5-mini"`. The price is read from that model, so changing its `pricing` changes the comparison too, and nothing is copied. It must name another configured model whose `pricing` charges something, and can't be set together with `reference_pricing`. In the web interface, renaming that model updates the reference. Deleting the model, or removing its price, makes each model compared with it keep its last price as `reference_pricing`. |
| `strict_token_count` | no | For keys with token quotas, admit a request only on a prompt its backend's tokenizer counted exactly (see `tokenizer`), so the quota hold (that count plus the output cap) is an upper bound, not an estimate. Every backend of the model needs a `tokenizer`. Requests the tokenizer can't count (media, token IDs, batches, endpoints other than chat and completions, llama.cpp with tools or other template fields) get **400** `exact_count_unavailable`, and a tokenizer that fails or can't be reached gives **503** `token_count_unavailable`. Each candidate (fallbacks too) is counted by its own tokenizer. Keys without quotas aren't affected. |
| `affinity` | no | `"session"` or `"prefix"`: keep related requests on one deployment so the engine's prefix cache serves them ([routing](routing.md#affinity)). Default `"off"`. |
| `affinity_slack` | no | With `affinity`: the preferred deployment is used while its load is at most the least loaded one's plus this. Default 2; 0 to 10000. |
| `canary` | no | `{"model": "other", "percent": 10, "keys": ["alice"]}`: that share of this model's chat and completions requests goes to `other` first, and this model takes over if it fails. `keys` (optional) limits it to those key names ([routing](routing.md#canary-and-shadow)). |
| `shadow` | no | The same shape: a copy of that share goes to `other` after this model has answered, and its answer is thrown away. Its usage is recorded as `(shadow)`, and a priced target costs money. |

### Prefix routes

A model named `local/*` matches any requested model that starts with `local/` followed by at least one more character.
The rest of the name goes upstream: `local/qwen3:8b` is sent as `qwen3:8b`, unless the backend sets `model`.

The router asks prefix-route backends for their models every minute, and right after config changes. The results are
listed in `/v1/models` as `local/<id>`, so clients show them in their pickers. An exact model with the same full name
takes precedence.

## Backends

| Field | Default | Description |
|---|---|---|
| `url` | *(required)* | The OpenAI base URL **including `/v1`**, exactly as you'd give it to an OpenAI SDK. It must be `http` or `https`, without a query, fragment or `user:password@` (put credentials in `api_key`). A trailing slash is removed. It is stored in one spelling: scheme and host in lower case, a default port (`:80`, `:443`) dropped (`http://GPU:80/v1` is `http://gpu/v1`), so one server written two ways is one backend. |
| `api_key` | *(none)* | Sent upstream as `Authorization: Bearer …`. `env:NAME` is supported; the variable must be set, or the config doesn't load. A key containing `"` or `\`, or shorter than 4 characters, isn't accepted. It's never shown in the web interface after saving. |
| `model` | *(requested name)* | The upstream model name, if it differs from the public name. |
| `priority` | `0` | Tier, 0–99. Lower tiers get all the traffic; higher tiers are only used when every lower-tier backend is down, cooling down, or full. |
| `max_load` | `0` (no limit) | Soft limit. Spill over: at this many requests in flight (through the router) plus queued (in the engine), new requests prefer other backends. When all are over it, requests still go through. |
| `max_concurrent` | `0` (no limit) | Hard limit on **sequences** in flight to this server (scheme, host and port), shared by every model, alias and key that reaches it (the smallest value configured for the server wins). A request counts as many as it asks the engine to generate at once: `n`, or for legacy completions prompts × `n` (prompts × `best_of`); an embeddings, rerank or score request counts its inputs (documents, pairs), and a moderation its texts (a list of content parts is one input), at most the whole limit (a larger batch waits for the server to be free rather than being refused). So set it to the engine's sequence capacity (vLLM `--max-num-seqs`, llama.cpp `--parallel`). A request asking for more than the limit doesn't go to this server: another backend or fallback that can take it does, or it gets **400** `too_many_generations`. Extra requests use another backend with room, or wait up to `queue_seconds`, then get **503**. |
| `organization`, `project` | none | Sent upstream as `OpenAI-Organization` / `OpenAI-Project` with this backend's key (a cloud key in several organizations or projects). Clients can't choose them: their own such headers are ignored (and `X-LLModelRouter-Applied` says so). Part of what the deployment is: two backends that differ only by project have their own health, cooldown, Responses state and attempts (they still share the server's `max_concurrent`); health checks and discovery send them too. At most 256 printable characters. |
| `disabled` | `false` | Drained: no new requests. In-flight requests finish. |
| `unsupported` | none | Judged on what is sent (the model's defaults and overrides applied), before availability: a cooling backend that can serve the request is probed rather than the request refused. Request features this deployment can't serve: `"tools"`, `"vision"` (images in the input), `"structured_output"` (`response_format` / `text.format` `json_schema`), `"strict_tools"` (a function tool with `"strict": true`: schema-constrained arguments; a server can support tools but not this). Requests using one skip it, so another backend or a fallback serves them; if none can, **400** `unsupported_feature`. Set in config.json; the web interface keeps it. |
| `endpoints` | all | The endpoints this deployment serves, as they appear below `/v1` (`["/chat/completions", "/completions"]`): requests to any other skip it before availability, so a route can mix a chat-only server with one that also serves `/responses` or `/embeddings`. Each must be an endpoint the router forwards (built in or in `extra_endpoints`). If no backend of the model (or a fallback) serves the endpoint, **400** `unsupported_endpoint`. Set in config.json; the web interface keeps it. |
| `engine_fields` | `[]` | Engine-only request fields to let through to this backend: `priority`, `chat_template`, `lora` and the others listed in [security.md](security.md#engine-extension-fields). The router removes them from requests otherwise (said in `applied`); a name not on that list is refused at load. For engines and callers you trust; the dashboard keeps it while the backend's URL stays the same. |
| `lenient_finish` | `false` | This engine leaves `finish_reason` out of whole buffered answers: accept them as finished. Without it, a buffered chat or completions answer with a choice that has no `finish_reason` (or `""`) is relayed but recorded partial (`missing_finish`, `X-LLModelRouter-Partial: finish_reason missing`). vLLM, llama.cpp and Ollama send one; set this only for an engine that doesn't. Config only; the dashboard keeps it while the backend's URL stays the same. |
| `context_tokens` | `0` (unknown) | The deployment's context window. A request whose estimated prompt plus output cap doesn't fit skips it; if nothing fits, **400** `context_length_exceeded`. A chat, completions or Responses request without an output cap needs room for at least one token: the engine's own default output isn't known. An explicit `max_tokens: 0` on legacy completions (scoring the prompt) needs none. That one token is a floor, not the engine's own default output, which the router doesn't know: give the model a `max_output_tokens` ceiling to make the check exact. The startup log names models with `context_tokens` and no ceiling. |
| `check_model` | `true` | For a backend with a pinned `model`: that model must be in the server's `/models` list (its ids, or llama.cpp's `aliases`), checked every 60 s and after a reload, or this route's backend is marked `model_missing` (not counted by `/ready`; requests still go to it). A list fetched before a newer successful answer doesn't count, and another route on the same deployment with `check_model: false` isn't affected. A list that's empty, missing or not a 200 decides nothing: the model then doesn't count for `/ready` until a list shows it or a request to it succeeds with a 2xx (rechecked every 15 s; a rejected request, like a 400, doesn't count). A well-formed empty list (`"data": []`, a 200) after the model was verified makes it unverified again: it doesn't count for `/ready` until a later list shows it or a request to it succeeds, though requests still go to it. Set `false` for a server whose list is incomplete. |
| `hosted_resources` | `false` | Let requests to this backend refer to the provider account's hosted files and vector stores (`file_id` in Chat file parts or Responses `input_file`/`input_image` items, `file_ids`, `vector_store_ids` in `file_search` tools, a Code Interpreter `container` id or a passed-back
| `provider_tools` | `false` | Let Responses requests to this backend ask the provider to run tools itself: any tool not of type `function` or `custom` (`mcp` with its `server_url`, `web_search`, `file_search`, `code_interpreter`, `image_generation`, …). Such a tool connects wherever the request says, from the provider's network, which the router can't check (`media_urls` doesn't reach it, and `hosted_resources` is about stored ids, not about running tools). Without it such a request goes only to a backend (or fallback) that has it, else **400** `provider_tools_not_allowed`. Set it for a provider you trust to restrict where its tools connect. The dashboard keeps it while the backend's URL stays the same. |
| `auth_probe` | `false` | Recovery for a provider that doesn't let its key list models. After the backend's key is refused (a 401 on a request), it is out of `/ready` until something shows the key works again: a request that succeeds, or a model list the server returns for the key, which the router asks for every 15 s once the 5-minute cooldown is over. A provider that answers that list with 403 or 404 can't show it, so without traffic (a load balancer trusting `/ready` sends none) the backend stays out. With `auth_probe: true`, once such a list has failed to decide, the router sends a 1-token chat request (`max_tokens: 1`, "ping") for the backend's pinned model with its key about once a minute while it stays refused; a chat answer makes it ready again (at least one choice, each usable as a client's answer is checked: an empty or null choice doesn't count). A probe takes one of the server's `max_concurrent` slots without waiting (a full server is probed the next minute instead), isn't sent for a backend no longer in service, probes are sent one at a time, and only a whole chat answer (a JSON object with `choices`, at most 64 KB, without `error`) counts: an empty, HTML, truncated or error 2xx leaves the key refused (logged at most once a minute). It isn't recorded as usage, but on a paid provider each try costs a token. Needs a pinned `model`. The request spells its cap as the backend's requests do (`cap_field`), and a backend whose `endpoints` leave out `/chat/completions` can't set it (the config is refused). Without it, send one real request to the model to bring it back. The dashboard keeps the setting while the backend's URL stays the same. |
| `tokenizer` | none | Count chat and completions prompts with the engine's own tokenizer instead of estimating them: `"vllm"` (POST `/tokenize` with the messages and the request's template controls: `tools`, `chat_template`, `chat_template_kwargs`, `continue_final_message`, `add_generation_prompt` (true unless the request says otherwise), `add_special_tokens`, `documents`) or `"llamacpp"` (POST `/apply-template`, then `/tokenize`; a request with any of those controls, or `functions` or `response_format`, is estimated instead, since llama.cpp's template endpoint can't apply them). The count decides `max_prompt_tokens`, `context_tokens` and token-quota holds. A count is kept small and checked like a request: at most one per request, for the first candidate that can serve now (enabled, not down, not cooling; fallbacks and later candidates estimate), only while the request is planned, only if the key is still allowed and the backend still in service, within `max_request_seconds` (and 3 s), at most 2 at a time per server, with the answer (at most 4 MB) reserved in `max_buffered_mb` and read for its count only. The key and backend are checked again just before each POST (after waiting for the per-server limit, and between llama.cpp's two calls), so a key revoked meanwhile has nothing more sent; vLLM's completions count gets `add_special_tokens`, a positive `truncate_prompt_tokens` caps the count (generation keeps that many) and any other value (`-1`) is estimated; llama.cpp tokenizes with special tokens (`add_special`), as generation does. Sent with the backend's key to the server's root (`/v1` removed from the URL). Prompts with media (they still count `media_tokens`), token IDs (already exact) and completions batches are measured as before. A count that fails (no endpoint, an error, a timeout, the budget) falls back to the estimate and is logged at most once a minute; it never refuses a request. So a quota hold or a context check made with a tokenizer is still an estimate when the count wasn't made (and for fallbacks, later candidates and media): not an upper bound (see [keys-and-limits.md](keys-and-limits.md)). Records show `tokenized` (and `tokenize_failed`); `llmodelrouter_tokenize_total` counts them. A count that was due but never sent (the per-server limit busy, no time, the body budget, the key or backend refused meanwhile) is `tokenize_skipped` instead, and what a count sends and reads is reserved in `max_buffered_mb` before it is allocated. Set it for local vLLM or llama.cpp servers; cloud providers have no such endpoint. The dashboard keeps it while the backend's URL stays the same. |
`container_id`, a Chat assistant message's kept `audio` `id`, a saved prompt (Responses `prompt.id`) and anything in its `variables`, an image edit's `images` and `mask`, a custom voice (`voice` or a Chat request's `audio.voice` given as an object rather than a built-in voice's name); not a function tool's own schema). Every API key of the router reaches the same account with the backend's credential, so the router can't keep one key's files from another: such references get **403** `hosted_resource_not_allowed` unless this is set. Set it for an account all keys may share; give tenants that mustn't share files their own backend `api_key` instead. |
| `state_domain` | none | A name for the provider account this backend's stored Responses state lives in (1–64 letters, digits, `.`, `_`, `-`). Without it the account is identified by URL, key and scope, so rotating the key makes the router forget who created each stored response: without `strict_state` any key may continue it, with it nobody may. To rotate a key: set `state_domain` (and reload: ids recorded so far move to it, logged), then change `api_key`. The old domain stays an alias of the name (saved with the owners), so requests still on the previous config, or the backend without the name again, find the same owners. Saving a model in the dashboard or through `PUT /admin/config` keeps a backend's `state_domain` (same model and URL); removing one is a config.json edit. Backends of one account may share a name; different accounts must not. Every backend on one account (same URL, key, organization and project) must have the same `state_domain`, or none: two names for one account, or one backend named and another not, is refused at load, since the router would take them for two state stores and refuse valid continuations. |
| `weak_key_ok` | `false` | Accept an `api_key` too weak to keep out of answers (under 8 characters, or under 12 that are all letters: a local server's short password). Such a key isn't masked in successful answers, so what that server echoes reaches clients. Without this, such a key is refused when the config loads. Better: give the server a long random key (`openssl rand -hex 24`) |
| `resource_group` | none | A name for the GPU or machine behind this URL when several URLs (ports, services) share it: `max_concurrent` and the queue then count per group instead of per server origin, and the strictest limit in the group applies. A server (scheme, host, port) belongs to one group, the same in every model (else the config is refused). Moving a server to another group while it has requests in flight is postponed: an edit to config.json is retried every 2 s until it's idle (the log says so once); a change from the admin API is refused with **409** `config_busy` and config.json is left as it was. Requests that started before the move take their slot in the new group. |
| `cap_field` | model's | The output-cap field this backend reads (`max_tokens` or `max_completion_tokens`), over the model's `cap_field`: on a route mixing a local engine and OpenAI, each gets its own. Set in config.json; the web interface keeps it. |
| `metrics` | `"auto"` | `"auto"` scrapes engine metrics and health-checks the server; `"off"` only health-checks it through `/v1/models`. One deployment (same URL, key and model served: an unpinned route `m` and an alias pinned to `m` are one) has one health check, so its routes must agree on `metrics` and `metrics_url`, or the config is refused. |
| `metrics_url` | *(derived)* | Where the metrics live. The default is the backend URL with `/v1` removed, plus `/metrics`, for example `http://host:8000/metrics`. The backend's `api_key` is only sent to it when it has the same scheme, host and port as `url`. |

Two routes can point at the same server (same URL, upstream model and key). They then share its runtime state
(in-flight count, cooldown, health), which reflects the real load on that server. Routing settings (`disabled`,
`priority`, `max_load`, `metrics`) stay per route: draining one alias doesn't drain the other.

## Request parameters

`defaults` and `overrides` are JSON objects of top-level request fields. The fields the router itself reads are
type-checked when the config loads: output caps (`max_tokens`, `max_completion_tokens`, `max_output_tokens`) must be
whole numbers ≥ 1, `n` 1–256, `store` and `background` booleans (null is always allowed, to remove a field). They apply to `/v1/chat/completions`,
`/v1/completions` and `/v1/responses`, **not** to embeddings, audio or images.

- **Defaults** fill in fields that are missing or `null`. If both the client's value and the default are objects,
  such as `chat_template_kwargs`, they're merged recursively and the client's values win. A default that adds nothing
  new isn't reported as applied.
- **Overrides** always apply. Objects are merged recursively, with the override winning. A value of `null` removes the
  field from the request.
- On chat, `max_tokens` and `max_completion_tokens` are **one field**: a default cap in either
  spelling yields to a client cap in either, and an override cap (or `null`) replaces the client's cap in either, so
  the backend gets one cap, the override's. An override `n_predict: null` removes the cap as `max_tokens: null` does
  (the ceiling then applies), and `n_cmpl: null` removes `n`. One defaults or overrides block giving both spellings
  with different values is refused at load.
- A field the endpoint doesn't read isn't applied (per endpoint): `max_tokens`,
  `max_completion_tokens` and `n` aren't sent to `/v1/responses`, `max_completion_tokens` and `max_output_tokens`
  aren't sent to legacy `/v1/completions` (which reads only `max_tokens`), `max_output_tokens` isn't sent to chat.
  The record says "skipped default max_tokens (not a /responses field)". To cap every endpoint, use the model's `max_output_tokens` ceiling, which
  sets each endpoint's own field.
- `model`, `stream` and `stream_options` are managed by the router and can't be set.
- Each request's record says what changed, for example `"applied": "default max_tokens, override temperature"`.
  You can see this in the request details and the Playground.

Common recipes:

```jsonc
"defaults":  { "chat_template_kwargs": { "enable_thinking": false } }   // Qwen/vLLM: answer directly unless the client asks to think
"defaults":  { "max_tokens": 8192, "temperature": 0.7 }
"overrides": { "max_tokens": 16384 }                                   // hard cap
"overrides": { "logprobs": null }                                      // strip a field a backend rejects
```

## Alerts

```jsonc
"alerts": {
  "format": "json | ntfy | slack | discord | telegram",
  "url": "https://…",                  // not used for telegram
  "telegram_token": "env:TG_TOKEN",    // telegram only
  "telegram_chat": "123456789",        // telegram only
  "events": ["backend_down", "backend_up", "quota_reached", "advice", "key_ip_refused"]   // omit or [] for all except advice
}
```

| Event | When |
|---|---|
| `backend_down` | A backend has failed its health check for 15 seconds, so short blips are ignored. Sent once per outage. |
| `backend_up` | A backend that triggered a down alert is answering again. |
| `quota_reached` | A key hit its daily or monthly token quota. Sent at most once per key per day. |
| `advice` | New warning or critical [advice](advisor.md), for example runaway answers or tool calling not enabled on a backend. Sent at most once per advice per day. **Opt-in:** only sent when listed in `events`. |

| Format | What is sent |
|---|---|
| `json` | `POST {event, title, message, time, source}` as JSON, for any webhook receiver |
| `ntfy` | A plain-text body with `Title` and `Tags` headers, for ntfy.sh or self-hosted ntfy |
| `slack` | `{"text": "*title*\nmessage"}` to an incoming-webhook URL |
| `discord` | `{"content": "**title**\nmessage"}` to a channel webhook |
| `telegram` | `sendMessage` through the Bot API (`telegram_token`, `telegram_chat`) |

The web interface (Settings → Alerts) has a **Send test alert** button. `url` and `telegram_token` are treated as
secrets: they're never sent back to the browser.

## Machines

A machine is a computer that self-hosted backends run on. Its cost is fixed: it accrues every hour,
busy or idle.

```json
"machines": [
  {"name": "gpu-one", "hosts": ["192.0.2.10"], "hourly_cost": 0.38, "since": "2026-09-01"}
]
```

| Field | Required | Meaning |
|---|---|---|
| `name` | yes | 1–64 letters, digits, `.`, `_` or `-`; unique |
| `hosts` | yes | 1–32 hostnames or IPs (no scheme, port or path), matched against the host of each backend URL, any port: vLLM on `:8000` and llama.cpp on `:9000` of one box are one machine. A host belongs to at most one machine. |
| `hourly_cost` | yes | Dollars an hour, 0–1000: hardware wear plus power. The machine editor works it out from the purchase price, years of use, watts and the electricity price: `price / (years × 8760) + watts / 1000 × price per kWh`. |
| `since` | no | `YYYY-MM-DD`: the machine costs nothing before that day |

A backend whose model has a per-token `pricing` is a cloud API: it's never counted on a machine, even on a listed
host. That's decided per model: other, unpriced models on the same server are still the machine's

In the web interface, the machine editor lists the hosts of your self-hosted backends (those of models with no
per-token price) to tick, so hosts aren't typed twice; only a host no backend uses now is typed.

## Validation rules (summary)

A config that breaks any of these is rejected on load, on reload and on save in the web interface. On reload, the
previous config stays active.

- Anything but exactly one JSON object (`null`, or data after the object).
- Unknown fields anywhere.
- Model names: empty, duplicated, containing spaces, or just `*`.
- A model with no backends.
- A backend URL that isn't `http(s)://host…`, has a query, fragment or credentials, or an invalid `metrics_url`.
- An `env:NAME` secret whose variable isn't set (backend keys, `admin_key` and `alerts` fields).
- The same backend (URL, model and `api_key`) used by several models with different `metrics` / `metrics_url`:
  it has one health state, so every use must agree on how it's checked.
- `metrics` other than `auto` or `off`.
- `priority` outside 0–99, or a negative `max_load` or `max_concurrent`.
- Fallbacks to unknown models, to the model itself, to prefix routes, or listed twice.
- The same backend twice in one model (same `url`, `model`, `api_key`, `organization` and `project`):
  it would get two turns in each rotation, a silent weight. Compared as the backend is reached: an
  omitted `model` and the model's own name are the same, and so are two `env:` variables holding one key.
- Reserved or invalid entries in `defaults` or `overrides` (`model`, `stream`, `stream_options`, `background`), or
  a value nesting objects in objects more than 16 levels deep:
  merging it into a request reads what lies under each matching level again. Arrays (a `tools` list, the schemas
  in it) are replaced, never merged, so they don't count; any value may nest at most 32 levels overall, how deep
  the hosted-resource check reads a request.
- Negative or huge `pricing`, or an `output` price without `max_output_tokens`.
- Settings outside their ranges: `cooldown_seconds` 1–3600, `max_body_mb` 1–1024, `stream_idle_seconds` and
  `response_header_seconds` 1–86400, `request_log_days` 1–90, `queue_seconds` 1–3600, `max_attempts` 1–20, `max_inflight` 1–100000, `max_connections` 16–1000000, `max_buffered_mb` 1–65536, `max_queue_per_server` 1–100000, `max_batch_inputs` 0–1000000 (top level and per model), `max_response_mb` 1–4096,
  `max_upload_seconds` 1–86400, `key_share` 0.01–1 (0 or
  omitted means the default). The same ranges apply in the web interface.
- Anything after the JSON object, or an `extra_endpoints` entry that isn't a plain path like `/tokenize`.
- An invalid `alerts` block: an unknown format or event, a missing URL, or missing Telegram fields; also an
  `env:` alert URL whose variable doesn't hold a valid http(s) URL (the error names the variable, never its value).
- An `error_detail` other than `summary`/`class`, a `cap_field` other than `max_tokens`/`max_completion_tokens`, or a
  `moderation_model` that isn't a configured model.
- A `trusted_proxies` entry that isn't an IP or CIDR, or only one of `tls_cert` / `tls_key`.
- A machine with a bad or repeated name, no hosts or more than 32, a host with a scheme, port or
  path, a host on two machines, an `hourly_cost` outside 0–1000, or a `since` that isn't a date. A
  `reference_pricing` value outside 0–10000.
- A `reference_model` that names the model itself, isn't a configured model, or names a model with
  no price, or one set together with `reference_pricing`.
- A `defaults` or `overrides` name that differs from its lowercase form (`"N"`, `"Background"`,
  `"MAX_TOKENS"`).
