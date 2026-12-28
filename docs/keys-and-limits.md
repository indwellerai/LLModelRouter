# Keys and limits

Every client uses its own API key. Create one per person or per app so usage, limits and logs stay separate.

## Keys

- **Format:** `sk-mr-` followed by 48 hex characters. The key is shown **once** when it's created.
- **Storage:** only the SHA-256 hash is stored, in `data/keys.json` (mode 0600), along with a short display prefix
  (`sk-mr-3f9a2b…`), the name, the creation time and the limits.
- **Hot reload:** the CLI, the web interface and hand edits all write to the same file, and a running router picks up
  changes within 2 seconds.
- **Unique names:** names are compared case-insensitively. Usage is aggregated by name for the dashboards and by key
  ID for quotas, so renaming a key keeps its quota counters.
- **Revoking** deletes the key. Requests using it get **401** immediately.
- **Expiry**: a key can have an `expires` time, after which its requests get **401** `key_expired`
  (with the date). Unlike a wrong key, this doesn't count as a failed guess for throttling. A request still waiting
  for a slot when its key expires is refused at dispatch, and nothing is sent. Its holder's own page
  (`GET /v1/me`, `/ui/me.html`) keeps answering and says the key expired, and warns two weeks ahead. Set it with
  `-expires` on `key add` (`30d`, `12h`, `2026-12-31` meaning valid through that day in the server's time zone,
  or an RFC 3339 time), in the key editor (**Expires**: the last day the key works), or through the admin API.
  `never` (or an empty value) clears it, and changing the date brings an expired key back. `key list` and the Keys
  page show it.
- **Rotation**: a new token for the same key (its id, name, limits and usage stay). The old token
  works for a grace period you choose, 0 to 7 days with 24h the default, so clients can switch without an outage.
  Its answers carry `X-LLModelRouter-Key-Rotated`, its records `prev_token`, and the Keys page shows when it was last
  used. Rotate with no grace after a leak. See [security](security.md#api-keys).
- **Allowed addresses**: `allowed_ips` (`-allow-ip` on `key add`, **Allowed addresses** in the key
  editor) limits a key to addresses or CIDRs. From elsewhere: **403** `ip_not_allowed`, and an alert. Behind a
  proxy, `trusted_proxies` must list it.
- **Batch API**: a key with `batches` (`-batches` on `key add`, **Batch API** in the key editor) may
  upload files of requests and run them as batches in the background, each request against the key's own limits and
  quotas ([batches](batches.md)).
- **Every change is logged** on the Activity page, from the dashboard, the API, the CLI or a hand
  edit of `keys.json`.
- **Changes reach waiting requests at dispatch.** A request waiting for a slot (or uploading) is checked against the
  key as it is when it is sent: revoked, **401**; the model no longer allowed, **404**; a token quota lowered (or
  raised) meanwhile, checked again by count, **429** `quota_exceeded` when the request no longer fits.
  A quota given to a key that had none sends nothing: **429** `quota_changed` with `Retry-After: 1`, so the client
  sends the request again and it is admitted under every quota rule (a cap, a charging unit, measured media and
  history, its costliest fallback held). `max_concurrent` and
  `rpm` are taken at admission and stay as they were for requests already admitted. A generation already running
  isn't stopped.

### Command line

```sh
llmodelrouter key add alice
llmodelrouter key add ocr-pipeline -models qwen,whisper -max-concurrent 8 -rpm 120 -daily-tokens 2000000
llmodelrouter key add debug-bot -log-bodies
llmodelrouter key add contractor -expires 2026-12-31   # works through Dec 31
llmodelrouter key add office-app -allow-ip 203.0.113.0/24 -allow-ip 2001:db8::/32
llmodelrouter key list
llmodelrouter key rotate alice -grace 24h   # new token; the old one works for 24 more hours (0 to 7d)
llmodelrouter key revoke alice          # by name or ID
```

All `key` commands accept `-config path` (or `LLMODELROUTER_CONFIG`) to find the data directory.

### In the web interface

**Keys → Create key** shows the new key with a copy button and setup snippets. **Edit** changes the name, allowed
models and limits; the key itself never changes. **Revoke** asks for a second click to confirm.

### Over HTTP

See [api.md](api.md#keys): `GET/POST /admin/keys`, `PATCH/DELETE /admin/keys/{id-or-name}`.

## Model access (allowlist)

| `models` | Meaning |
|---|---|
| empty (default) | Every model, including ones added later |
| `["qwen", "whisper"]` | Only these names |
| `["local/*"]` or `["local/phi*"]` | Any model whose name starts with the part before `*` |

The allowlist applies to requests (otherwise **404** `model_not_found`, as for an unknown model; the
process log says "model not in this key's allowlist"), to what `/v1/models` lists for the key, and to
**fallbacks**: a key never falls back to a model it isn't allowed to use. That keeps restricted keys away from paid
cloud models.

## Limits

All limits are optional; 0 means unlimited.

| Limit | Behaviour |
|---|---|
| `max_concurrent` | Maximum simultaneous requests for this key. Going over gets **429** (`rate_limit_exceeded`). Without it a key may hold `key_share` of the whole router (192 of the default 256), far more than a small GPU runs at once, so one busy client can fill that server and its queue while the others wait. Waiting requests are served first come, first served within their key's [priority](#priority): mark bulk callers `batch` so interactive users go first. For clients sharing a constrained server, also set each key's `max_concurrent` below the server's, or give an application that needs guaranteed room its own model or backend. |
| `rpm` | Requests per minute, over a sliding 60-second window. Model lists (`GET /v1/models`) count as requests too. Going over gets **429** with `Retry-After` set to when the oldest request leaves the window. |
| `daily_tokens` | Token quota per local day, resetting at midnight in the server's timezone. **429** with `Retry-After` until midnight. |
| `monthly_tokens` | Token quota per calendar month, resetting on the 1st. **429** with `Retry-After` until the 1st. |

### Priority

When a server is at its `max_concurrent`, requests wait for a slot. A key's `priority` decides the order:

| `priority` | Waits |
|---|---|
| `interactive` (default) | First, oldest first |
| `batch` | Behind waiting interactive requests. After 4 slots in a row go to interactive work while batch work waits, the next goes to the oldest batch request, so batch work always gets at least 1 slot in 5 |

Give pipelines, trading agents, OCR jobs and other bulk callers `batch`, so the people using the same GPUs aren't stuck
behind their backlog. Priority only changes the order of waiting requests: it never preempts a running generation,
and with no batch keys waiting the order is first come, first served, as before.

```sh
llmodelrouter key add ocr-pipeline -priority batch
```

In the web interface it's **Keys → Edit → Priority when a server is busy**. A batch key's usage records carry
`"batch": true`, and `llmodelrouter_queue_class_seconds{class}` shows how long each class waits.

- **Requests in flight count too:** while a request runs, it holds what it may use against the key's quotas: the
  prompt estimate plus its output cap, after its model's defaults, overrides and ceiling, times `n`, for the
  costliest model it may be served by (fallbacks included). Checking and reserving are one step, so concurrent
  requests can't pass on the same remaining quota. When it finishes, what it really used counts instead. Output
  caps that aren't whole numbers up to 10^15 are refused (400). The prompt part is an estimate (characters through
  a ratio learned per deployment, media at `media_tokens` each), not a count by the model's tokenizer: text much
  denser in tokens than what the ratio was learned on (another language, code, random strings) is held at less than
  it uses, so requests running together near a quota's end can go over it by that difference. A backend
  that sets `tokenizer` (local vLLM or llama.cpp) has a text prompt counted by its engine, but only for the first
  candidate that can serve, and only when the count succeeds in time: a busy, slow or failing count, a fallback,
  and media (`media_tokens` each) still use the estimate. So a hold is an estimate, not an upper bound, even with a
  tokenizer. Quotas are budgets checked at admission, made exact by the provider's
  usage afterwards, not a hard ceiling: requests in flight together can overshoot by their estimates' error. For a
  hard limit, enforce it outside the router too (a provider account budget, a separate billing control).
  A model can require the exact count: with `strict_token_count`, a key with token quotas is admitted
  only on a prompt its backend's tokenizer counted. The hold is then that count plus the output cap, an upper bound.
  A prompt a tokenizer can't count (media, token IDs, a batch, endpoints other than chat and completions) gets
  **400** `exact_count_unavailable`. A tokenizer that fails or can't be reached gives **503**
  `token_count_unavailable`.
- **A request belongs to the day and month it arrived in**: every quota check for it, on
  admission, when planning, and before each retry, reads its arrival day and month, which is also where its usage
  is counted. Its hold is dated by that day, so a request still running past midnight neither counts against the
  new day nor gets in through it. `Retry-After` is still measured from now.
- **A request must fit what's left**: it's admitted only if what it may use, added to what's used
  and held, stays within the quota (else **429** until the reset), and one larger than the whole quota gets
  **400** `quota_too_small`.
- **Work with unknown usage is charged**: a request that reached the backend but whose usage never
  came back (the client left, the answer was lost or too large, or, the connection failed after it
  was sent and no other backend answered, or, the backend's answer was a 502 or 504, any status above 500 except 503) is charged what it held against the quota, its
  prompt estimate plus output cap, marked `estimated` and `charged_hold`, so cancelling doesn't make work free.
  Keys without token quotas aren't affected. A request whose client left before anything was sent (or while the
  connection was still being made) reached no backend, and is charged nothing. The same
  holds when a time limit (`response_header_seconds`, `max_generation_seconds`, `max_request_seconds`) ran out
  before the router had a connection to the backend: nothing was sent, so nothing is charged (an earlier attempt that
  may have run still is).
- **Attempts that may have run are charged**: an attempt that failed after it was sent, or a
  failover after a 502 or 504 (any status above 500 except 503: 507, 520–524 and the like can come
  after the work too; vLLM and llama.cpp use 503 to refuse work before starting it. For priced models, all 5xx responses count because the provider's gateway may return them after work has completed), is flagged `uncounted_attempts` in the record (the backend may have billed work
  that isn't in the totals) and charged what the request held against the key's quotas, as `uncounted_tokens`,
  beside what the answer used. It isn't in `total_tokens` or `cost`: only the attempt that answered is. Keys
  without token quotas aren't affected. That hold is reserved before the next attempt is sent: if
  the key's quota doesn't cover the failed attempt and another one, the request stops with **429**
  `quota_exceeded` instead of failing over.
- **Priced models stop when usage can't be recorded**: while usage records are being lost (the
  usage file can't be written, or the write queue overflowed in the last 30 s), requests to a model with a price get
  **503** `usage_storage_failing` with `Retry-After: 30`, and such a model isn't used as a fallback. What they spent
  would come off no quota after a restart. Models without a price are served as before, and priced ones return once
  the usage file is writable again: the writer reopens it on its own every 5 s after a failure (and
  syncs it, so the disk took it), rather than waiting for the next record, which a router taken out of a load
  balancer for not being ready would never get. This is checked again before each attempt is sent, failovers included, so
  storage that fails while a request waits for a slot stops it too.
- **Quotas are still soft, but bounded:** a key with token quotas must cap what a generating request
  may produce: a request with no `max_tokens` to a model without `max_output_tokens` gets **400**
  `max_tokens_required`, rather than holding only its prompt and going over by whatever it generates. Keys without
  quotas are unaffected, and a model with an output price must have a ceiling anyway. A
  fallback that can't be counted (no cap, no `request_tokens` for images or audio, stored history of unknown size) is
  left out of the plan instead of refusing the request: the refusal comes only when no option is left. And
  `max_tokens: 0` on legacy `/v1/completions` (scoring a prompt with `echo`/`logprobs`, generating nothing) is a cap. A null value requests no limit. An embedding (or rerank, score) answer whose usage has only `total_tokens` counts that as its input, so it is
  priced. A model outside a key's allowlist answers **404** `model_not_found`, like an unknown one. A stream the client abandons before the usage report is
  estimated (marked `estimated`). Embeddings without usage are estimated from their input, and so is
  speech (`/audio/speech`, which answers with audio and no usage: its `input` text is charged, marked `estimated`;
  the audio isn't guessed from its size). Limits are per router process: two routers each enforce the full quota.
  Treat quotas as guard rails, not billing: for a hard spending limit, set a budget at the provider account too.
- **Images and transcriptions need `request_tokens`**: their work isn't text tokens. When the
  backend reports usage (gpt-image does), that is counted. When it doesn't, the model's `request_tokens` is counted
  for each result (each image, each transcription), marked `estimated` and `request_charged`, and it is also what is
  held beforehand. A key with token quotas gets **403** `quota_unmetered` on `/images/*`, `/audio/transcriptions`
  and `/audio/translations` for a model without `request_tokens`, so that work can't be free. Keys without quotas
  are unaffected. Moderations count only reported usage. Such work is charged its hold like text when
  it may have run without an answer (the client left after it was sent, or a gateway error came back), and also when the backend accepted it but its answer broke off or was over `max_response_mb`. On a priced model
  the journal's hold includes `request_tokens` per result for every key, with or without quotas, so a crash charges
  the same either way.
- **Stored history counts**: a Responses continuation (`previous_response_id`) makes the backend
  read the stored response's history again. The router remembers each stored response's size (its
  `total_tokens`) and adds it to the continuation's hold, its `max_prompt_tokens` check and its `context_tokens`
  check. The sizes are saved with the ownership table (they survive a restart), and a
  `conversation` counts its latest response's size. A response the router didn't see, or an `item_reference`, is
  estimated from what is sent, so it can go over by the history. (Unknown sizes are refused
  where they matter, `item_size_unknown`.) A conversation changes with every turn: its size is
  checked again when a turn is about to be sent, not only when it was admitted. Another turn in flight is 409
  `conversation_busy` (retry after it), and a conversation that grew while the request waited raises the hold by
  the difference, or refuses the request if it no longer fits its limits or the quota.
- **Priced work survives a crash**: each priced request gets a transaction id
  of the router's own (`tx` in its record; the client's `X-Request-Id` stays the record's `id`, and may be shared).
  Before an attempt on a model with a price is sent, its hold is appended to `data/ledger.jsonl` and synced to
  disk; the request waits for that, within its own time limit and only while the client is there (holds arriving
  together share one sync). A hold that doesn't make it in time is withdrawn and the attempt isn't sent. When the
  request ends, its record is written to the usage file and synced (not the best-effort queue other records
  use), and only then is the hold settled. At startup, a hold left open (the router was killed, crashed or lost
  power) is looked up by its `tx` in its own month's usage file; if it has no record it is charged, as a record
  of its own (`charged_hold`, status 500, `fail: router`; also `cost_partial` when the hold was for
  priced work, or is from an older version that didn't say: what it cost is unknown, not zero), and the journal starts over once those records are on
  disk. A usage file that can't be read leaves the recovery pending rather than charging twice. Rows of a usage file
  that can't be read at startup (cut off, damaged) count toward no quota; they're reported
  (`storage.replay_skipped`, `llmodelrouter_usage_replay_skipped`, the Advisor) rather than only logged. A journal with
  unreadable lines in the middle is charged for what can be read and kept as `data/ledger-corrupt-*.jsonl`. A line with an operation this router doesn't write (another version's, or damage) counts as unreadable
  too: kept, counted in `corrupt_lines`, never read as nothing. Priced models keep being served.
  While the journal can't be written, or a recovery is pending, priced models get **503** `usage_storage_failing`
  and aren't counted by `/ready`. The router retries every 5 s and serves them again as soon as it works: no
  restart needed. Free models don't use any of this: their records are still written without waiting, so a crash
  can lose their last ones.
- **A missing `keys.json`:** if the file disappears while the router runs, the keys already loaded keep working (so a
  mistake or a disk glitch doesn't lock every client out), but it's reported as a critical Advisor item
  (`keys_missing`), on `/admin/status`, and in the log every minute. Revoke keys with `llmodelrouter key revoke` or the
  web interface, not by deleting the file.
- **Rejections** are recorded in usage as status 429 with the reason, and a **quota alert** can be sent (at most once
  per key per day); see [configuration.md](configuration.md#alerts).
- **Raising a limit** takes effect on the next request.

The Keys page shows a meter for each quota (today and this month) that turns amber at 90% and red when the quota is
reached, plus the current requests-per-minute rate and the concurrency limit.

## Checking your own usage

Anyone with a key can see that key's own usage, limits and recent requests, without the admin key:

- **In a browser:** `http://HOST:4000/ui/me.html`, or `https://DOMAIN/ui/me.html` through the TLS proxy. Paste the
  key and the page shows:
  - the token quotas used today and this month, with when each resets
  - requests per minute and requests at once, against their limits
  - the key's priority
  - the models it may use, with the base URL to copy
  - 30 days of tokens per day
  - its last 25 requests, with any error under each

  The key is kept in the page's memory only: reloading asks for it again. The admin sign-in page links to it, and
  tells someone who pastes an API key there to go to it.
- **From code:** `GET /v1/me` with the key as a bearer token ([api](api.md#client-api-v1)).

Neither counts against the key's `rpm` or `max_concurrent`, so checking why requests are refused never makes things
worse. What a key holder sees leaves out the router's network: backend URLs, IP addresses and backend host names
are replaced with "backend" in error text, and upstream IDs and per-attempt details aren't shown.

## Request logging (debugging)

Turn on **Log request and response bodies** for a key (the Keys editor, `-log-bodies`, or
`PATCH {"log_bodies": true}`) to keep that key's full traffic:

| Stored | Details |
|---|---|
| Request | The client's JSON body as sent, before the router applies model parameters |
| Response | The full body for non-streamed requests. For streams, the assistant text is stitched together from the events |
| Reasoning | For streams, reasoning text (`reasoning_content` / `reasoning`) is stored separately |
| Multipart | Field values and file names and sizes; **never the file contents** |

- Entries go to `data/bodies/YYYY-MM-DD.jsonl`. The directory is mode 0700 and the files 0600.
- Each body is capped at 256 KB and marked as truncated if longer. An entry is written as one line of at most 8 MB,
  without escaping `<`, `>` and `&`, and everything that reads
  the log (an entry by id, the list, replays) takes lines that long.
- Files older than `request_log_days` (default 7) are deleted at startup and every hour.
- **Viewing:** on the Requests page, open a request and click **View request & response**, or use
  `GET /admin/bodies/{id}`.
- Keys with logging on show a **logging** badge.

Turn logging on only while debugging: prompts often contain private information.

## Built-in identities

| Name in usage | What it is |
|---|---|
| `admin · playground` | Requests from the web interface's Playground when run as admin. It has no limits and can use every model. |
