# How requests are routed

This page follows a request from the moment it arrives until the response is recorded.

```
POST /v1/chat/completions ─► authenticate key (bad key: IP throttled?) ─► max_inflight ─► endpoint allowed? ─► key concurrency
   ─► read body (JSON or multipart) ─► resolve model (exact, then longest prefix) ─► key allowed?
   ─► quotas & rate limit ─► plan attempts
   ─► for each attempt (max_attempts, retry budget): reserve slot under max_concurrent (or queue)
        ─► build body (model name, parameters, stream usage) ─► send
        ├─ connection error / 502-504 and attempts left (and the request is safe to replay) → mark backend failed, try next
        ├─ 401 (the backend refused the router's credential) → 5 min cooldown, try next; none left → 502
        ├─ 500 → returned as is (3 in a row within a minute cool the backend down;
        │        a stream's in-band server error counts the same)
        ├─ 404 on a prefix route → try the next backend of the route
        ├─ 404 "model not found" on an exact name → set that deployment aside, try the next
        ├─ other 4xx → return it to the client as is (never retried)
        └─ success → relay (streaming event by event), capture usage
   ─► record usage (tokens, cost, timing, backend, applied parameters, fallback)
```

## 1. Authentication and limits

- The key comes from `Authorization: Bearer sk-mr-…`. A missing or unknown key gets **401**.
  An IP with too many failed attempts gets an immediate **429** for a moment; see [security.md](security.md#throttling).
- Only **inference endpoints** are forwarded (see [api.md](api.md#client-api-v1)); any other `POST /v1/…` gets
  **404** `unsupported_endpoint` unless it's listed in `extra_endpoints`.
- The key's **max concurrent** limit is checked before the body is read. If it's reached, the request gets **429**.
- After the model is known, the key's **token quotas** (daily or monthly) and **requests per minute** are checked.
  If a limit is reached, the request gets **429**, a `Retry-After` header and a clear message, and the rejection is
  recorded in usage.

See [keys-and-limits.md](keys-and-limits.md).

## 2. Reading the request

- **JSON** (almost everything): the router reads the body (up to `max_body_mb`, otherwise **413**; a body that stops
  arriving for 30 seconds gets **408**) and only looks at
  `model` and `stream`. Everything else is passed through untouched.
- **Multipart** (`/v1/audio/transcriptions`, `/v1/audio/translations`, image edits): the form is parsed only to read
  the `model`, `stream`, `n` and `prompt` fields (one of each, or **400** `invalid_form`). Every part, including files,
  is forwarded byte for byte, with only the model field rewritten for each backend. A form is checked
  like JSON: `n` (1–256) counts against `max_concurrent` (**400** `too_many_generations` if no backend can run that
  many), `prompt` counts against `max_prompt_tokens`, `context_tokens` and token quotas, and the rebuilt form is
  reserved against `max_buffered_mb` before it is built.
- If `model` is missing, the request gets **400**.

## 3. Resolving the model

1. An **exact** model name wins.
2. Otherwise, the **longest matching prefix route** (`name/*`) is used, and the remainder becomes the upstream model
   name. The remainder can't be empty: `local/` doesn't match `local/*`.
3. If nothing matches, the request gets **404** (`model_not_found`). On a prefix route, once its backends have listed
   their models (discovery), a name none of them lists gets **404** too, and discovery is refreshed (at most every
   10 s), so a model pulled a moment ago works on the next try. Only lists from the route's current backends count:
   after a reload that changes them, a name is refused again only once every new backend has answered discovery
   (until then it is tried), and `/v1/models` never shows what an old backend listed. Routes with a backend that pins `model` accept any
   name.

Then the key's model allowlist is checked. If the model isn't allowed, the request gets **404** (`model_not_found`),
exactly as for a model that doesn't exist, so a key can't probe for
the names of models it may not use.

## 4. Planning attempts

The router builds an ordered list of backends to try:

1. The model's own **enabled** backends, sorted by these rules in order:
   1. **Available** before unavailable. Unavailable means it failed recently (in cooldown) or its health check says
      it's down.
   2. **Its model there** before known missing: a deployment marked `model_missing` (a 404
      `model_not_found` answer, or, with `check_model`, its server's `/models` list lacks the model) ranks after
      every one that has it, so it doesn't take a request (or, with `max_attempts: 1`, answer it with a 404) while a
      working one is free. It is demoted, not left out: it still serves when nothing else can, and the mark clears
      as described in [failover](#6-failover-rules). `check_model: false` ignores the model list here too. This holds across the whole plan: known-missing deployments go after every other option, the
      fallbacks' included (step 2 below), so they can't use up `max_attempts` before a working fallback is tried.
      When nothing is available, the single probe also prefers a deployment that has the model.
   3. **Under `max_load` and `max_concurrent`** before full. Load is the router's in-flight requests to that backend
      plus the engine's queue, when the metrics are fresh. A backend that answered 429 recently, or is in
      **slow-start**, counts as full too: for 30 s after it comes back (health checks up again, or a probe ended its
      cooldown) it takes 1 request at once before the others are preferred, growing to 10, then no limit. A model's
      only backend is still used. The ramp is checked again when a request takes its slot (as
      `max_load` is): requests that picked the idle, recovering backend at the same moment don't all land on it while
      another has room.
   4. **Lower `priority` tier** first.
   5. **Least load** first, with ties rotated round-robin among the tied deployments only, so each leads equally often
      whatever else the model has in lower tiers. Here load is the **machine's**: every request the router
      has in flight to that server (or `resource_group`), for any model or key, plus the engine's queue, so a GPU
      busy with another model ranks behind an idle one.
   6. **Affinity** (when the model sets `affinity`): among the available deployments in the best tier,
      the one the request's session or prefix prefers goes first, if it isn't full and its load is at most the least
      loaded one's plus `affinity_slack` (default 2). Otherwise the order above stands (a *spill*). See
      [Affinity](#affinity) below.
2. Then, for each of the model's **fallbacks** (only if the key is allowed to use it), that model's enabled backends,
   sorted the same way. Fallbacks go one level deep: a fallback's own fallbacks aren't used.

Then the list is trimmed:

- Each deployment (URL + upstream model + key) appears **once**, even when several entries or a fallback point at it.
  The place goes to the first route that can serve the request there. A route that can't takes no place:
  one the request can't be prepared for (its `max_output_tokens` below the request's `min_tokens`, ...), or one a key
  with token quotas can't use (no output cap). A fallback on the same deployment is then still tried. An ineligible route
  isn't sent the prompt to count either (ROUTE-004). Its error is the answer only when no route can take the request.
- On a **prefix route**, backends whose discovered model list doesn't include the requested model are left out
  (backends that never answered discovery are kept).
- Backends that are **cooling down or marked down** are dropped whenever at least one other option is available. If
  every option is unavailable, only one is tried, as a **probe**: preferably one that is only cooling down (its
  server still answers health checks) rather than one that is down. **Only one request at a time** probes a cooling
  backend, and probes start at least 2 s apart (so a backend that fails fast isn't probed by every request); until
  the next one may start, other requests get **503** `backend_cooling` with `Retry-After` at once. A probe that gets
  a successful answer ends the cooldown for everyone; one that fails restarts it. A request error (400, 404, 422)
  only shows the server reachable, not that it generates: it leaves the cooldown running (the next
  probe may come 2 s later). For a success, headers alone aren't enough:
  the probe (and the cooldown) lasts until the stream shows generated output (or completes), or the whole valid body
  has arrived, so a server whose worker is stuck after sending headers doesn't get a burst of new work. Heartbeat
  comments, role-only chunks, a bare `[DONE]` and error events don't count, and neither does a choice
  ending `"error"` or `"abort"` with no output before it: the generation failed. A file or audio answer counts once its
  first bytes arrive (its headers alone used to).
- Availability is checked again just before each attempt is sent: a backend that another request saw fail while this
  one was planned or trying an earlier option is skipped, not sent to without a probe. If that leaves nothing to try,
  the answer is **503** `backend_cooling`.
- A backend that answered **429** gets nothing more for its `Retry-After` (5 s if it sent none, at most `max_busy_seconds`, default 600 s): new
  requests go to other backends, or wait in the queue (`queue_seconds`) for the window to end. If every option is
  in such a window for longer than the queue allows, the answer is **503** `backends_busy` with `Retry-After` at
  once. It isn't marked failed. The window is checked again at the last moment before sending, after
  any wait for the ledger. A request whose backend answered someone else's 429 meanwhile gives its slot back and
  goes to another option or waits, and its success can no longer end that newer window.
- A candidate the request itself can't be sent to (a model's `max_output_tokens` below the request's
  `min_tokens`, …) is left out when another candidate, such as an authorized fallback, can take the request. The request gets that candidate's error only when every candidate has one. Before, the primary's error
  ended the request even with a fallback that could serve it.
- Outcomes are applied in order: a success only clears a backend's failure, cooldown or 429 state if nothing newer
  went wrong after that request was sent, so a slow old answer can't undo a fresh failure.

Disabled backends are never in the list. If the list is empty (every backend disabled and no usable fallback), the
request gets **503** (`model_unavailable`). When **every** backend in the list (fallbacks included) is failing its
health check, the request fails fast with **503** (`backend_down`, `Retry-After: 10`) and a message naming the host,
since when, and why. Trying anyway would only make the client wait out connect timeouts for a certain error.

**Stored Responses state.** A `/v1/responses` request with `previous_response_id` or `conversation` only works on
the server that stored that state, and the router doesn't track which one that is. It's forwarded when every backend
that could serve it (fallbacks included) is one server, and otherwise refused with **400** `unsupported_parameter`
(send the history with `store: false` instead). Only backends that serve `/responses` count.

The backend sees the router's provider credential, not the caller's key, so it can't keep one key from continuing
another key's stored state. The router does: it remembers which key created each response,
conversation and output item it relays, per upstream (base URL and credential; 100,000 at most, in
`data/state-owners.json`). A request whose `previous_response_id`, `conversation` or `item_reference` input names one
another key created gets **403** `state_not_owned` (items are recorded as streams create them, too). More than 1,024
stored references in one request get **400** `too_many_references`, and an `item_reference` counts as stored state
for the several-deployments rule above. The check runs on what each attempt sends, so a model's defaults
are covered too. Ids the router never saw (created outside this instance, forgotten, or created at the provider directly) are
refused too (`strict_state`, on by default): an id forgotten past the 100,000, or created in the
2 s before a crash (owners are saved in batches), is usable by no key rather than by every key. The 100,000 are
for every key together, but a full store forgets the oldest id of the key holding the most: a key with
no more than its even share (100,000 over the keys with ids) never loses one to a busier key. If clients need
conversations that last,
have them send the history with each request rather than rely on stored state. `strict_state: false`
lets unknown ids through (one user, or state made outside the router). Evictions are counted (`llmodelrouter_state_owners_evicted_total`): if it grows, continuations of older conversations will be refused. An unreadable `state-owners.json` is moved aside (`.corrupt-…`) and reported as a
storage error, not silently emptied. A backend's domain is its URL, key and scope unless it has a `state_domain`:
set one before rotating the key (see configuration), or the stored ids become unknown. For strict separation between tenants, give each its own provider account
(another backend `api_key`).

Each request uses the routing snapshot that was current when it arrived: a config change (a new priority, a new
limit) applies to new requests, while requests already in flight finish with the plan they started with. A drain
is the exception: just before each attempt is sent, the router checks the current config, and a
backend disabled or removed from that model since the request arrived (while it uploaded or waited for a slot) is
skipped: the request fails over, or gets **503** `backend_draining` if nothing is left. Work already sent is left to
finish. The check is made again after the attempt's waits (a priced request's ledger hold, a
conversation's turn), as the last step before the request is sent: a hold written for an attempt stopped there is
withdrawn. Once a backend is disabled and nothing is in flight there, `/admin/status` shows it `drained`: nothing
more starts on it, and it can be stopped.

### Hard concurrency limit (`max_concurrent`)

`max_load` is a preference: when every backend is over it, requests still go somewhere. `max_concurrent` on a
backend is a hard limit on requests in flight to that **server** (scheme, host and port), shared by every model,
alias and key that reaches it (the strictest value configured for the server wins): two model names on one llama.cpp
server with 4 slots share those 4. When a backend is at its limit, the request tries another backend with room; when none has room, it
waits for a free slot for up to `queue_seconds` (default 30) and then gets **503** `backends_busy` with
`Retry-After: 5`. At most `max_queue_per_server` (default 64) requests wait for one server at once; more get
`backends_busy` immediately, so one saturated GPU can't hold all of `max_inflight`. While waiting, a request
re-checks health on every poll: it never takes a slot on a backend that went down, and if every candidate becomes
unavailable it gets **503** `backend_down`. A client that gives up while waiting is recorded as 499 and never takes a slot.
The wait is first come, first served on each server (or `resource_group`): a request arriving while
others wait queues behind them, and a freed slot goes to the one waiting longest, even when it needs several (`n`,
`best_of`) and a smaller one behind it would fit. It's handed over at once: a slot given back wakes
the oldest waiting request, and each one served wakes the next. The order is by the key's priority: the next slot
goes to the oldest waiting interactive request, and to the oldest batch one after 4 interactive slots in a row while
batch work waited, or when no interactive request waits ([keys and limits](keys-and-limits.md#priority)).
A request waits in the queue of every server it could use and
takes whichever serves it first; a server that goes down or answers 429 for it holds nobody else up meanwhile. It counts toward `max_queue_per_server` at every server it waits for (and in `llmodelrouter_server_waiting`),
not only the first: a server whose queue is full isn't joined, and when all of them are full the request gets
`backends_busy` at once. Use it for engines with a fixed number of
slots (llama.cpp `--parallel`), which otherwise queue internally or fall over.

### Spill-over race protection

Many requests can arrive at the same instant, for example 24 OCR workers. Just before sending, each attempt
**reserves** a slot on its backend and re-checks `max_load`. If the backend has just become full and a later attempt
still has room, the router releases the slot and moves this backend to the end of the list. The `max_concurrent`
reservation is atomic, so it can never be exceeded. This keeps bursts within
the limit instead of piling onto one backend.

Planning stops as soon as the request is over: checked before each candidate, a client that left
ends it (recorded as 499) and a spent `max_request_seconds` answers **504** `request_timeout`, before anything is
reserved or sent. Candidates are checked against the request as each one would send it (its model's defaults and
overrides applied), merged once per distinct set of parameters: a fallback chain of models with equal defaults
merges a large request once, not several times per model.

## 5. Building the body for each attempt

The body is rebuilt for every attempt, because each attempt may go to a different model:

- `model` is set to the backend's upstream name (`backend.model`, or the requested name or prefix remainder).
- Before any attempt, models with a **prompt limit** (`max_prompt_tokens`) are skipped if the prompt they would
  actually receive (their own defaults and overrides applied) is estimated above it, using that model's own
  characters-per-token ratio. Token-ID prompts (`[1, 2, …]`) count one token per ID. If none is left, the client gets
  **400** `context_length_exceeded`.
- The **attempt's own model's** `defaults` and `overrides` are applied, for chat, completions and responses only.
  Then its **output ceiling** (`max_output_tokens`), if set, on the field the endpoint reads (`max_tokens` or
  `max_completion_tokens` for chat, `max_tokens` for completions, `max_output_tokens` for responses; another
  endpoint's spelling doesn't count as a cap). Larger client caps are lowered to it, a cap that isn't a whole number
  gets **400**, a missing cap is
  added, and caps of 0 or below (some engines read `-1` as "unlimited") are replaced by it. A cap that isn't a number
  gets **400**.
  A fallback to a cloud model therefore never receives Qwen-specific parameters.
- For streamed chat and completions, `stream_options.include_usage` is turned on so the backend reports token counts.
  If the client didn't ask for usage itself, the extra usage-only chunk is removed before it reaches the client, so
  clients see exactly what they asked for.

See [configuration.md](configuration.md#request-parameters) for the parameter rules.

## 6. Failover rules

| Upstream result | What the router does |
|---|---|
| Connection error, timeout, DNS failure | Marks the backend failed (cooldown), tries the next attempt. On an endpoint with side effects (see below) only when the request surely never arrived (refused, unreachable, DNS, or, a certificate the router refused: verification ends the handshake before anything is sent; also any failure before the request had a connection, such as a TLS handshake that timed out); otherwise **502**, not retried |
| HTTP 502/503/504 (and other codes above 500) with attempts left | Marks the backend failed, reads up to 4 KB of the error (for at most 2 seconds), tries the next attempt. A 504 on an endpoint with side effects isn't retried (the gateway may have let the backend finish) |
| HTTP 501 | The server doesn't implement that operation (a chat-only server asked for `/responses`): it doesn't mark the backend failed (its other endpoints may work) and always tries the next attempt, since nothing ran. On the last attempt it is returned to the client |
| HTTP 500 | Returned to the client, **not** retried: a 500 is as often caused by the request (a template or tool-schema error) as by the server, and replaying it would repeat the failure everywhere. Three 500s in a row from one backend within a minute put it in cooldown; one bad request can't. A stream that started (200) and then reports a server error in-band (`{"error":{"code":500}}`, `"type":"server_error"`, `response.failed` with a server code) counts as a 500; an in-band rate limit counts as a 429; an in-band client error (`invalid_request_error`, a 4xx code) or an unclassifiable one doesn't count. A stream's 200 headers alone don't clear a backend's failure count: how the stream ends does. Only a stream that completed, or that generated until its client stopped reading, counts as a success; one that ended in an error event of another kind, was cancelled before any output, or was cut off by the router leaves the backend's health as it was. |
| HTTP 404 on a prefix route with attempts left | Tries the next backend of the route (the model may live elsewhere); no cooldown |
| HTTP 404 on an exact name whose body says the model doesn't exist (`code: "model_not_found"`, vLLM's "The model … does not exist", Ollama's "model … not found") | That deployment (the server, key and the model it serves: two exact routes on one server without a pinned `model` are two deployments, so one's missing model never marks the other) lost the model (removed, renamed) while its server carries on: it cools down and is marked `model_missing` (not counted by `/ready`, health state `model_missing`), and the next attempt is tried if there is one, else the 404 is returned. This holds for a model's only deployment too. A route's pinned `model` is its own: an unpinned route and an alias pinned to the same model share the deployment, and each sends its own spelling. The mark clears when the deployment answers successfully again, or when its `/models` list (asked every 15 s while marked) has the model again. Any other 404 is the request's own and is returned |
| The retry budget stops failover | If the last backend tried answered 429, the client gets **429** `upstream_rate_limited` with its `Retry-After`; otherwise **503** `retry_budget_exhausted` (`Retry-After: 1`), saying the other backends weren't tried |
| HTTP 502/503/504 on the last attempt | Returns it to the client (and marks the backend failed) |
| HTTP 401 | The router's own key for that backend was refused: the next attempt is tried (another backend has its own key), and the backend cools down for 5 minutes. On the last attempt the client gets **502** `upstream_auth_failed`, never the 401 (that would say the client's key is wrong) |
| HTTP 429 | The backend counts as busy for its `Retry-After` (5 s without one, at most `max_busy_seconds`, default 600). When replaying is safe (see below) and an attempt is left, the next one is tried; otherwise the 429 is returned to the client unchanged |
| HTTP 403 | Returned to the client unchanged. The backend is not marked healthy and its cooldown is kept. One whose error code says the router's credential may not use the model (`model_access_denied`, `model_not_allowed`, `model_permission_denied`, as `error.code` or a top-level `code`; the message isn't read) cools that deployment down (a probe checks it again later) and the next attempt is tried; on the last attempt the 403 is returned as before. Nothing ran, so this doesn't depend on replay safety |
| Other HTTP 4xx | Returns it to the client unchanged and never retries: it's the request's problem, not the backend's |
| HTTP 3xx | Never followed (the backend key would go wherever it points), and never relayed without its `Location`: the backend is marked failed ("check the backend's url"). A redirect doesn't prove nothing ran (a 303 can point at the result of work done), so it is tried elsewhere only when replaying is safe (see side effects below), and counts as possibly run (`uncounted_attempts`; on counted work the hold is charged, last attempt too). Otherwise, or on the last attempt, the client gets **502** `upstream_redirect` |
| Success | Clears the backend's cooldown and relays the response |
| The client disconnects while waiting | Stops. The upstream request is cancelled too, which frees the GPU. Recorded as status 499. |

If every attempt fails, the client gets **502** (`upstream_unavailable`) with the last error.

**Side effects.** Sending a request again costs nothing but compute on chat, completions, embeddings, moderations,
rerank/score and audio. On an OpenAI-hosted backend (`api.openai.com`, Azure OpenAI), where accounts may store chat
completions by default, a chat request counts as stored unless it says `store: false`. It doesn't on image generation (billed per image), on a Responses request that stores
state (anything but `store: false`) and on `extra_endpoints` (unknown): a connection that fails after the request was
sent may mean the work was done, so those aren't sent to another backend then, nor after any 5xx (a gateway's 502
doesn't prove the backend did nothing). A Responses request with hosted tools (MCP, web search, code interpreter,
file search, image generation: any tool not of type `function` or, `custom`, both of which the client runs) counts as having side effects even with
`store: false`. It's judged on what is actually sent, after the model's defaults and overrides. The router also never
lets Go's HTTP client resend a request on its own: every resend is an attempt it counts and budgets.

**Retry limits.** A request makes at most `max_attempts` upstream calls (default 3), failover included. On top of
that, the router has a shared **retry budget**: every new request earns 0.2 retries, plus 5 per second, up to 20
banked. When it's spent, requests return their first error instead of retrying, so an outage can't multiply
upstream traffic. Each model also has a budget of its own, half the size (10 banked, 2.5 per second),
and a retry takes from both: a model whose backends are failing uses up its own first, and leaves at least half of
the router's for the others. A fallback's retries come from the model that was asked for. The record's `attempts` and `attempt_errors` show what happened.

**Proxies.** `HTTP_PROXY` / `HTTPS_PROXY` apply to cloud backends only: backends on loopback, private or
link-local addresses, `localhost`, single-label names and `.local` / `.lan` / `.internal` names are always reached
directly.

**Timeouts:**

| Stage | Timeout |
|---|---|
| Connecting to a backend | 5s |
| TLS handshake | 10s |
| Waiting for the response to start | `response_header_seconds` (default 10 minutes). On timeout: **504** `upstream_timeout`, **no** failover (the next backend would repeat the same long answer), and the record gets `tokens_unknown`. A non-streamed answer only starts when it's finished, so long non-streamed answers hit this; streaming avoids it. A **stream** starts with its first output, so a stream that times out here counts against the backend like a 500: three in a row (each within this timeout plus a minute of the last) cool it down, and new requests go elsewhere. A timeout before the router even had a connection (a dial or TLS handshake that hung) is different: nothing was sent, so the backend is marked failed like an unreachable one, the next backend is tried (time and the retry budget permitting), and nothing is charged. |
| Streaming | Ended after `max_generation_seconds` (per attempt) and `max_request_seconds` (the whole request), which a config must set (`require_limits`; with `require_limits: false`, 0 means no overall limit). The stream is aborted when the backend sends no data for `stream_idle_seconds` (default 5 minutes). Only `data:` lines count: SSE comments (`: keep-alive`) and metadata lines (`event:`, `id:`, `retry:`) don't. The client gets an in-band `upstream_stalled` error and the backend goes into cooldown. |
| A non-streamed body after the headers | The same `stream_idle_seconds` between reads; then **502** and cooldown |
| A client that stops reading | Each write to the client must complete within 60 seconds, or the request ends. Also within `max_request_seconds` (plus 2 s to take the timeout error), and within 2 s once `max_generation_seconds` runs out: the backend's slot isn't held past the request's limits |
| One SSE line or event | At most 8 MB; a bigger one ends the stream with an in-band `upstream_event_too_large` error |
| The backend goes down (health checks) while a request is in flight | Requests to it that have had no data for 10 seconds are ended, not left waiting for TCP to give up: at once when the cause is definite (connection refused, model loading), and after the outage has lasted 30 seconds when it's timeouts (an overloaded server can miss a few checks, and a non-streamed answer is quiet until it's done, so ending it early would throw the work away). If the server comes back within that time, nothing is ended. Streams get an in-band `upstream_down` error; requests still waiting for a response fail over to the next backend or fallback. A request still receiving data is left alone, and an answer that already finished is never marked failed. |
| A stream that ends before the answer is complete | The client gets an in-band `upstream_incomplete` error, the record says "upstream ended the stream before finishing", and the backend cools down (as for a stall). An event whose data isn't JSON, or whose `tool_calls`/`function_call` aren't the shape SDKs read (a list of objects with a numeric `index` and string `id`, `type`, `name`, `arguments`), isn't passed on: the stream ends there with an in-band `upstream_invalid_event` error and the backend cools down. A buffered answer that breaks off mid-body (**502** `upstream_read_failed`), or a binary one (audio) cut off after it started, cools the backend down too. Rerank (an object with `results`, or a bare list), score and image answers must be JSON with their result list, like the others; an embedding must be a list of numbers. `text/event-stream` is matched in any letter case. Complete means every choice has a `finish_reason` (with `n` > 1, as many choices as requested; for a legacy completions batch, `n` per prompt), or a terminal Responses event (`response.completed`/`incomplete`/`failed`) arrived; with one choice, `[DONE]` alone also completes it (some engines send no finish reason), but with `n` > 1 a `[DONE]` before every choice finished is an incomplete answer (`upstream_incomplete`). A usage-only chunk ends it only after every choice finished, and only if it has a token count (`{"usage":{}}` doesn't). Once every choice has finished, the router waits up to 2 s for the usage chunk and `[DONE]`; if they don't come, it sends `[DONE]` itself and frees the slot rather than waiting for the backend to close. A choice that isn't an object of its API's shape (`null`, a chat choice without a `delta` object, a completions choice without a `text` string) or a known Responses text delta that isn't a string (`null` included) is invalid. An event with more than 256 choices or 65,536 JSON values, a choice index the request can't have (0 to `n`−1; per prompt for a completions batch), or data `null` is invalid. A buffered (non-streamed) answer with more than 256 choices (16,384 Responses output items), or more than 16,384 content parts, or a choice without its endpoint's result (a `message` object for Chat, even `"message": null` isn't one; a `text` string for legacy completions), is a **502** `upstream_invalid_response`, refused before it's decoded. A 200 Responses object with `status: "failed"` is relayed as it is but recorded as an upstream error, and counted against the backend like an in-band error. An `{"error":…}` event is recorded as the request's error. A choice ending with `finish_reason` `"error"` or `"abort"` (streamed or not) is relayed as it is but recorded as a failed generation; `"error"` counts against the backend like an in-band error, `"abort"` doesn't. A known Responses text or argument delta that isn't a string, or a tool call `index` that isn't a whole number, is an invalid event. When the credential guard has to drop text from an answer that asked for JSON (`response_format` or `text.format` `json_object`/`json_schema`), the stream ends with `upstream_credential_in_output` rather than leave the client broken JSON; it already did for tool calls. Time the client takes to accept the stream's headers doesn't count as the backend being idle. |

## 7. Relaying the response

- **Non-streaming JSON:** the router reads the whole body (up to 64 MB, otherwise **502**
  `upstream_response_too_large`), extracts `usage`, and writes it to the client with the upstream status and headers.
  Hop-by-hop headers are dropped. Any answer's headers are limited to 1 MB (Go's default is 10 MB,
  outside `max_buffered_mb`): more fails the attempt like a broken connection.
- **Streaming (SSE):** each event is forwarded as soon as it's complete, and the connection is flushed after every
  event. Usage is captured from the event that contains it. Time to first token is measured when the first event
  reaches the client.
- **Binary responses** (for example `/v1/audio/speech`) are streamed through as they arrive, never buffered whole.
- Every response carries `X-Request-Id`: the client's own value if it sent a plain one, else a new `req-…` id. It is
  forwarded upstream and stored in the record and log line.

## 8. Recording

After the response ends, one usage record is written. It holds the user, the requested model, the backend, status,
tokens, latency, time to first token, applied parameters, the fallback that served it (if any), cost, and an error
(if any). See [observability.md](observability.md#usage-records).

Cost uses the pricing of the model that **actually answered**. A fallback to a paid model is charged at the paid
model's price and aggregated under the model the client requested.

## Affinity

vLLM and llama.cpp keep the start of recent prompts in a prefix cache. A request whose prompt starts the same way
as one the server just ran skips most of its prefill, so its first token comes much sooner. With several
deployments of one model, least-load routing spreads a conversation's turns over all of them, and each turn may
land where nothing is cached. Affinity keeps related requests on one deployment:

| `affinity` | Requests are related when they share |
|---|---|
| `"off"` (default) | Nothing: least load only |
| `"session"` | The `X-Session-ID` header, else the body's `prompt_cache_key`, else its `user` |
| `"prefix"` | The request's first message (up to 4 KB of it): a conversation's system prompt or opening turn, the first `input` item, or the `prompt`. It needs no client changes |

```json
{ "name": "qwen", "affinity": "prefix", "affinity_slack": 2,
  "backends": [ { "url": "http://gpu1:8000/v1", "max_concurrent": 16 },
                { "url": "http://gpu2:8000/v1", "max_concurrent": 16 } ] }
```

- The preferred deployment comes from rendezvous hashing, so it stays the same across reloads. Adding a
  deployment moves only the keys that now prefer it, and removing one moves only its own keys.
- Affinity never overrides health, `model_missing`, a full server or a priority tier. When the preferred deployment
  is busier than the least loaded one by more than `affinity_slack`, the request goes to the least loaded one
  instead (a *spill*), and the next request tries the preferred one again.
- `prefix` sends conversations with the same system prompt to the same server, so one agent's traffic gathers
  there. The slack spreads it again under load. `session` keys per conversation, if clients send an ID.
- Records carry `"affinity": "hit"` or `"spill"`, and `llmodelrouter_affinity_total{model,result}` counts them. The
  Advisor's `cache_miss` rule offers to turn on `prefix` affinity for a model with several backends.

## Canary and shadow

Try another model on real traffic before switching to it. On a model:

```json
{ "name": "chat", "backends": [ { "url": "http://gpu1:8000/v1", "max_concurrent": 16 } ],
  "canary": { "model": "chat-next", "percent": 10 },
  "shadow": { "model": "chat-big", "percent": 5, "keys": ["omp"] } }
```

- **Canary.** `percent` of the model's chat and completions requests are planned with the canary's deployments
  first, then the model's own and its fallbacks.
  - The canary serves under the requested name, with its own defaults, overrides, caps and pricing. A key needn't be
    allowed the canary model, because the operator chose it.
  - If the canary can't serve the request (down, full, failing), the model itself answers.
  - The answer carries `X-LLModelRouter-Variant: canary`. The record has `variant: "canary"`, `served_by` (who
    answered) and `picked: "canary …"`.
- **Shadow.** A copy of `percent` of them goes to the shadow model after the model has answered (status below 400),
  in the background, so the client's answer isn't delayed. The shadow's answer is read in full and thrown away.
  - Copies run as `(shadow)`: no quota of the client's key is used, batch priority (they wait behind interactive
    work), and the shadow model's own limits and pricing apply. A paid shadow costs money.
  - At most `shadow_max_inflight` (default 2) run at once; more are dropped, never queued.
  - Records have `variant: "shadow"`, `shadow_for` (the model) and `shadow_of` (the original's `rid`).
- **Who.** `keys` limits either to those key names (case-insensitive). The share is sticky per session: requests
  with the same `X-Session-ID`, `prompt_cache_key` or `user` always land on the same side. Without one, each request
  is drawn on its own.
- **Not for** the Playground, prefix routes, embeddings (another model's vectors aren't comparable with stored ones),
  Responses (its stored state lives on one backend), audio or images. A target can't have a canary or shadow of its
  own.
- **Comparing.** The Experiments page and `GET /admin/experiments` show, over the last 24 hours, the model's own
  requests next to its canary's and its shadow's: requests, error rate, latency and first-token p50/p95, output
  tokens, and how often answers were cut off, empty, or had tool markup in the text. `llmodelrouter_variant_total`
  counts canary requests and shadow outcomes.

## Health checks and engine metrics

A background scraper checks every server behind the configured backends:

| What | How often |
|---|---|
| Engine metrics scrape: `GET {base}/metrics` (vLLM, or llama.cpp started with `--metrics`) | every 5s while the server has work or is down; every 15s while it's healthy and idle; 3s timeout |
| llama.cpp slot count: `GET {base}/props` | every 5 min |
| Fallback health check `GET {url}/models` for servers without engine metrics (cloud APIs, Ollama) | every 15s, 5s timeout. Any 4xx (a key that may infer but not list models, or no `/models`) counts as reachable, except a 401 to a backend with an `api_key`: that key is refused, so the backend is down at once ("credential rejected (HTTP 401): check the backend's api_key") until a check passes. Connection errors, 5xx and "loading model" count against health too. The same rule decides when `/metrics` fails and `/models` is asked instead, so a metrics-only outage never takes down a server whose API answers |
| Re-checking whether a server without metrics has gained them | every 5 min |
| Prefix-route model discovery | every 60s, and right after a config change |

- **Metrics failing but API working:** before marking a server down, the router checks `GET {url}/models`. If the API
  answers, the backend stays **up** (routing continues) and the Backends page shows "Metrics unavailable". A wrong
  `metrics_url` therefore can't block a working model.
- **Metrics working but API failing:** on a separate exporter, an API that doesn't answer takes the server down at
  once. On the same server as `/metrics`, `/models` failing (5xx or no answer) **3 checks in a row** does (each
  scrape asks again while it fails): one 5xx may be a blip, three are an API that stopped while its exporter carries
  on. A server without `/models` (404) doesn't count. A model still loading (503 "loading") is down at once,
  whatever the metrics say, and asked again every scrape until it answers.
- **Which metrics are read:** only the vLLM, llama.cpp and SGLang metrics the router uses (see observability) are parsed;
  anything else under those prefixes is skipped unparsed, so an exporter with huge numbers of names costs nothing.
- **Down:** a refused connection marks the server down at once, whether the health check or a real request runs into
  it (so the requests right behind a crashed engine fail fast instead of each discovering the crash). Timeouts and other errors must happen on **2 checks
  in a row**, so a single Wi-Fi hiccup doesn't flap the backend or reset its latency window.
  A down server is tried last, or not at all when nothing else is left (see above). Two good checks bring it back,
  and a successful real request asks for a re-check right away. How far apart checks are depends on the server:
  `/metrics` every 5s while the engine has work and 15s while it's idle, and `/models` (a server without metrics)
  at most every 15s, each with its own timeout. So plan on 10–35 s for a recovered server to be used again, not 5.
- **Queue-aware balancing:** when a snapshot is less than 15 seconds old, the engine's waiting-request count is added
  to the backend's load. Traffic that doesn't go through the router, such as a pipeline calling vLLM directly, is
  therefore taken into account.
- **What's collected:** see [observability.md](observability.md#engine-metrics) for the full list and how
  percentiles are calculated.

## Recipes

These examples replace entries in the `models` list of a [complete configuration](configuration.md#complete-example).
Choose caps for the actual servers. A cloud route may transmit private content and incur charges.
Only configure one with explicit approval. Use current provider pricing for cost estimates.

**Share load across two servers with a hard cap on each**

```jsonc
{ "name": "qwen", "backends": [
  { "url": "http://192.0.2.10:8000/v1", "model": "qwen3.6", "max_load": 16, "max_concurrent": 16 },
  { "url": "http://192.0.2.11:8000/v1",  "model": "qwen3.6", "max_load": 16, "max_concurrent": 16 } ] }
```

**Local first, cloud only when local is down or busy:**

```jsonc
{ "name": "chat", "backends": [
  { "url": "http://192.0.2.10:8000/v1", "model": "qwen3.6", "max_load": 12, "max_concurrent": 12 },
  { "url": "https://api.openai.com/v1", "api_key": "env:OPENAI_API_KEY", "model": "gpt-5-mini", "priority": 1, "max_concurrent": 4 } ] }
```

**A different model as the safety net, with its own parameters:**

```json
[
{ "name": "qwen", "backends": [ { "url": "http://gpu-1:8000/v1", "max_concurrent": 4 } ],
  "defaults": { "chat_template_kwargs": { "enable_thinking": false } }, "fallbacks": ["cloud"] },
{ "name": "cloud", "backends": [ { "url": "https://api.openai.com/v1", "api_key": "env:OPENAI_API_KEY", "model": "gpt-5-mini", "max_concurrent": 4 } ],
  "pricing": { "input": 0.25, "output": 2.0 }, "max_output_tokens": 8192 }
]
```

**Maintenance on one server:** click **Disable** on its row on the Models page, or set `"disabled": true`.
In-flight requests finish, and new ones go to the other backends or the fallback.
