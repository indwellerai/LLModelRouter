# Architecture

## Design principles

- **Zero dependencies.** Only the Go standard library, plus vanilla JS/CSS for the web interface. `go list -m all`
  prints only `llmodelrouter`. That means no third-party modules to vet, and one static binary. What remains to keep
  updated is the Go toolchain and its standard library (rebuild on Go security releases: `go.mod`'s `go`
  line and `tools/check.sh` hold the minimum, and govulncheck checks it), and the container base images.
- **Pass through, don't translate.** Requests are forwarded as-is except for `model`, configured parameters and
  `stream_options.include_usage`. There's no conversion between API formats, which keeps behaviour predictable and
  the code small.
- **Files, not a database.** Config and keys are JSON, and usage, request bodies and history are JSON Lines. Totals
  are kept in memory and rebuilt from the files at startup. That's fine at small-team scale (thousands of requests a
  day) and trivially backed up.
- **Everything live.** Config and key edits hot-reload, and health, metrics and discovery run in the background.
  Nothing needs a restart except `listen`, `data_dir`, `tls_cert`/`tls_key` and `max_connections` (a reload logs
  that they're pending).
- **Small-team ergonomics.** A built-in web interface, safe defaults, and clear errors in the OpenAI format.

## Source layout

| File | Responsibility |
|---|---|
| `main.go` | CLI: `init`, `serve`, `key add/list/revoke`, `mock`, `version`. Signal handling (SIGHUP reload, graceful shutdown). |
| `server.go` | The `Server` struct, HTTP routes, the embedded web interface (`//go:embed web`), config reload, and the 2s file watcher |
| `config.go` | Config types, strict parsing and validation (`parseConfig`), `loadConfig` (defaults + `env:` secrets), atomic `saveConfig` |
| `router.go` | `Backend` (live counters, health, settings) and `Router` (route table, prefix matching, `order()` ranking) |
| `proxy.go` | The `/v1` handler (auth, `proxy` and its helpers) |
| `call.go` | One request's phases (`proxyCall`): admit (key limits) → readBody → parse (model resolution, validation) → begin/finish (the record) → plan (capability and prompt-size filtering, quota reservation; stops once the client leaves or the request time is spent, and merges the request with each distinct set of route parameters once) → run, the attempt loop (takeSlot: slots, queueing, probes; attempt: prepare, send, failover; serve: relay and health) |
| `transform.go` | What an attempt sends: `prepareAttempt` (defaults/overrides, output ceiling, cap spelling, stream usage, replay safety; also used for the quota estimate), cap helpers, the field-count scanner |
| `attempt.go` | Attempt planning (`planAttempts`), slot waiting, retry rules and budget, replay safety, `send`, and the attempt outcomes (`attemptOutcome`) that label metrics |
| `relay.go` | Relaying answers: buffered JSON, binary and SSE streams (framing, observation, masking, the split-key guard), stall/down watchers, header pass-through |
| `protocol.go` | What counts as a valid answer per endpoint, the allowed endpoints, the upstream request ID |
| `accounting.go` | Usage extraction from answers and events, quota holds and checks |
| `models.go` | `GET /v1/models` and `/v1/models/{id}` |
| `logsink.go` | Non-blocking process log on stderr (a stuck consumer drops lines instead of stalling requests), the per-request line (text or JSON) |
| `usagesum.go` | Summaries of closed usage months (fast start), usage-file retention |
| `params.go` | Per-model `defaults`/`overrides`: validation and recursive merge |
| `multipart.go` | Parsing and rebuilding multipart forms (only the `model` field changes) |
| `keys.go` | `KeyStore`: hashed keys in `keys.json`, hot reload, add/update/revoke, concurrency and requests-per-minute limiters |
| `usage.go` | `Record`, `Agg`, `Usage`: JSONL writer goroutine (with flush), in-memory daily totals per day/user/model and per key, the ring of recent records; replays the months in memory at start (closed months from their summaries) |
| `insights.go` | The advisor: rules over the last 24h of records + engine facts (`GET /admin/insights`), snoozes, advice alerts |
| `costs.go` | The Costs page's numbers (`GET /admin/costs`): machine costs and utilization, model shares, cloud equivalents and savings, from `Usage.ServerTotals` and the current config |
| `search.go` | History search over the monthly JSONL files (`GET /admin/requests`) |
| `metrics.go` | Prometheus text parser, `Scraper` (engine metrics + health checks), snapshots, history, percentile maths, down/up alerts |
| `discovery.go` | Prefix-route model discovery (`/v1/models` of each backend, every 60s) |
| `alerts.go` | Alert config validation, dispatch (JSON/ntfy/Slack/Discord/Telegram), de-duplication, test endpoint |
| `sessions.go` | Admin sessions (hashed, persisted, tied to the admin key), failed-auth throttling, client IP (`trusted_proxies`) |
| `admit.go` | Router-wide admission: `max_inflight` and the `max_buffered_mb` request-body budget |
| `obs.go` | `GET /metrics`: the router's own counters and histograms in the Prometheus text format |
| `history.go` | Config snapshots, listing with model diffs, masked view, restore |
| `bodies.go` | Opt-in request/response logging: capture during relay, daily files, retention, lookup |
| `admin.go` | Admin API handlers (status, usage, keys, config, probe, metrics, playground), the admin auth middleware |
| `mock.go` | The fake OpenAI backend used by tests and `llmodelrouter mock`: chat, completions, embeddings, transcriptions, vLLM/llama.cpp `/metrics`, reasoning output |
| `web/` | The web interface: `index.html`, `app.js` (pages, state, API), `charts.js` (SVG charts), `dom.js` (DOM builder, icons, formatting), `app.css`, `theme.js` |
| `deploy/` | The `gw` helper and a systemd unit |
| `tools/` | Source checkout utilities for testing, deployment checks, recovery and release packaging |
| `*_test.go` | Test suites; see [development.md](development.md#tests) |

## Request path

```
http.Server ─► mux ─► handleV1 ─► proxy() ─► proxyCall phases (call.go)
                              │  keys.Lookup (copy of the key) ── on a miss: throttled? (fast 429) ── throttle.fail
                              │  max_inflight ── endpointAllowed ── keys.acquire (key max concurrent) ── RPM ── overQuota (precheck)
                              │  read body (rolling deadline, max_buffered_mb budget)
                              │  parse JSON / multipart ── router.resolve ── key.allows ── quota reservation (plan)
                              │  planAttempts: order(route) + fallbacks, dedupe, discovery membership, drop cooling
                              └► loop (max_attempts, retryBudget): tryAcquire (server pool's max_concurrent, else waitSlot)
                                  → re-check max_load → build body → send (watchDown) → noteAnswer / retryable
                                  → relay (streamObserver) → record + /metrics
```

- `Router` is an immutable snapshot: it carries the `Config` it was built from, and each route holds `binding`s
  (that route's `disabled`, `priority`, `max_load`, `max_concurrent`, metrics settings) pointing at shared
  `Backend`s. A reload builds a new router without touching the old one and publishes it atomically, before
  `s.cfg`. Request handlers load the pointer once and **plan** from it: the route, its attempts and fallbacks, and
  the settings in `rt.cfg` stay as they were when the request was planned.
- What a reload *can* change for a request in progress is whether a planned attempt is still **sent**. Just before
  each send, `sendable`/`lastCheck` (call.go) read live state: the current router (a server disabled or removed
  meanwhile is drained, not sent to), the key as it is now (`keyStillValid`: revoked or expired gives 401, a model or
  fallback no longer allowed gives 404, changed token quotas are applied again), the client and request deadlines,
  shutdown, and a 429 window noted while the request waited. A waiting request also takes its slot under the
  server pool's limit as it is now, not as it was planned. Tests: `TestAudit61RevocationDuringStuckReload`,
  `TestQueueReservationIsAtomic`.
- `Backend` objects hold runtime state only (in-flight count, cooldown, failures, the health link) and are **reused
  across reloads** (matched by URL + upstream model + API key).
- `KeyStore.Lookup` returns a copy of the key, and updates replace stored keys rather than modifying them, so a
  request's key can't change underneath it.
- `relay` reads SSE lines with a size bound, groups them into events (split on a blank line, LF or CRLF), and writes
  and flushes each event through `http.ResponseController` with a rolling write deadline. `streamObserver` (sse.go)
  parses each event's joined `data:` to track per-choice completion, `[DONE]`, Responses terminal events and error
  events. An idle watchdog cancels the attempt when no data arrives.

## Background loops

| Goroutine | Interval | Work |
|---|---|---|
| `Server.watch` | 2s | Reload `keys.json` (first) and `config.json` when they change: a new mtime, or new content whenever the mtime is the same (Linux mtimes are coarse, and `cp -p`, `rsync -t` or a restore keep an old one; the files are small, so they are hashed every tick) |
| `Server.housekeep` | 30s | Disk sampling, advice alerts, body-log retention (every hour since the last run) |
| `Scraper.run` | 5s | Match backends to server states; scrape `/metrics` or check `/v1/models`; update health, snapshots, history; fire down/up alerts; start discovery when due |
| `Scraper.discover` | 60s or on change | Refresh prefix-route model lists |
| `Usage.writer` | continuous | Append usage records to monthly JSONL; honour flush requests |
| `bodyLog.writer` | continuous | Append logged bodies to daily JSONL; closed and joined at shutdown |
| Alert senders | 4 workers | Take alerts from a bounded queue (64; a burst waits, a full queue drops and nothing is recorded as sent); POST with an 8s timeout, up to 3 tries with a growing, jittered pause |

## Concurrency model

- **Hot counters** (`inflight`, `requests`, `failures`, `cooldownUntil`, health) are `sync/atomic` values on
  `Backend` and `engineState`; routing policy is plain fields on immutable bindings. Ranking candidates (`order()`)
  takes no lock, and a slot is reserved with a CAS. The slot queue is locked, though: a server pool's waiting
  requests (`pool.queue`, `parked`, the wake-ups) are guarded by `pool.qmu`, held briefly to join, move or leave the
  queue (`pool.hold`) and, under a hard limit, to check whose turn a free slot is before taking it
  (`binding.acquireTicket` → `pool.mayTake`).
- `order()` takes a snapshot of each backend's state before sorting, so the comparator is consistent even while the
  counters change.
- **Stores** (`KeyStore`, `Usage`, `engineState`, `discovery`, `sessionStore`, the throttle) use their own mutexes.
  Config writes are serialized by `configMu`, and reloads by `reloadMu`. `KeyStore` mutations also take a `flock` on
  `keys.json.lock`, so the CLI and the server never lose each other's changes; files are written with `atomicWrite`.
- **Health transitions** (`markDown`, `markUp`) happen under one lock section; passive success only asks the
  scraper to re-check, and a down server needs two good checks to come back.
- **Spill-over race:** attempts reserve `inflight` before re-checking `max_load`, and back off to a later attempt if
  a concurrent request filled the backend first.
- **Hard limit:** `max_concurrent` is reserved with a CAS loop on the server's `pool` counter (one per scheme, host
  and port, kept across reloads like `Backend`s), so it can't be exceeded, even by aliases of one server. Every
  reserved slot is released by a deferred call in `proxyCall.run`, so no error path (or panic) can leak one.
- **Failure classification:** `Backend.noteAnswer` decides what an HTTP answer says about the backend (cool down
  now, count toward a run of 500s, leave alone, or healthy); `retryable` decides whether to try elsewhere.
- **Advisor window:** a chunked ring (`recordRing`), so dropping old records never copies the rest under the usage
  lock.
- **Shutdown:** `http.Server.Shutdown` drains for 60s; then the server-owned base context is cancelled (streams
  get `router_shutdown`), the router waits (5s) for its active-request counter to reach zero, connections are closed, and only then are the usage and body-log
  writers closed. A record arriving after that is counted as dropped, never a panic.
- Everything is tested with `-race`. The routing tests are stress-tested with `-count=20`.

## Data model

| Type | Where it lives | Notes |
|---|---|---|
| `Config` / `ModelConfig` / `BackendConfig` | `config.json` | Raw form (for editing) vs loaded form (defaults + resolved secrets) |
| `Key` | `data/keys.json` | Hash, name, display prefix, limits, `log_bodies` |
| `Record` | `data/usage/usage-YYYY-MM.jsonl` | One per request; see [observability.md](observability.md#usage-records). Best-effort: recording never blocks the request; a full queue (16,384 records) drops, counted in `/admin/status` `storage`. Not a durable ledger: records not yet written are lost in a crash |
| `Agg` | memory | Requests, errors, prompt, completion, total tokens, cost, per day × user × model |
| `EngineSnapshot`, `HistPoint` | memory | Per server; 1 hour of history at 15s |
| `session` | `data/sessions.json` | Token hash, admin-key tag, expiry |
| `bodyEntry` | `data/bodies/YYYY-MM-DD.jsonl` | Opt-in, 256 KB caps |
| config versions | `data/config-history/` | The last 20 |

## Web interface architecture

- **Code:** a single page app in plain ES modules. There's no build step, framework or npm.
- **Data:** a global `S` holds the data from `/admin/status`, `/usage`, `/keys`, `/config`, `/metrics` and
  `/config/history`, fetched together every 5 seconds.
- **Rendering:** each page is a `render()` function that builds DOM with the `h()` helper, which only ever creates
  text nodes for data. It also has a `sig()` fingerprint of the data it uses; a page is re-rendered only when its
  fingerprint changes, and never while an input on it has focus.
- **Charts:** hand-written SVG (stacked bars, horizontal bars, sparklines, meters, split bars). The colors are CSS
  custom properties from a palette that stays readable for common kinds of color blindness, with light and dark
  steps. Each entity keeps its color on every page.
- **Security:** a strict CSP (no inline script or style). Dynamic sizes are set through CSSOM (`el.style.x`), which
  CSP allows.

## Limits and trade-offs

- **In-memory totals** cover the last 13 months (days × users × models); older months stay on disk and searchable.
  The live log keeps 200 records.
- **History search** reads each month file it covers whole (memory stays bounded to the page, but every page of a
  month rereads its file): fast for tens of thousands of lines per month, not meant for millions.
- **No HA, no clustering.** TLS is optional (`tls_cert`/`tls_key`) or done by a proxy in front. Measured overhead
  (`BenchmarkProxyOverhead`, Apple M4, mock backend, tiny chat request, parallel clients): about 9 µs per request on
  top of the backend's own time. A ~400 KB (~100k-token) prompt costs about 3.7 ms of router time
  (`BenchmarkProxyLargePrompt`, same machine, serial). These are small-workload numbers, not capacity guarantees;
  measure on the hardware you intend to use.
- **Token quotas are soft**: a request must fit what's left by its estimate and output cap, but what it really used is counted after it. The estimate can be wrong either way: it comes from characters, unless the backend sets `tokenizer`, when one count from the engine's own tokenizer is used, falling back to the estimate if it fails. A key with quotas can't send an uncapped generation request (400 `max_tokens_required`) or reference a stored item, response or conversation of unknown size (400 `item_size_unknown`). The same size check applies to any key on a model with a prompt or context limit. A conversation is mutable, so its turns are tracked: its saved size is dropped when a turn starts, and set again only from the answer of a turn that ran alone (no other turn began before it ended). Overlapping turns, late answers and turns without usage leave it unknown. A turn is claimed just before it is sent, not when it was admitted: where the size protects something (a quota, a prompt or context limit), a conversation with another turn in flight is answered 409 `conversation_busy`, and one whose size changed while the request queued is checked again (limits, and the quota hold raised by the difference). The drop is journaled and synced (`data/state-owners.turns`) before the turn is sent, so a crash before the next save doesn't bring the old size back. One writer does that (entries queued together share one sync; at most 256 wait), and a turn waits for it only within its own limits: its client leaving or `max_request_seconds` frees it and its backend slot, and a full queue is answered at once. A turn whose entry isn't on disk isn't sent, whatever the key (503 `storage_unavailable`; its conversation keeps its size). What a failed write left is cut off before the next entry; at startup a journal that can't be read whole drops every conversation's size (saved sizes say which are conversations) and is reported in `/admin/status`; the journal goes only once a snapshot is safe from a power loss. Usage records of a priced model, or of a key with token quotas, are journaled (`data/ledger.jsonl`) and recovered after a crash; others lost in a crash are forgotten.
- **No API-format translation.** For example, a backend that only speaks the Anthropic API can't sit behind it.
