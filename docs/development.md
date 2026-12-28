# Development

## Build and run

```sh
go build -o llmodelrouter .
go vet ./... && gofmt -l .        # both should print nothing
mkdir -p dev
./llmodelrouter init -config dev/config.json        # once; dev/ is in .gitignore
# Set listen to 127.0.0.1:4000 in dev/config.json for local work.
./llmodelrouter serve -config dev/config.json
```

There's no JS build step: edit `web/*.js` or `web/*.css`, rebuild the binary (the files are embedded), and refresh
the browser.

## Tests

```sh
go test -race ./...                               # full suite, about two minutes on an M-series Mac
go test -race -run 'Routing|MaxLoad' -count=30 .  # stress the routing tests
go test -run '^$' -bench ProxyOverhead -cpu 4 .    # router overhead vs calling the backend directly
go test -run '^$' -fuzz FuzzStreamObserver -fuzztime 30s .   # one fuzz target at a time

# The same suite on Linux (the deployment OS), in Docker, without a Go toolchain on the host
tools/check.sh linux
```

Use Go 1.27.5 or newer. The module declares this minimum and the Dockerfile
pins the builder. Run `python3 tools/check-docs.py` to check local links, setup JSON
and version references. Run `python3 tools/qualify.py --binary ./llmodelrouter` for
the local mock exercise. See [production](production.md) before testing real hardware.

`tools/check.sh` runs the release checks (the toolchain version, gofmt, vet for Linux and Windows, the race suite, the
linux/arm64 build, refused if the binary reports a Go older than 1.27.5); `tools/check.sh linux` runs the suite in
`golang:1.27.5`; `tools/check.sh full` adds govulncheck (of the source, and of the binary the
Dockerfile builds, whose Go can differ from the local one), the proxy's pinned Caddy binary
(`tools/edge-scan.sh`: its advisories fail unless `deploy/caddy-waivers.txt` accepts them, until a review-by date)
and 10 s of each fuzz
target in every package (`tools/fuzz.sh [seconds]`, which CI runs too). `.github/workflows/ci.yml` runs on pushes and pull requests. Run
`tools/check.sh full` before a release. Tests that depend on the machine (free disk space, timing) are written to
pass on a busy or nearly full host.

### Fuzz regression inputs

Ordinary `go test` runs the seeds registered with `f.Add` and saved inputs under
`testdata/fuzz/<target>` in each package. When fuzzing finds a failure, keep the smallest
input that reproduces it. Prefer `f.Add` for short, readable examples. Keep a corpus file
when it captures a case more clearly. Check that its target still exists and that it
contains only synthetic data. A verbose run such as `go test -v -run '^FuzzPromptScan$' .`
shows which inputs ran.

### Test coverage

What the tests stand on differs, so read a test for what it shows:

- **Real HTTP servers** (`httptest`): the router and mock engines (`startMockEngine`, `mockUpstream`) over real
  TCP: connection handling, disconnects, streaming and TLS where a test sets it up.
- **Fake transports**: most regression tests (`a14Server`/`a15Server` with an `a14Transport`) answer the router's upstream
  requests in process. They show the router's protocol handling, not TCP or TLS behaviour.
- **Hooks**: a few package variables let a test stop at a precise point (`afterConfigRead`, `beforeDrainRetire`,
  `afterLimitRead`); they are nil in a running router.
- **Not covered**: real providers and engines, the container and OS limits, real networks. Check those on the
  deployment itself.

**Where the tests are.** Tests are grouped by subsystem. Older names retain their
development prefixes. Use production-shaped fixtures with `require_limits: true`,
`max_generation_seconds`, `max_request_seconds`, `media_urls`, model output limits
and backend `max_concurrent`. Check `TestMain` for relaxed test defaults.

| File | Covers |
|---|---|
| `proxy_test.go` | Requests through the router: headers, bodies and their limits, parameters and output caps (`max_tokens` spellings, the ceiling, defaults per endpoint), timeouts and deadlines, client disconnects (499), upstream errors and how they're cleaned, redirects |
| `stream_test.go` | Streamed answers: SSE framing, events and deltas, `[DONE]` and finish reasons, incomplete and broken streams, flushing, slow clients and stalls, HTTP/2 cancellation |
| `answers_test.go` | What an answer contains: choices and their indexes, tool calls (split and escaped keys, the guard on streamed arguments), refusals, JSON mode and structured output, legacy function calls, empty and missing parts |
| `endpoints_test.go` | Endpoints beyond chat: Responses (background, stateful, items and references), embeddings, audio, images, rerank and scores, moderation, multipart uploads, media links and policy, tokenization |
| `routing_test.go` | Choosing a backend: priority tiers, round robin and ties, load and queues, admission limits, fallbacks and failover, cooldowns and probes, draining, pinned snapshots, state domains and ownership, hosted resources, retries and what is never sent twice |
| `metrics_test.go` | Engine scraping (vLLM, llama.cpp, SGLang), health and readiness, model discovery and model lists, TTFT, the router's own `/metrics` and their bounds, outages |
| `usage_test.go` | Usage records, token counting, quotas and holds, settlement, the priced-work ledger and its journal, costs and pricing, charges for work that may have run, monthly summaries |
| `keys_test.go` | API keys: creation and validation, rotation, revocation, `allowed_ips`, the throttle, sign-in, the admin action log, `/v1/me` |
| `config_test.go` | Config validation, `env:` references, limits and their defaults, profiles and example configs, `If-Match` on edits, reloads |
| `storage_test.go` | Files on disk: atomic writes, directory syncs, torn and partial lines, the data directory lock, backups, `inspect` and the restore drill |
| `logs_test.go` | Request and body logs, history search, masking of keys and secrets in logs and errors |
| `insights_test.go`, `alerts_test.go` | The Advisor's facts and advice, and the usage report (scan, failure categories, concurrency, findings, endpoints, CLI); down/up and quota alerts, their formats and secret masking |
| `batches_test.go` | The Batch API: uploads, validation, runs and retries, cancel and expiry, restart and recovery, finalization, result-file verification, retention |
| `replay_test.go` | Replay jobs and single replays, answer comparison, `/v1/feedback`, retention of logged bodies |
| `variants_test.go` | Canary and shadow routing, the Experiments page |
| `ops_test.go` | The toolchain floor, Caddy pins, the edge scan and its waivers, `gw` and the healthcheck, deploy templates and the production runbook |
| `fuzz_test.go` | Fuzz targets: SSE observer, config parser (round trip), parameter merge, multipart rewrite, reverse line reader, prompt scanning, credential filtering and response validation |
| `bench_test.go` | Benchmarks: a ~400 KB prompt through the router, router overhead, adds to a full admission queue |
| `helpers_test.go` | Fixtures shared across files: `a14Server`/`a15Server` (fake transports), `a123Limits` (production-shaped limits), mock upstreams |
| `router_test.go` | Auth, non-streamed and streamed chat, usage injection and stripping, completions, embeddings, failover on connection errors |
| `features_test.go` | Prefix discovery (allowlist, shadowing, keeping the last list), requests per minute, token quotas, config history |
| `params_test.go`, `fieldcase_test.go`, `nestedcase_test.go` | Parameter merge rules; request fields a case-insensitive decoder would read differently are refused |
| `affinity_test.go`, `priority_test.go`, `dispatch_test.go` | Session and prefix affinity; the order a busy server's slots go out in; failed probes keep a backend cooling |
| `settle_test.go`, `strictcount_test.go`, `integrity_test.go`, `costs_test.go` | Quota settlement; `strict_token_count`; accounting findings outliving a restart; the Costs page |
| `sessions_test.go`, `viewer_test.go`, `expiry_test.go`, `enduser_test.go`, `me_test.go` | Sessions and sign-out; the read-only viewer; key expiry; end-user attribution; `/v1/me` |
| `guard_test.go`, `errscrub_test.go`, `observe_test.go` | Prompt limits and requests ending when their backend goes down; backend addresses removed from error text; fixes from watching the live deployment |
| `sglang_test.go` | SGLang metrics across data-parallel ranks |
| `init_test.go`, `playground_test.go`, `multipart_test.go` | What `llmodelrouter init` writes; the playground; Whisper-style multipart |
| `main_test.go` | `TestMain`: `require_limits` off when unset for the package's tests (their configs predate the current default) |
| `internal/rawjson`, `internal/prom`, `internal/sse` | Byte-level JSON reading, the Prometheus parser, SSE framing; each has fuzz targets |

Test helpers:

| Helper | Does |
|---|---|
| `newTestEnv` | A router with a temp config, one key and a test server |
| `mockUpstream` | A mock backend |
| `captureUpstream` | A mock backend that records request bodies |
| `deadURL` | A closed port |
| `flakyEngine` | A backend that drops connections on demand |
| `writeConfig` | Replace the config and reload |
| `waitUsage` | Wait for the deferred usage record |

## Mock backend

`llmodelrouter mock` (and `newMockBackend` in tests) is a fake OpenAI-compatible server:

```sh
llmodelrouter mock -listen 127.0.0.1:9000 [-models a,b] [-delay 20ms] [-engine vllm|llamacpp|sglang|none]
```

| Behaviour | Details |
|---|---|
| `/v1/chat/completions`, `/v1/completions` | Replies `echo: <last user message>`. Streaming (with `include_usage`) and non-streaming. Usage counts words. `max_tokens` truncates and sets `finish_reason: length`. |
| `/v1/embeddings` | 8-dimension vectors. Usage counts words. |
| `/v1/audio/transcriptions` | Multipart. Reports the file name, byte count and model it received. |
| `/v1/models` | The `-models` list |
| `/metrics` | vLLM, llama.cpp or (`-engine sglang`) SGLang format, following the real load: running = in flight, KV cache grows with load, token counters, finish reasons, TTFT histogram |
| Special models | `fail500` and `fail400` return errors; `sleep` waits 300 ms; any name containing `think` streams `reasoning_content` first |

## Checking the web interface

Use the [local mock](../README.md#quick-start) and synthetic data. Open
`http://127.0.0.1:4000/` and check sign-in, the overview, model settings and
the key holder's page. Try light and dark themes and a narrow browser window.
Check the browser console for errors and review any screenshots for private
information before sharing them.

### A realistic local environment

1. Start a few mock backends:
   `llmodelrouter mock -listen 127.0.0.1:9101`, one with `-engine llamacpp`, and one with `-engine none -models a,b,c`.
2. Point models at them, including a dead port to see down states.
3. Generate synthetic traffic against the mock with the [Python example](getting-started.md#6-connect-clients) to populate the charts.

## Conventions

- Packages: the router is `package main`; `internal/rawjson` (byte-level JSON: fields, elements, strings, counts,
  exact encoding, fragment decoding), `internal/prom` (the Prometheus text format and its arithmetic) and
  `internal/sse` (SSE line framing, data lines, event data) are leaves. They import the standard library only and
  nothing of the router's, take what they need as arguments (`prom.ParseFor`'s filter, `sse.ReadLine`'s memory
  reservation) and keep their own tests and fuzz targets. Code that knows about routes, backends, requests or
  records stays in `main`, including readers of the OpenAI and engine shapes (`choiceCount`, `stateRefs`, ...),
  which are built on `rawjson`. The Dockerfile copies `internal/`.
- Keep the standard library only. Before adding a file, check whether an existing helper covers it:
  `writeJSON`/`apiError`, `decodeBody`, `secret`, `checkURL`, `randHex`, `hashToken`, and the `h`, `icon` and
  `fmt*` helpers in `dom.js`.
- Validate config in `parseConfig`, so the CLI, file reloads, the admin API and restores all share the same rules.
- Anything secret in config must be masked in `configView` and `handleHistoryGet`, and restored from its
  `"__saved__"` form on PUT (backend keys by fingerprint: `savedRef`/`restoreSaved`). Errors that may quote URLs go
  through `safeErr`; upstream error bodies through `upstreamErrorText`.
- Write state files with `atomicWrite`; report persistence failures rather than ignoring them.
- New admin endpoints go behind `s.admin(...)`. New request-path features need a `-race` test using real HTTP.
- In the UI, never use `innerHTML` with data. Put colors in CSS variables so both themes work, and show status with
  icon + label rather than color alone.
- What a request asks of its backend (n, best_of, caps, `min_tokens`, batch sizes, echo, JSON output, the
  capabilities it needs, the Record's `tools`/`greedy`/... facts) is read in one place, `readFacts`, from the body as
  it is sent (defaults, overrides, the ceiling and llama.cpp's spellings applied). Planning, holds, the context check,
  answer checks and the Record read its `reqFacts`; don't parse the client's body for them again. `parse` still
  checks what the client sent, to answer its mistakes early. The facts may depend on the route but not the backend
  (`TestAudit113FactsIgnoreBackend`).
- For releases, align `version` in `main.go` with the changelog, README, support and distribution guides.

## Reporting issues

Use [private security reporting](../SECURITY.md) for suspected vulnerabilities. Use synthetic data in bug reports
and regression tests. Name tests for the behavior they cover.
