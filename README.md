# <img src="web/favicon.svg" alt="" width="44" height="44" align="absmiddle"> LLModelRouter

[![Source v1.0.0 unreleased](https://img.shields.io/badge/source-v1.0.0%20unreleased-475569)](CHANGELOG.md)
[![Go 1.27.5 or newer](https://img.shields.io/badge/Go-1.27.5%2B-007d9c?logo=go&logoColor=white)](docs/development.md)
[![License AGPL-3.0-only](https://img.shields.io/badge/license-AGPL--3.0--only-236b52)](LICENSE)

A small, fast router for OpenAI-compatible model servers, built for teams.
It's one Go binary with no dependencies beyond the standard library and no database.
The web interface is built in.

**v1.0.0 · Unreleased source candidate.** Start on a trusted private network.
[Report a security issue privately](SECURITY.md).

```
clients (SDKs, Open WebUI, coding agents, scripts)
            │  one base URL + a per-person API key
            ▼
      ┌───────────────┐ health checks + engine metrics (vLLM, SGLang, llama.cpp)
      │ LLModelRouter │────────────────────────────────────────────┐
      └───────────────┘                                            │
        │    │    │   least-busy routing, priority tiers,          │
        ▼    ▼    ▼   failover, fallbacks                          ▼
     vLLM  llama.cpp  Ollama / cloud APIs / Whisper …        /metrics, /v1/models
```

## What it does

- **One endpoint for every model:** `http://host:4000/v1` works with OpenAI SDKs and tools, for the endpoints it serves
  ([the list](docs/api.md#client-api-v1)).
  It handles chat, completions, embeddings, responses, audio (including multipart Whisper uploads) and images, and
  batch operations for authorized keys ([batches](docs/batches.md)).
- **Try models on your own traffic:** canary and shadow routing, replaying logged requests on another model with the
  answers side by side, and ratings from apps (`/v1/feedback`) ([replay and feedback](docs/replay-and-feedback.md)).
- **Per-person API keys:**
  - Stored hashed.
  - Optional model allowlists.
  - Daily and monthly token quotas.
  - Requests-per-minute and concurrency limits.
  - Optional request/response logging for debugging.
- **Routing:**
  - Least-busy backend first, using the router's own in-flight count plus the engine's queue.
  - Priority tiers and spill-over (local first, cloud when busy).
  - Automatic failover and cooldown.
  - Model fallbacks.
  - Draining backends for maintenance.
  - Router-wide admission limits and per-server concurrency caps, with capacity set by the operator.
- **Health checks and engine metrics:** vLLM, SGLang and llama.cpp `/metrics` are scraped for throughput, queue
  depth, KV cache, TTFT and finish reasons: every 5s while an engine has work, every 15s while it's idle. The same
  scrape is the health check; a server without metrics is checked on `/models`, at most every 15s.
  The router's own counters are exported on `GET /metrics` for Prometheus.
- **Advisor:** watches the last 24 hours of traffic and engine metrics, and tells you what to fix: runaway answers,
  token-limit cut-offs, prompts outgrowing the context window, backend flags missing for features clients use, client
  timeouts, prefix-cache misses, KV-cache preemption, model servers that crash and stay down, slow restarts, empty
  answers, broken tool calls, retry storms, backups, clocks and disk space. Some fixes are one click. Its usage report
  (1, 7 or 30 days, on demand) shows who uses the router, what fails and why, and how full each backend's slots were,
  with findings such as a backend that stopped answering or one key holding every slot.
- **Per-model request parameters:** defaults and overrides, for example turning thinking off for Qwen reasoning models.
- **Usage and cost:** tokens, requests, errors and cost per user and model. There's a live request log,
  full history search and CSV export.
- **Costs and savings:** what each machine costs per token, how busy it is, and what the same traffic would have
  cost on a cloud API.
- **Web interface:**
  - An overview, plus pages for models, backends, keys, usage, requests and settings.
  - A Playground for chatting with any model.
  - Light and dark themes, and phone layouts.
- **Operations:**
  - Config and keys hot-reload.
  - Config history with one-click restore.
  - Alerts through a webhook, ntfy, Slack, Discord or Telegram.
  - Admin sign-in with sessions.

It passes requests through with few changes:
- the `model` name;
- the parameters you configure (defaults, overrides, output caps);
- engine-only fields such as `chat_template` or `priority`, which are removed unless a backend's `engine_fields` lets
  them through.

Some operations aren't served: retrieving, cancelling or deleting a stored response, and `/v1` paths outside the list.
[Compatibility](docs/api.md#compatibility) has the details.
It never converts between API formats, so every backend must speak the OpenAI API.

## Quick start

Use a fresh source directory on a private machine with Go 1.27.5 or newer, Bash and curl.
With a [standalone package](docs/distribution.md), skip the build. This exercise runs
one router and a local echo server. No GPU or provider account is needed.

**Terminal 1** — Build and run the mock.

```sh
go build -o llmodelrouter .
./llmodelrouter version
./llmodelrouter mock -listen 127.0.0.1:9000 -models qwen
```

**Terminal 2** — In the same directory, generate a configuration and a client key once.

```sh
./llmodelrouter init -backend http://127.0.0.1:9000/v1 -model qwen -max-concurrent 4 -key me
```

Save both keys privately. Before starting, change `"listen": ":4000"` in `config.json`
to `"listen": "127.0.0.1:4000"`. The default LAN profile listens on all interfaces.

```sh
./llmodelrouter serve
```

**Terminal 3** — Wait for readiness, then paste the **client** key for `me` at the hidden prompt.

```bash
curl -fsS http://127.0.0.1:4000/ready
read -r -s -p "Client key: " router_key
printf 'Authorization: Bearer %s\n' "$router_key" | curl -fsS -H @- \
  -H 'Content-Type: application/json' http://127.0.0.1:4000/v1/chat/completions \
  -d '{"model":"qwen","messages":[{"role":"user","content":"Hi"}]}'
unset router_key
```

Look for `echo: Hi` in the response. Use the **admin** key to sign in at
`http://127.0.0.1:4000/`. Stop the router and mock with Ctrl+C.

For a real server, follow [Getting started](docs/getting-started.md). Choose concurrency
from measured backend capacity. For Docker on Linux, follow the
[Compose setup](docs/operations.md#docker-compose) in a separate, clean source directory.

## Deployment scope

Use a single router with private storage. Review every backend, fallback, canary, shadow
and replay destination before routing confidential data. Configuring a cloud destination
can send requests off your network and incur charges. Review [security](docs/security.md)
before enabling content logging or external alerts.

## Documentation

| Guide | What's in it |
|---|---|
| [Getting started](docs/getting-started.md) | Install, first model, first key, connecting clients |
| [Configuration](docs/configuration.md) | Every `config.json` field, with defaults and examples |
| [Routing](docs/routing.md) | How a request is routed: health, tiers, failover, fallbacks, parameters, streaming |
| [Keys and limits](docs/keys-and-limits.md) | API keys, allowlists, quotas, rate limits, request logging |
| [Web interface](docs/web-ui.md) | Every page and what you can do on it |
| [API reference](docs/api.md) | The OpenAI-compatible API and the admin API |
| [Batch processing](docs/batches.md) | Permissions, files and asynchronous jobs |
| [Replay and feedback](docs/replay-and-feedback.md) | Compare answers and collect ratings |
| [Distribution](docs/distribution.md) | Standalone builds, targets and checksums |
| [Advisor](docs/advisor.md) | Problems the router spots in your traffic (runaway answers, cut-offs, cache misses, crashed servers, broken tool calls, backups) and how to fix them |
| [Observability](docs/observability.md) | Usage records, engine metrics, alerts, history search, data files |
| [Security](docs/security.md) | Secrets, sessions, throttling, what gets stored where |
| [Operations](docs/operations.md) | Deploying, the `gw` helper, backups, upgrades, troubleshooting |
| [Production](docs/production.md) | Proposed internet deployment and verification steps for the reverse proxy, settings, keys, monitoring, backups, go-live checklist |
| [Architecture](docs/architecture.md) | Source layout, components, concurrency, design decisions |
| [Development](docs/development.md) | Building, tests, mock backends and UI checks. See `tools/README.md` in the source checkout for the tool guide. |
| [Changelog](CHANGELOG.md) | What changed in each version |
| [Security reporting](SECURITY.md) | How to contact the maintainer privately |

## Status

Run `llmodelrouter version` to identify the build. See [development](docs/development.md) for local checks.
The current candidate has not been qualified for public internet access or production GPU workloads.
Verify your deployment, capacity limits and recovery procedures before using it with sensitive data or paid backends.

## Community

[GitHub](https://github.com/indwellerai/LLModelRouter) · [Get support](SUPPORT.md) · [Contribute](CONTRIBUTING.md) · [Code of conduct](CODE_OF_CONDUCT.md)

## License

Copyright 2026 Indweller AI. LLModelRouter is licensed under the
[GNU Affero General Public License, version 3 only](LICENSE) (`AGPL-3.0-only`).
See [NOTICE](NOTICE) and [third-party notices](THIRD_PARTY_NOTICES.md).

Commercial use is welcome under the AGPL. If you distribute copies, follow the
notice and source requirements in sections 4–6. If you modify LLModelRouter and
users interact with your version remotely over a network, section 13 requires
a prominent offer to those users to obtain the corresponding source of your
version at no charge.

### Credit Indweller AI

If LLModelRouter powers your product or service, we'd appreciate a public
acknowledgment in your documentation, About page or technology credits.

> Powered by LLModelRouter from Indweller AI

This shout-out is voluntary. The license's legal notice requirements still apply.

### Commercial licensing

If you need different terms for a proprietary deployment, integration or
redistribution, [contact Indweller AI](mailto:hello@indweller.ai) with the
subject `LLModelRouter commercial licensing`. Describe your use case and
distribution plans. Alternative terms require a separate written agreement.
