# <img src="web/favicon.svg" alt="" width="44" height="44" align="absmiddle"> LLModelRouter

[![Latest release](https://img.shields.io/github/v/release/indwellerai/LLModelRouter)](https://github.com/indwellerai/LLModelRouter/releases/latest)
[![CI](https://github.com/indwellerai/LLModelRouter/actions/workflows/ci.yml/badge.svg)](https://github.com/indwellerai/LLModelRouter/actions/workflows/ci.yml)
[![Source v1.0.0](https://img.shields.io/badge/source-v1.0.0-475569)](https://github.com/indwellerai/LLModelRouter/tree/v1.0.0)
[![Go 1.27.5 or newer](https://img.shields.io/badge/Go-1.27.5%2B-007d9c?logo=go&logoColor=white)](docs/development.md)
[![License AGPL-3.0-only](https://img.shields.io/badge/license-AGPL--3.0--only-236b52)](LICENSE)

**One OpenAI-compatible endpoint for your team's inference servers.**

LLModelRouter is a self-hosted LLM gateway for vLLM, SGLang, llama.cpp, Ollama and
other servers that speak the OpenAI API. Run one Go binary with a built-in dashboard
and no external database.

[Download](#download) · [Try it without a GPU](#quick-start) · [Connect a real backend](docs/getting-started.md) · [API reference](docs/api.md) · [Documentation](#documentation)

![LLModelRouter dashboard showing 30 days of synthetic token usage, traffic by model and four mock backends](docs/assets/dashboard.png)

*Simulated traffic on local mock servers.* [Explore the dashboard](#dashboard-tour) · [Watch the maintenance demo (21 seconds, MP4)](docs/assets/maintenance.mp4)

If two servers host the same model, your team can use one model name and one base URL.
LLModelRouter routes requests to the least busy eligible backend using active request
counts and engine queue data when available. You can drain a server for maintenance
without changing client settings.

## Download

Choose a **[v1.0.0 release package](https://github.com/indwellerai/LLModelRouter/releases/tag/v1.0.0)** for your machine.

| System | AMD64 (x86-64) | ARM64 |
|---|---|---|
| Linux | [AMD64 .tar.gz](https://github.com/indwellerai/LLModelRouter/releases/download/v1.0.0/llmodelrouter-v1.0.0-linux-amd64.tar.gz) | [ARM64 .tar.gz](https://github.com/indwellerai/LLModelRouter/releases/download/v1.0.0/llmodelrouter-v1.0.0-linux-arm64.tar.gz) |
| macOS | [Intel .tar.gz](https://github.com/indwellerai/LLModelRouter/releases/download/v1.0.0/llmodelrouter-v1.0.0-darwin-amd64.tar.gz) | [Apple silicon .tar.gz](https://github.com/indwellerai/LLModelRouter/releases/download/v1.0.0/llmodelrouter-v1.0.0-darwin-arm64.tar.gz) |
| Windows | [AMD64 .zip](https://github.com/indwellerai/LLModelRouter/releases/download/v1.0.0/llmodelrouter-v1.0.0-windows-amd64.zip) | [ARM64 .zip](https://github.com/indwellerai/LLModelRouter/releases/download/v1.0.0/llmodelrouter-v1.0.0-windows-arm64.zip) |

[Verify your archive](docs/distribution.md#using-a-standalone-archive) against
[SHA256SUMS](https://github.com/indwellerai/LLModelRouter/releases/download/v1.0.0/SHA256SUMS) before extracting it. Start on a trusted private
machine and review the [deployment limits](#deployment-scope) before sharing access.

Prefer to build it yourself? From the repository root with Go 1.27.5 or newer,
run `go build -o llmodelrouter .`. For Docker on Linux, see [Compose setup](docs/operations.md#docker-compose).

## Quick start

Try the dashboard with the built-in echo server. It simulates a model named
`qwen` locally. You don't need a GPU, model weights or a provider account.

Open two terminals in the same fresh, writable directory containing the executable.
The commands below use Bash. In Windows PowerShell, use `.\llmodelrouter.exe` in
place of `./llmodelrouter`.

**1. Start the mock backend in terminal 1.**

```sh
./llmodelrouter version
./llmodelrouter mock -listen 127.0.0.1:9000 -models qwen
```

**2. Create the configuration and keys once in terminal 2.**

```sh
./llmodelrouter init -backend http://127.0.0.1:9000/v1 -model qwen -max-concurrent 4 -key me
```

Save the **admin key** for the dashboard and the **client key** for API requests
privately. The default LAN profile listens on all interfaces. **Before starting
the router**, open `config.json` and change `"listen": ":4000"` to
`"listen": "127.0.0.1:4000"`. Then run the following in terminal 2.

```sh
./llmodelrouter serve
```

**3. Send your first message.** Open [the dashboard](http://127.0.0.1:4000/),
sign in with the admin key, and select **Playground**. Choose `qwen` and send
`Hi`. The mock should reply `echo: Hi`. Check the request in **Overview**.

<details>
<summary>Test the API with curl instead</summary>

Open a third Bash terminal. Paste the client key for `me` at the hidden prompt.

```bash
curl -fsS http://127.0.0.1:4000/ready
read -r -s -p "Client key: " router_key
printf 'Authorization: Bearer %s\n' "$router_key" | curl -fsS -H @- \
  -H 'Content-Type: application/json' http://127.0.0.1:4000/v1/chat/completions \
  -d '{"model":"qwen","messages":[{"role":"user","content":"Hi"}]}'
unset router_key
```

Look for `echo: Hi` in the response.

</details>

Stop both processes with Ctrl+C in their respective terminals. To connect a real
backend, follow [Getting started](docs/getting-started.md) in a fresh directory.
See [client setup](docs/getting-started.md#6-connect-clients) for the OpenAI Python
SDK, Open WebUI, OpenCode and other clients.

## What it does

![Clients share one OpenAI-compatible endpoint. LLModelRouter checks keys, quotas, routing policy and available capacity before selecting a configured backend.](docs/assets/architecture.svg)

| Task | How LLModelRouter helps |
|---|---|
| [Share GPU capacity](docs/routing.md) | Set concurrency caps, priority tiers and failover rules. Keep traffic local or explicitly configure cloud spillover. |
| [Control access](docs/keys-and-limits.md) | Give each person or application a key with model allowlists, request limits and daily or monthly token quotas. |
| [Watch your servers](docs/observability.md) | Track queue depth, time to first token, throughput and KV cache pressure where engines report them. Export metrics to Prometheus and configure alerts. |
| [Compare models](docs/replay-and-feedback.md) | Route a share of traffic to a canary, shadow requests or replay logged prompts and compare answers side by side. |
| [Understand costs](docs/web-ui.md) | Review requests, errors, tokens and costs by user and model. Compare local costs with estimated cloud costs. |
| [Manage changes](docs/configuration.md) | Reload keys and configuration while running, review configuration history and restore earlier settings. |

### Diagnose problems with Advisor

Why are answers getting cut off? Is one API key occupying every available slot?
[Advisor](docs/advisor.md) checks the last 24 hours of traffic and engine metrics,
shows the evidence behind each finding and suggests a fix. You decide whether to
apply changes. For longer trends, generate a usage report covering 1, 7 or 30 days.

## Dashboard tour

These captures show the built-in UI using fictional teams, generated usage history
and local echo servers. The model names are examples. The timings, traffic volumes
and replay results illustrate the interface and should not be used as benchmarks.

[Watch the maintenance demo (MP4)](docs/assets/maintenance.mp4) to see one backend
drain, a second backend stream a reply under the same model name, and the first
return to service.

<details>
<summary>Explore seven dashboard views</summary>

| [Model routing](docs/assets/models.png) | [Backend health](docs/assets/backends.png) |
|---|---|
| ![Two backends serving one model with individual concurrency caps](docs/assets/models.png) | ![Engine throughput, running requests and cache usage](docs/assets/backends.png) |
| [Advisor](docs/assets/advisor.png) | [Usage](docs/assets/usage.png) |
| ![Advisor explains why answers hit the output token limit](docs/assets/advisor.png) | ![Daily token consumption and totals by demo key](docs/assets/usage.png) |
| [Requests](docs/assets/requests.png) | [Playground](docs/assets/playground.png) |
| ![Live request list with status, token counts and serving backend](docs/assets/requests.png) | ![Two streamed echo replies with timing and routing details](docs/assets/playground.png) |

**[Replay comparison](docs/assets/replays.png)**

![Five requests replayed on a second echo server with matching replies and latency summaries](docs/assets/replays.png)

</details>

## API compatibility

The [client API](docs/api.md#client-api-v1) supports chat, completions, responses,
embeddings, audio, images and [batch operations](docs/batches.md) for authorized
keys. Each backend must implement the OpenAI-compatible operation you call.
LLModelRouter does not translate between provider protocols.

The router can rewrite model names, apply parameter defaults and overrides, and cap
output length. It removes engine-specific fields such as `chat_template` and
`priority` unless explicitly allowed by `engine_fields`. Retrieving, cancelling
and deleting stored responses are unsupported. Check the [compatibility notes](docs/api.md#compatibility)
before switching a client.

## Deployment scope

Run a single router with private storage on a trusted network. This release has
not been qualified for direct internet exposure or production GPU workloads.
Test capacity limits, cancellation and recovery on your hardware before relying
on it for production traffic.

Review every backend, fallback, canary, shadow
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
