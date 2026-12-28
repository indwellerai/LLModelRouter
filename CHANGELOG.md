# Changelog

## 1.0.0 — Unreleased

Initial public source candidate for LLModelRouter.

- License the public source under [GNU AGPLv3 only](LICENSE) with [separate commercial licensing inquiries](README.md#commercial-licensing).
- Route OpenAI-compatible requests across configured inference backends with health checks, concurrency limits and failover.
- Manage API keys, quotas, model access and usage through the CLI and web interface.
- Review request history and compare model responses using optional request logging and replay.

Start with [Getting started](docs/getting-started.md). Validate capacity, cancellation and recovery on your own
hardware before relying on the router for production workloads. See [Security reporting](SECURITY.md) for private reports.
