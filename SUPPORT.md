# Support

LLModelRouter is provided **as is**, without warranty, to the extent permitted by
applicable law. See the [license](LICENSE) for details.

## Commercial support

Indweller AI offers commercial support for LLModelRouter. To discuss your requirements
and available support options, visit [indweller.ai](https://indweller.ai) or email
[hello@indweller.ai](mailto:hello@indweller.ai).

## Community support

Community support is provided on a best-effort basis. Response times and issue
resolution are not guaranteed.

LLModelRouter v1.0.0 is an unreleased source candidate for evaluation on a trusted private
network. Start with one router, the [local mock](README.md#quick-start) and synthetic data.
See [API compatibility](docs/api.md#compatibility) and [distribution](docs/distribution.md)
before choosing a client or platform.

| Situation | First step |
|---|---|
| No requests succeed | Check `/health` and `/ready` separately, then review [troubleshooting](docs/operations.md#troubleshooting). |
| Wrong model or unexpected failover | Check [routing](docs/routing.md) and [key permissions](docs/keys-and-limits.md). |
| Suspected security issue or data exposure | Follow the [private reporting instructions](SECURITY.md). |
| Setup question, reproducible bug or feature idea | [Search existing issues](https://github.com/indwellerai/LLModelRouter/issues) or [choose an issue form](https://github.com/indwellerai/LLModelRouter/issues/new/choose). |

Include `llmodelrouter version`, OS and architecture, installation method, client version and
a minimal mock example. Replace real names and addresses. Never post credentials, raw logs,
configuration files, backups, screenshots with private data or customer content.

## Version policy

Indweller AI has not established a release schedule or backport policy.
