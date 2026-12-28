# Security policy

## Report a vulnerability privately

Email the LLModelRouter maintainer at [hello@indweller.ai](mailto:hello@indweller.ai) with the subject
`[LLModelRouter security] Short description`. Keep sensitive details out of public issues, discussions and pull requests.

Please include what you can safely share.

- The version from `llmodelrouter version`, OS, CPU architecture and installation method
- Whether the router runs behind a proxy and which provider type is involved
- The observed behavior, expected behavior and potential impact
- Minimal reproduction steps using synthetic data and an isolated test environment

Remove keys, cookies, authorization headers, private hosts, user identifiers, prompts, completions and tool arguments.
Avoid attaching raw configuration, backups, logs or traces. If the details need a secure transfer method, send a brief
summary first and agree on a channel with the maintainer. If credentials were exposed, revoke or rotate them.

Please coordinate public disclosure with the maintainer so affected users can prepare. Only test systems you are
authorized to assess.

## Version coverage

Please report issues in the current v1 source, including prerelease builds. If you encountered an issue in an older
build, include its version. There is no published long-term support, backport or response-time commitment.
See [security guidance](docs/security.md) for deployment settings and the [changelog](CHANGELOG.md) for release notes.
