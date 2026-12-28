# Contributing to LLModelRouter

Start with the [local mock](README.md#quick-start) and the [architecture guide](docs/architecture.md).
Please follow the [code of conduct](CODE_OF_CONDUCT.md). For a suspected vulnerability, use
[private security reporting](SECURITY.md) before opening an issue or pull request.

## Propose a change

[Search existing issues](https://github.com/indwellerai/LLModelRouter/issues) first.
Describe the workload, expected result and smallest synthetic example that shows the problem. For changes to routing, supported APIs, storage or defaults, discuss the
compatibility and migration impact before investing in implementation.

## Work locally

1. Fork the project and create a focused branch. Use the Go version in `go.mod` or newer.
2. Reproduce the issue with a local mock or `httptest`. Keep fixtures synthetic. Avoid external
   inference, paid requests and changes to a running installation.
3. Add a regression test. For streaming, check both output and cleanup after cancellation.
   For routing, check which backends received requests and how many times.
4. Run `gofmt` on changed Go files. From the source root, run the relevant checks below.
   The race detector needs a supported host and C toolchain.

```sh
go build ./...
go vet ./...
go test -race -count=1 ./...
```

See [development](docs/development.md) for Linux checks, [fuzz regression inputs](docs/development.md#fuzz-regression-inputs) and benchmarks.
For documentation changes, follow the edited steps in a fresh directory and run
`python3 tools/check-docs.py` with Python 3.9 or newer.

## Submit a pull request

Explain the user impact, link the issue, list checks run and call out skipped tests. Update
the relevant guide and [changelog](CHANGELOG.md) for user-visible changes. Review the staged
diff for secrets, real prompts, local hostnames, build products and unrelated formatting.
Include attribution and license terms for any third-party material. Submit only work you
have permission to contribute under the [GNU AGPL version 3 only](LICENSE).

Contributors retain their copyright. A pull request alone does not give Indweller AI
permission to relicense a contribution under separate proprietary terms. If those
rights are needed, discuss them with the maintainer before merging and document
any additional permission separately.
