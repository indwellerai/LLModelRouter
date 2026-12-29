# LLModelRouter tools

Run these commands from the **repository root** in a source checkout. The router
executable runs independently of these utilities. For installation, see the
[quick start](../README.md#quick-start).

## Start with local checks

Use Go 1.27.5 or newer and Python 3.9 or newer. The commands below use the
Python standard library and a temporary router with mock backends. They need
no provider account, API key or GPU.

```sh
python3 tools/check-docs.py
go build -o llmodelrouter .
python3 tools/qualify.py --binary ./llmodelrouter --concurrency 4
```

[qualify.py](qualify.py) starts disposable processes on loopback, checks model
listing, buffered chat, streaming, usage and cancellation, and writes JSON to
standard output. Its default runs exercise vLLM and llama.cpp metrics formats.
These measurements describe the mock workload. Qualify each real engine separately.

## Development and release checks

| Command | What it does | Requirements and access |
|---|---|---|
| `python3 tools/check-docs.py` | Checks the public guides, local links, versions, badge references, license and setup examples. | Python. Runs locally. |
| `tools/check.sh` | Checks Go version, formatting, vet, race tests and a Linux ARM64 build. | POSIX shell, `sort -V`, Go and a C compiler on a host supporting the race detector. |
| `tools/check.sh linux` | Runs vet and race tests inside a Linux container. | Docker and tar with `--no-xattrs` and `--no-fflags` support. May pull the Go image. |
| `tools/fuzz.sh 2` | Runs each Go fuzz target for two seconds. The default is ten seconds per target. | Shell and Go. Failures can create regression inputs. See [fuzz testing](../docs/development.md#fuzz-regression-inputs). |
| `tools/edge-scan.sh` | Scans the pinned Caddy binaries for Linux ARM64 and AMD64 against the [reviewed waivers](../deploy/caddy-waivers.txt). | Bash, Docker, tar, Go and Python. Requires direct Docker Hub access to verify the pinned index and select each platform digest. May download images, the scanner and vulnerability data. |
| `tools/check.sh full` | Combines the local and Linux checks, scans the source and container binary, scans Caddy and runs the fuzz suite. | All of the above, Docker builds and network access for dependencies and vulnerability data. |

Use a clean checkout and a trusted Docker daemon for `linux` and `full`.
The Linux test sends a tar archive of the working directory to Docker with
specific exclusions. Git ignore rules do not control that archive.

### Build release candidates

On a Unix host with Git, Go, Python and POSIX shell, choose a new output directory.

```sh
python3 tools/release.py --target linux-arm64 --out dist/local-arm64
```

Omit `--target` for all six targets. Add `--require-clean` for a release build
from a clean commit. [release.py](release.py) creates local archives, SBOMs and
checksums. It does not publish them. Both packaging and the Docker build call
[go-notices.sh](go-notices.sh) to collect license and patent notices from the
selected Go toolchain. See [distribution](../docs/distribution.md) for verification.

## Testing a running router

**These commands can generate billable inference traffic.** Use an authorized,
isolated test route with a limited client key. Check every fallback and shadow
destination first. Store the key in a private file outside the checkout. Set
`ROUTER_URL` to the router origin without `/v1`, `KEY_FILE` to the file path
and `MODEL` to the client-facing model name.

### Chat and streaming

```sh
python3 tools/qualify.py --url "$ROUTER_URL" --model "$MODEL" --key-file "$KEY_FILE" --concurrency 1
```

Use HTTPS or loopback HTTP. Concurrency ranges from 1 to 16. To include the
cancellation check, supply both `--engine vllm` or `--engine llamacpp` and
`--metrics "$METRICS_URL"`. Use an idle engine and a private metrics URL
accessible without credentials.

### OpenAI SDK behavior

[sdkcheck.py](sdkcheck.py) requires the Python `openai` package. Run it in a
virtual environment with the package installed. The SDK base URL includes `/v1`.

```sh
python3 tools/sdkcheck.py --base-url "$ROUTER_URL/v1" --key-file "$KEY_FILE" "$MODEL"
```

It checks model access, buffered and streamed chat, tool calls, JSON mode and
error responses. Budget several thousand tokens per model. An optional
`--quota-key-file` enables a rate-limit check with a separate low-quota key.

### Client disconnects

[cancelcheck.sh](cancelcheck.sh) requires Bash, curl and an idle engine. Set
`METRICS_URL` to the engine's metrics endpoint. Preview the destination first.

```sh
tools/cancelcheck.sh --print-target "$ROUTER_URL" "$KEY_FILE" "$MODEL" "$METRICS_URL" vllm:num_requests_running
```

The preview exits before reading the key or sending requests. For llama.cpp use
`llamacpp:requests_processing`. Remove `--print-target` to start a long generation,
disconnect after three seconds and check that the running count returns to
baseline within ten seconds. Run on a trusted host because curl receives the
authorization header as a process argument. Use `--cacert FILE` for a private CA.

## Backup recovery

[restore-drill.sh](restore-drill.sh) requires Bash, Docker, tar, Python with
time zone data, the running `llmodelrouter` Compose container and admin access.
Set `MR_DIR` to the deployment directory and `ARCHIVE` to a trusted backup.

```sh
tools/restore-drill.sh "$ARCHIVE"
```

The drill reads the live router's admin API and compares keys, usage and
accounting with a temporary restore. The restored copy runs `inspect` with
networking disabled. [pinned_get.py](pinned_get.py) is an internal helper
that verifies the live certificate for HTTPS before sending the admin key.
Keep the archive and diagnostic output private. See the
[restore procedure](../docs/production.md#backups-and-restore) for details.
