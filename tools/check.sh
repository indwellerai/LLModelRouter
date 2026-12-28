#!/bin/sh
# Release checks: run before every deploy (and in CI).
#   tools/check.sh          vet, tests with the race detector, Linux build
#   tools/check.sh linux    the same suite inside golang:1.27.5 (needs docker)
#   tools/check.sh full     both, plus govulncheck (source, and the Docker image's
#                           binary), the proxy image's scan (tools/edge-scan.sh)
#                           and a short fuzz pass
set -eu
cd "$(dirname "$0")/.."

# minGo is the oldest Go a release may be built with (1.27.5: GO-2026-7037,
# 7038, 7039, 7049, 7051 and 7052 in 1.27.4; GO-2026-6859 in 1.27.3; the
# crypto/x509 security fix of 1.27.3; GO-2026-6617 in 1.27.1).
minGo=go1.27.5

# atLeast VERSION: VERSION is minGo or newer.
atLeast() { [ "$(printf '%s\n%s\n' "$minGo" "$1" | sort -V | head -1)" = "$minGo" ]; }

local_checks() {
  echo "== toolchain ($(go env GOVERSION), at least $minGo)"
  atLeast "$(go env GOVERSION)" || { echo "Go $(go env GOVERSION) is older than $minGo"; exit 1; }
  echo "== gofmt"
  out=$(gofmt -l .); [ -z "$out" ] || { echo "not formatted: $out"; exit 1; }
  echo "== go vet"
  go vet ./...
  GOOS=linux GOARCH=arm64 go vet ./...
  GOOS=windows GOARCH=amd64 go vet ./...
  echo "== go test -race"
  go test -race -count=1 ./...
  echo "== linux/arm64 build (deployment target)"
  bin=$(mktemp)
  CGO_ENABLED=0 GOOS=linux GOARCH=arm64 go build -trimpath -o "$bin" .
  built=$(go version "$bin" | awk '{print $2}')
  rm -f "$bin"
  atLeast "$built" || { echo "the binary was built with $built, older than $minGo"; exit 1; }
}

linux_checks() {
  echo "== Linux race suite (golang:1.27.5)"
  COPYFILE_DISABLE=1 tar cf - --no-xattrs --no-fflags --exclude=./data --exclude=./config.json --exclude=./llmodelrouter \
    --exclude=./dev --exclude=./.env --exclude=./keys.json --exclude=./proxy --exclude=./audit . |
    docker run --rm -i golang:1.27.5 sh -c 'mkdir /src && tar xf - -C /src && cd /src && go vet ./... && go test -race -count=1 ./...'
}

extra_checks() {
  echo "== govulncheck"
  # Pinned (update deliberately): the tool, not its database, which is always current.
  go run golang.org/x/vuln/cmd/govulncheck@v1.8.0 ./...
  echo "== govulncheck of the binary the Docker image ships"
  # The source scan uses the local Go; the image is built by the Dockerfile's
  # pinned one, which can differ (principal audit, SUPPLY-001).
  img=llmodelrouter-vulncheck:$$
  dir=$(mktemp -d)
  docker build -q --target build -t "$img" . >/dev/null
  cid=$(docker create "$img")
  docker cp "$cid:/llmodelrouter" "$dir/llmodelrouter" >/dev/null
  docker rm "$cid" >/dev/null
  docker rmi "$img" >/dev/null
  go run golang.org/x/vuln/cmd/govulncheck@v1.8.0 -mode=binary "$dir/llmodelrouter"
  rm -rf "$dir"
  echo "== govulncheck of the proxy's Caddy (accepted advisories: deploy/caddy-waivers.txt)"
  tools/edge-scan.sh # separately from the router's: engineering audit, SUPPLY-002
  echo "== fuzz (10s each)"
  tools/fuzz.sh 10 # every package's fuzzers, as CI runs them
}

case "${1:-}" in
  "") local_checks ;;
  linux) linux_checks ;;
  full) local_checks; linux_checks; extra_checks ;;
  *) echo "usage: $0 [linux|full]"; exit 2 ;;
esac
echo "== all checks passed"
