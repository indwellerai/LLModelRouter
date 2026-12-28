#!/bin/sh
# Mutation fuzzing of every package's Fuzz targets (the router's and
# internal/*), each run in its own package: what CI and tools/check.sh full
# both run, so a parser package can't drop out of one of them.
#   tools/fuzz.sh [seconds per target, default 10]
set -eu
cd "$(dirname "$0")/.."
t="${1:-10}"
for d in . internal/*; do
  for f in $(grep -ho '^func Fuzz[A-Za-z0-9_]*' "$d"/*_test.go 2>/dev/null | sed 's/^func //'); do
    echo "== $d $f"
    go test -run '^$' -fuzz "^$f\$" -fuzztime "${t}s" "./$d"
  done
done
