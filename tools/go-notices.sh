#!/bin/sh
# Collect the license set from the same toolchain that builds the executable.
set -eu
dest=${1:?expected destination directory}
root=$(go env GOROOT)
mkdir -p "$dest"
for file in LICENSE PATENTS; do
  cp "$root/$file" "$dest/Go-$file"
  for mod in crypto net sys text; do
    cp "$root/src/vendor/golang.org/x/$mod/$file" "$dest/x-$mod-$file"
  done
done
