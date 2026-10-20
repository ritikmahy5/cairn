#!/usr/bin/env bash
# Runs every Go fuzz target in the module for a fixed time each.
# Usage: scripts/fuzz_all.sh <fuzztime>   e.g. scripts/fuzz_all.sh 30s
set -euo pipefail

fuzztime=${1:?usage: scripts/fuzz_all.sh <fuzztime, e.g. 30s>}
go=${GO:-go}

found=0
pkgs=$("$go" list ./...)
for pkg in $pkgs; do
  # Listing builds the package's tests, so a compile error stops the script
  # here instead of looking like a package without fuzz targets.
  listing=$("$go" test -list '^Fuzz' "$pkg")
  # `go test -fuzz` accepts exactly one target per invocation.
  for target in $(grep '^Fuzz' <<<"$listing" || true); do
    found=1
    echo "== $pkg $target ($fuzztime)"
    "$go" test -run '^$' -fuzz "^${target}\$" -fuzztime "$fuzztime" "$pkg"
  done
done

if [ "$found" -eq 0 ]; then
  echo "fuzz_all: no fuzz targets in this module"
fi
