#!/usr/bin/env bash
# Downloads the archive of Cairn's live runs, verifies its SHA-256 and every
# file's against the SHA256SUMS inside it, and puts the run directories
# under results/. Live runs cannot be rerun to the same numbers, so they are
# kept outside this repository; results/reference/ holds their summaries.
# The archive is written by analysis/pack_live_runs.py.
#
# Usage: scripts/fetch_results.sh [results directory]
set -euo pipefail

# The archive is a release asset of this repository.
url="https://github.com/ritikmahy5/cairn/releases/download/live-runs-2026-12-10/cairn-live-runs.tar.gz"
want=7e65e73c88c56019e1d2d62a880a9a91e875c1f137e26a197942be49fbf53a2d
dest=${1:-results}

if [ -z "$url" ]; then
  echo "fetch_results: the live-run archive has not been published yet, so there is nothing to fetch" >&2
  exit 1
fi

sha256() {
  if command -v sha256sum >/dev/null; then sha256sum "$1" | cut -d' ' -f1; else shasum -a 256 "$1" | cut -d' ' -f1; fi
}

work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
curl --fail --silent --show-error --location --output "$work/cairn-live-runs.tar.gz" "$url"
got=$(sha256 "$work/cairn-live-runs.tar.gz")
if [ "$got" != "$want" ]; then
  echo "fetch_results: checksum mismatch: got $got, want $want" >&2
  exit 1
fi
tar -xzf "$work/cairn-live-runs.tar.gz" -C "$work"
if command -v sha256sum >/dev/null; then
  (cd "$work/cairn-live-runs" && sha256sum --quiet -c SHA256SUMS)
else
  (cd "$work/cairn-live-runs" && shasum -a 256 --quiet -c SHA256SUMS)
fi
mkdir -p "$dest"
for d in "$work"/cairn-live-runs/*/; do
  experiment=$(basename "$d")
  mkdir -p "$dest/$experiment"
  for run in "$d"*/; do
    if [ -e "$dest/$experiment/$(basename "$run")" ]; then
      echo "kept      $dest/$experiment/$(basename "$run") (already there)"
    else
      mv "$run" "$dest/$experiment/"
      echo "fetched   $dest/$experiment/$(basename "$run")"
    fi
  done
done
