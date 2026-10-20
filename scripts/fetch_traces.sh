#!/usr/bin/env bash
# Downloads the public Mooncake request traces into traces/mooncake/ and
# verifies each file's SHA-256. The traces are not committed to this
# repository; they come from the Mooncake project at a pinned commit.
# Please cite the Mooncake FAST '25 paper when using them.
#
# Usage: scripts/fetch_traces.sh [destination directory]
set -euo pipefail

commit=89520212377af7114bbba4177021ba092d78ed11
base="https://raw.githubusercontent.com/kvcache-ai/Mooncake/${commit}/FAST25-release"
dest=${1:-traces/mooncake}

# upstream path, local name, SHA-256
files=(
  "traces/conversation_trace.jsonl conversation_trace.jsonl b8cbb061a85206d729d91cdc2981f43c9e0d99209dce588d3af5f7934408b9df"
  "traces/toolagent_trace.jsonl toolagent_trace.jsonl 48a2db1a13d3bc05e6330140c64f604ba366df20d3c9e128b5c35a01c1fa5f71"
  "traces/synthetic_trace.jsonl synthetic_trace.jsonl bd070915a98fc0ed264d7cfef2ce746002eb3076a695ec31ba2674c0111ec131"
  "arxiv-trace/mooncake_trace.jsonl mooncake_trace.jsonl b434f1816a707f4bac697235588184ebc374c9907cb981bb65fb0643471fe711"
)

sha256() {
  if command -v sha256sum >/dev/null; then sha256sum "$1" | cut -d' ' -f1; else shasum -a 256 "$1" | cut -d' ' -f1; fi
}

mkdir -p "$dest"
for entry in "${files[@]}"; do
  read -r path name want <<<"$entry"
  target="$dest/$name"
  if [ -f "$target" ] && [ "$(sha256 "$target")" = "$want" ]; then
    echo "ok        $target"
    continue
  fi
  partial="$target.partial"
  curl --fail --silent --show-error --location --output "$partial" "$base/$path"
  got=$(sha256 "$partial")
  if [ "$got" != "$want" ]; then
    echo "fetch_traces: checksum mismatch for $path: got $got, want $want; kept as $partial" >&2
    exit 1
  fi
  mv "$partial" "$target"
  echo "fetched   $target"
done
