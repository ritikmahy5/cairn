#!/usr/bin/env bash
# Check Cairn against one real vLLM engine, end to end, on one GPU host:
# etcd, one index replica, one router, vLLM with its KV-event stream, and
# the engine's cairn-agent, all on 127.0.0.1. Then
# scripts/vllm_route_check.py asks the router, before every request, how
# many leading blocks of the prompt it believes the engine holds, sends the
# request, and compares that with the cached tokens the engine reports.
#
# vLLM is started with a small KV cache (BLOCKS blocks of 16 tokens), so
# later prompts evict earlier ones and repeats also test that evictions
# reach the index.
#
# Run from a checkout with linux binaries in bin/ (make build):
#
#   VENV=~/venv-vllm ETCD=~/etcd deploy/vllm-route-check.sh
#
# VENV is a Python environment with vllm==0.32.0; ETCD the etcd v3.7 server
# binary. MODEL (default Qwen/Qwen3-0.6B) must match the configuration's
# namespace. Caches (model downloads, compiled kernels) go under CACHE,
# default ./.cache. Extra arguments are passed to vllm_route_check.py.
#
# Output: results/vllm-route-check/<UTC time>-<commit>/ with checks.jsonl,
# summary.json, meta.json and every component's log.
set -euo pipefail

: "${VENV:?set VENV to a Python environment with vllm==0.32.0}"
: "${ETCD:?set ETCD to the etcd server binary}"
MODEL=${MODEL:-Qwen/Qwen3-0.6B}
BLOCKS=${BLOCKS:-512}
CONFIG=${CONFIG:-bench/configs/vllm-route-check/one-engine.yaml}
PY="$VENV/bin/python"
B=bin
for f in "$B/cairn-index" "$B/cairn-router" "$B/cairn-agent" "$B/cairnctl" "$ETCD" "$PY"; do
	[ -x "$f" ] || { echo "missing $f" >&2; exit 1; }
done
# COMMIT names the build when the host has no Go toolchain to read it from
# the binary.
commit=${COMMIT:-$(go version -m "$B/cairnctl" 2>/dev/null | awk '$2 == "vcs.revision" {print substr($3, 1, 7)}' || true)}
out=results/vllm-route-check/$(date -u +%Y%m%dT%H%M%SZ)-${commit:-unknown}
mkdir -p "$out"
work=$(mktemp -d)

CACHE=${CACHE:-$PWD/.cache}
export XDG_CACHE_HOME=$CACHE HF_HOME=$CACHE/huggingface VLLM_CACHE_ROOT=$CACHE/vllm \
	TRITON_CACHE_DIR=$CACHE/triton TORCHINDUCTOR_CACHE_DIR=$CACHE/inductor
# vLLM's PyTorch sampler rather than FlashInfer's, which compiles a kernel
# on first use; sampling is not what is checked.
export PATH=$VENV/bin:$PATH VLLM_USE_FLASHINFER_SAMPLER=0
export no_proxy=127.0.0.1,localhost NO_PROXY=127.0.0.1,localhost
mkdir -p "$CACHE"

pids=()
cleanup() {
	for ((i = ${#pids[@]} - 1; i >= 0; i--)); do kill "${pids[i]}" 2>/dev/null || true; done
	wait 2>/dev/null || true
	rm -rf "$work"
}
trap cleanup EXIT
bg() { # LOG COMMAND...: start COMMAND in the background, logging to $out/LOG
	local log=$1
	shift
	"$@" >"$out/$log" 2>&1 &
	pids+=($!)
}
wait_for() { # WHAT SECONDS COMMAND...: retry COMMAND once a second
	local what=$1 n=$2
	shift 2
	for _ in $(seq "$n"); do
		if "$@" >/dev/null 2>&1; then return 0; fi
		sleep 1
	done
	echo "$what not ready after ${n}s; see $out" >&2
	exit 1
}

version=$("$PY" -c 'import vllm; print(vllm.__version__)')
gpu=$(nvidia-smi --query-gpu=name,memory.total --format=csv,noheader 2>/dev/null || echo unknown)
echo "vLLM $version, model $MODEL, GPU $gpu, $BLOCKS KV blocks, cairn ${commit:-unknown}"
[ "$version" = 0.32.0 ] || echo "warning: the agent's adapter targets vLLM 0.32.0; this is $version" >&2

bg etcd.log "$ETCD" --data-dir "$work/etcd" --listen-client-urls http://127.0.0.1:2379 \
	--advertise-client-urls http://127.0.0.1:2379 --listen-peer-urls http://127.0.0.1:2380
wait_for etcd 30 curl -sf http://127.0.0.1:2379/health
"$B/cairnctl" shardmap publish -etcd 127.0.0.1:2379 -config "$CONFIG" -addrs 127.0.0.1:7000
bg index.log "$B/cairn-index" -etcd 127.0.0.1:2379 -config "$CONFIG" -node replica-0-0 -listen 127.0.0.1:7000 \
	-metrics 127.0.0.1:9100
bg router.log "$B/cairn-router" -etcd 127.0.0.1:2379 -config "$CONFIG" -node router-1 -listen 127.0.0.1:7100 \
	-advertise 127.0.0.1:7100 -metrics 127.0.0.1:9101
bg vllm.log "$VENV/bin/vllm" serve "$MODEL" --port 8000 --block-size 16 --num-gpu-blocks-override "$BLOCKS" \
	--max-model-len 4096 --enable-prompt-tokens-details --kv-events-config \
	'{"enable_kv_cache_events": true, "publisher": "zmq", "endpoint": "tcp://*:5557", "replay_endpoint": "tcp://*:5558"}'
wait_for "vllm serve" 900 curl -sf http://127.0.0.1:8000/health
bg agent.log "$B/cairn-agent" -config "$CONFIG" -worker 1 -etcd 127.0.0.1:2379 -vllm-events tcp://127.0.0.1:5557 \
	-vllm-replay tcp://127.0.0.1:5558 -vllm-metrics http://127.0.0.1:8000/metrics
"$B/cairnctl" status -etcd 127.0.0.1:2379 -routers 1 >"$out/status-before.txt" 2>&1 || true

"$PY" scripts/vllm_route_check.py --model "$MODEL" --cairnctl "$B/cairnctl" --config "$CONFIG" \
	--router 127.0.0.1:7100 --block-size 16 --out "$out" "$@"

"$B/cairnctl" status -etcd 127.0.0.1:2379 -routers 1 >"$out/status-after.txt" 2>&1 || true
curl -sf http://127.0.0.1:8000/metrics >"$out/vllm-metrics.txt" || true
printf '{"vllm": "%s", "model": "%s", "gpu": "%s", "kv_blocks": %s, "cairn_commit": "%s"}\n' \
	"$version" "$MODEL" "$gpu" "$BLOCKS" "${commit:-unknown}" >"$out/host.json"
echo "results in $out"
