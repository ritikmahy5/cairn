#!/usr/bin/env bash
# Replay a slice of a Mooncake-format trace through Cairn to a fleet of
# real vLLM engines on one multi-GPU host, once per routing policy, and
# record what the engines report: each request's time to first token and
# the prompt tokens it found in its prefix cache (cairnctl replay).
#
# Per policy the whole stack starts fresh, so every replay begins with
# empty caches: etcd, the index (two shards, or none for full_replica,
# whose router holds the whole index), one router, ENGINES vLLM engines
# (one per GPU by default, each with its KV-event stream) and one cairn-agent per
# engine. Then the slice is replayed and everything is stopped.
#
# Run from a checkout with linux binaries in bin/ (make build):
#
#   VENV=~/venv-vllm ETCD=~/etcd TRACE=traces/mooncake/conversation_trace.jsonl \
#     DURATION=10m deploy/vllm-fleet.sh
#
# VENV is a Python environment with vllm==0.32.0; ETCD the etcd v3.7
# server binary. MODEL (default Qwen/Qwen3-0.6B) must match the configs'
# namespace and VOCAB (default 151643, its first special token's ID) the
# model. START, DURATION and TIME_SCALE select and pace the slice (trace
# time; scale 1 is the trace's own pace); MAX_OUTPUT caps generated
# tokens (0: the trace's). POLICIES (default "random least-loaded
# full-replica cairn") name configs in bench/configs/vllm-fleet/.
# GPU_UTIL is vLLM's --gpu-memory-utilization (default 0.9), which sets
# how much of each GPU the KV cache gets; MAX_MODEL_LEN (default 40960)
# its context limit. Caches go under CACHE, default ./.cache.
#
# ENGINES_PER_GPU (default 1) puts that many engines on each GPU, engine i
# on GPU i / ENGINES_PER_GPU. Engines sharing a GPU need KV_CACHE_BYTES,
# vLLM's --kv-cache-memory-bytes, which fixes each engine's KV cache
# instead of deriving it from GPU_UTIL. vLLM still checks at start that the
# GPU's free memory is at least GPU_UTIL of its total, so GPU_UTIL must then
# leave room for the engines already running (0.2 for four on one GPU, say),
# and engines sharing a GPU start one after another. The KV cache size each
# engine logs is written to kv-cache.txt; with KV_CACHE_BYTES set, every
# engine must log one, and the same one.
#
# WARMUP_START (whole seconds, e.g. 720s, before START) first replays the
# trace from there up to START through the same stack, so that requests in
# the slice find the earlier turns they continue already cached, as they
# would in a fleet that had been running. The warm-up is paced by
# WARMUP_SCALE (default 1) with outputs capped at WARMUP_MAX_OUTPUT tokens
# (default 1: later prompts never contain generated text, so short outputs
# fill the caches with the same prefixes at far less decoding work). Its
# requests are written apart and not counted in the slice's summary. If
# its median time to first token exceeds WARMUP_MAX_P50_MS (default 2000),
# the engines fell behind even so, and the run stops there.
#
# Output: results/vllm-fleet/<UTC time>-<commit>/<policy>/ with the
# replay's requests.jsonl, summary.json and meta.json (and the warm-up's
# in warmup/), every component's log and each engine's final metrics;
# host.json beside them.
set -euo pipefail

: "${VENV:?set VENV to a Python environment with vllm==0.32.0}"
: "${ETCD:?set ETCD to the etcd server binary}"
: "${TRACE:?set TRACE to a Mooncake-format trace}"
: "${DURATION:?set DURATION to the length of the slice in trace time, e.g. 10m}"
MODEL=${MODEL:-Qwen/Qwen3-0.6B}
VOCAB=${VOCAB:-151643}
ENGINES=${ENGINES:-4}
POLICIES=${POLICIES:-random least-loaded full-replica cairn}
START=${START:-0s} TIME_SCALE=${TIME_SCALE:-1} MAX_OUTPUT=${MAX_OUTPUT:-0}
GPU_UTIL=${GPU_UTIL:-0.9} MAX_MODEL_LEN=${MAX_MODEL_LEN:-40960}
ENGINES_PER_GPU=${ENGINES_PER_GPU:-1} KV_CACHE_BYTES=${KV_CACHE_BYTES:-}
[[ $ENGINES_PER_GPU =~ ^[1-9][0-9]*$ ]] || { echo "ENGINES_PER_GPU must be a positive whole number; got $ENGINES_PER_GPU" >&2; exit 1; }
[ -z "$KV_CACHE_BYTES" ] || [[ $KV_CACHE_BYTES =~ ^[1-9][0-9]*$ ]] || { echo "KV_CACHE_BYTES must be a whole number of bytes; got $KV_CACHE_BYTES" >&2; exit 1; }
if [ "$ENGINES_PER_GPU" -gt 1 ] && [ -z "$KV_CACHE_BYTES" ]; then
	echo "ENGINES_PER_GPU=$ENGINES_PER_GPU needs KV_CACHE_BYTES: each engine would otherwise size its KV cache from GPU_UTIL of the whole GPU" >&2
	exit 1
fi
WARMUP_START=${WARMUP_START:-} WARMUP_SCALE=${WARMUP_SCALE:-1} WARMUP_MAX_OUTPUT=${WARMUP_MAX_OUTPUT:-1}
WARMUP_MAX_P50_MS=${WARMUP_MAX_P50_MS:-2000}
warmup_duration=
if [ -n "$WARMUP_START" ]; then
	for v in WARMUP_START START; do
		[[ ${!v} =~ ^[0-9]+s$ ]] || { echo "$v must be whole seconds such as 720s when WARMUP_START is set; got ${!v}" >&2; exit 1; }
	done
	[ "${WARMUP_START%s}" -lt "${START%s}" ] || { echo "WARMUP_START ($WARMUP_START) must come before START ($START)" >&2; exit 1; }
	warmup_duration=$((${START%s} - ${WARMUP_START%s}))s
fi
PY="$VENV/bin/python"
B=bin
for f in "$B/cairn-index" "$B/cairn-router" "$B/cairn-agent" "$B/cairnctl" "$ETCD" "$PY" "$TRACE"; do
	[ -e "$f" ] || { echo "missing $f" >&2; exit 1; }
done
for p in $POLICIES; do
	[ -f "bench/configs/vllm-fleet/$p.yaml" ] || { echo "no config bench/configs/vllm-fleet/$p.yaml" >&2; exit 1; }
done
gpus=$(nvidia-smi --query-gpu=name,memory.total --format=csv,noheader)
need=$(((ENGINES + ENGINES_PER_GPU - 1) / ENGINES_PER_GPU))
[ "$(wc -l <<<"$gpus")" -ge "$need" ] || { echo "$ENGINES engines, $ENGINES_PER_GPU per GPU, need $need GPUs; found: $gpus" >&2; exit 1; }
commit=${COMMIT:-$(go version -m "$B/cairnctl" 2>/dev/null | awk '$2 == "vcs.revision" {print substr($3, 1, 7)}' || true)}
out=results/vllm-fleet/$(date -u +%Y%m%dT%H%M%SZ)-${commit:-unknown}
mkdir -p "$out"

CACHE=${CACHE:-$PWD/.cache}
export XDG_CACHE_HOME=$CACHE HF_HOME=$CACHE/huggingface VLLM_CACHE_ROOT=$CACHE/vllm \
	TRITON_CACHE_DIR=$CACHE/triton TORCHINDUCTOR_CACHE_DIR=$CACHE/inductor
# vLLM's PyTorch sampler rather than FlashInfer's, which compiles a kernel
# on first use; sampling is not what is measured.
export PATH=$VENV/bin:$PATH VLLM_USE_FLASHINFER_SAMPLER=0
export no_proxy=127.0.0.1,localhost NO_PROXY=127.0.0.1,localhost
mkdir -p "$CACHE"

version=$("$PY" -c 'import vllm; print(vllm.__version__)')
echo "vLLM $version, model $MODEL, $ENGINES engines, $ENGINES_PER_GPU per GPU, cairn ${commit:-unknown}"
echo "$gpus"
[ "$version" = 0.32.0 ] || echo "warning: the agent's adapter targets vLLM 0.32.0; this is $version" >&2

pids=() work=
stop_stack() {
	# Engines run in their own process groups so that their worker
	# processes stop with them.
	for ((i = ${#pids[@]} - 1; i >= 0; i--)); do kill -- "-${pids[i]}" 2>/dev/null || kill "${pids[i]}" 2>/dev/null || true; done
	wait 2>/dev/null || true
	pids=()
	[ -z "$work" ] || rm -rf "$work"
	work=
	# The next policy's engines need the GPUs' memory back.
	for _ in $(seq 120); do
		[ -z "$(nvidia-smi --query-compute-apps=pid --format=csv,noheader)" ] && return 0
		sleep 1
	done
	echo "GPU memory still held after 120 s:" >&2
	nvidia-smi --query-compute-apps=pid,process_name,used_memory --format=csv >&2
	return 1
}
trap stop_stack EXIT
bg() { # DIR LOG COMMAND...: start COMMAND in its own process group, logging to DIR/LOG
	local dir=$1 log=$2
	shift 2
	setsid "$@" >"$dir/$log" 2>&1 &
	pids+=($!)
}
wait_for() { # WHAT SECONDS COMMAND...: retry COMMAND once a second
	local what=$1 n=$2
	shift 2
	for _ in $(seq "$n"); do
		if "$@" >/dev/null 2>&1; then return 0; fi
		sleep 1
	done
	echo "$what not ready after ${n}s" >&2
	return 1
}

run_policy() { # POLICY
	local policy=$1 cfg=bench/configs/vllm-fleet/$1.yaml dir=$out/$1 shards i engines= addrs=
	mkdir -p "$dir"
	work=$(mktemp -d)
	shards=$(awk '/^index:/ {for (i = 1; i <= NF; i++) if ($i == "shards:") {gsub(/[,}]/, "", $(i + 1)); print $(i + 1)}}' "$cfg")
	bg "$dir" etcd.log "$ETCD" --data-dir "$work/etcd" --listen-client-urls http://127.0.0.1:2379 \
		--advertise-client-urls http://127.0.0.1:2379 --listen-peer-urls http://127.0.0.1:2380
	wait_for etcd 30 curl -sf http://127.0.0.1:2379/health || return 1
	if [ "$policy" = full-replica ]; then
		# The router is the index: no replicas, and the shard map names it.
		addrs=127.0.0.1:7100
	else
		for ((i = 0; i < shards; i++)); do addrs+=${addrs:+,}127.0.0.1:$((7000 + i)); done
	fi
	"$B/cairnctl" shardmap publish -etcd 127.0.0.1:2379 -config "$cfg" -addrs "$addrs" >"$dir/shardmap.txt" 2>&1 || return 1
	if [ "$policy" != full-replica ]; then
		for ((i = 0; i < shards; i++)); do
			bg "$dir" "index-$i.log" "$B/cairn-index" -etcd 127.0.0.1:2379 -config "$cfg" -node "replica-$i-0" \
				-listen "127.0.0.1:$((7000 + i))" -metrics "127.0.0.1:$((9100 + i))"
		done
	fi
	bg "$dir" router.log "$B/cairn-router" -etcd 127.0.0.1:2379 -config "$cfg" -node router-1 -listen 127.0.0.1:7100 \
		-advertise 127.0.0.1:7100 -metrics 127.0.0.1:9150
	for ((i = 0; i < ENGINES; i++)); do
		bg "$dir" "vllm-$((i + 1)).log" env CUDA_VISIBLE_DEVICES=$((i / ENGINES_PER_GPU)) "$VENV/bin/vllm" serve "$MODEL" \
			--port $((8000 + i)) --block-size 16 --gpu-memory-utilization "$GPU_UTIL" --max-model-len "$MAX_MODEL_LEN" \
			${KV_CACHE_BYTES:+--kv-cache-memory-bytes "$KV_CACHE_BYTES"} --enable-prompt-tokens-details --kv-events-config \
			"{\"enable_kv_cache_events\": true, \"publisher\": \"zmq\", \"endpoint\": \"tcp://*:$((5600 + i))\", \"replay_endpoint\": \"tcp://*:$((5700 + i))\"}"
		# Each engine checks the GPU's free memory as it starts, so one that
		# shares its GPU waits until the engine before it is up.
		if [ "$ENGINES_PER_GPU" -gt 1 ]; then
			wait_for "vllm serve $((i + 1)) on GPU $((i / ENGINES_PER_GPU))" 900 curl -sf "http://127.0.0.1:$((8000 + i))/health" || return 1
		fi
	done
	: >"$dir/kv-cache.txt"
	for ((i = 0; i < ENGINES; i++)); do
		wait_for "vllm serve $((i + 1)) on GPU $((i / ENGINES_PER_GPU))" 900 curl -sf "http://127.0.0.1:$((8000 + i))/health" || return 1
		echo "$((i + 1)) $(grep -o 'KV cache size: [0-9,]* tokens' "$dir/vllm-$((i + 1)).log" | head -1 | tr -cd '0-9')" >>"$dir/kv-cache.txt"
		# Workers are numbered from 1; engine i serves worker i + 1.
		bg "$dir" "agent-$((i + 1)).log" "$B/cairn-agent" -config "$cfg" -worker $((i + 1)) -etcd 127.0.0.1:2379 \
			-vllm-events "tcp://127.0.0.1:$((5600 + i))" -vllm-replay "tcp://127.0.0.1:$((5700 + i))" \
			-vllm-metrics "http://127.0.0.1:$((8000 + i))/metrics"
		engines+=${engines:+,}$((i + 1))=http://127.0.0.1:$((8000 + i))
	done
	if [ -n "$KV_CACHE_BYTES" ] && { awk 'NF < 2' "$dir/kv-cache.txt" | grep -q . ||
		[ "$(awk '{print $2}' "$dir/kv-cache.txt" | sort -u | wc -l)" -ne 1 ]; }; then
		echo "with KV_CACHE_BYTES=$KV_CACHE_BYTES every engine should log vLLM's 'KV cache size: N tokens' line" \
			"with the same N; engine and tokens:" >&2
		cat "$dir/kv-cache.txt" >&2
		return 1
	fi
	wait_for "every component healthy" 120 "$B/cairnctl" status -etcd 127.0.0.1:2379 -routers 1 || {
		"$B/cairnctl" status -etcd 127.0.0.1:2379 -routers 1 >"$dir/status-before.txt" 2>&1 || true
		return 1
	}
	"$B/cairnctl" status -etcd 127.0.0.1:2379 -routers 1 >"$dir/status-before.txt" 2>&1
	if [ -n "$WARMUP_START" ]; then
		echo "== $policy: warm-up from $WARMUP_START for $warmup_duration at scale $WARMUP_SCALE," \
			"outputs capped at $WARMUP_MAX_OUTPUT ($(date -u +%T))"
		"$B/cairnctl" replay -config "$cfg" -router 127.0.0.1:7100 -trace "$TRACE" -start "$WARMUP_START" \
			-duration "$warmup_duration" -time-scale "$WARMUP_SCALE" -model "$MODEL" -vocab "$VOCAB" \
			-max-model-len "$MAX_MODEL_LEN" -max-output "$WARMUP_MAX_OUTPUT" -engines "$engines" -out "$dir/warmup" \
			-notes "warm-up, not scored; vllm $version; $ENGINES engines, $ENGINES_PER_GPU per GPU, on $(head -1 <<<"$gpus")${KV_CACHE_BYTES:+; kv-cache-memory-bytes $KV_CACHE_BYTES}; policy $policy" || return 1
		local p50
		p50=$("$PY" -c 'import json, sys; print(json.load(open(sys.argv[1]))["ttft_us"]["p50"] / 1000)' \
			"$dir/warmup/summary.json") || return 1
		if ! "$PY" -c 'import sys; sys.exit(float(sys.argv[1]) > float(sys.argv[2]))' "$p50" "$WARMUP_MAX_P50_MS"; then
			echo "warm-up median time to first token is $p50 ms, above WARMUP_MAX_P50_MS=$WARMUP_MAX_P50_MS:" \
				"the engines fell behind; stopping before the slice" >&2
			return 3
		fi
		echo "warm-up done, median time to first token $p50 ms ($(date -u +%T))"
	fi
	echo "== $policy: replaying $TRACE from $START for $DURATION at scale $TIME_SCALE ($(date -u +%T))"
	local rc=0
	"$B/cairnctl" replay -config "$cfg" -router 127.0.0.1:7100 -trace "$TRACE" -start "$START" -duration "$DURATION" \
		-time-scale "$TIME_SCALE" -model "$MODEL" -vocab "$VOCAB" -max-model-len "$MAX_MODEL_LEN" -max-output "$MAX_OUTPUT" \
		-engines "$engines" -out "$dir/replay" \
		-notes "vllm $version; $ENGINES engines, $ENGINES_PER_GPU per GPU, on $(head -1 <<<"$gpus")${KV_CACHE_BYTES:+; kv-cache-memory-bytes $KV_CACHE_BYTES}; gpu-memory-utilization $GPU_UTIL; policy $policy" || rc=$?
	"$B/cairnctl" status -etcd 127.0.0.1:2379 -routers 1 >"$dir/status-after.txt" 2>&1 || true
	for ((i = 0; i < ENGINES; i++)); do curl -sf "http://127.0.0.1:$((8000 + i))/metrics" >"$dir/vllm-$((i + 1))-metrics.txt" || true; done
	return "$rc"
}

status=0
for policy in $POLICIES; do
	rc=0
	run_policy "$policy" || rc=$?
	[ "$rc" = 0 ] || { echo "policy $policy failed; logs in $out/$policy" >&2; status=1; }
	stop_stack || { status=1; break; }
	# A warm-up that fell behind would fall behind for every policy.
	[ "$rc" != 3 ] || break
done
printf '{"vllm": "%s", "model": "%s", "engines": %s, "engines_per_gpu": %s, "gpus": "%s", "gpu_memory_utilization": %s, "kv_cache_memory_bytes": %s, "cairn_commit": "%s"}\n' \
	"$version" "$MODEL" "$ENGINES" "$ENGINES_PER_GPU" "$(tr '\n' ';' <<<"$gpus")" "$GPU_UTIL" "${KV_CACHE_BYTES:-null}" \
	"${commit:-unknown}" >"$out/host.json"
echo "results in $out"
exit "$status"
