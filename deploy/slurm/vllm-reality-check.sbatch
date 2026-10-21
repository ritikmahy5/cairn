#!/usr/bin/env bash
# Record a real vLLM's KV-event stream and measure its prefill and decode
# times, on one GPU. Two servers run one after the other:
#
#   1. with a deliberately small KV cache (256 blocks, so blocks get evicted;
#      the maximum prompt length is cut to what it holds), driven by
#      chat requests that share prefixes, some with a cache salt, while
#      scripts/record_vllm_events.py records every event message;
#   2. with the default cache, measured by scripts/calibrate_vllm.py.
#
# Outputs, in the repository:
#   testdata/real_vllm_<yyyymmdd>_<model>.msgpack (+ .json sidecar)
#   results/cost-calibration/<run-id>/{measurements.jsonl,meta.json}
#   vllm-reality-check-<job>.log (this job's log, in the submit directory)
#
# Set the partition and GPU request for the cluster on the sbatch command
# line. VENV is a Python environment with vLLM 0.32.0 installed (pip install
# vllm==0.32.0); CAIRN the repository checkout; MODULES, if set, environment
# modules to load first (e.g. the Python the venv was made with). Every cache
# (model downloads, compiled kernels) goes under CACHE, by default
# $CAIRN/.cache, so nothing is written to the home directory.
#
# STEPS="record", or STEPS="calibrate", runs one part only.
#
#   CAIRN=$PWD VENV=/scratch/$USER/venvs/vllm-0.32 MODULES=python/3.13.5 \
#     sbatch --partition=gpu --gres=gpu:1 deploy/slurm/vllm-reality-check.sbatch
#
#SBATCH --job-name=vllm-reality-check
#SBATCH --nodes=1
#SBATCH --ntasks=1
#SBATCH --cpus-per-task=8
#SBATCH --mem=32G
#SBATCH --time=01:30:00
#SBATCH --output=vllm-reality-check-%j.log
set -euo pipefail

: "${CAIRN:?set CAIRN to the repository checkout}"
: "${VENV:?set VENV to a Python environment with vllm==0.32.0}"
MODEL=${MODEL:-Qwen/Qwen3-0.6B}
PORT=${PORT:-8000}
EVENTS=${EVENTS:-5557}
REPLAY=${REPLAY:-5558}
PY="$VENV/bin/python"
cd "$CAIRN"
if [ -n "${MODULES:-}" ]; then
	# shellcheck disable=SC2086 # a list of modules
	module load $MODULES
fi
CACHE=${CACHE:-$CAIRN/.cache}
export XDG_CACHE_HOME=$CACHE HF_HOME=$CACHE/huggingface VLLM_CACHE_ROOT=$CACHE/vllm \
	TRITON_CACHE_DIR=$CACHE/triton TORCHINDUCTOR_CACHE_DIR=$CACHE/inductor \
	FLASHINFER_WORKSPACE_BASE=$CACHE VLLM_CONFIG_ROOT=$CACHE/vllm-config
# Libraries without such a setting write under $HOME (FlashInfer's kernel
# workspace did); give them one in the cache too, so the job never writes to
# the real home directory.
export HOME=$CACHE/home
mkdir -p "$CACHE" "$HOME"
# Tools the venv installs (ninja) on the path; and vLLM's PyTorch sampler
# rather than FlashInfer's, which compiles a kernel on first use and needs a
# CUDA compiler the venv does not have. Sampling is not what is measured.
export PATH=$VENV/bin:$PATH VLLM_USE_FLASHINFER_SAMPLER=0
# The server is reached on this node; a cluster's HTTP proxy settings would
# otherwise send curl and Python's urllib to the proxy even for 127.0.0.1.
export no_proxy=127.0.0.1,localhost${no_proxy:+,$no_proxy} NO_PROXY=127.0.0.1,localhost${NO_PROXY:+,$NO_PROXY}

version=$("$PY" -c 'import vllm; print(vllm.__version__)')
echo "vLLM $version, model $MODEL, host $(hostname), GPU: $(nvidia-smi --query-gpu=name,memory.total --format=csv,noheader || true)"
if [ "$version" != "0.32.0" ]; then
	echo "warning: the adapter targets vLLM 0.32.0; this is $version" >&2
fi

server=
stop_server() {
	if [ -n "$server" ]; then
		kill "$server" 2>/dev/null || true
		wait "$server" 2>/dev/null || true
		server=
	fi
}
trap stop_server EXIT

start_server() { # extra vllm serve arguments...
	"$VENV/bin/vllm" serve "$MODEL" --port "$PORT" "$@" &
	server=$!
	for _ in $(seq 180); do
		if curl -sf "http://127.0.0.1:$PORT/health" >/dev/null; then
			return 0
		fi
		if ! kill -0 "$server" 2>/dev/null; then
			echo "vllm serve exited during start-up" >&2
			exit 1
		fi
		sleep 5
	done
	echo "vllm serve did not become healthy in 15 minutes" >&2
	exit 1
}

slug=$(echo "$MODEL" | tr '/A-Z' '-a-z' | tr -cd 'a-z0-9.-')
stamp=$(date -u +%Y%m%dT%H%M%SZ)

# STEPS chooses the parts to run; CALIBRATE_ARGS are extra arguments for
# calibrate_vllm.py, e.g. a grid reaching longer contexts.
STEPS=${STEPS:-record calibrate}
CALIBRATE_ARGS=${CALIBRATE_ARGS:-}

if [[ " $STEPS " == *" record "* ]]; then
	echo "== recording the KV-event stream"
	start_server --num-gpu-blocks-override 256 --max-model-len 2048 --kv-events-config \
		"{\"enable_kv_cache_events\": true, \"publisher\": \"zmq\", \"endpoint\": \"tcp://*:$EVENTS\", \"replay_endpoint\": \"tcp://*:$REPLAY\"}"
	rec="testdata/real_vllm_$(date -u +%Y%m%d)_${slug}.msgpack"
	"$PY" scripts/record_vllm_events.py --endpoint "tcp://127.0.0.1:$EVENTS" --replay "tcp://127.0.0.1:$REPLAY" \
		--server "http://127.0.0.1:$PORT" --drive 400 --seconds 20 --out "$rec"
	stop_server
	echo "recording: $rec ($(wc -c <"$rec") bytes) and $rec.json"
fi

if [[ " $STEPS " == *" calibrate "* ]]; then
	echo "== measuring prefill and decode times"
	start_server --enable-prompt-tokens-details
	# shellcheck disable=SC2086 # a list of arguments
	"$PY" scripts/calibrate_vllm.py --server "http://127.0.0.1:$PORT" --out "results/cost-calibration/${stamp}-vllm-calibration" $CALIBRATE_ARGS
	stop_server
	echo "calibration: results/cost-calibration/${stamp}-vllm-calibration/"
fi
echo "== done"
