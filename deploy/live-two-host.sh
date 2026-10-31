#!/usr/bin/env bash
# Run every point of a live configuration across two machines: etcd, the
# index replicas and any routers on the index host, the simulator (load
# generator) on this one. Each point gets a fresh etcd and fresh replicas,
# all stopped before the next point.
#
# Run it on the load host, from a copy of the repository with linux bin/
# (deploy/aws/ starts it on two EC2 instances, deploy/slurm/live-two-node.sbatch
# on two nodes of one Slurm allocation):
#
#   INDEX_HOST=10.0.1.23 ETCD=/home/ec2-user/etcd CONFIG=bench/configs/index-scaling/node.yaml \
#     deploy/live-two-host.sh
#
# INDEX_HOST is the index host's private address; this machine must reach
# it over ssh without a password, and the same repository copy must sit at
# the same path there (INDEX_DIR, default this directory). INDEX_HOST=local
# runs both roles on this machine, which is how the script is tested.
# ETCD is the etcd v3.7 server binary on the index host.
#
# Inside a Slurm allocation, INDEX_NODE names the index host as one of the
# allocation's nodes (INDEX_HOST still its address) and the index side is
# started with srun instead of ssh. Slurm stops whatever a step started
# once the step returns, so each point's etcd and replicas run in one step
# that lasts until the point ends; INDEX_CPUS is the number of CPUs that
# step gets (srun gives a step one CPU unless told otherwise).
#
# POINTS limits the run to some points (e.g. POINTS="1 4 7"); RESULTS
# overrides where runs are written (default ./results); POINT_TIMEOUT
# bounds each point's simulator run (default 20m); HEALTH_WAIT bounds how
# long, in seconds, a point's etcd may take to become healthy (default
# 180); SCRAPE_EVERY is the interval between metrics scrapes (default
# 5s; short runs need a shorter one to have two scrapes in the
# measurement window); PPROF=1 serves Go
# profiles from the simulator (127.0.0.1:6060) and each router i
# (127.0.0.1:6070+i on the index host), for diagnosing a slow run; NOTE is
# added to each run's notes (e.g. the instance types).
#
# The index host runs the same script with an internal subcommand
# (index-info, index-etcd, index-replicas, index-serve, index-stop,
# index-logs).
set -euo pipefail

cd "$(dirname "$0")/.."
B="$PWD/bin"
etcd_port=12379 grpc_base=17000 router_base=17500 metrics_base=18000 router_metrics_base=18500 pprof_base=6070
work=${WORK:-/tmp/cairn-two-host}

# --- index host side -------------------------------------------------------

in_use() { ss -Hltn "( sport = :$1 )" | grep -q .; }

# bypass_proxy ADDR: reach ADDR directly. Clusters often export http_proxy
# for outside access, and Go's gRPC client honours it, so without this the
# components' calls to each other go to the proxy and time out.
bypass_proxy() {
	export no_proxy="$1,127.0.0.1,localhost${no_proxy:+,$no_proxy}"
	export NO_PROXY="$1,127.0.0.1,localhost${NO_PROXY:+,$NO_PROXY}"
}

host_info() {
	local gb
	gb=$(free -g | awk '/^Mem:/ {print $2}')
	echo "$(hostname): $(nproc) of $(nproc --all) CPUs usable, $gb GB"
}

# replica_list SHARDS REPLICAS: "shard replica" for every replica, in
# shard-then-replica order. REPLICAS is one count for every shard or, as
# `cairn-sim points` prints it when some shards are hot, a comma-separated
# count per shard.
replica_list() {
	local shards=$1 s r counts
	IFS=, read -ra counts <<<"$2"
	for ((s = 0; s < shards; s++)); do
		for ((r = 0; r < ${counts[s]:-${counts[0]}}; r++)); do echo "$s $r"; done
	done
}

# index-etcd ADDR: start a fresh etcd listening on ADDR, wait until healthy.
index_etcd() {
	local addr=$1
	bypass_proxy "$addr"
	index_stop
	mkdir -p "$work"
	rm -rf "$work/etcd" "$work"/*.log "$work/pids"
	local p
	for p in "$etcd_port" "$((etcd_port + 1))"; do
		if in_use "$p"; then echo "port $p already in use on $(hostname)" >&2; return 1; fi
	done
	"${ETCD:?set ETCD to the etcd server binary}" --name=etcd --data-dir="$work/etcd" \
		--listen-client-urls="http://$addr:$etcd_port" --advertise-client-urls="http://$addr:$etcd_port" \
		--listen-peer-urls="http://127.0.0.1:$((etcd_port + 1))" \
		--initial-advertise-peer-urls="http://127.0.0.1:$((etcd_port + 1))" \
		--initial-cluster="etcd=http://127.0.0.1:$((etcd_port + 1))" >"$work/etcd.log" 2>&1 &
	echo $! >>"$work/pids"
	for _ in $(seq 60); do
		curl -sf --noproxy '*' "http://$addr:$etcd_port/health" >/dev/null && return 0
		sleep 1
	done
	echo "etcd on $addr never became healthy" >&2
	tail -n 20 "$work/etcd.log" >&2
	return 1
}

# index-replicas ADDR CONFIG SHARDS REPLICAS ROUTERS POINT: start the
# replicas and routers of point POINT of CONFIG, listening on ADDR.
index_replicas() {
	local addr=$1 config=$2 shards=$3 replicas=$4 routers=$5 point=$6 etcd="$1:$etcd_port" s r i total
	bypass_proxy "$addr"
	total=$(replica_list "$shards" "$replicas" | wc -l)
	for ((i = 0; i < total; i++)); do
		for p in "$((grpc_base + i))" "$((metrics_base + i))"; do
			if in_use "$p"; then echo "port $p already in use on $(hostname)" >&2; return 1; fi
		done
	done
	i=0
	while read -r s r; do
		"$B/cairn-index" -etcd "$etcd" -config "$config" -point "$point" -node "replica-$s-$r" -listen "$addr:$((grpc_base + i))" \
			-metrics "$addr:$((metrics_base + i))" -metrics-advertise "$addr:$((metrics_base + i))" \
			>"$work/replica-$s-$r.log" 2>&1 &
		echo $! >>"$work/pids"
		i=$((i + 1))
	done < <(replica_list "$shards" "$replicas")
	for ((i = 0; i < routers; i++)); do
		"$B/cairn-router" -etcd "$etcd" -config "$config" -point "$point" -node "router-$((i + 1))" -listen "$addr:$((router_base + i))" \
			-advertise "$addr:$((router_base + i))" -metrics "$addr:$((router_metrics_base + i))" \
			-metrics-advertise "$addr:$((router_metrics_base + i))" ${PPROF:+-pprof "127.0.0.1:$((pprof_base + i))"} \
			>"$work/router-$i.log" 2>&1 &
		echo $! >>"$work/pids"
	done
}

# index-serve ADDR CONFIG SHARDS REPLICAS ROUTERS POINT: start etcd and the
# point's replicas and routers (which wait for the shard map the load host
# publishes), then stay until signalled, stopping them on the way out.
index_serve() {
	trap 'index_stop; exit 0' TERM INT
	echo "index host $(host_info)"
	index_etcd "$1"
	if ! index_replicas "$@"; then
		index_stop
		return 1
	fi
	sleep infinity &
	wait $!
}

# index-stop: stop everything this script started on the index host.
index_stop() {
	[ -f "$work/pids" ] || return 0
	local pids
	mapfile -t pids <"$work/pids"
	kill "${pids[@]}" 2>/dev/null || true
	for _ in $(seq 30); do
		kill -0 "${pids[@]}" 2>/dev/null || break
		sleep 1
	done
	kill -9 "${pids[@]}" 2>/dev/null || true
	rm -f "$work/pids"
}

# index-logs: the last lines of every component's log; the logs live on the
# index host only.
index_logs() {
	local f
	for f in "$work"/*.log; do
		[ -e "$f" ] || continue
		echo "--- $(hostname): $(basename "$f") (last 20 lines)"
		tail -n 20 "$f"
	done
}

case "${1:-}" in
index-info) echo "index host $(host_info)"; exit ;;
index-etcd) shift; index_etcd "$@"; exit ;;
index-replicas) shift; index_replicas "$@"; exit ;;
index-serve) shift; index_serve "$@"; exit ;;
index-stop) index_stop; exit ;;
index-logs) index_logs; exit ;;
"") ;;
*) echo "unknown subcommand $1" >&2; exit 2 ;;
esac

# --- load host side --------------------------------------------------------

: "${INDEX_HOST:?set INDEX_HOST to the private address of the index host, or local}"
: "${CONFIG:?set CONFIG to the run configuration}"
command -v ss >/dev/null || { echo "this script needs ss (iproute2) to check ports" >&2; exit 1; }
results=${RESULTS:-$PWD/results}
index_dir=${INDEX_DIR:-$PWD}
self="deploy/live-two-host.sh"

if [ -n "${INDEX_NODE:-}" ]; then
	: "${INDEX_CPUS:?set INDEX_CPUS to the number of CPUs of the index node}"
	addr=$INDEX_HOST
	srun_index=(srun --nodes=1 --ntasks=1 --overlap -w "$INDEX_NODE")
	on_index() { WORK="$work.index" ETCD="${ETCD:-}" "${srun_index[@]}" --cpus-per-task=1 "$index_dir/$self" "$@"; }
	stop_cmd=(env WORK="$work.index" "${srun_index[@]}" --cpus-per-task=1 "$index_dir/$self" index-stop)
elif [ "$INDEX_HOST" = local ]; then
	addr=127.0.0.1
	on_index() { WORK="$work.index" ETCD="${ETCD:-}" "$PWD/$self" "$@"; }
	stop_cmd=(env WORK="$work.index" "$PWD/$self" index-stop)
else
	addr=$INDEX_HOST
	on_index() {
		ssh -o BatchMode=yes -o StrictHostKeyChecking=accept-new "$INDEX_HOST" \
			"cd $(printf %q "$index_dir") && WORK=$(printf %q "$work.index") ETCD=$(printf %q "${ETCD:-}") PPROF=$(printf %q "${PPROF:-}") $self $(printf '%q ' "$@")"
	}
	stop_cmd=(ssh -o BatchMode=yes -o StrictHostKeyChecking=accept-new "$INDEX_HOST"
		"cd $(printf %q "$index_dir") && WORK=$(printf %q "$work.index") $self index-stop")
fi
bypass_proxy "$addr"
etcd="$addr:$etcd_port"
serve_pid=
# Stop the point's index side: its index-serve step (under srun) or
# whatever index-etcd and index-replicas started.
stop_index() {
	if [ -n "$serve_pid" ]; then
		kill "$serve_pid" 2>/dev/null || true
		# srun can wait many minutes for a step that is slow to exit; do
		# not let that hold the allocation.
		for _ in $(seq 120); do
			kill -0 "$serve_pid" 2>/dev/null || break
			sleep 1
		done
		kill -9 "$serve_pid" 2>/dev/null || true
		wait "$serve_pid" 2>/dev/null || true
		serve_pid=
	fi
	timeout 120 "${stop_cmd[@]}" || echo "stopping the index side failed or timed out" >&2
}
stop_index # whatever an earlier, interrupted run left behind
trap 'stop_index || true' EXIT

time_cmd=()
if [ -x /usr/bin/time ]; then time_cmd=(/usr/bin/time -v -o "$work.usage"); fi
echo "load host $(host_info)"
on_index index-info

points=${POINTS:-$(seq "$("$B/cairn-sim" points "$CONFIG" | wc -l)")}
status=0
for point in $points; do
	read -r _ shards replicas routers policy kind < <("$B/cairn-sim" points "$CONFIG" | sed -n "${point}p")
	if [ "$policy" = full_replica ]; then
		# The routers are the index: start no replicas, and keep the routers
		# even when only mutations are offered.
		shards=0
	elif [ "$kind" = mutations ]; then
		routers=0
	fi
	echo "== point $point: $shards shards x $replicas replicas, $routers routers ($policy)"
	if [ "$policy" = shared_store ]; then
		echo "point $point: this script does not start Redis for the shared-store baseline" >&2
		status=1
		continue
	fi
	if [ -n "${INDEX_NODE:-}" ]; then
		# A plain command, so $! is srun itself and stopping it stops the step.
		WORK="$work.index" ETCD="${ETCD:-}" "${srun_index[@]}" --cpus-per-task="$INDEX_CPUS" --mem=0 \
			"$index_dir/$self" index-serve "$addr" "$CONFIG" "$shards" "$replicas" "$routers" "$point" &
		serve_pid=$!
		healthy=
		# The previous point's step can take a while to release its CPUs.
		for _ in $(seq "${HEALTH_WAIT:-180}"); do
			kill -0 "$serve_pid" 2>/dev/null || break
			if curl -sf --noproxy '*' "http://$etcd/health" >/dev/null; then healthy=1; break; fi
			sleep 1
		done
		if [ -z "$healthy" ]; then
			echo "point $point: etcd on $addr never became healthy; stopping" >&2
			stop_index
			on_index index-logs || true
			status=1
			break
		fi
	elif ! on_index index-etcd "$addr"; then
		on_index index-logs || true
		status=1
		break
	fi
	addrs=()
	if [ "$policy" = full_replica ]; then
		for ((i = 0; i < routers; i++)); do addrs+=("$addr:$((router_base + i))"); done
	else
		total=$(replica_list "$shards" "$replicas" | wc -l)
		for ((i = 0; i < total; i++)); do addrs+=("$addr:$((grpc_base + i))"); done
	fi
	"$B/cairnctl" shardmap publish -etcd "$etcd" -config "$CONFIG" -point "$point" -addrs "$(IFS=,; echo "${addrs[*]}")"
	if [ -z "${INDEX_NODE:-}" ] && ! on_index index-replicas "$addr" "$CONFIG" "$shards" "$replicas" "$routers" "$point"; then
		on_index index-logs || true
		status=1
		break
	fi
	ready=
	for _ in $(seq 60); do
		if "$B/cairnctl" status -etcd "$etcd" -routers "$routers" >/dev/null 2>&1; then ready=1; break; fi
		sleep 2
	done
	if [ -z "$ready" ]; then
		"$B/cairnctl" status -etcd "$etcd" -routers "$routers" || true
		echo "point $point: the cluster never became healthy; stopping" >&2
		stop_index
		on_index index-logs || true
		status=1
		break
	fi
	if ! "${time_cmd[@]}" timeout "${POINT_TIMEOUT:-20m}" "$B/cairn-sim" run -point "$point" -etcd "$etcd" \
		-results "$results" -drain 120s -scrape-every "${SCRAPE_EVERY:-5s}" ${PPROF:+-pprof 127.0.0.1:6060} \
		-notes "two hosts (index on $INDEX_HOST, load on $(hostname))${NOTE:+: $NOTE}: $shards x $replicas replicas, $routers routers" \
		"$CONFIG"; then
		status=1
		stop_index
		on_index index-logs || true
	fi
	if [ ${#time_cmd[@]} -gt 0 ]; then
		grep -E 'Maximum resident set size|Elapsed \(wall clock\)' "$work.usage" | sed 's/^\s*/  load generator: /' || true
	fi
	stop_index
done
exit "$status"
