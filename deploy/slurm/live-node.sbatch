#!/usr/bin/env bash
# Run every point of a live configuration on one node: for each point a
# fresh etcd, the point's index replicas (and routers, if it routes
# requests) as local processes on their own ports, and the simulator, then
# everything is stopped before the next point. Components talk over
# loopback, so the runs measure what the index processes sustain on this
# node's cores, not network effects.
#
#   GOOS=linux GOARCH=amd64 make build      # binaries for the cluster, on a shared filesystem
#   CAIRN=$PWD ETCD=/path/to/etcd CONFIG=bench/configs/index-scaling/node.yaml \
#     sbatch deploy/slurm/live-node.sbatch
#
# POINTS limits the run to some points (e.g. POINTS="1 4 7"); default all.
# RESULTS overrides where runs are written (default $CAIRN/results).
# POINT_TIMEOUT bounds each point's simulator run (default 20m): a point
# whose load generator stalls is stopped, its run left incomplete (the run
# check rejects it), and the next point starts.
#
#SBATCH --job-name=cairn-live-node
#SBATCH --partition=short
#SBATCH --nodes=1
#SBATCH --ntasks=1
#SBATCH --exclusive
#SBATCH --time=08:00:00
#SBATCH --output=logs/%x-%j.log
set -euo pipefail

: "${CAIRN:?set CAIRN to the repository on a filesystem the node sees}"
: "${ETCD:?set ETCD to an etcd v3.7 server binary}"
: "${CONFIG:?set CONFIG to the run configuration}"
[ -f "$ETCD" ] && [ -x "$ETCD" ] || { echo "ETCD=$ETCD is not an executable file" >&2; exit 1; }
B="$CAIRN/bin"
results=${RESULTS:-$CAIRN/results}
cd "$CAIRN"
work=${TMPDIR:-/tmp}/cairn-$SLURM_JOB_ID
mkdir -p "$work"
echo "node $(hostname): $(nproc) CPUs, $(free -g | awk '/^Mem:/ {print $2}') GB"

pids=()
stop() {
	if [ ${#pids[@]} -gt 0 ]; then
		kill "${pids[@]}" 2>/dev/null || true
		wait "${pids[@]}" 2>/dev/null || true
	fi
	pids=()
}
trap stop EXIT

# Ports well away from the common service defaults: cluster nodes often run
# their own daemons (e.g. a Prometheus node exporter on 9100). Each point
# checks its ports are free before starting anything on them.
etcd_port=12379 grpc_base=17000 router_base=17500 metrics_base=18000 router_metrics_base=18500
command -v ss >/dev/null || { echo "this script needs ss (iproute2) to check ports" >&2; exit 1; }
in_use() { ss -Hltn "( sport = :$1 )" | grep -q .; }
need_free() {
	local p bad=()
	for p in "$@"; do in_use "$p" && bad+=("$p"); done
	if [ ${#bad[@]} -gt 0 ]; then
		echo "ports already in use on $(hostname): ${bad[*]}" >&2
		ss -Hltnp | grep -E ":($(IFS='|'; echo "${bad[*]}"))\b" >&2 || true
		return 1
	fi
}
# On a failure, show what each component said: the logs are in a node-local
# directory that disappears with the job.
show_logs() {
	local f
	for f in "$work"/*.log; do
		[ -e "$f" ] || continue
		echo "--- $(basename "$f") (last 20 lines)"
		tail -n 20 "$f"
	done
}

points=${POINTS:-$(seq "$("$B/cairn-sim" points "$CONFIG" | wc -l)")}
status=0
for point in $points; do
	read -r _ shards replicas routers policy kind < <("$B/cairn-sim" points "$CONFIG" | sed -n "${point}p")
	case $replicas in *,*)
		echo "point $point: hot shards (per-shard replica counts) need deploy/live-two-host.sh" >&2
		status=1
		continue
		;;
	esac
	[ "$kind" = mutations ] && routers=0
	echo "== point $point: $shards shards x $replicas replicas, $routers routers"
	ports=("$etcd_port" "$((etcd_port + 1))")
	for ((i = 0; i < shards * replicas; i++)); do ports+=("$((grpc_base + i))" "$((metrics_base + i))"); done
	for ((i = 0; i < routers; i++)); do ports+=("$((router_base + i))" "$((router_metrics_base + i))"); done
	if ! need_free "${ports[@]}"; then
		status=1
		break
	fi
	rm -rf "$work/etcd" "$work"/*.log
	"$ETCD" --name=etcd --data-dir="$work/etcd" --listen-client-urls="http://127.0.0.1:$etcd_port" \
		--advertise-client-urls="http://127.0.0.1:$etcd_port" --listen-peer-urls="http://127.0.0.1:$((etcd_port + 1))" \
		--initial-advertise-peer-urls="http://127.0.0.1:$((etcd_port + 1))" --initial-cluster="etcd=http://127.0.0.1:$((etcd_port + 1))" \
		>"$work/etcd.log" 2>&1 &
	pids+=($!)
	etcd=127.0.0.1:$etcd_port
	healthy=
	for _ in $(seq 60); do
		if curl -sf --noproxy '*' "http://$etcd/health" >/dev/null; then healthy=1; break; fi
		sleep 1
	done
	if [ -z "$healthy" ]; then
		echo "point $point: etcd never became healthy; stopping" >&2
		show_logs
		status=1
		break
	fi

	addrs=()
	for ((i = 0; i < shards * replicas; i++)); do addrs+=("127.0.0.1:$((grpc_base + i))"); done
	if [ "$policy" = shared_store ]; then
		echo "point $point: this script does not start Redis for the shared-store baseline" >&2
		status=1
		stop
		continue
	fi
	"$B/cairnctl" shardmap publish -etcd "$etcd" -config "$CONFIG" -point "$point" -addrs "$(IFS=,; echo "${addrs[*]}")"
	for ((s = 0; s < shards; s++)); do
		for ((r = 0; r < replicas; r++)); do
			i=$((s * replicas + r))
			"$B/cairn-index" -etcd "$etcd" -config "$CONFIG" -point "$point" -node "replica-$s-$r" -listen "127.0.0.1:$((grpc_base + i))" \
				-metrics "127.0.0.1:$((metrics_base + i))" -metrics-advertise "127.0.0.1:$((metrics_base + i))" >"$work/replica-$s-$r.log" 2>&1 &
			pids+=($!)
		done
	done
	for ((i = 0; i < routers; i++)); do
		"$B/cairn-router" -etcd "$etcd" -config "$CONFIG" -point "$point" -node "router-$((i + 1))" -listen "127.0.0.1:$((router_base + i))" \
			-advertise "127.0.0.1:$((router_base + i))" -metrics "127.0.0.1:$((router_metrics_base + i))" \
			-metrics-advertise "127.0.0.1:$((router_metrics_base + i))" >"$work/router-$i.log" 2>&1 &
		pids+=($!)
	done
	ready=
	for _ in $(seq 60); do
		if "$B/cairnctl" status -etcd "$etcd" -routers "$routers" >/dev/null 2>&1; then ready=1; break; fi
		sleep 2
	done
	if [ -z "$ready" ]; then
		"$B/cairnctl" status -etcd "$etcd" -routers "$routers" || true
		echo "point $point: the cluster never became healthy; stopping" >&2
		show_logs
		status=1
		break
	fi
	# Replica memory comes from the metrics scrapes; this is the load generator's.
	/usr/bin/time -v -o "$work/usage" timeout "${POINT_TIMEOUT:-20m}" "$B/cairn-sim" run -point "$point" -etcd "$etcd" -results "$results" -drain 120s \
		-notes "slurm job $SLURM_JOB_ID on $(hostname): $shards x $replicas replicas, $routers routers, one node" "$CONFIG" || { status=1; show_logs; }
	grep -E 'Maximum resident set size|Elapsed \(wall clock\)' "$work/usage" | sed 's/^\s*/  load generator: /' || true
	stop
done
exit "$status"
