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
#
#SBATCH --job-name=cairn-live-node
#SBATCH --partition=short
#SBATCH --nodes=1
#SBATCH --ntasks=1
#SBATCH --exclusive
#SBATCH --time=04:00:00
#SBATCH --output=logs/%x-%j.log
set -euo pipefail

: "${CAIRN:?set CAIRN to the repository on a filesystem the node sees}"
: "${ETCD:?set ETCD to an etcd v3.7 server binary}"
: "${CONFIG:?set CONFIG to the run configuration}"
B="$CAIRN/bin"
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

points=${POINTS:-$(seq "$("$B/cairn-sim" points "$CONFIG" | wc -l)")}
status=0
for point in $points; do
	read -r _ shards replicas routers policy kind < <("$B/cairn-sim" points "$CONFIG" | sed -n "${point}p")
	[ "$kind" = mutations ] && routers=0
	echo "== point $point: $shards shards x $replicas replicas, $routers routers"
	rm -rf "$work/etcd"
	"$ETCD" --name=etcd --data-dir="$work/etcd" --listen-client-urls=http://127.0.0.1:2379 \
		--advertise-client-urls=http://127.0.0.1:2379 --listen-peer-urls=http://127.0.0.1:2380 \
		--initial-advertise-peer-urls=http://127.0.0.1:2380 --initial-cluster=etcd=http://127.0.0.1:2380 \
		>"$work/etcd.log" 2>&1 &
	pids+=($!)
	for _ in $(seq 60); do curl -sf --noproxy '*' http://127.0.0.1:2379/health >/dev/null && break; sleep 1; done
	etcd=127.0.0.1:2379

	addrs=()
	for ((i = 0; i < shards * replicas; i++)); do addrs+=("127.0.0.1:$((7000 + i))"); done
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
			"$B/cairn-index" -etcd "$etcd" -config "$CONFIG" -node "replica-$s-$r" -listen "127.0.0.1:$((7000 + i))" \
				-metrics "127.0.0.1:$((9100 + i))" -metrics-advertise "127.0.0.1:$((9100 + i))" >"$work/replica-$s-$r.log" 2>&1 &
			pids+=($!)
		done
	done
	for ((i = 0; i < routers; i++)); do
		"$B/cairn-router" -etcd "$etcd" -config "$CONFIG" -node "router-$((i + 1))" -listen "127.0.0.1:$((7500 + i))" \
			-advertise "127.0.0.1:$((7500 + i))" -metrics "127.0.0.1:$((9500 + i))" >"$work/router-$i.log" 2>&1 &
		pids+=($!)
	done
	ready=
	for _ in $(seq 60); do
		if "$B/cairnctl" status -etcd "$etcd" -routers "$routers" >/dev/null 2>&1; then ready=1; break; fi
		sleep 2
	done
	if [ -z "$ready" ]; then
		"$B/cairnctl" status -etcd "$etcd" -routers "$routers" || true
		echo "point $point: the cluster never became healthy" >&2
		status=1
		stop
		continue
	fi
	# Replica memory comes from the metrics scrapes; this is the load generator's.
	/usr/bin/time -v -o "$work/usage" "$B/cairn-sim" run -point "$point" -etcd "$etcd" -results "$CAIRN/results" -drain 120s \
		-notes "slurm job $SLURM_JOB_ID on $(hostname): $shards x $replicas replicas, $routers routers, one node" "$CONFIG" || status=1
	grep -E 'Maximum resident set size|Elapsed \(wall clock\)' "$work/usage" | sed 's/^\s*/  load generator: /' || true
	stop
done
exit "$status"
