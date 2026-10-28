#!/usr/bin/env bash
# Run one point of a live configuration across the nodes of a Slurm job:
# etcd on the first node, one index replica per node on the next S x R
# nodes, routers (if the configuration routes requests) on the nodes after
# those, and the simulator on the last node.
#
# This is a template. It has not been run on a cluster yet; check that the
# cluster allows TCP connections between the job's nodes on the ports
# below before relying on it. Metrics use port 18000, not the usual 9100,
# which cluster nodes often already serve (a Prometheus node exporter).
# Adjust the #SBATCH lines to the cluster and to the point:
# nodes = 2 + shards x replicas (+ routers).
#
#   GOOS=linux GOARCH=amd64 make build      # binaries for the cluster, on a shared filesystem
#   CAIRN=$PWD ETCD=/path/to/etcd CONFIG=bench/configs/index-scaling/live-small.yaml POINT=3 \
#     sbatch --nodes=6 deploy/slurm/live-point.sbatch
#
#SBATCH --job-name=cairn-live
#SBATCH --nodes=6
#SBATCH --ntasks-per-node=1
#SBATCH --exclusive
#SBATCH --time=00:30:00
#SBATCH --output=cairn-live-%j.log
set -euo pipefail

: "${CAIRN:?set CAIRN to the repository on a filesystem every node sees}"
: "${ETCD:?set ETCD to an etcd v3.7 server binary}"
: "${CONFIG:?set CONFIG to the run configuration}"
POINT=${POINT:-1}
B="$CAIRN/bin"
work=${TMPDIR:-/tmp}/cairn-$SLURM_JOB_ID

mapfile -t nodes < <(scontrol show hostnames "$SLURM_JOB_NODELIST")
read -r _ shards replicas routers policy kind < <("$B/cairn-sim" points "$CONFIG" | sed -n "${POINT}p")
case $replicas in *,*)
	echo "point $POINT: hot shards (per-shard replica counts) need deploy/live-two-host.sh" >&2
	exit 1
	;;
esac
if [ "$policy" = shared_store ]; then
	echo "this template does not start Redis for the shared-store baseline" >&2
	exit 1
fi
[ "$kind" = mutations ] && routers=0
need=$((2 + shards * replicas + routers))
if [ "${#nodes[@]}" -lt "$need" ]; then
	echo "point $POINT needs $need nodes (etcd, $shards x $replicas replicas, $routers routers, simulator); the job has ${#nodes[@]}" >&2
	exit 1
fi
etcd_host=${nodes[0]}
sim_host=${nodes[$((${#nodes[@]} - 1))]}
etcd="$etcd_host:2379"
pids=()
cleanup() { kill "${pids[@]}" 2>/dev/null || true; wait 2>/dev/null || true; }
trap cleanup EXIT

srun --nodes=1 --ntasks=1 -w "$etcd_host" "$ETCD" --name=etcd --data-dir="$work/etcd" \
	--listen-client-urls=http://0.0.0.0:2379 --advertise-client-urls="http://$etcd" \
	--listen-peer-urls=http://0.0.0.0:2380 --initial-advertise-peer-urls="http://$etcd_host:2380" \
	--initial-cluster="etcd=http://$etcd_host:2380" &
pids+=($!)
for _ in $(seq 60); do curl -sf "http://$etcd/health" >/dev/null && break; sleep 1; done

addrs=()
for ((i = 0; i < shards * replicas; i++)); do addrs+=("${nodes[$((1 + i))]}:7000"); done
"$B/cairnctl" shardmap publish -etcd "$etcd" -config "$CONFIG" -point "$POINT" -addrs "$(IFS=,; echo "${addrs[*]}")"

for ((s = 0; s < shards; s++)); do
	for ((r = 0; r < replicas; r++)); do
		host=${nodes[$((1 + s * replicas + r))]}
		srun --nodes=1 --ntasks=1 -w "$host" "$B/cairn-index" -etcd "$etcd" -config "$CONFIG" -point "$POINT" \
			-node "replica-$s-$r" -listen :7000 -metrics :18000 -metrics-advertise "$host:18000" &
		pids+=($!)
	done
done
for ((i = 0; i < routers; i++)); do
	host=${nodes[$((1 + shards * replicas + i))]}
	srun --nodes=1 --ntasks=1 -w "$host" "$B/cairn-router" -etcd "$etcd" -config "$CONFIG" -point "$POINT" \
		-node "router-$((i + 1))" -listen :7100 -advertise "$host:7100" -metrics :18000 \
		-metrics-advertise "$host:18000" &
	pids+=($!)
done
for _ in $(seq 60); do "$B/cairnctl" status -etcd "$etcd" -routers "$routers" >/dev/null && break; sleep 2; done
"$B/cairnctl" status -etcd "$etcd" -routers "$routers"

srun --nodes=1 --ntasks=1 -w "$sim_host" "$B/cairn-sim" run -point "$POINT" -etcd "$etcd" -results "$CAIRN/results" \
	-notes "slurm job $SLURM_JOB_ID: $shards x $replicas replicas, $routers routers on ${nodes[*]}" "$CONFIG"
