#!/usr/bin/env bash
# Run every point of a live configuration on the two nodes of one
# allocation: etcd, the index replicas and any routers on one node, the
# simulator (load generator) on the other, so the load generator does not
# compete with the replicas for cores. Components talk over the cluster
# network. A thin wrapper around deploy/live-two-host.sh, which starts the
# index side on the other node with srun.
#
#   GOOS=linux GOARCH=amd64 make build      # binaries for the cluster, on a shared filesystem
#   CAIRN=$PWD ETCD=/path/to/etcd CONFIG=bench/configs/index-scaling-two-node/node.yaml \
#     sbatch deploy/slurm/live-two-node.sbatch
#
# POINTS, RESULTS (default $CAIRN/results), POINT_TIMEOUT and SCRAPE_EVERY as in
# deploy/live-two-host.sh. Both nodes must be large (at least 128 CPUs):
# the load generator needs a big machine of its own, and partitions often
# mix node sizes. Override with sbatch --mincpus.
#
#SBATCH --job-name=cairn-live-two-node
#SBATCH --partition=short
#SBATCH --nodes=2
#SBATCH --ntasks-per-node=1
#SBATCH --exclusive
#SBATCH --mincpus=128
#SBATCH --time=08:00:00
#SBATCH --output=logs/%x-%j.log
set -euo pipefail

: "${CAIRN:?set CAIRN to the repository on a filesystem both nodes see}"
: "${ETCD:?set ETCD to an etcd v3.7 server binary}"
: "${CONFIG:?set CONFIG to the run configuration}"
[ -f "$ETCD" ] && [ -x "$ETCD" ] || { echo "ETCD=$ETCD is not an executable file" >&2; exit 1; }
cd "$CAIRN"

mapfile -t nodes < <(scontrol show hostnames "$SLURM_JOB_NODELIST")
[ ${#nodes[@]} -eq 2 ] || { echo "expected two nodes, got ${nodes[*]}" >&2; exit 1; }
me=$(hostname -s)
case "$me" in
"${nodes[0]}") index=${nodes[1]} ;;
"${nodes[1]}") index=${nodes[0]} ;;
*) echo "this node ($me) is not in the allocation (${nodes[*]})" >&2; exit 1 ;;
esac
addr=$(getent hosts "$index" | awk '{print $1; exit}')
[ -n "$addr" ] || { echo "cannot resolve the index node $index" >&2; exit 1; }
# SLURM_JOB_CPUS_PER_NODE lists CPUs in node order, e.g. "128(x2)" or "64,128".
cpus=()
IFS=, read -ra counts <<<"$SLURM_JOB_CPUS_PER_NODE"
for c in "${counts[@]}"; do
	if [[ $c =~ ^([0-9]+)\(x([0-9]+)\)$ ]]; then
		for ((i = 0; i < BASH_REMATCH[2]; i++)); do cpus+=("${BASH_REMATCH[1]}"); done
	else
		cpus+=("$c")
	fi
done
[ "${nodes[0]}" = "$index" ] && index_cpus=${cpus[0]} || index_cpus=${cpus[1]}

INDEX_NODE=$index INDEX_CPUS=$index_cpus INDEX_HOST=$addr INDEX_DIR=$CAIRN RESULTS=${RESULTS:-$CAIRN/results} WORK=${TMPDIR:-/tmp}/cairn-$SLURM_JOB_ID \
	NOTE="slurm job $SLURM_JOB_ID, index on $index, load on $me" ETCD=$ETCD CONFIG=$CONFIG \
	exec deploy/live-two-host.sh
