#!/usr/bin/env bash
# Run every point of a live configuration on three or more nodes of one
# allocation: etcd, the index replicas and any routers on one node, and the
# load generator split over all the others, each process feeding its slice
# of the fleet, for fleets too large for one load generator. Each point's
# parts are merged into one run. A thin wrapper around
# deploy/live-two-host.sh (see LOAD_NODES there).
#
#   GOOS=linux GOARCH=amd64 make build      # binaries for the cluster, on a shared filesystem
#   CAIRN=$PWD ETCD=/path/to/etcd CONFIG=bench/configs/index-scaling-crossover/sharded.yaml \
#     sbatch --nodes=4 deploy/slurm/live-multi-node.sbatch
#
# POINTS, RESULTS (default $CAIRN/results), PARTS (default $CAIRN/load-parts),
# CONNECTIONS, POINT_TIMEOUT and SCRAPE_EVERY as in deploy/live-two-host.sh.
#
#SBATCH --job-name=cairn-live-multi-node
#SBATCH --partition=short
#SBATCH --nodes=3
#SBATCH --ntasks-per-node=1
#SBATCH --exclusive
#SBATCH --time=08:00:00
#SBATCH --output=logs/%x-%j.log
set -euo pipefail

: "${CAIRN:?set CAIRN to the repository on a filesystem every node sees}"
: "${ETCD:?set ETCD to an etcd v3.7 server binary}"
: "${CONFIG:?set CONFIG to the run configuration}"
[ -f "$ETCD" ] && [ -x "$ETCD" ] || { echo "ETCD=$ETCD is not an executable file" >&2; exit 1; }
cd "$CAIRN"

mapfile -t nodes < <(scontrol show hostnames "$SLURM_JOB_NODELIST")
[ ${#nodes[@]} -ge 3 ] || { echo "expected three or more nodes, got ${nodes[*]}; use live-two-node.sbatch for two" >&2; exit 1; }
# SLURM_JOB_CPUS_PER_NODE lists CPUs in node order, e.g. "56(x4)" or "56,128".
cpus=()
IFS=, read -ra counts <<<"$SLURM_JOB_CPUS_PER_NODE"
for c in "${counts[@]}"; do
	if [[ $c =~ ^([0-9]+)\(x([0-9]+)\)$ ]]; then
		for ((i = 0; i < BASH_REMATCH[2]; i++)); do cpus+=("${BASH_REMATCH[1]}"); done
	else
		cpus+=("$c")
	fi
done
me=$(hostname -s)
index= index_cpus= load=() load_cpus=
for i in "${!nodes[@]}"; do
	n=${nodes[i]}
	if [ "$n" = "$me" ]; then continue; fi
	if [ -z "$index" ]; then
		index=$n index_cpus=${cpus[i]}
	else
		load+=("$n")
		# Each load step gets the CPUs of the smallest load node.
		if [ -z "$load_cpus" ] || [ "${cpus[i]}" -lt "$load_cpus" ]; then load_cpus=${cpus[i]}; fi
	fi
done
[ ${#load[@]} -eq $((${#nodes[@]} - 2)) ] || { echo "this node ($me) is not in the allocation (${nodes[*]})" >&2; exit 1; }
addr=$(getent hosts "$index" | awk '{print $1; exit}')
[ -n "$addr" ] || { echo "cannot resolve the index node $index" >&2; exit 1; }

INDEX_NODE=$index INDEX_CPUS=$index_cpus INDEX_HOST=$addr INDEX_DIR=$CAIRN RESULTS=${RESULTS:-$CAIRN/results} \
	LOAD_NODES="${load[*]}" LOAD_CPUS=$load_cpus PARTS=${PARTS:-$CAIRN/load-parts} WORK=${TMPDIR:-/tmp}/cairn-$SLURM_JOB_ID \
	NOTE="slurm job $SLURM_JOB_ID, index on $index, load on $me ${load[*]}" ETCD=$ETCD CONFIG=$CONFIG \
	exec deploy/live-two-host.sh
