#!/usr/bin/env bash
# Run every point of a live configuration on three or more nodes of one
# allocation: etcd, the index replicas and any routers on one node (or
# spread over several), and the load generator split over the others,
# each process feeding its slice of the fleet, for fleets too large for
# one load generator. Each point's parts are merged into one run. A thin
# wrapper around deploy/live-two-host.sh (see LOAD_NODES there).
#
#   GOOS=linux GOARCH=amd64 make build      # binaries for the cluster, on a shared filesystem
#   CAIRN=$PWD ETCD=/path/to/etcd CONFIG=bench/configs/index-scaling-crossover/sharded.yaml \
#     sbatch --nodes=4 deploy/slurm/live-multi-node.sbatch
#
# POINTS, RESULTS (default $CAIRN/results), PARTS (default $CAIRN/load-parts),
# CONNECTIONS, POINT_TIMEOUT, SCRAPE_EVERY, INDEX_CPU_LIMIT and ETCD_CPUS as
# in deploy/live-two-host.sh.
#
# INDEX_NODES names the index nodes (space-separated; default the first
# node other than this one); with several, the replicas and routers are
# spread over them. LOAD_NODES names the other load nodes (default every
# remaining node). Nodes named in neither stay idle, so runs that differ
# only in their index nodes can share one allocation and the same load
# nodes.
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
others=()
declare -A cpus_of
for i in "${!nodes[@]}"; do
	cpus_of[${nodes[i]}]=${cpus[i]}
	if [ "${nodes[i]}" != "$me" ]; then others+=("${nodes[i]}"); fi
done
[ ${#others[@]} -eq $((${#nodes[@]} - 1)) ] || { echo "this node ($me) is not in the allocation (${nodes[*]})" >&2; exit 1; }
read -ra index <<<"${INDEX_NODES:-${others[0]}}"
if [ -n "${LOAD_NODES+set}" ]; then
	read -ra load <<<"$LOAD_NODES"
else
	load=()
	for n in "${others[@]}"; do [[ " ${index[*]} " == *" $n "* ]] || load+=("$n"); done
fi
for n in "${index[@]}" "${load[@]}"; do
	[ -n "${cpus_of[$n]:-}" ] && [ "$n" != "$me" ] || { echo "$n is not another node of the allocation (${nodes[*]})" >&2; exit 1; }
done
for n in "${load[@]}"; do
	[[ " ${index[*]} " != *" $n "* ]] || { echo "$n is named as both an index and a load node" >&2; exit 1; }
done
# Each index step gets the CPUs of the smallest index node, each load step
# those of the smallest load node.
index_cpus= load_cpus= addrs=()
for n in "${index[@]}"; do
	if [ -z "$index_cpus" ] || [ "${cpus_of[$n]}" -lt "$index_cpus" ]; then index_cpus=${cpus_of[$n]}; fi
	a=$(getent hosts "$n" | awk '{print $1; exit}')
	[ -n "$a" ] || { echo "cannot resolve the index node $n" >&2; exit 1; }
	addrs+=("$a")
done
for n in "${load[@]}"; do
	if [ -z "$load_cpus" ] || [ "${cpus_of[$n]}" -lt "$load_cpus" ]; then load_cpus=${cpus_of[$n]}; fi
done

INDEX_NODE="${index[*]}" INDEX_CPUS=$index_cpus INDEX_HOST="${addrs[*]}" INDEX_DIR=$CAIRN RESULTS=${RESULTS:-$CAIRN/results} \
	LOAD_NODES="${load[*]}" LOAD_CPUS=$load_cpus PARTS=${PARTS:-$CAIRN/load-parts} WORK=${TMPDIR:-/tmp}/cairn-$SLURM_JOB_ID \
	NOTE="slurm job $SLURM_JOB_ID, index on ${index[*]}${INDEX_CPU_LIMIT:+ ($INDEX_CPU_LIMIT CPUs each)}, load on $me ${load[*]}" ETCD=$ETCD CONFIG=$CONFIG \
	exec deploy/live-two-host.sh
