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
# INDEX_NODE names the index host as a machine to start it on (INDEX_HOST
# still its address), which is the multi-machine mode below. Inside a Slurm
# allocation the index side is then started with srun: Slurm stops
# whatever a step started once the step returns, so each point's etcd and
# replicas run in one step that lasts until the point ends; INDEX_CPUS is
# the number of CPUs that step gets (srun gives a step one CPU unless told
# otherwise). Outside an allocation it is started over ssh, which needs the
# same password-less access and repository path as above on every machine
# named; INDEX_CPUS is not used.
#
# In this mode the index can also span several machines: INDEX_NODE then
# lists them (space-separated) and INDEX_HOST their addresses in the same
# order. etcd runs on the first; the replicas, in shard-then-replica
# order, and the routers are dealt out over the machines in turn, so 16
# shards on two machines put 8 on each and two routers one on each.
# INDEX_CPU_LIMIT caps the CPUs the replicas and routers of each index
# machine may use (pinned with taskset), so that an index machine, rather
# than the load, is the limit at a load the load generators can offer;
# etcd is then pinned to ETCD_CPUS (default 4) other CPUs of the first
# machine, so the capped index and etcd do not compete.
#
# POINTS limits the run to some points (e.g. POINTS="1 4 7"); RESULTS
# overrides where runs are written (default ./results); POINT_TIMEOUT
# bounds each point's simulator run (default 20m); HEALTH_WAIT bounds how
# long, in seconds, a point's etcd may take to become healthy (default
# 180); SCRAPE_EVERY is the interval between metrics scrapes (default
# 5s; short runs need a shorter one to have two scrapes in the
# measurement window); PPROF=1 serves Go
# profiles from the simulator (127.0.0.1:6060), each router i
# (127.0.0.1:6070+i on the index host) and each replica i (127.0.0.1:6100+i
# on the index host, in the order of the replica list), for diagnosing a
# slow run; NOTE is
# added to each run's notes (e.g. the instance types); CONNECTIONS is how
# many connections to each replica the simulated agents share (default 1).
#
# One load generator process may not be able to offer the load of a large
# fleet. In the multi-machine mode, LOAD_NODES names more machines
# (space-separated) to share it: every point then runs on this host and
# each of them at once, each process feeding a slice of the fleet from a
# shared start SPLIT_LEAD seconds ahead (default 30), and the parts, kept
# under PARTS (default ./load-parts), are merged into one run. Inside an
# allocation LOAD_CPUS is the number of CPUs each of those nodes' steps
# gets; over ssh, where there is no shared filesystem, each machine's part
# is copied back here before the merge, and its clock must agree with this
# host's (the shared start is a wall-clock time).
#
# The index host runs the same script with an internal subcommand
# (index-info, index-etcd, index-replicas, index-serve, index-stop,
# index-logs).
set -euo pipefail

cd "$(dirname "$0")/.."
B="$PWD/bin"
etcd_port=12379 grpc_base=17000 router_base=17500 metrics_base=18000 router_metrics_base=18500 pprof_base=6070 replica_pprof_base=6100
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

# cpu_list: the CPUs this process may run on, one per line.
cpu_list() {
	local ranges part
	IFS=, read -ra ranges <<<"$(awk '/^Cpus_allowed_list/ {print $2}' /proc/self/status)"
	for part in "${ranges[@]}"; do seq "${part%-*}" "${part#*-}"; done
}

# cap_cpus FIRST: with INDEX_CPU_LIMIT set, pin this machine's replicas and
# routers to INDEX_CPU_LIMIT of the CPUs it may use and, on the first index
# machine (FIRST=1), etcd to ETCD_CPUS others.
pin_etcd=() pin_index=()
cap_cpus() {
	[ -n "${INDEX_CPU_LIMIT:-}" ] || return 0
	local cpus etcd_n=0
	command -v taskset >/dev/null || { echo "INDEX_CPU_LIMIT needs taskset (util-linux) on $(hostname)" >&2; return 1; }
	mapfile -t cpus < <(cpu_list)
	if [ "$1" = 1 ]; then etcd_n=${ETCD_CPUS:-4}; fi
	if [ ${#cpus[@]} -lt $((etcd_n + INDEX_CPU_LIMIT)) ]; then
		echo "$(hostname): INDEX_CPU_LIMIT $INDEX_CPU_LIMIT and $etcd_n CPUs for etcd need $((etcd_n + INDEX_CPU_LIMIT)) CPUs, ${#cpus[@]} usable" >&2
		return 1
	fi
	if [ "$etcd_n" -gt 0 ]; then pin_etcd=(taskset -c "$(IFS=,; echo "${cpus[*]:0:etcd_n}")"); fi
	pin_index=(taskset -c "$(IFS=,; echo "${cpus[*]:etcd_n:INDEX_CPU_LIMIT}")")
	echo "$(hostname): replicas and routers on CPUs ${pin_index[2]}${pin_etcd[2]:+, etcd on CPUs ${pin_etcd[2]}}"
}

# fresh_work: stop what an earlier point left and clear its files.
fresh_work() {
	index_stop
	mkdir -p "$work"
	rm -rf "$work/etcd" "$work"/*.log "$work/pids"
}

# wait_etcd ETCD: wait until the etcd at ETCD (host:port) is healthy.
wait_etcd() {
	for _ in $(seq "${HEALTH_WAIT:-180}"); do
		curl -sf --noproxy '*' "http://$1/health" >/dev/null && return 0
		sleep 1
	done
	echo "$(hostname): etcd at $1 never became healthy" >&2
	return 1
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
	fresh_work
	local p
	for p in "$etcd_port" "$((etcd_port + 1))"; do
		if in_use "$p"; then echo "port $p already in use on $(hostname)" >&2; return 1; fi
	done
	"${pin_etcd[@]}" "${ETCD:?set ETCD to the etcd server binary}" --name=etcd --data-dir="$work/etcd" \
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

# index-replicas ADDR CONFIG SHARDS REPLICAS ROUTERS POINT [ETCD MACHINE
# MACHINES]: start the replicas and routers of point POINT of CONFIG,
# listening on ADDR: of an index over MACHINES machines (default 1), the
# ones dealt to machine MACHINE (0 to MACHINES-1), against the etcd at ETCD
# (default ADDR's).
index_replicas() {
	local addr=$1 config=$2 shards=$3 replicas=$4 routers=$5 point=$6 etcd=${7:-$1:$etcd_port} k=${8:-0} n=${9:-1} s r i total
	# etcd and, for the routers, every index machine are reached directly.
	bypass_proxy "$addr,${etcd%:*}${INDEX_HOST:+,${INDEX_HOST// /,}}"
	total=$(replica_list "$shards" "$replicas" | wc -l)
	for ((i = k; i < total; i += n)); do
		for p in "$((grpc_base + i))" "$((metrics_base + i))"; do
			if in_use "$p"; then echo "port $p already in use on $(hostname)" >&2; return 1; fi
		done
	done
	i=0
	while read -r s r; do
		if ((i % n != k)); then
			i=$((i + 1))
			continue
		fi
		"${pin_index[@]}" "$B/cairn-index" -etcd "$etcd" -config "$config" -point "$point" -node "replica-$s-$r" -listen "$addr:$((grpc_base + i))" \
			-metrics "$addr:$((metrics_base + i))" -metrics-advertise "$addr:$((metrics_base + i))" \
			${PPROF:+-pprof "127.0.0.1:$((replica_pprof_base + i))"} >"$work/replica-$s-$r.log" 2>&1 &
		echo $! >>"$work/pids"
		i=$((i + 1))
	done < <(replica_list "$shards" "$replicas")
	for ((i = k; i < routers; i += n)); do
		"${pin_index[@]}" "$B/cairn-router" -etcd "$etcd" -config "$config" -point "$point" -node "router-$((i + 1))" -listen "$addr:$((router_base + i))" \
			-advertise "$addr:$((router_base + i))" -metrics "$addr:$((router_metrics_base + i))" \
			-metrics-advertise "$addr:$((router_metrics_base + i))" ${PPROF:+-pprof "127.0.0.1:$((pprof_base + i))"} \
			>"$work/router-$i.log" 2>&1 &
		echo $! >>"$work/pids"
	done
}

# index-serve ADDR CONFIG SHARDS REPLICAS ROUTERS POINT [ETCD MACHINE
# MACHINES]: on the first index machine (MACHINE 0) start etcd, on any
# other wait until it is healthy; then start this machine's replicas and
# routers as index-replicas does (they wait for the shard map the load
# host publishes) and stay until signalled, stopping them on the way out.
index_serve() {
	trap 'index_stop; exit 0' TERM INT
	echo "index host $(host_info)"
	if [ "${8:-0}" = 0 ]; then
		cap_cpus 1
		index_etcd "$1"
	else
		cap_cpus 0
		bypass_proxy "$1"
		fresh_work
		wait_etcd "$7"
	fi
	if ! index_replicas "$@"; then
		index_stop
		return 1
	fi
	# Recorded with the components, so that index-stop also ends this
	# command when it was started over ssh, where stopping the client on
	# the load host does not stop it.
	sleep infinity &
	echo $! >>"$work/pids"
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

read -ra index_nodes <<<"${INDEX_NODE:-}"
read -ra index_addrs <<<"$INDEX_HOST"
in_slurm=${SLURM_JOB_ID:+1}

# node_cmd NODE CPUS MEM CMD...: set cmd to the command that runs CMD on
# the machine NODE of the multi-machine mode, from the same repository
# path: a Slurm step with CPUS CPUs (and MEM memory, if not empty) inside
# an allocation, an ssh session otherwise. The variables the index side
# reads are passed on by name, since ssh, unlike srun, does not carry the
# environment, and since cmd may run after the caller's own assignments
# have ended. Callers run "${cmd[@]}" themselves, so that under timeout or
# in the background the process is srun or ssh itself, and stopping it
# stops the step.
node_cmd() {
	local node=$1 cpus=$2 mem=$3 v vars=()
	shift 3
	for v in WORK ETCD PPROF INDEX_CPU_LIMIT ETCD_CPUS HEALTH_WAIT INDEX_HOST; do vars+=("$v=${!v:-}"); done
	if [ -n "$in_slurm" ]; then
		cmd=(env "${vars[@]}" srun --nodes=1 --ntasks=1 --overlap -w "$node" --cpus-per-task="$cpus" ${mem:+"--mem=$mem"} "$@")
	else
		cmd=(ssh -o BatchMode=yes -o StrictHostKeyChecking=accept-new -o ServerAliveInterval=30 "$node"
			"cd $(printf %q "$index_dir") && env $(printf '%q ' "${vars[@]}" "$@")")
	fi
}
# on_node NODE CPUS MEM CMD...: run CMD on NODE as node_cmd describes.
on_node() {
	local cmd
	node_cmd "$@"
	"${cmd[@]}"
}

if [ -n "${INDEX_NODE:-}" ]; then
	if [ -n "$in_slurm" ]; then
		: "${INDEX_CPUS:?set INDEX_CPUS to the number of CPUs of the index node}"
	fi
	if [ ${#index_nodes[@]} -ne ${#index_addrs[@]} ]; then
		echo "INDEX_NODE names ${#index_nodes[@]} machines, INDEX_HOST ${#index_addrs[@]} addresses" >&2
		exit 1
	fi
	addr=${index_addrs[0]}
	# on_index ARGS...: run this script with ARGS on every index machine.
	on_index() {
		local n
		for n in "${index_nodes[@]}"; do
			WORK="$work.index" ETCD="${ETCD:-}" on_node "$n" 1 "" "$index_dir/$self" "$@" || return 1
		done
	}
	stop_cmd=(on_index index-stop)
elif [ ${#index_addrs[@]} -gt 1 ]; then
	echo "an index on several machines (INDEX_HOST=$INDEX_HOST) needs INDEX_NODE to name them" >&2
	exit 1
elif [ "$INDEX_HOST" = local ]; then
	addr=127.0.0.1
	index_addrs=("$addr")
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
bypass_proxy "$(IFS=,; echo "${index_addrs[*]}")"
etcd="$addr:$etcd_port"
serve_pids=()
# alive PIDS...: whether any of PIDS still runs.
alive() {
	local p
	for p; do kill -0 "$p" 2>/dev/null && return 0; done
	return 1
}
# Stop the point's index side: its index-serve commands (srun steps or
# ssh sessions) or whatever index-etcd and index-replicas started.
stop_index() {
	if [ ${#serve_pids[@]} -gt 0 ]; then
		kill "${serve_pids[@]}" 2>/dev/null || true
		# srun can wait many minutes for a step that is slow to exit; do
		# not let that hold the allocation.
		for _ in $(seq 120); do
			alive "${serve_pids[@]}" || break
			sleep 1
		done
		kill -9 "${serve_pids[@]}" 2>/dev/null || true
		for p in "${serve_pids[@]}"; do wait "$p" 2>/dev/null || true; done
		serve_pids=()
	fi
	if [ "${stop_cmd[0]}" = on_index ]; then
		local n cmd
		for n in "${index_nodes[@]}"; do
			WORK="$work.index" node_cmd "$n" 1 "" "$index_dir/$self" index-stop
			timeout 120 "${cmd[@]}" || echo "stopping the index side on $n failed or timed out" >&2
		done
	else
		timeout 120 "${stop_cmd[@]}" || echo "stopping the index side failed or timed out" >&2
	fi
}
stop_index # whatever an earlier, interrupted run left behind
trap 'stop_index || true' EXIT

time_cmd=()
if [ -x /usr/bin/time ]; then time_cmd=(/usr/bin/time -v -o "$work.usage"); fi
echo "load host $(host_info)"
on_index index-info
read -ra load_nodes <<<"${LOAD_NODES:-}"
if [ ${#load_nodes[@]} -gt 0 ]; then
	[ -n "${INDEX_NODE:-}" ] || { echo "LOAD_NODES needs the multi-machine mode (INDEX_NODE)" >&2; exit 1; }
	if [ -n "$in_slurm" ]; then
		: "${LOAD_CPUS:?set LOAD_CPUS to the number of CPUs of each LOAD_NODES node}"
	fi
	parts_root=${PARTS:-$PWD/load-parts}
	for n in "${load_nodes[@]}"; do
		on_node "$n" 1 "" bash -c 'echo "load host $(hostname): $(nproc) of $(nproc --all) CPUs usable"'
	done
fi

# run_split POINT FLAGS...: run the point's load from this host and every
# LOAD_NODES node at once, each feeding its slice of the fleet from a shared
# start, then merge the parts into one run.
run_split() {
	local point=$1 n=$((${#load_nodes[@]} + 1)) at dir i rc=0 pids=() cmd
	shift
	at=$(($(date +%s) + ${SPLIT_LEAD:-30}))
	dir="$parts_root/point$point-$at"
	mkdir -p "$dir"
	for i in "${!load_nodes[@]}"; do
		if [ -z "$in_slurm" ]; then on_node "${load_nodes[i]}" 1 "" mkdir -p "$dir" || rc=1; fi
		node_cmd "${load_nodes[i]}" "${LOAD_CPUS:-1}" 0 \
			/usr/bin/time -v -o "$dir/part$((i + 2)).usage" timeout "${POINT_TIMEOUT:-20m}" \
			"$B/cairn-sim" run "$@" -part "$((i + 2))/$n" -start-at "$at" -results "$dir" "$CONFIG"
		"${cmd[@]}" >"$dir/part$((i + 2)).log" 2>&1 &
		pids+=($!)
	done
	"${time_cmd[@]}" timeout "${POINT_TIMEOUT:-20m}" "$B/cairn-sim" run "$@" -part "1/$n" -start-at "$at" -results "$dir" "$CONFIG" || rc=1
	for i in "${pids[@]}"; do wait "$i" || rc=1; done
	if [ -z "$in_slurm" ]; then
		# No shared filesystem: bring each machine's part here.
		for i in "${!load_nodes[@]}"; do
			on_node "${load_nodes[i]}" 1 "" tar czf - -C "$dir" . | tar xzf - -C "$dir" ||
				{ echo "point $point: could not copy the part from ${load_nodes[i]}" >&2; rc=1; }
		done
	fi
	for i in $(seq 2 "$n"); do
		sed "s/^/  part $i: /" "$dir/part$i.log"
		grep -E 'Maximum resident set size' "$dir/part$i.usage" 2>/dev/null | sed "s/^\s*/  part $i load generator: /" || true
	done
	if [ $rc -ne 0 ]; then
		echo "point $point: a part of the load failed; parts left in $dir" >&2
		return 1
	fi
	"$B/cairn-sim" merge -results "$results" "$dir"/*/*".part"*"of$n"
}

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
		for k in "${!index_nodes[@]}"; do
			cpus=${INDEX_CPUS:-1}
			if [ -n "${INDEX_CPU_LIMIT:-}" ]; then cpus=$((INDEX_CPU_LIMIT + (k == 0 ? ${ETCD_CPUS:-4} : 0))); fi
			WORK="$work.index" ETCD="${ETCD:-}" node_cmd "${index_nodes[k]}" "$cpus" 0 \
				"$index_dir/$self" index-serve "${index_addrs[k]}" "$CONFIG" "$shards" "$replicas" "$routers" "$point" "$etcd" "$k" "${#index_nodes[@]}"
			# A plain command, so $! is srun or ssh itself and stopping it stops the step.
			"${cmd[@]}" &
			serve_pids+=($!)
		done
		healthy=
		# The previous point's step can take a while to release its CPUs.
		for _ in $(seq "${HEALTH_WAIT:-180}"); do
			kill -0 "${serve_pids[0]}" 2>/dev/null || break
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
		for ((i = 0; i < routers; i++)); do addrs+=("${index_addrs[i % ${#index_addrs[@]}]}:$((router_base + i))"); done
	else
		total=$(replica_list "$shards" "$replicas" | wc -l)
		for ((i = 0; i < total; i++)); do addrs+=("${index_addrs[i % ${#index_addrs[@]}]}:$((grpc_base + i))"); done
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
	sim=(-point "$point" -etcd "$etcd" -drain 120s -scrape-every "${SCRAPE_EVERY:-5s}" -connections "${CONNECTIONS:-1}"
		${PPROF:+-pprof 127.0.0.1:6060})
	if [ ${#load_nodes[@]} -gt 0 ]; then
		run_split "$point" "${sim[@]}" \
			-notes "$((${#index_addrs[@]} + ${#load_nodes[@]} + 1)) hosts (index on $INDEX_HOST, load on $(hostname) ${load_nodes[*]})${NOTE:+: $NOTE}: $shards x $replicas replicas, $routers routers" ||
			{ status=1; stop_index; on_index index-logs || true; }
	elif ! "${time_cmd[@]}" timeout "${POINT_TIMEOUT:-20m}" "$B/cairn-sim" run "${sim[@]}" -results "$results" \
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
