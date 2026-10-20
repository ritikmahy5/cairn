#!/usr/bin/env bash
# Inject one fault into the local cluster during a live run and report how
# routing fared before, during and after it.
#
#   make compose-up && scripts/compose_fault.sh <scenario>
#
# Scenarios:
#   replica-kill     SIGKILL replica-0-1, start it again (empty) at the heal time
#   replica-pause    freeze replica-0-1 (SIGSTOP) and thaw it: a gray failure
#   replica-slow     add 50 ms to every message to and from replica-0-0
#   shard-partition  cut every replica of shard 1 off from agents and routers
#   etcd-pause       freeze etcd: no lease can be renewed and no change is seen
#
# The fault starts FAULT_AT_S seconds into the run (default 15) and heals at
# HEAL_AT_S (default 35). The run goes to results/compose-fault/<run-id>/ and
# the report to results/compose-fault/<scenario>-<run-id>.log.
set -euo pipefail
cd "$(dirname "$0")/.."

scenario=${1:?usage: scripts/compose_fault.sh replica-kill|replica-pause|replica-slow|shard-partition|etcd-pause}
FAULT_AT_S=${FAULT_AT_S:-15}
HEAL_AT_S=${HEAL_AT_S:-35}
COMPOSE=(docker compose -f deploy/compose/compose.yaml)
export CAIRN_UID=$(id -u) CAIRN_GID=$(id -g)

proxies_of_shard() { for r in 0 1 2; do echo "proxy-$1-$r"; done; }
toxi() { "${COMPOSE[@]}" exec -T "$1" /toxiproxy-cli "${@:2}" >/dev/null; }

case $scenario in
replica-kill | replica-pause | replica-slow | shard-partition | etcd-pause) ;;
*) echo "unknown scenario $scenario" >&2; exit 2 ;;
esac

# What inject changed, so that heal undoes exactly that even if inject
# failed part-way (toggling a proxy is not idempotent).
toggled=() toxics=() injected=0

inject() {
	injected=1
	case $scenario in
	replica-kill) "${COMPOSE[@]}" kill replica-0-1 >/dev/null 2>&1 ;;
	replica-pause) "${COMPOSE[@]}" pause replica-0-1 >/dev/null 2>&1 ;;
	replica-slow)
		toxi proxy-0-0 toxic add -n slow-down -t latency -a latency=50 replica-0-0 || exit 1
		toxics+=(slow-down)
		toxi proxy-0-0 toxic add -n slow-up -t latency -a latency=50 -u replica-0-0 || exit 1
		toxics+=(slow-up) ;;
	shard-partition)
		for p in $(proxies_of_shard 1); do
			toxi "$p" toggle "replica-1-${p##*-}" || exit 1
			toggled+=("$p")
		done ;;
	etcd-pause) "${COMPOSE[@]}" pause etcd >/dev/null 2>&1 ;;
	esac
}

heal() {
	injected=0
	case $scenario in
	replica-kill) "${COMPOSE[@]}" start replica-0-1 >/dev/null 2>&1 ;;
	replica-pause) "${COMPOSE[@]}" unpause replica-0-1 >/dev/null 2>&1 ;;
	replica-slow) for t in ${toxics[@]+"${toxics[@]}"}; do toxi proxy-0-0 toxic remove -n "$t" replica-0-0; done; toxics=() ;;
	shard-partition) for p in ${toggled[@]+"${toggled[@]}"}; do toxi "$p" toggle "replica-1-${p##*-}"; done; toggled=() ;;
	etcd-pause) "${COMPOSE[@]}" unpause etcd >/dev/null 2>&1 ;;
	esac
}

# On any early exit (a failed step, Ctrl-C), leave the cluster as it was
# and stop the run.
sim=
cleanup() {
	if [ "$injected" = 1 ]; then heal || echo "compose_fault: could not undo $scenario; check the cluster" >&2; fi
	if [ -n "$sim" ]; then kill "$sim" 2>/dev/null || true; fi
}
trap cleanup EXIT
trap 'exit 130' INT TERM

mkdir -p results/compose-fault
log=$(mktemp)
say() { echo "[$(date -u +%H:%M:%SZ)] $*" | tee -a "$log"; }
"${COMPOSE[@]}" run --rm ctl | tee -a "$log"

before=$(ls -d results/compose-fault/2*/ 2>/dev/null | sort || true)
say "live run with fault $scenario from ${FAULT_AT_S}s to ${HEAL_AT_S}s"
# The run uses the cluster's configuration under this experiment's name,
# written where the simulator's container sees the results directory.
sed 's/^experiment: .*/experiment: compose-fault/' deploy/compose/cluster.yaml >results/compose-fault/cluster.yaml
"${COMPOSE[@]}" run --rm sim run -etcd etcd:2379 -notes "compose fault $scenario at ${FAULT_AT_S}s, healed at ${HEAL_AT_S}s" \
	results/compose-fault/cluster.yaml >"$log.run" 2>&1 &
sim=$!
sleep "$FAULT_AT_S"
fault_at=$(date -u +%s)
inject
say "injected $scenario at unix $fault_at"
sleep $((HEAL_AT_S - FAULT_AT_S))
heal_at=$(date -u +%s)
heal
say "healed at unix $heal_at"
"${COMPOSE[@]}" run --rm ctl | tee -a "$log" || true
status=0
wait "$sim" || status=$?
sim=
cat "$log.run" >>"$log"
tail -1 "$log.run"
rm -f "$log.run"
run=$(comm -13 <(echo "$before") <(ls -d results/compose-fault/2*/ 2>/dev/null | sort) | tail -1)
if [ -z "$run" ]; then
	say "no run directory was written"
	mv "$log" "results/compose-fault/$scenario-failed-$(date -u +%Y%m%dT%H%M%SZ).log"
	exit 1
fi
run=${run%/}
id=$(basename "$run")
python3 - "$run" "$fault_at" "$heal_at" "$scenario" <<'EOF' | tee -a "$log" || status=1
import glob, gzip, json, os, sys
run, fault, heal, scenario = sys.argv[1], int(sys.argv[2]), int(sys.argv[3]), sys.argv[4]
summary = json.load(open(os.path.join(run, "summary.json")))
start = summary["extra"]["start_unix_ns"]
t_fault, t_heal = fault * 10**9 - start, heal * 10**9 - start
phases = {name: {"n": 0, "true": 0, "input": 0, "q": 0, "failed": 0, "lookup": []} for name in ("before", "during", "after")}
bs = summary["block_size"]
with gzip.open(os.path.join(run, "requests.jsonl.gz"), "rt") as f:
    for line in f:
        r = json.loads(line)
        p = phases["before" if r["decide_ns"] < t_fault else "during" if r["decide_ns"] < t_heal else "after"]
        p["n"] += 1; p["true"] += r["true_blocks"] * bs; p["input"] += r["input_tokens"]
        p["q"] += r["segments_queried"]; p["failed"] += r["segments_failed"]; p["lookup"].append(r["lookup_ns"])
print(f"{scenario}: run {os.path.basename(run)}, fault {t_fault/1e9:.1f}-{t_heal/1e9:.1f} s into the run")
print(f"{'phase':8} {'requests':>9} {'reuse':>7} {'failed segs':>12} {'lookup p99 ms':>14}")
for name, p in phases.items():
    lk = sorted(p["lookup"])
    p99 = lk[max(0, -(-99 * len(lk) // 100) - 1)] / 1e6 if lk else float("nan")
    reuse = p["true"] / p["input"] if p["input"] else float("nan")
    failed = 100 * p["failed"] / p["q"] if p["q"] else 0.0
    print(f"{name:8} {p['n']:9d} {reuse:7.4f} {failed:11.2f}% {p99:14.2f}")
inv = json.load(open(os.path.join(run, "invariants.json")))
print("invariants:", ", ".join(f"{i['name']} {'passed' if i['passed'] else 'FAILED: ' + i['detail']}" for i in inv))
print("unfinished", summary["extra"]["unfinished"], "route errors", summary["extra"]["route_errors"])
EOF
mv "$log" "results/compose-fault/$scenario-$id.log"
echo "report: results/compose-fault/$scenario-$id.log"
exit "$status"
