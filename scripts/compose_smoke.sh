#!/usr/bin/env bash
# Kill one index replica of the local cluster in the middle of a live run
# and show that lookups keep succeeding.
#
#   make compose-up && scripts/compose_smoke.sh
#
# The run goes to results/compose-smoke/<run-id>/ and this script's report
# to results/compose-smoke/smoke-<run-id>.log. Exit status 0 means the run
# passed its checks and lookups kept succeeding after the kill.
set -euo pipefail
cd "$(dirname "$0")/.."

COMPOSE=(docker compose -f deploy/compose/compose.yaml)
VICTIM=${VICTIM:-replica-0-1}
KILL_AFTER_S=${KILL_AFTER_S:-20}
export CAIRN_UID=$(id -u) CAIRN_GID=$(id -g)
mkdir -p results/compose-smoke
log=$(mktemp)
say() { echo "[$(date -u +%H:%M:%SZ)] $*" | tee -a "$log"; }

say "cluster status before the run:"
"${COMPOSE[@]}" run --rm ctl | tee -a "$log"

before=$(ls -d results/compose-smoke/2*/ 2>/dev/null | sort || true)
say "starting a live run (deploy/compose/cluster.yaml); killing $VICTIM after ${KILL_AFTER_S}s"
"${COMPOSE[@]}" run --rm sim run -etcd etcd:2379 -notes "compose smoke: $VICTIM killed after ${KILL_AFTER_S}s" \
	/etc/cairn/cluster.yaml >"$log.run" 2>&1 &
sim=$!
sleep "$KILL_AFTER_S"
killed_at=$(date -u +%s)
"${COMPOSE[@]}" kill "$VICTIM" >/dev/null 2>&1
say "killed $VICTIM (SIGKILL) at unix $killed_at"
sleep 5
say "cluster status after the kill:"
"${COMPOSE[@]}" run --rm ctl | tee -a "$log" || true

status=0
wait "$sim" || status=$?
cat "$log.run" | tee -a "$log"
rm -f "$log.run"
run=$(comm -13 <(echo "$before") <(ls -d results/compose-smoke/2*/ | sort) | tail -1)
if [ -z "$run" ]; then
	say "no run directory was written"
	mv "$log" "results/compose-smoke/smoke-failed-$(date -u +%Y%m%dT%H%M%SZ).log"
	exit 1
fi
run=${run%/}
say "restarting $VICTIM"
"${COMPOSE[@]}" start "$VICTIM" >/dev/null 2>&1 || true

# Lookups before and after the kill, from the run's own records and the
# routers' last metrics scrape.
python3 - "$run" "$killed_at" <<'EOF' | tee -a "$log" || status=1
import glob, gzip, json, os, sys
run, killed = sys.argv[1], int(sys.argv[2])
summary = json.load(open(os.path.join(run, "summary.json")))
# Record times count from the run's start, which the summary records.
kill_ns = killed * 10**9 - summary["extra"]["start_unix_ns"]
phases = {"before kill": [0, 0, 0, 0, 0], "after kill": [0, 0, 0, 0, 0]}
with gzip.open(os.path.join(run, "requests.jsonl.gz"), "rt") as f:
    for line in f:
        r = json.loads(line)
        p = phases["before kill" if r["decide_ns"] < kill_ns else "after kill"]
        p[0] += 1; p[1] += r["segments_queried"]; p[2] += r["segments_failed"]
        p[3] += r["claimed_blocks"]; p[4] += r["hedged"]
print(f"run {os.path.basename(run)}: kill at {kill_ns/1e9:.1f} s into the run")
print(f"{'phase':12} {'requests':>9} {'segments':>9} {'failed':>7} {'failed %':>9} {'claimed blocks':>15} {'hedged':>7}")
ok = True
for name, (n, q, fl, c, h) in phases.items():
    pct = 100 * fl / q if q else 0
    print(f"{name:12} {n:9d} {q:9d} {fl:7d} {pct:8.2f}% {c:15d} {h:7d}")
    ok = ok and n > 0 and q > 0
last = {}
for f in sorted(glob.glob(os.path.join(run, "metrics", "router-*.prom"))):
    last[os.path.basename(f).split(".")[0]] = f
for node, f in sorted(last.items()):
    vals = {}
    for line in open(f):
        if line.startswith("cairn_router_"):
            name, v = line.split("{")[0], line.split()[-1]
            vals[name] = float(v)
    print(f"{node}: decisions {vals.get('cairn_router_decisions_total', 0):.0f}, lookup errors {vals.get('cairn_router_lookup_errors_total', 0):.0f}, "
          f"timeouts {vals.get('cairn_router_lookup_timeouts_total', 0):.0f}, hedges {vals.get('cairn_router_hedges_total', 0):.0f}")
inv = json.load(open(os.path.join(run, "invariants.json")))
print("invariants:", ", ".join(f"{i['name']} {'passed' if i['passed'] else 'FAILED'}" for i in inv))
print("unfinished", summary["extra"]["unfinished"], "route errors", summary["extra"]["route_errors"])
ok = ok and all(i["passed"] for i in inv) and summary["extra"]["route_errors"] == 0
print("lookups kept succeeding after the kill:", "yes" if ok else "NO")
sys.exit(0 if ok else 1)
EOF
id=$(basename "$run")
mv "$log" "results/compose-smoke/smoke-$id.log"
echo "report: results/compose-smoke/smoke-$id.log"
exit "$status"
