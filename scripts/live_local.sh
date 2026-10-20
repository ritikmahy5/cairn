#!/usr/bin/env bash
# Run a live configuration point by point, each against a fresh local
# cluster with that point's shards, replicas and routers.
#
#   make build image && scripts/live_local.sh bench/configs/index-scaling/live-small.yaml
#
# Runs go to results/<experiment>/<run-id>/. The image must have been built
# from the current commit, so the runs say which code produced them.
set -euo pipefail
cd "$(dirname "$0")/.."

cfg=${1:?usage: scripts/live_local.sh <config.yaml>}
commit=$(git rev-parse --short=12 HEAD)
export CAIRN_IMAGE="cairn:$commit" CAIRN_UID=$(id -u) CAIRN_GID=$(id -g) CAIRN_RESULTS="$PWD/results"
if ! docker image inspect "$CAIRN_IMAGE" >/dev/null 2>&1; then
	echo "no image $CAIRN_IMAGE for the current commit; run make image" >&2
	exit 1
fi
bin/cairn-sim validate "$cfg" >/dev/null

status=0
while read -r n shards replicas routers policy _ <&3; do
	dir=$(mktemp -d)
	cp "$cfg" "$dir/run.yaml"
	store=()
	if [ "$policy" = shared_store ]; then store=(--redis); fi
	python3 scripts/compose_cluster.py --out "$dir" --shards "$shards" --replicas "$replicas" --routers "$routers" \
		--no-toxiproxy --config ./run.yaml --point "$n" ${store[@]+"${store[@]}"}
	compose=(docker compose -p cairn-scaling -f "$dir/compose.yaml")
	echo "== point $n: $shards shards x $replicas replicas, $routers routers"
	"${compose[@]}" up -d --quiet-pull </dev/null >/dev/null 2>&1
	healthy=
	for _ in $(seq 60); do
		if "${compose[@]}" run --rm ctl </dev/null >/dev/null 2>&1; then healthy=1; break; fi
		sleep 2
	done
	if [ -z "$healthy" ]; then
		"${compose[@]}" run --rm ctl </dev/null || true
		echo "point $n: cluster never became healthy" >&2
		status=1
	elif ! "${compose[@]}" run --rm sim run -point "$n" -etcd etcd:2379 -redis redis:6379 -drain 120s \
		-notes "local cluster: $shards x $replicas replicas, $routers routers, image $CAIRN_IMAGE" /etc/cairn/cluster.yaml </dev/null; then
		status=1
	fi
	"${compose[@]}" down -v </dev/null >/dev/null 2>&1
	rm -rf "$dir"
done 3< <(bin/cairn-sim points "$cfg")
exit "$status"
