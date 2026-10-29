#!/usr/bin/env bash
# Drive a two-host live run on the instances launch.sh started.
#
#   deploy/aws/remote.sh setup PKG ETCD   copy PKG (a directory with linux bin/,
#                                         bench/ and deploy/) to both hosts and
#                                         the etcd binary ETCD to the index host,
#                                         and let the load host ssh to it
#   deploy/aws/remote.sh start CONFIG     start live-two-host.sh on the load host
#                                         (extra VAR=value arguments are passed
#                                         to it, e.g. POINTS="1 2")
#   deploy/aws/remote.sh status           the run log's last lines
#   deploy/aws/remote.sh fetch DIR        copy results/ and the run log to DIR
#   deploy/aws/remote.sh ssh index|load   a shell on one host
#
# Reads the addresses launch.sh wrote to $STATE (default
# deploy/aws/.state-$NAME, NAME default cairn-two-host).
set -euo pipefail

name=${NAME:-cairn-two-host}
state=${STATE:-$(dirname "$0")/.state-$name}
[ -s "$state" ] || { echo "no $state: run launch.sh first" >&2; exit 1; }
# shellcheck source=/dev/null
. "$state"
opts=(-i "$key" -o StrictHostKeyChecking=accept-new -o ServerAliveInterval=30)
on() { local host=$1; shift; ssh "${opts[@]}" "ec2-user@$host" "$@"; }

case "${1:-}" in
setup)
	pkg=${2:?usage: remote.sh setup PKG ETCD} etcd=${3:?usage: remote.sh setup PKG ETCD}
	for host in "$index_public" "$load_public"; do
		tar czf - -C "$pkg" bin bench deploy | on "$host" 'rm -rf cairn && mkdir cairn && tar xzf - -C cairn'
		on "$host" 'command -v ss >/dev/null && command -v curl >/dev/null && command -v timeout >/dev/null' ||
			{ echo "$host lacks ss, curl or timeout" >&2; exit 1; }
	done
	on "$load_public" 'command -v /usr/bin/time >/dev/null || sudo dnf install -y -q time >/dev/null' ||
		echo "could not install time on the load host; peak memory of the load generator will not be logged" >&2
	on "$index_public" 'cat > etcd && chmod +x etcd && ./etcd --version | head -1' <"$etcd"
	on "$load_public" 'test -f ~/.ssh/id_ed25519 || ssh-keygen -q -t ed25519 -N "" -f ~/.ssh/id_ed25519; cat ~/.ssh/id_ed25519.pub' |
		on "$index_public" 'cat >> ~/.ssh/authorized_keys'
	on "$load_public" "ssh -o BatchMode=yes -o StrictHostKeyChecking=accept-new $index_private true" &&
		echo "load host reaches the index host ($index_private) over ssh"
	;;
start)
	config=${2:?usage: remote.sh start CONFIG [VAR=value ...]}
	shift 2
	vars=$(printf '%q ' "$@")
	on "$load_public" "cd cairn && nohup env INDEX_HOST=$index_private ETCD=/home/ec2-user/etcd CONFIG=$(printf %q "$config") \
		$vars deploy/live-two-host.sh > run.log 2>&1 < /dev/null & echo started on the load host"
	;;
status)
	# "[l]ive" so that pgrep does not match the remote shell running it,
	# whose command line contains the pattern.
	on "$load_public" 'tail -n 30 cairn/run.log; pgrep -f "[l]ive-two-host.sh" >/dev/null && echo "(running)" || echo "(not running)"'
	;;
fetch)
	dest=${2:?usage: remote.sh fetch DIR}
	mkdir -p "$dest"
	on "$load_public" 'tar czf - -C cairn results run.log' | tar xzf - -C "$dest"
	echo "fetched into $dest"
	;;
ssh)
	case "${2:-}" in
	index) on "$index_public" ;;
	load) on "$load_public" ;;
	*) echo "usage: remote.sh ssh index|load" >&2; exit 2 ;;
	esac
	;;
*)
	sed -n '2,16p' "$0" >&2
	exit 2
	;;
esac
