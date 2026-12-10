#!/usr/bin/env bash
# Drive a live run on the instances launch.sh started.
#
#   deploy/aws/remote.sh setup PKG ETCD   copy PKG (a directory with linux bin/,
#                                         bench/ and deploy/) to every host and
#                                         the etcd binary ETCD to the first index
#                                         host, and let the first load host ssh
#                                         to every other host
#   deploy/aws/remote.sh start CONFIG     start live-two-host.sh on the first
#                                         load host (extra VAR=value arguments
#                                         are passed to it, e.g. POINTS="1 2")
#   deploy/aws/remote.sh status           the run log's last lines
#   deploy/aws/remote.sh fetch DIR        copy results/ and the run log to DIR
#   deploy/aws/remote.sh ssh index|load [N]
#                                         a shell on the Nth host of that role
#                                         (default 1)
#
# With one index host and one load host this is a two-host run. With more,
# start runs the multi-machine mode of live-two-host.sh over ssh: the index
# spread over every index host and the load split over every load host
# (LOAD_NODES the others).
#
# Reads the addresses launch.sh wrote to $STATE (default
# deploy/aws/.state-$NAME, NAME default cairn-two-host).
set -euo pipefail

name=${NAME:-cairn-two-host}
state=${STATE:-$(dirname "$0")/.state-$name}
[ -s "$state" ] || { echo "no $state: run launch.sh first" >&2; exit 1; }
# shellcheck source=/dev/null
. "$state"
# State files written before launch.sh named several hosts hold one of each.
read -ra index_pub <<<"${index_publics:-$index_public}"
read -ra index_priv <<<"${index_privates:-$index_private}"
read -ra load_pub <<<"${load_publics:-$load_public}"
read -ra load_priv <<<"${load_privates:-$load_private}"
opts=(-i "$key" -o StrictHostKeyChecking=accept-new -o ServerAliveInterval=30)
on() { local host=$1; shift; ssh "${opts[@]}" "ec2-user@$host" "$@"; }
driver=${load_pub[0]}

case "${1:-}" in
setup)
	pkg=${2:?usage: remote.sh setup PKG ETCD} etcd=${3:?usage: remote.sh setup PKG ETCD}
	# The package goes to the first load host from here, and from there to
	# the other hosts over the private network.
	tar czf - -C "$pkg" bin bench deploy | on "$driver" 'rm -rf cairn && mkdir cairn && tar xzf - -C cairn'
	on "$driver" 'test -f ~/.ssh/id_ed25519 || ssh-keygen -q -t ed25519 -N "" -f ~/.ssh/id_ed25519'
	pub=$(on "$driver" 'cat ~/.ssh/id_ed25519.pub')
	for host in "${index_pub[@]}" "${load_pub[@]:1}"; do
		on "$host" 'cat >> ~/.ssh/authorized_keys' <<<"$pub"
	done
	for addr in "${index_priv[@]}" "${load_priv[@]:1}"; do
		on "$driver" "ssh -o BatchMode=yes -o StrictHostKeyChecking=accept-new $addr 'rm -rf cairn && mkdir cairn' &&
			tar czf - -C cairn bin bench deploy | ssh -o BatchMode=yes $addr 'tar xzf - -C cairn'" ||
			{ echo "could not copy the package to $addr" >&2; exit 1; }
		echo "first load host reaches $addr over ssh; package copied"
	done
	for host in "${index_pub[@]}" "${load_pub[@]}"; do
		on "$host" 'command -v ss >/dev/null && command -v curl >/dev/null && command -v timeout >/dev/null && command -v taskset >/dev/null' ||
			{ echo "$host lacks ss, curl, timeout or taskset" >&2; exit 1; }
	done
	# The other load hosts run their part under /usr/bin/time; on the first
	# it only logs the load generator's peak memory.
	on "$driver" 'command -v /usr/bin/time >/dev/null || sudo dnf install -y -q time >/dev/null' ||
		echo "could not install time on the first load host; peak memory of its load generator will not be logged" >&2
	for host in "${load_pub[@]:1}"; do
		on "$host" 'command -v /usr/bin/time >/dev/null || sudo dnf install -y -q time >/dev/null' ||
			{ echo "could not install time on $host, which runs its part of the load under it" >&2; exit 1; }
	done
	on "${index_pub[0]}" 'cat > etcd && chmod +x etcd && ./etcd --version | head -1' <"$etcd"
	;;
start)
	config=${2:?usage: remote.sh start CONFIG [VAR=value ...]}
	shift 2
	vars=$(printf '%q ' "$@")
	if [ ${#index_priv[@]} -gt 1 ] || [ ${#load_priv[@]} -gt 1 ]; then
		mode="INDEX_NODE=$(printf %q "${index_priv[*]}") INDEX_HOST=$(printf %q "${index_priv[*]}") LOAD_NODES=$(printf %q "${load_priv[*]:1}")"
	else
		mode="INDEX_HOST=${index_priv[0]}"
	fi
	on "$driver" "cd cairn && nohup env $mode ETCD=/home/ec2-user/etcd CONFIG=$(printf %q "$config") \
		$vars deploy/live-two-host.sh > run.log 2>&1 < /dev/null & echo started on the first load host"
	;;
status)
	# "[l]ive" so that pgrep does not match the remote shell running it,
	# whose command line contains the pattern.
	on "$driver" 'tail -n 30 cairn/run.log; pgrep -f "[l]ive-two-host.sh" >/dev/null && echo "(running)" || echo "(not running)"'
	;;
fetch)
	dest=${2:?usage: remote.sh fetch DIR}
	mkdir -p "$dest"
	on "$driver" 'tar czf - -C cairn results run.log' | tar xzf - -C "$dest"
	echo "fetched into $dest"
	;;
ssh)
	n=${3:-1}
	case "${2:-}" in
	index) on "${index_pub[n - 1]:?no index host $n}" ;;
	load) on "${load_pub[n - 1]:?no load host $n}" ;;
	*) echo "usage: remote.sh ssh index|load [N]" >&2; exit 2 ;;
	esac
	;;
*)
	sed -n '2,24p' "$0" >&2
	exit 2
	;;
esac
