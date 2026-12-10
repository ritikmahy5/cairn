#!/usr/bin/env bash
# Launch the EC2 instances a live run needs: index hosts and load hosts
# (one of each by default), close together (one availability zone, a
# cluster placement group), reachable over ssh from this machine's public
# addresses only.
#
#   AWS_PROFILE=<profile> AWS_REGION=us-east-2 deploy/aws/launch.sh
#
# Every instance is started with a hard stop: it powers off, and so is
# terminated, MAX_MINUTES after boot (default 210) whatever else happens,
# which bounds the cost even if teardown.sh never runs. Tear down with
# deploy/aws/teardown.sh when done.
#
# TYPE (default c7i.16xlarge) is the type of every instance unless
# INDEX_TYPE or LOAD_TYPE is set; INDEX_COUNT and LOAD_COUNT (default 1
# each) are how many of each to start. AZ (default the region's first zone
# offering both types) and NAME (default cairn-two-host, used for every
# resource created) can be overridden. SSH_FROM (space-separated IPv4
# addresses or CIDR blocks) replaces the lookup of this machine's public
# addresses described below. DRY_RUN=1 makes the checks below and
# stops before creating anything. Before anything is created, the
# vCPUs asked for are checked against the account's on-demand quota for
# standard instances, where that quota can be read. The ssh key is written
# to ~/.ssh/$NAME.pem; the instances' addresses to $STATE (default
# deploy/aws/.state-$NAME, which is not tracked): the first index and load
# host as index_* and load_*, and every one, in launch order, as the
# space-separated index_ids, index_publics, index_privates and load_*s.
set -euo pipefail

: "${AWS_REGION:?set AWS_REGION}"
type=${TYPE:-c7i.16xlarge}
index_type=${INDEX_TYPE:-$type} load_type=${LOAD_TYPE:-$type}
index_count=${INDEX_COUNT:-1} load_count=${LOAD_COUNT:-1}
name=${NAME:-cairn-two-host}
max_minutes=${MAX_MINUTES:-210}
state=${STATE:-$(dirname "$0")/.state-$name}
key="$HOME/.ssh/$name.pem"
ec2() { aws ec2 --region "$AWS_REGION" "$@"; }

if [ -s "$state" ]; then
	echo "$state exists: instances from an earlier launch may still be running; run teardown.sh first" >&2
	exit 1
fi
for n in "$index_count" "$load_count"; do
	[[ $n =~ ^[1-9][0-9]*$ ]] || { echo "INDEX_COUNT and LOAD_COUNT must be positive whole numbers" >&2; exit 1; }
done
zones() {
	ec2 describe-instance-type-offerings --location-type availability-zone \
		--filters "Name=instance-type,Values=$1" --query 'InstanceTypeOfferings[].Location' --output text | tr '\t' '\n' | sort
}
az=${AZ:-$(comm -12 <(zones "$index_type") <(zones "$load_type") | head -n 1)}
if [ -z "$az" ] || [ "$az" = None ]; then
	echo "no availability zone in $AWS_REGION offers both $index_type and $load_type" >&2
	exit 1
fi
vcpus() { ec2 describe-instance-types --instance-types "$1" --query 'InstanceTypes[0].VCpuInfo.DefaultVCpus' --output text; }
want=$((index_count * $(vcpus "$index_type") + load_count * $(vcpus "$load_type")))
# L-1216C47A: running on-demand standard (A, C, D, H, I, M, R, T, Z) instances, in vCPUs.
if quota=$(aws service-quotas get-service-quota --region "$AWS_REGION" --service-code ec2 --quota-code L-1216C47A \
	--query 'Quota.Value' --output text 2>/dev/null); then
	if [ "$want" -gt "${quota%.*}" ]; then
		echo "$want vCPUs asked for, but the on-demand standard quota in $AWS_REGION is ${quota%.*}" >&2
		exit 1
	fi
	echo "$want vCPUs asked for, quota ${quota%.*} (instances already running count against it too)"
else
	echo "could not read the vCPU quota; launching $want vCPUs unchecked" >&2
fi
vpc=$(ec2 describe-vpcs --filters Name=is-default,Values=true --query 'Vpcs[0].VpcId' --output text)
subnet=$(ec2 describe-subnets --filters "Name=vpc-id,Values=$vpc" "Name=availability-zone,Values=$az" \
	"Name=default-for-az,Values=true" --query 'Subnets[0].SubnetId' --output text)
ami=$(ec2 describe-images --owners amazon \
	--filters 'Name=name,Values=al2023-ami-2023*-x86_64' 'Name=state,Values=available' \
	--query 'sort_by(Images,&CreationDate)[-1].ImageId' --output text)
for v in vpc subnet ami; do
	if [ -z "${!v}" ] || [ "${!v}" = None ]; then echo "could not determine $v" >&2; exit 1; fi
done
# Some networks send traffic out through a pool of public addresses, so one
# lookup can name a different address from the one ssh later leaves from,
# and every ssh attempt then times out. Ask several times and allow every
# distinct answer; SSH_FROM covers a pool larger than the lookups show.
if [ -n "${SSH_FROM:-}" ]; then
	from=$SSH_FROM
else
	from=$(for _ in 1 2 3 4 5 6 7 8; do curl -fsS --max-time 5 https://checkip.amazonaws.com || true; done | sort -u)
fi
cidrs=()
for a in $from; do
	if ! [[ $a =~ ^[0-9]{1,3}(\.[0-9]{1,3}){3}(/[0-9]{1,2})?$ ]]; then
		echo "not an IPv4 address or CIDR block: $a" >&2
		exit 1
	fi
	[[ $a == */* ]] || a=$a/32
	cidrs+=("$a")
done
if [ ${#cidrs[@]} -eq 0 ]; then
	echo "could not determine this machine's public address; set SSH_FROM" >&2
	exit 1
fi
echo "region $AWS_REGION, zone $az, $index_count x $index_type (index), $load_count x $load_type (load), image $ami, ssh allowed from ${cidrs[*]}"
if [ -n "${DRY_RUN:-}" ]; then
	echo "DRY_RUN set: nothing created"
	exit 0
fi

if [ ! -s "$key" ]; then
	ec2 create-key-pair --key-name "$name" --key-type ed25519 --query KeyMaterial --output text >"$key"
	chmod 600 "$key"
fi
sg=$(ec2 create-security-group --group-name "$name" --vpc-id "$vpc" \
	--description "live run: ssh from the launching machine, all traffic between members" --query GroupId --output text)
for c in "${cidrs[@]}"; do
	ec2 authorize-security-group-ingress --group-id "$sg" --protocol tcp --port 22 --cidr "$c" >/dev/null
done
ec2 authorize-security-group-ingress --group-id "$sg" --protocol -1 --source-group "$sg" >/dev/null
ec2 create-placement-group --group-name "$name" --strategy cluster >/dev/null

userdata=$(mktemp)
trap 'rm -f "$userdata"' EXIT
printf '#!/bin/bash\nshutdown -h +%d "hard stop: %d minutes after boot"\n' "$max_minutes" "$max_minutes" >"$userdata"
# start ROLE TYPE COUNT: start COUNT instances of TYPE for ROLE; prints their ids.
start() {
	ec2 run-instances --image-id "$ami" --instance-type "$2" --count "$3" --key-name "$name" \
		--security-group-ids "$sg" --subnet-id "$subnet" --placement "GroupName=$name" \
		--instance-initiated-shutdown-behavior terminate --user-data "file://$userdata" \
		--tag-specifications "ResourceType=instance,Tags=[{Key=Project,Value=$name},{Key=Role,Value=$1}]" \
		--query 'Instances[].InstanceId' --output text
}
# The load hosts start first. They are usually the larger type, the harder
# one to fit into a cluster placement group, and once they are placed the
# smaller index hosts go in beside them; started the other way round, a
# large load host could find no room next to index hosts already running.
load_out=$(start load "$load_type" "$load_count") ||
	{ echo "the load hosts did not start; run teardown.sh to remove the key, security group and placement group" >&2; exit 1; }
read -ra load_ids <<<"$load_out"
if ! index_out=$(start index "$index_type" "$index_count"); then
	echo "the index hosts did not start; terminating the load hosts (${load_ids[*]}); run teardown.sh to remove the rest" >&2
	ec2 terminate-instances --instance-ids "${load_ids[@]}" >/dev/null || true
	exit 1
fi
read -ra index_ids <<<"$index_out"
for i in "${!index_ids[@]}"; do ec2 create-tags --resources "${index_ids[i]}" --tags Key=Name,Value="$name-index-$((i + 1))"; done
for i in "${!load_ids[@]}"; do ec2 create-tags --resources "${load_ids[i]}" --tags Key=Name,Value="$name-load-$((i + 1))"; done
echo "launched ${index_ids[*]} (index) and ${load_ids[*]} (load); waiting until running"
ec2 wait instance-running --instance-ids "${index_ids[@]}" "${load_ids[@]}"

addr() { ec2 describe-instances --instance-ids "$1" --query "Reservations[0].Instances[0].$2" --output text; }
# list FIELD IDS...: FIELD of every instance, space-separated, in order.
list() {
	local f=$1 id out=()
	shift
	for id; do out+=("$(addr "$id" "$f")"); done
	echo "${out[*]}"
}
index_publics=$(list PublicIpAddress "${index_ids[@]}") index_privates=$(list PrivateIpAddress "${index_ids[@]}")
load_publics=$(list PublicIpAddress "${load_ids[@]}") load_privates=$(list PrivateIpAddress "${load_ids[@]}")
{
	echo "region=$AWS_REGION"
	echo "key=$key"
	echo "index_id=${index_ids[0]}"
	echo "index_public=${index_publics%% *}"
	echo "index_private=${index_privates%% *}"
	echo "load_id=${load_ids[0]}"
	echo "load_public=${load_publics%% *}"
	echo "load_private=${load_privates%% *}"
	echo "index_ids=\"${index_ids[*]}\""
	echo "index_publics=\"$index_publics\""
	echo "index_privates=\"$index_privates\""
	echo "load_ids=\"${load_ids[*]}\""
	echo "load_publics=\"$load_publics\""
	echo "load_privates=\"$load_privates\""
	echo "hard_stop=$(date -u -v+"${max_minutes}"M +%FT%TZ 2>/dev/null || date -u -d "+$max_minutes minutes" +%FT%TZ)"
} >"$state"
cat "$state"
