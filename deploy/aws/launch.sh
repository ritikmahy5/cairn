#!/usr/bin/env bash
# Launch the two EC2 instances a two-host live run needs: an index host and
# a load host, close together (one availability zone, a cluster placement
# group), reachable over ssh from this machine's public address only.
#
#   AWS_PROFILE=<profile> AWS_REGION=us-east-2 deploy/aws/launch.sh
#
# Every instance is started with a hard stop: it powers off, and so is
# terminated, MAX_MINUTES after boot (default 210) whatever else happens,
# which bounds the cost even if teardown.sh never runs. Tear down with
# deploy/aws/teardown.sh when done.
#
# TYPE (default c7i.16xlarge), AZ (default the region's first zone offering
# TYPE) and NAME (default cairn-two-host, used for every resource created)
# can be overridden. The ssh key is written to ~/.ssh/$NAME.pem; the
# instances' addresses to $STATE (default deploy/aws/.state-$NAME, which is
# not tracked).
set -euo pipefail

: "${AWS_REGION:?set AWS_REGION}"
type=${TYPE:-c7i.16xlarge}
name=${NAME:-cairn-two-host}
max_minutes=${MAX_MINUTES:-210}
state=${STATE:-$(dirname "$0")/.state-$name}
key="$HOME/.ssh/$name.pem"
ec2() { aws ec2 --region "$AWS_REGION" "$@"; }

if [ -s "$state" ]; then
	echo "$state exists: instances from an earlier launch may still be running; run teardown.sh first" >&2
	exit 1
fi
az=${AZ:-$(ec2 describe-instance-type-offerings --location-type availability-zone \
	--filters "Name=instance-type,Values=$type" --query 'sort(InstanceTypeOfferings[].Location)[0]' --output text)}
if [ -z "$az" ] || [ "$az" = None ]; then
	echo "no availability zone in $AWS_REGION offers $type" >&2
	exit 1
fi
vpc=$(ec2 describe-vpcs --filters Name=is-default,Values=true --query 'Vpcs[0].VpcId' --output text)
subnet=$(ec2 describe-subnets --filters "Name=vpc-id,Values=$vpc" "Name=availability-zone,Values=$az" \
	"Name=default-for-az,Values=true" --query 'Subnets[0].SubnetId' --output text)
ami=$(ec2 describe-images --owners amazon \
	--filters 'Name=name,Values=al2023-ami-2023*-x86_64' 'Name=state,Values=available' \
	--query 'sort_by(Images,&CreationDate)[-1].ImageId' --output text)
myip=$(curl -fsS https://checkip.amazonaws.com)
for v in vpc subnet ami myip; do
	if [ -z "${!v}" ] || [ "${!v}" = None ]; then echo "could not determine $v" >&2; exit 1; fi
done
echo "region $AWS_REGION, zone $az, $type, image $ami, ssh allowed from $myip"

if [ ! -s "$key" ]; then
	ec2 create-key-pair --key-name "$name" --key-type ed25519 --query KeyMaterial --output text >"$key"
	chmod 600 "$key"
fi
sg=$(ec2 create-security-group --group-name "$name" --vpc-id "$vpc" \
	--description "two-host live run: ssh from one address, all traffic between members" --query GroupId --output text)
ec2 authorize-security-group-ingress --group-id "$sg" --protocol tcp --port 22 --cidr "$myip/32" >/dev/null
ec2 authorize-security-group-ingress --group-id "$sg" --protocol -1 --source-group "$sg" >/dev/null
ec2 create-placement-group --group-name "$name" --strategy cluster >/dev/null

userdata=$(mktemp)
trap 'rm -f "$userdata"' EXIT
printf '#!/bin/bash\nshutdown -h +%d "hard stop: %d minutes after boot"\n' "$max_minutes" "$max_minutes" >"$userdata"
ids=$(ec2 run-instances --image-id "$ami" --instance-type "$type" --count 2 --key-name "$name" \
	--security-group-ids "$sg" --subnet-id "$subnet" --placement "GroupName=$name" \
	--instance-initiated-shutdown-behavior terminate --user-data "file://$userdata" \
	--tag-specifications "ResourceType=instance,Tags=[{Key=Project,Value=$name}]" \
	--query 'Instances[].InstanceId' --output text)
read -r index_id load_id <<<"$ids"
ec2 create-tags --resources "$index_id" --tags Key=Name,Value="$name-index" Key=Role,Value=index
ec2 create-tags --resources "$load_id" --tags Key=Name,Value="$name-load" Key=Role,Value=load
echo "launched $index_id (index) and $load_id (load); waiting until running"
ec2 wait instance-running --instance-ids "$index_id" "$load_id"

addr() { ec2 describe-instances --instance-ids "$1" --query "Reservations[0].Instances[0].$2" --output text; }
{
	echo "region=$AWS_REGION"
	echo "key=$key"
	echo "index_id=$index_id"
	echo "index_public=$(addr "$index_id" PublicIpAddress)"
	echo "index_private=$(addr "$index_id" PrivateIpAddress)"
	echo "load_id=$load_id"
	echo "load_public=$(addr "$load_id" PublicIpAddress)"
	echo "load_private=$(addr "$load_id" PrivateIpAddress)"
	echo "hard_stop=$(date -u -v+"${max_minutes}"M +%FT%TZ 2>/dev/null || date -u -d "+$max_minutes minutes" +%FT%TZ)"
} >"$state"
cat "$state"
