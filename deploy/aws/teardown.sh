#!/usr/bin/env bash
# Terminate everything launch.sh created: the instances tagged with the
# run's name, then its placement group, security group and key pair.
#
#   AWS_PROFILE=<profile> AWS_REGION=us-east-2 deploy/aws/teardown.sh
#
# It finds instances by tag, not from the state file, so it also cleans up
# after a launch that failed half way. Safe to run more than once.
set -euo pipefail

: "${AWS_REGION:?set AWS_REGION}"
name=${NAME:-cairn-two-host}
state=${STATE:-$(dirname "$0")/.state-$name}
ec2() { aws ec2 --region "$AWS_REGION" "$@"; }

ids=$(ec2 describe-instances --filters "Name=tag:Project,Values=$name" \
	"Name=instance-state-name,Values=pending,running,stopping,stopped" \
	--query 'Reservations[].Instances[].InstanceId' --output text)
if [ -n "$ids" ]; then
	echo "terminating $ids"
	# shellcheck disable=SC2086 # several ids
	ec2 terminate-instances --instance-ids $ids >/dev/null
	# shellcheck disable=SC2086
	ec2 wait instance-terminated --instance-ids $ids
fi
ec2 delete-placement-group --group-name "$name" 2>/dev/null && echo "deleted placement group $name" || true
sg=$(ec2 describe-security-groups --filters "Name=group-name,Values=$name" --query 'SecurityGroups[0].GroupId' --output text)
if [ -n "$sg" ] && [ "$sg" != None ]; then
	ec2 delete-security-group --group-id "$sg" && echo "deleted security group $sg"
fi
ec2 delete-key-pair --key-name "$name" >/dev/null 2>&1 && echo "deleted key pair $name" || true
rm -f "$HOME/.ssh/$name.pem" "$state"
left=$(ec2 describe-instances --filters "Name=tag:Project,Values=$name" \
	"Name=instance-state-name,Values=pending,running,stopping,stopped" \
	--query 'Reservations[].Instances[].InstanceId' --output text)
if [ -n "$left" ]; then
	echo "instances still not terminated: $left" >&2
	exit 1
fi
echo "nothing left running for $name"
