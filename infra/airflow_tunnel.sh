#!/bin/bash
# Opens the Airflow UI through AWS Session Manager port forwarding.
# No port is open on the EC2 security group; works from any network / IP.
#
#   ./infra/airflow_tunnel.sh            then open http://localhost:8080
#   Ctrl+C closes the tunnel.
#
# Needs on your laptop: AWS CLI v2, the Session Manager plugin, and a login
# (aws login --region ap-southeast-2). Finds the running instance by its
# Name tag, so it keeps working when the instance is relaunched.
set -euo pipefail

REGION="${AWS_REGION:-ap-southeast-2}"
NAME_TAG="${NAME_TAG:-ecom-airflow}"
LOCAL_PORT="${LOCAL_PORT:-8080}"

INSTANCE_ID=$(aws ec2 describe-instances --region "$REGION" \
  --filters "Name=tag:Name,Values=$NAME_TAG" "Name=instance-state-name,Values=running" \
  --query 'Reservations[0].Instances[0].InstanceId' --output text)

if [ -z "$INSTANCE_ID" ] || [ "$INSTANCE_ID" = "None" ]; then
  echo "No running instance named $NAME_TAG in $REGION. Start it in the EC2 console first." >&2
  exit 1
fi

echo "Tunnel to $INSTANCE_ID ($NAME_TAG). Open http://localhost:$LOCAL_PORT  (Ctrl+C to stop)"
aws ssm start-session --region "$REGION" --target "$INSTANCE_ID" \
  --document-name AWS-StartPortForwardingSession \
  --parameters "{\"portNumber\":[\"8080\"],\"localPortNumber\":[\"$LOCAL_PORT\"]}"
