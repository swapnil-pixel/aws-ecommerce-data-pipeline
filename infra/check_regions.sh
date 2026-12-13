#!/bin/bash
# Which AWS regions can this account use for the project?
# Read-only: lists S3, Glue, Lambda, Athena and EC2 in each region; creates nothing.
#
#   aws login --region <any region>
#   ./infra/check_regions.sh                 # common regions
#   ./infra/check_regions.sh ap-south-1      # only the regions you name
#
# A region is usable only if all five show OK. "SCP-DENY" means an AWS
# Organization rule (service control policy) blocks the service there.
set -uo pipefail
export AWS_PAGER=""

REGIONS=("$@")
[ ${#REGIONS[@]} -eq 0 ] && REGIONS=(us-east-1 us-east-2 us-west-2 eu-west-1 ap-south-1 ap-southeast-1 ap-southeast-2)

echo "Account: $(aws sts get-caller-identity --query Account --output text 2>/dev/null || echo 'NOT LOGGED IN: run aws login')"
if aws organizations describe-organization --query 'Organization.Id' --output text >/dev/null 2>&1; then
  echo "This account is in an AWS Organization: some regions or services may be blocked."
else
  echo "No AWS Organization found (or no permission to see it)."
fi
echo

check() {  # region, label, command...
  local region=$1 label=$2; shift 2
  local out
  if out=$("$@" --region "$region" 2>&1); then printf "%-9s" "OK"
  elif grep -q "service control policy" <<<"$out"; then printf "%-9s" "SCP-DENY"
  else printf "%-9s" "ERROR"; fi
}

printf "%-16s %-9s%-9s%-9s%-9s%-9s %s\n" REGION S3 GLUE LAMBDA ATHENA EC2 VERDICT
for r in "${REGIONS[@]}"; do
  line=$(
    check "$r" s3     aws s3api list-buckets --max-items 1
    check "$r" glue   aws glue get-databases --max-items 1
    check "$r" lambda aws lambda list-functions --max-items 1
    check "$r" athena aws athena list-work-groups --max-results 1
    check "$r" ec2    aws ec2 describe-instances --max-items 1
  )
  verdict="usable"; grep -qv "^$" <<<"$(tr -s ' ' '\n' <<<"$line" | grep -v '^OK$')" && verdict="NOT usable"
  printf "%-16s %s %s\n" "$r" "$line" "$verdict"
done
