#!/usr/bin/env bash
# ==============================================================================
# Open Traffic Data Analysis - Week 4 (TV1) Dual-Region Cleanup Validation (TC10)
# Runs TV2's read-only resource audit across BOTH us-east-1 and us-west-2.
# Records all outputs AND any errors (e.g., AccessDenied) honestly without hiding.
#
# Output: cleanup_validation.txt (and terminal output for W4_22_Resource_Cleanup_Validation.png)
# ==============================================================================
set -uo pipefail

OUT_FILE="${OUT_FILE:-cleanup_validation.txt}"

{
  echo "=========================================================================="
  echo "WEEK 4 (TV1) TC10 - DUAL-REGION RESOURCE CLEANUP VALIDATION"
  echo "UTC Timestamp : $(date -u '+%Y-%m-%d %H:%M:%S UTC')"
  echo -n "AWS Account   : "
  aws sts get-caller-identity --query Account --output text 2>&1 || true
  echo "=========================================================================="

  for REGION in us-east-1 us-west-2; do
    echo ""
    echo "===== REGION: ${REGION} ====="

    echo "--- Active EMR Clusters ---"
    aws emr list-clusters --active --region "${REGION}" \
      --query "Clusters[].{ID:Id,Name:Name,State:Status.State}" --output json 2>&1 || true

    echo "--- EC2 Instances (pending/running/stopping/stopped/shutting-down) ---"
    aws ec2 describe-instances --region "${REGION}" \
      --filters "Name=instance-state-name,Values=pending,running,stopping,stopped,shutting-down" \
      --query "Reservations[].Instances[].{ID:InstanceId,State:State.Name,Tags:Tags}" \
      --output json 2>&1 || true

    echo "--- EBS Volumes ---"
    aws ec2 describe-volumes --region "${REGION}" \
      --query "Volumes[].{ID:VolumeId,Size:Size,State:State,Tags:Tags}" --output json 2>&1 || true

    echo "--- CloudFormation Stacks (excluding DELETE_COMPLETE) ---"
    aws cloudformation list-stacks --region "${REGION}" \
      --query "StackSummaries[?StackStatus!='DELETE_COMPLETE'].[StackName,StackStatus]" \
      --output json 2>&1 || true

    echo "--- Glue Crawlers ---"
    aws glue get-crawlers --region "${REGION}" \
      --query "Crawlers[].{Name:Name,State:State}" --output json 2>&1 || true
  done

  echo ""
  echo "=========================================================================="
  echo "CLEANUP VALIDATION COMPLETE -> Saved to ${OUT_FILE}"
  echo "NOTE: AccessDenied means UNVERIFIED (do NOT report as 'no resources')."
  echo "=========================================================================="
} | tee "${OUT_FILE}"
