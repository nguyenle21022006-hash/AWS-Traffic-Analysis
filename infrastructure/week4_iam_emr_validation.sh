#!/usr/bin/env bash
# ==============================================================================
# Open Traffic Data Analysis - Week 4 (TV1) IAM & Historical EMR Validation
# Covers TV2 feedback for TC02 & TC09:
#   1. Inspect IAM roles & instance profiles (EMR_DefaultRole, LabRole,
#      EMR_EC2_DefaultRole, LabInstanceProfile) including CreateDate/Arn
#      (honestly captures AccessDenied if restricted by Learner Lab).
#   2. Inspect actual Week 2 EMR cluster (j-030773234EWTY0RNWMZC) roles,
#      tags, instance types (m4.large), and EBS metadata.
#
# Output: iam_emr_validation.txt (and terminal output for W4_21_IAM_EMR_Validation.png)
# ==============================================================================
set -uo pipefail

REGION="${REGION:-us-east-1}"
EMR_CLUSTER_ID="${EMR_CLUSTER_ID:-j-030773234EWTY0RNWMZC}"
OUT_FILE="${OUT_FILE:-iam_emr_validation.txt}"

{
  echo "=========================================================================="
  echo "WEEK 4 (TV1) TC02 & TC09 - IAM ROLES & ACTUAL EMR CLUSTER VALIDATION"
  echo "UTC Timestamp   : $(date -u '+%Y-%m-%d %H:%M:%S UTC')"
  echo "Region          : ${REGION}"
  echo "EMR Cluster ID  : ${EMR_CLUSTER_ID}"
  echo "=========================================================================="

  echo ""
  echo "[1] CALLER IDENTITY (Account ID & Session)"
  aws sts get-caller-identity --region "${REGION}" --output json 2>&1 || true

  echo ""
  echo "[2] IAM ROLE CHECK: EMR_DefaultRole"
  aws iam get-role --role-name EMR_DefaultRole \
    --query 'Role.{RoleName:RoleName,Arn:Arn,CreateDate:CreateDate,Description:Description}' \
    --output json 2>&1 || echo "[NOTE] Could not read EMR_DefaultRole (see error above; do NOT assume compliance)."

  echo ""
  echo "[3] IAM ROLE CHECK: LabRole"
  aws iam get-role --role-name LabRole \
    --query 'Role.{RoleName:RoleName,Arn:Arn,CreateDate:CreateDate,Description:Description}' \
    --output json 2>&1 || echo "[NOTE] Could not read LabRole (see error above)."

  echo ""
  echo "[4] IAM INSTANCE PROFILE CHECK: EMR_EC2_DefaultRole"
  aws iam get-instance-profile --instance-profile-name EMR_EC2_DefaultRole \
    --query 'InstanceProfile.{Name:InstanceProfileName,Arn:Arn,CreateDate:CreateDate,Roles:Roles[].RoleName}' \
    --output json 2>&1 || echo "[NOTE] Could not read EMR_EC2_DefaultRole (see error above)."

  echo ""
  echo "[5] IAM INSTANCE PROFILE CHECK: LabInstanceProfile"
  aws iam get-instance-profile --instance-profile-name LabInstanceProfile \
    --query 'InstanceProfile.{Name:InstanceProfileName,Arn:Arn,CreateDate:CreateDate,Roles:Roles[].RoleName}' \
    --output json 2>&1 || echo "[NOTE] Could not read LabInstanceProfile (see error above)."

  echo ""
  echo "[6] ACTUAL WEEK 2 EMR CLUSTER METADATA (${EMR_CLUSTER_ID})"
  aws emr describe-cluster --cluster-id "${EMR_CLUSTER_ID}" --region "${REGION}" \
    --query 'Cluster.{Id:Id,Name:Name,State:Status.State,Release:ReleaseLabel,ServiceRole:ServiceRole,InstanceProfile:Ec2InstanceAttributes.IamInstanceProfile,EbsRootVolumeSizeGiB:EbsRootVolumeSize,Created:Status.Timeline.CreationDateTime,Ended:Status.Timeline.EndDateTime,Tags:Tags}' \
    --output json 2>&1 || true

  echo ""
  echo "[7] ACTUAL WEEK 2 EMR INSTANCES & ATTACHED EBS METADATA (${EMR_CLUSTER_ID})"
  aws emr list-instances --cluster-id "${EMR_CLUSTER_ID}" --region "${REGION}" \
    --query 'Instances[].{Ec2Id:Ec2InstanceId,InstanceType:InstanceType,State:Status.State,EbsVolumes:EbsVolumes}' \
    --output json 2>&1 || true

  echo ""
  echo "=========================================================================="
  echo "SAVED TO: ${OUT_FILE}"
  echo "REMINDER: Cross-check actual EBS volume size/type (gp2/gp3, <=100 GB)"
  echo "          with Week 2 screenshots W2_03 / W2_04 or EMR Console -> Instances."
  echo "=========================================================================="
} | tee "${OUT_FILE}"
