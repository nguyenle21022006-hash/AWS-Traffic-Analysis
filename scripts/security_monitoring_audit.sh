#!/usr/bin/env bash
# ==============================================================================
# Open Traffic Data Analysis - Week 3 Read-Only Security & Monitoring Audit
# Saves clean audit evidence (NO secrets/keys/tokens) to week3_security_audit.txt
# ==============================================================================
set -uo pipefail

REGION="${REGION:-us-east-1}"
BUCKET="${BUCKET:-open-traffic-nyc-taxi-2026}"
SUBNET_ID="${SUBNET_ID:-subnet-07ff21bfd837d1d6c}"
SG_ID="${SG_ID:-sg-0f2cc687e31e8d50c}"
GLUE_DB="${GLUE_DB:-traffic_analytics_db}"
EMR_CLUSTER_ID="${EMR_CLUSTER_ID:-j-030773234EWTY0RNWMZC}"
ATHENA_WG="${ATHENA_WG:-traffic-analytics-wg}"
OUT_FILE="${OUT_FILE:-week3_security_audit.txt}"

{
  echo "=========================================================================="
  echo "WEEK 3 SECURITY, GOVERNANCE & MONITORING AUDIT REPORT"
  echo "UTC Timestamp   : $(date -u '+%Y-%m-%d %H:%M:%S UTC')"
  echo "Region          : ${REGION}"
  echo "Target Bucket   : ${BUCKET}"
  echo "Target Cluster  : ${EMR_CLUSTER_ID}"
  echo "=========================================================================="

  echo ""
  echo "[1] CALLER IDENTITY (Account ID & Session Role)"
  aws sts get-caller-identity --region "${REGION}" --output table || echo "[WARN] sts failed"

  echo ""
  echo "[2] S3 PUBLIC ACCESS BLOCK"
  aws s3api get-public-access-block --bucket "${BUCKET}" --region "${REGION}" --output json || echo "[WARN/DENIED] get-public-access-block"

  echo ""
  echo "[3] S3 DEFAULT ENCRYPTION"
  aws s3api get-bucket-encryption --bucket "${BUCKET}" --region "${REGION}" --output json || echo "[WARN/DENIED] get-bucket-encryption"

  echo ""
  echo "[4] S3 GOVERNANCE TAGS (Project / Owner)"
  aws s3api get-bucket-tagging --bucket "${BUCKET}" --region "${REGION}" --output table || echo "[WARN/DENIED] get-bucket-tagging"

  echo ""
  echo "[5] S3 BUCKET POLICY PUBLIC STATUS"
  aws s3api get-bucket-policy-status --bucket "${BUCKET}" --region "${REGION}" --output json 2>&1 || echo "[INFO] No bucket policy attached (private by default) or restricted."

  echo ""
  echo "[6] NETWORK (Default VPC / Subnet / Security Group)"
  aws ec2 describe-vpcs --region "${REGION}" \
    --query 'Vpcs[].{VpcId:VpcId,CIDR:CidrBlock,IsDefault:IsDefault,State:State}' --output table || echo "[WARN/DENIED] describe-vpcs"
  aws ec2 describe-subnets --region "${REGION}" \
    --filters "Name=subnet-id,Values=${SUBNET_ID}" \
    --query 'Subnets[].{SubnetId:SubnetId,AZ:AvailabilityZone,CIDR:CidrBlock,PublicIP:MapPublicIpOnLaunch}' --output table || true
  aws ec2 describe-security-groups --region "${REGION}" \
    --filters "Name=group-id,Values=${SG_ID}" \
    --query 'SecurityGroups[].{GroupId:GroupId,Name:GroupName,VpcId:VpcId}' --output table || true

  echo ""
  echo "[7] IAM ROLES CHECK (Confirm NO custom IAM User/Role created)"
  aws iam list-roles --query 'Roles[?contains(RoleName, `EMR`) || contains(RoleName, `Lab`)].{RoleName:RoleName,CreateDate:CreateDate}' \
    --output table 2>&1 || echo "[WARN/DENIED] iam:ListRoles"
  aws iam list-users --output table 2>&1 || echo "[INFO/DENIED] iam:ListUsers restricted or unavailable in Learner Lab."

  echo ""
  echo "[8] EMR CLUSTER HISTORY & LOGS CHECK"
  aws emr describe-cluster --cluster-id "${EMR_CLUSTER_ID}" --region "${REGION}" \
    --query 'Cluster.{Id:Id,Name:Name,State:Status.State,Release:ReleaseLabel,LogUri:LogUri,ServiceRole:ServiceRole}' \
    --output table 2>&1 || echo "[WARN] Could not describe cluster ${EMR_CLUSTER_ID}"
  aws emr list-steps --cluster-id "${EMR_CLUSTER_ID}" --region "${REGION}" \
    --query 'Steps[].{StepId:Id,Name:Name,State:Status.State,Start:Status.Timeline.StartDateTime,End:Status.Timeline.EndDateTime}' \
    --output table 2>&1 || true
  echo "--- EMR logs on S3 ---"
  aws s3 ls "s3://${BUCKET}/logs/${EMR_CLUSTER_ID}/" --region "${REGION}" 2>&1 || echo "[INFO] Check s3://${BUCKET}/logs/ prefix."

  echo ""
  echo "[9] RESIDUAL COMPUTE / STORAGE CHECK (Cost Safety)"
  aws emr list-clusters --active --region "${REGION}" \
    --query 'Clusters[].{Id:Id,Name:Name,State:Status.State}' --output table 2>&1 || true
  aws ec2 describe-instances --region "${REGION}" \
    --filters Name=instance-state-name,Values=pending,running,stopping,stopped \
    --query 'Reservations[].Instances[].{InstanceId:InstanceId,State:State.Name,Type:InstanceType}' --output table 2>&1 || true
  aws ec2 describe-volumes --region "${REGION}" \
    --query 'Volumes[].{VolumeId:VolumeId,SizeGiB:Size,State:State}' --output table 2>&1 || true

  echo ""
  echo "[10] CLOUDWATCH METRICS VISIBILITY (AWS/ElasticMapReduce)"
  aws cloudwatch list-metrics --namespace AWS/ElasticMapReduce --region "${REGION}" \
    --dimensions "Name=JobFlowId,Value=${EMR_CLUSTER_ID}" \
    --query 'Metrics[].MetricName' --output text 2>&1 || echo "[WARN/DENIED] cloudwatch:ListMetrics"

  echo ""
  echo "[11] GLUE DATA CATALOG CHECK (${GLUE_DB})"
  aws glue get-database --name "${GLUE_DB}" --region "${REGION}" \
    --query 'Database.{Name:Name,LocationUri:LocationUri}' --output table 2>&1 || echo "[WARN/NOT FOUND] glue:GetDatabase"
  aws glue get-tables --database-name "${GLUE_DB}" --region "${REGION}" \
    --query 'TableList[].{Table:Name,Location:StorageDescriptor.Location,Partitions:PartitionKeys[].Name}' --output table 2>&1 || true
  aws glue get-partitions --database-name "${GLUE_DB}" --table-name curated_trips --region "${REGION}" \
    --query 'length(Partitions)' --output text 2>&1 || true

  echo ""
  echo "[12] ATHENA WORKGROUPS CHECK"
  aws athena list-work-groups --region "${REGION}" \
    --query 'WorkGroups[].{Name:Name,State:State}' --output table 2>&1 || echo "[WARN/DENIED] athena:ListWorkGroups"
  aws athena get-work-group --work-group "${ATHENA_WG}" --region "${REGION}" \
    --query 'WorkGroup.{Name:Name,State:State,Output:Configuration.ResultConfiguration.OutputLocation,Enc:Configuration.ResultConfiguration.EncryptionConfiguration.EncryptionOption,Cutoff:Configuration.BytesScannedCutoffPerQuery}' \
    --output table 2>&1 || echo "[INFO] Custom workgroup '${ATHENA_WG}' not created yet or using 'primary'."

  echo ""
  echo "=========================================================================="
  echo "AUDIT COMPLETE -> Saved to ${OUT_FILE}"
  echo "=========================================================================="
} | tee "${OUT_FILE}"
