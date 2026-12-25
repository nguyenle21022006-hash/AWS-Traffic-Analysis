#!/usr/bin/env bash
# ==============================================================================
# Open Traffic Data Analysis - Week 3 Parameterized EMR/S3 Pipeline Script
# Covers: check | upload | create-cluster | submit-step | status | terminate | cleanup-check
# Complies with AWS Academy Learner Lab (no IAM creation, EBS <= 100 GiB, m4.large).
#
# Usage examples (DRY_RUN=true by default so no billable resources launch accidentally):
#   bash emr_pipeline_cli.sh check
#   bash emr_pipeline_cli.sh create-cluster
#   DRY_RUN=false bash emr_pipeline_cli.sh create-cluster
#   CLUSTER_ID=j-XXXXXXXX bash emr_pipeline_cli.sh submit-step full
#   CLUSTER_ID=j-XXXXXXXX bash emr_pipeline_cli.sh status
#   DRY_RUN=false CLUSTER_ID=j-XXXXXXXX bash emr_pipeline_cli.sh terminate
#   bash emr_pipeline_cli.sh cleanup-check
# ==============================================================================
set -euo pipefail

# --- Configurable parameters (override via environment variables) ---
REGION="${REGION:-us-east-1}"
BUCKET="${BUCKET:-open-traffic-nyc-taxi-2026}"
SUBNET_ID="${SUBNET_ID:-subnet-07ff21bfd837d1d6c}"
RELEASE_LABEL="${RELEASE_LABEL:-emr-spark-8.0.0}"
CLUSTER_NAME="${CLUSTER_NAME:-traffic-emr-pipeline}"
SERVICE_ROLE="${SERVICE_ROLE:-EMR_DefaultRole}"
INSTANCE_PROFILE="${INSTANCE_PROFILE:-EMR_EC2_DefaultRole}"
INSTANCE_TYPE="${INSTANCE_TYPE:-m4.large}"
CORE_COUNT="${CORE_COUNT:-2}"
EBS_ROOT_GB="${EBS_ROOT_GB:-15}"
EBS_DATA_GB="${EBS_DATA_GB:-18}"
PROJECT_TAG="${PROJECT_TAG:-OpenTrafficAnalysis}"
OWNER_TAG="${OWNER_TAG:-24110198}"
SCRIPT_LOCAL_PATH="${SCRIPT_LOCAL_PATH:-scripts/traffic_etl.py}"
SCRIPT_S3_URI="s3://${BUCKET}/scripts/traffic_etl.py"
LOG_S3_URI="s3://${BUCKET}/logs/"
CLUSTER_ID="${CLUSTER_ID:-}"
DRY_RUN="${DRY_RUN:-true}"

# Guardrail: Learner Lab EBS cap (<= 100 GiB) & instance cap (<= 9)
TOTAL_INSTANCES=$((1 + CORE_COUNT))
TOTAL_EBS_GB=$((TOTAL_INSTANCES * (EBS_ROOT_GB + EBS_DATA_GB)))

run_cmd() {
  if [[ "${DRY_RUN}" == "true" ]]; then
    echo "[DRY_RUN] $*"
  else
    echo "[EXEC] $*"
    eval "$@"
  fi
}

check_guardrails() {
  echo "[INFO] Region=${REGION} | Bucket=${BUCKET} | Subnet=${SUBNET_ID} | Release=${RELEASE_LABEL}"
  echo "[INFO] Roles: Service=${SERVICE_ROLE} | InstanceProfile=${INSTANCE_PROFILE}"
  echo "[INFO] Nodes: 1 Primary + ${CORE_COUNT} Core (${INSTANCE_TYPE}) = ${TOTAL_INSTANCES} instances"
  echo "[INFO] EBS  : (${EBS_ROOT_GB} root + ${EBS_DATA_GB} gp3 data) x ${TOTAL_INSTANCES} = ${TOTAL_EBS_GB} GiB"
  if [[ "${TOTAL_INSTANCES}" -gt 9 ]]; then
    echo "[ERROR] Total EC2 instances (${TOTAL_INSTANCES}) exceeds Learner Lab cap (9)." >&2
    exit 1
  fi
  if [[ "${TOTAL_EBS_GB}" -gt 100 ]]; then
    echo "[ERROR] Total EBS (${TOTAL_EBS_GB} GiB) exceeds Learner Lab cap (100 GiB)." >&2
    exit 1
  fi
}

cmd_check() {
  check_guardrails
  echo "--- Caller Identity ---"
  aws sts get-caller-identity --region "${REGION}"
  echo "--- S3 Raw & Lookup Check ---"
  aws s3 ls "s3://${BUCKET}/raw/" --recursive --summarize --region "${REGION}" | tail -n 3
  aws s3 ls "s3://${BUCKET}/lookup/" --region "${REGION}"
  echo "--- S3 Scripts Check ---"
  aws s3 ls "s3://${BUCKET}/scripts/" --region "${REGION}" || true
}

cmd_upload() {
  if [[ ! -f "${SCRIPT_LOCAL_PATH}" ]]; then
    echo "[ERROR] Local script not found: ${SCRIPT_LOCAL_PATH}" >&2
    exit 1
  fi
  run_cmd "aws s3 cp '${SCRIPT_LOCAL_PATH}' '${SCRIPT_S3_URI}' --region '${REGION}'"
}

cmd_create_cluster() {
  check_guardrails
  local cmd="aws emr create-cluster \
    --name '${CLUSTER_NAME}' \
    --region '${REGION}' \
    --release-label '${RELEASE_LABEL}' \
    --applications Name=Spark \
    --ebs-root-volume-size ${EBS_ROOT_GB} \
    --instance-groups '[{\"InstanceGroupType\":\"MASTER\",\"InstanceCount\":1,\"InstanceType\":\"${INSTANCE_TYPE}\",\"EbsConfiguration\":{\"EbsBlockDeviceConfigs\":[{\"VolumeSpecification\":{\"VolumeType\":\"gp3\",\"SizeInGB\":${EBS_DATA_GB}},\"VolumesPerInstance\":1}]}},{\"InstanceGroupType\":\"CORE\",\"InstanceCount\":${CORE_COUNT},\"InstanceType\":\"${INSTANCE_TYPE}\",\"EbsConfiguration\":{\"EbsBlockDeviceConfigs\":[{\"VolumeSpecification\":{\"VolumeType\":\"gp3\",\"SizeInGB\":${EBS_DATA_GB}},\"VolumesPerInstance\":1}]}}]' \
    --ec2-attributes 'SubnetId=${SUBNET_ID},InstanceProfile=${INSTANCE_PROFILE}' \
    --service-role '${SERVICE_ROLE}' \
    --log-uri '${LOG_S3_URI}' \
    --tags 'Project=${PROJECT_TAG}' 'Owner=${OWNER_TAG}'"
  run_cmd "${cmd}"
}

cmd_submit_step() {
  local mode="${1:-test}"
  if [[ -z "${CLUSTER_ID}" && "${DRY_RUN}" != "true" ]]; then
    echo "[ERROR] Please set CLUSTER_ID=j-XXXXXXXX" >&2
    exit 1
  fi
  local cid="${CLUSTER_ID:-j-PLACEHOLDER}"
  local step_name input_path curated_path agg_path staging_path shuffle_parts
  if [[ "${mode}" == "test" ]]; then
    step_name="W3-Step-Test-1Month"
    input_path="s3://${BUCKET}/raw/yellow_tripdata_2019-01.csv"
    curated_path="s3://${BUCKET}/curated/_test_2019_01/"
    agg_path="s3://${BUCKET}/agg/_test_2019_01/"
    staging_path="hdfs:///tmp/staging_test"
    shuffle_parts="48"
  elif [[ "${mode}" == "full" ]]; then
    step_name="W3-Step-Full-ETL-18Months"
    input_path="s3://${BUCKET}/raw/yellow_tripdata_*.csv"
    curated_path="s3://${BUCKET}/curated/trips/"
    agg_path="s3://${BUCKET}/agg/"
    staging_path="hdfs:///tmp/staging_full"
    shuffle_parts="200"
  else
    echo "[ERROR] Mode must be 'test' or 'full'." >&2
    exit 1
  fi

  local step_json
  step_json="Type=Spark,Name=${step_name},ActionOnFailure=CONTINUE,Args=[--deploy-mode,client,--conf,spark.dynamicAllocation.enabled=false,--conf,spark.executor.instances=${CORE_COUNT},--conf,spark.executor.cores=2,--conf,spark.executor.memory=3584m,--conf,spark.executor.memoryOverhead=768m,--conf,spark.driver.memory=2g,--conf,spark.sql.shuffle.partitions=${shuffle_parts},--conf,spark.serializer=org.apache.spark.serializer.KryoSerializer,${SCRIPT_S3_URI},--input,${input_path},--lookup,s3://${BUCKET}/lookup/taxi_zone_lookup.csv,--curated,${curated_path},--agg,${agg_path},--staging,${staging_path}]"
  run_cmd "aws emr add-steps --cluster-id '${cid}' --region '${REGION}' --steps '${step_json}'"
}

cmd_status() {
  if [[ -z "${CLUSTER_ID}" ]]; then
    echo "[ERROR] Please set CLUSTER_ID=j-XXXXXXXX" >&2
    exit 1
  fi
  aws emr describe-cluster --cluster-id "${CLUSTER_ID}" --region "${REGION}" \
    --query 'Cluster.{Id:Id,Name:Name,State:Status.State,Reason:Status.StateChangeReason.Message,Release:ReleaseLabel}' \
    --output table
  aws emr list-steps --cluster-id "${CLUSTER_ID}" --region "${REGION}" \
    --query 'Steps[].{StepId:Id,Name:Name,State:Status.State,Start:Status.Timeline.StartDateTime,End:Status.Timeline.EndDateTime}' \
    --output table
}

cmd_terminate() {
  if [[ -z "${CLUSTER_ID}" && "${DRY_RUN}" != "true" ]]; then
    echo "[ERROR] Please set CLUSTER_ID=j-XXXXXXXX" >&2
    exit 1
  fi
  local cid="${CLUSTER_ID:-j-PLACEHOLDER}"
  run_cmd "aws emr terminate-clusters --cluster-ids '${cid}' --region '${REGION}'"
}

cmd_cleanup_check() {
  echo "--- Active EMR Clusters ---"
  aws emr list-clusters --active --region "${REGION}" \
    --query 'Clusters[].{Id:Id,Name:Name,State:Status.State}' --output table
  echo "--- Running EC2 Instances ---"
  aws ec2 describe-instances --region "${REGION}" \
    --filters Name=instance-state-name,Values=pending,running,stopping,stopped \
    --query 'Reservations[].Instances[].{InstanceId:InstanceId,Type:InstanceType,State:State.Name}' \
    --output table
  echo "--- Residual EBS Volumes ---"
  aws ec2 describe-volumes --region "${REGION}" \
    --query 'Volumes[].{VolumeId:VolumeId,SizeGiB:Size,Type:VolumeType,State:State}' \
    --output table
}

ACTION="${1:-check}"
case "${ACTION}" in
  check)          cmd_check ;;
  upload)         cmd_upload ;;
  create-cluster) cmd_create_cluster ;;
  submit-step)    cmd_submit_step "${2:-test}" ;;
  status)         cmd_status ;;
  terminate)      cmd_terminate ;;
  cleanup-check)  cmd_cleanup_check ;;
  *)
    echo "Usage: $0 {check|upload|create-cluster|submit-step [test|full]|status|terminate|cleanup-check}" >&2
    exit 1
    ;;
esac
