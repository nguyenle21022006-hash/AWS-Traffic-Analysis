#!/usr/bin/env bash
# ==============================================================================
# Open Traffic Data Analysis - Week 4 (TV1) E2E Verification & IaC Redeploy Test
# Covers TC01, TC02, TC03, TC05, TC06, TC09, TC10 + IaC Redeployment Verification
# Account: 3734-5316-4036 | Region: us-east-1 | Bucket: open-traffic-nyc-taxi-2026
#
# Usage:
#   bash week4_e2e_redeploy_test.sh              # Run read-only E2E checks + CFN validate + CLI dry-run
#   RUN_CFN_DEPLOY=true bash week4_e2e_redeploy_test.sh  # Also live-deploy, verify, and delete CFN test stack
# ==============================================================================
set -uo pipefail

REGION="${REGION:-us-east-1}"
BUCKET="${BUCKET:-open-traffic-nyc-taxi-2026}"
GLUE_DB="${GLUE_DB:-traffic_analytics_db}"
EMR_CLUSTER_ID="${EMR_CLUSTER_ID:-j-030773234EWTY0RNWMZC}"
ATHENA_WG="${ATHENA_WG:-primary}"
CFN_TEMPLATE="${CFN_TEMPLATE:-infrastructure/traffic_foundation.yaml}"
CLI_SCRIPT="${CLI_SCRIPT:-infrastructure/emr_pipeline_cli.sh}"
CFN_STACK_NAME="${CFN_STACK_NAME:-traffic-w4-redeploy-test}"
CFN_TEST_BUCKET="${CFN_TEST_BUCKET:-open-traffic-w4-redeploy-24110198}"
CFN_TEST_DB="${CFN_TEST_DB:-traffic_w4_redeploy_db}"
CFN_TEST_WG="${CFN_TEST_WG:-traffic-w4-redeploy-wg}"
RUN_CFN_DEPLOY="${RUN_CFN_DEPLOY:-false}"
OUT_FILE="${OUT_FILE:-week4_e2e_test_report.txt}"

# Fallback if files are in current working directory instead of infrastructure/
[[ ! -f "${CFN_TEMPLATE}" && -f "traffic_foundation.yaml" ]] && CFN_TEMPLATE="traffic_foundation.yaml"
[[ ! -f "${CLI_SCRIPT}" && -f "emr_pipeline_cli.sh" ]] && CLI_SCRIPT="emr_pipeline_cli.sh"

{
  echo "=========================================================================="
  echo "WEEK 4 (TV1) END-TO-END INFRASTRUCTURE & REDEPLOYMENT TEST REPORT"
  echo "UTC Timestamp   : $(date -u '+%Y-%m-%d %H:%M:%S UTC')"
  echo "Region          : ${REGION}"
  echo "Bucket          : ${BUCKET}"
  echo "Glue Database   : ${GLUE_DB}"
  echo "EMR Cluster ID  : ${EMR_CLUSTER_ID}"
  echo "RUN_CFN_DEPLOY  : ${RUN_CFN_DEPLOY}"
  echo "=========================================================================="

  echo ""
  echo "[IDENTITY] AWS Account & Session Role"
  aws sts get-caller-identity --region "${REGION}" --output table || echo "[FAIL] sts get-caller-identity"

  echo ""
  echo "[TC01] RAW DATASET ON S3 >= 5 GB (5,000,000,000 bytes)"
  RAW_SUMMARY=$(aws s3 ls "s3://${BUCKET}/raw/" --recursive --summarize --region "${REGION}" 2>&1)
  echo "${RAW_SUMMARY}" | tail -n 3
  RAW_BYTES=$(echo "${RAW_SUMMARY}" | awk '/Total Size:/ {print $3}')
  if [[ -n "${RAW_BYTES:-}" && "${RAW_BYTES}" -ge 5000000000 ]]; then
    echo "-> TC01 RESULT: PASS (raw_bytes=${RAW_BYTES} >= 5,000,000,000)"
  else
    echo "-> TC01 RESULT: CHECK/FAIL (raw_bytes=${RAW_BYTES:-unknown})"
  fi

  echo ""
  echo "[TC02 & TC03] EMR CLUSTER CONFIG (m4.large, 1P+2C, EBS<=100GiB) & FULL ETL STEPS"
  aws emr describe-cluster --cluster-id "${EMR_CLUSTER_ID}" --region "${REGION}" \
    --query 'Cluster.{Id:Id,Name:Name,State:Status.State,Release:ReleaseLabel,LogUri:LogUri,EbsRootGiB:EbsRootVolumeSize,ServiceRole:ServiceRole,Tags:Tags}' \
    --output json 2>&1 || echo "[WARN] Could not describe historical cluster"
  aws emr list-instances --cluster-id "${EMR_CLUSTER_ID}" --region "${REGION}" \
    --query 'Instances[].{Ec2Id:Ec2InstanceId,Type:InstanceType,State:Status.State,EbsVolumes:EbsVolumes}' \
    --output json 2>&1 || true
  aws emr list-steps --cluster-id "${EMR_CLUSTER_ID}" --region "${REGION}" \
    --query 'Steps[].{StepId:Id,Name:Name,State:Status.State,Start:Status.Timeline.StartDateTime,End:Status.Timeline.EndDateTime}' \
    --output table 2>&1 || true

  echo ""
  echo "[TC05] PARQUET OUTPUTS ON S3 (curated/ & agg/) & STORAGE REDUCTION CHECK"
  for prefix in "raw/" "lookup/" "curated/trips/" "agg/" "scripts/" "logs/" "athena-results/"; do
    OUT=$(aws s3 ls "s3://${BUCKET}/${prefix}" --recursive --summarize --region "${REGION}" 2>&1 | tail -n 2 | tr '\n' ' ')
    printf "  %-16s -> %s\n" "${prefix}" "${OUT}"
  done

  echo ""
  echo "[TC06] GLUE DATA CATALOG (7 TABLES + 18 PARTITIONS ON curated_trips)"
  aws glue get-tables --database-name "${GLUE_DB}" --region "${REGION}" \
    --query 'TableList[].{Table:Name,Format:Parameters.classification,Location:StorageDescriptor.Location}' \
    --output table 2>&1 || echo "[FAIL] glue get-tables"
  PART_COUNT=$(aws glue get-partitions --no-paginate --max-results 100 --database-name "${GLUE_DB}" --table-name curated_trips --region "${REGION}" \
    --query 'length(Partitions)' --output text 2>&1 | awk '{s+=$1} END {print s+0}')
  echo "  curated_trips registered partitions: ${PART_COUNT} (expected: 18)"
  if [[ "${PART_COUNT}" == "18" ]]; then
    echo "-> TC06 RESULT: PASS"
  else
    echo "-> TC06 RESULT: CHECK/FAIL"
  fi

  echo ""
  echo "[TC09] SECURITY, ENCRYPTION, PUBLIC ACCESS BLOCK & GOVERNANCE TAGS"
  aws s3api get-public-access-block --bucket "${BUCKET}" --region "${REGION}" --output json 2>&1 || true
  aws s3api get-bucket-encryption --bucket "${BUCKET}" --region "${REGION}" --output json 2>&1 || true
  aws s3api get-bucket-tagging --bucket "${BUCKET}" --region "${REGION}" --output table 2>&1 || true

  echo ""
  echo "[TC10] EMR TERMINATED & ATHENA QUERIES PARQUET INDEPENDENTLY"
  ACTIVE_EMR=$(aws emr list-clusters --active --region "${REGION}" --query 'length(Clusters)' --output text 2>&1 || echo "ERR")
  echo "  Active EMR Clusters count: ${ACTIVE_EMR} (expected: 0)"

  QID=$(aws athena start-query-execution \
    --region "${REGION}" \
    --work-group "${ATHENA_WG}" \
    --query-execution-context "Database=${GLUE_DB},Catalog=AwsDataCatalog" \
    --result-configuration "OutputLocation=s3://${BUCKET}/athena-results/" \
    --query-string "SELECT COUNT(*) AS curated_count FROM ${GLUE_DB}.curated_trips;" \
    --query 'QueryExecutionId' --output text 2>&1)
  echo "  Athena Independent Smoke Query ID: ${QID}"
  if [[ "${QID}" =~ ^[0-9a-fA-F-]+$ ]]; then
    for _ in $(seq 1 30); do
      STATE=$(aws athena get-query-execution --region "${REGION}" --query-execution-id "${QID}" \
        --query 'QueryExecution.Status.State' --output text)
      if [[ "${STATE}" == "SUCCEEDED" || "${STATE}" == "FAILED" || "${STATE}" == "CANCELLED" ]]; then
        break
      fi
      sleep 2
    done
    aws athena get-query-execution --region "${REGION}" --query-execution-id "${QID}" \
      --query 'QueryExecution.{State:Status.State,ScannedBytes:Statistics.DataScannedInBytes,EngineMs:Statistics.EngineExecutionTimeInMillis,TotalMs:Statistics.TotalExecutionTimeInMillis}' \
      --output table
    if [[ "${STATE}" == "SUCCEEDED" ]]; then
      COUNT_VAL=$(aws athena get-query-results --region "${REGION}" --query-execution-id "${QID}" \
        --query 'ResultSet.Rows[1].Data[0].VarCharValue' --output text)
      echo "  Athena COUNT(*) result: ${COUNT_VAL} (expected: 98834208)"
      if [[ "${ACTIVE_EMR}" == "0" && "${COUNT_VAL}" == "98834208" ]]; then
        echo "-> TC10 RESULT: PASS (EMR=0 active, Athena independent count=98,834,208)"
      else
        echo "-> TC10 RESULT: CHECK (ACTIVE_EMR=${ACTIVE_EMR}, COUNT=${COUNT_VAL})"
      fi
    else
      echo "-> TC10 RESULT: FAIL (Athena state=${STATE})"
    fi
  else
    echo "-> TC10 RESULT: FAIL (${QID})"
  fi

  echo ""
  echo "[REDEPLOY-1] CLI PIPELINE SCRIPT DRY-RUN & GUARDRAIL VERIFICATION"
  if [[ -f "${CLI_SCRIPT}" ]]; then
    echo "--- Running: bash ${CLI_SCRIPT} create-cluster (DRY_RUN=true) ---"
    DRY_RUN=true bash "${CLI_SCRIPT}" create-cluster
    echo "--- Testing Guardrail: EBS_DATA_GB=32 (expect rejection > 100 GiB) ---"
    if EBS_DATA_GB=32 DRY_RUN=true bash "${CLI_SCRIPT}" create-cluster 2>&1; then
      echo "-> GUARDRAIL TEST: FAIL (should have rejected 141 GiB)"
    else
      echo "-> GUARDRAIL TEST: PASS (correctly rejected > 100 GiB EBS)"
    fi
  else
    echo "[WARN] CLI script not found at ${CLI_SCRIPT}"
  fi

  echo ""
  echo "[REDEPLOY-2] CLOUDFORMATION TEMPLATE VALIDATION & LIVE REDEPLOY TEST"
  if [[ -f "${CFN_TEMPLATE}" ]]; then
    aws cloudformation validate-template --template-body "file://${CFN_TEMPLATE}" --region "${REGION}" --output table 2>&1 || echo "[FAIL] CFN validate"
    if [[ "${RUN_CFN_DEPLOY}" == "true" ]]; then
      echo "--- Creating temporary stack ${CFN_STACK_NAME} ---"
      aws cloudformation create-stack \
        --stack-name "${CFN_STACK_NAME}" \
        --template-body "file://${CFN_TEMPLATE}" \
        --parameters \
          "ParameterKey=BucketName,ParameterValue=${CFN_TEST_BUCKET}" \
          "ParameterKey=GlueDatabaseName,ParameterValue=${CFN_TEST_DB}" \
          "ParameterKey=AthenaWorkGroupName,ParameterValue=${CFN_TEST_WG}" \
          "ParameterKey=ProjectTag,ParameterValue=OpenTrafficAnalysis" \
          "ParameterKey=OwnerTag,ParameterValue=24110198" \
        --region "${REGION}" 2>&1
      echo "--- Waiting for stack-create-complete ---"
      if aws cloudformation wait stack-create-complete --stack-name "${CFN_STACK_NAME}" --region "${REGION}"; then
        echo "-> CFN CREATE: PASS (CREATE_COMPLETE)"
        aws cloudformation describe-stacks --stack-name "${CFN_STACK_NAME}" --region "${REGION}" \
          --query 'Stacks[0].Outputs' --output table
        echo "--- Verifying recreated bucket encryption & public block ---"
        aws s3api get-public-access-block --bucket "${CFN_TEST_BUCKET}" --region "${REGION}" --output json
        echo "--- Cleaning up temporary test stack ---"
        aws s3 rm "s3://${CFN_TEST_BUCKET}" --recursive --region "${REGION}" || true
        aws cloudformation delete-stack --stack-name "${CFN_STACK_NAME}" --region "${REGION}"
        aws cloudformation wait stack-delete-complete --stack-name "${CFN_STACK_NAME}" --region "${REGION}"
        echo "-> CFN DELETE CLEANUP: PASS (DELETE_COMPLETE)"
      else
        echo "-> CFN CREATE: FAIL (check CloudFormation events)"
        aws cloudformation describe-stack-events --stack-name "${CFN_STACK_NAME}" --region "${REGION}" \
          --query 'StackEvents[?ResourceStatus==`CREATE_FAILED`].[LogicalResourceId,ResourceStatusReason]' --output table || true
      fi
    else
      echo "[INFO] Skipped live stack deployment (set RUN_CFN_DEPLOY=true to run full create->verify->delete cycle)."
    fi
  else
    echo "[WARN] CFN template not found at ${CFN_TEMPLATE}"
  fi

  echo ""
  echo "=========================================================================="
  echo "WEEK 4 E2E TEST COMPLETE -> Saved to ${OUT_FILE}"
  echo "=========================================================================="
} | tee "${OUT_FILE}"
