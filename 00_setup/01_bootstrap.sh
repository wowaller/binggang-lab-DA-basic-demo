#!/usr/bin/env bash
# ============================================================================
# 阶段 0 — 引导：确认 API、授予 IAM、准备 warehouse 路径
# 幂等，可重复执行。
# ============================================================================
set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "${SCRIPT_DIR}/../config.env"

echo ">>> [1/4] 确认相关 API 已启用"
gcloud services enable \
  dataproc.googleapis.com dataflow.googleapis.com datastream.googleapis.com \
  pubsub.googleapis.com bigquery.googleapis.com bigquerystorage.googleapis.com \
  biglake.googleapis.com storage.googleapis.com secretmanager.googleapis.com \
  --project="${PROJECT_ID}"

echo ">>> [2/4] 给 worker SA (${WORKER_SA}) 授予湖仓/BQ/GCS 权限"
for ROLE in \
  roles/bigquery.dataEditor \
  roles/bigquery.jobUser \
  roles/biglake.admin \
  roles/storage.objectAdmin \
  roles/dataflow.worker \
  roles/pubsub.editor \
  roles/secretmanager.secretAccessor ; do
  gcloud projects add-iam-policy-binding "${PROJECT_ID}" \
    --member="serviceAccount:${WORKER_SA}" \
    --role="${ROLE}" \
    --condition=None --quiet >/dev/null
  echo "    granted ${ROLE}"
done

echo ">>> [3/4] 准备 warehouse / temp 路径"
gcloud storage folders create "${WAREHOUSE}/" 2>/dev/null || \
  gsutil -q cp /dev/null "${WAREHOUSE}/.keep" 2>/dev/null || true
gsutil -q cp /dev/null "${DF_TEMP}/.keep" 2>/dev/null || true
echo "    warehouse = ${WAREHOUSE}"

echo ">>> [4/4] 创建 BQ 原生 CDC dataset: ${BQ_CDC_DATASET} (region=${REGION})"
bq --location="${REGION}" mk --dataset --force "${PROJECT_ID}:${BQ_CDC_DATASET}" 2>/dev/null || \
  echo "    dataset 已存在，跳过"

cat <<EOF

引导完成。
说明：
- Iceberg 命名空间 (${NS_ODS} / ${NS_DW}) 会在 Spark/Beam 首次 CREATE NAMESPACE 时
  由 BigLake metastore 自动创建为同名 BigQuery dataset，无需在此预建。
- 下一步：bash 00_setup/02_create_cluster.sh
EOF
