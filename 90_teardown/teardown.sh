#!/usr/bin/env bash
# ============================================================================
# DEMO 清理 —— 停止计费资源。可选清理数据。
# 用法: bash 90_teardown/teardown.sh [--purge-data]
# ============================================================================
set -uo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "${SCRIPT_DIR}/../config.env"
PURGE="${1:-}"

echo ">>> 停止 Dataflow 流作业 (job-a / job-b)"
for JID in $(gcloud dataflow jobs list --region="${REGION}" --project="${PROJECT_ID}" \
              --status=active --format="value(id,name)" | grep -E "job-a-cdc-to-iceberg|job-b-datastream-to-bq" | awk '{print $1}'); do
  gcloud dataflow jobs cancel "${JID}" --region="${REGION}" --project="${PROJECT_ID}" || true
done

echo ">>> 暂停并（可选）删除 rednote-cdc Datastream 流"
gcloud datastream streams update rednote-cdc --location="${DS_LOCATION}" --project="${PROJECT_ID}" \
  --state=PAUSED --update-mask=state 2>/dev/null || true
if [[ "${PURGE}" == "--purge-data" ]]; then
  gcloud datastream streams delete rednote-cdc --location="${DS_LOCATION}" --project="${PROJECT_ID}" --quiet 2>/dev/null || true
fi

echo ">>> 删除 Dataproc 集群 ${CLUSTER}"
gcloud dataproc clusters delete "${CLUSTER}" --region="${REGION}" --project="${PROJECT_ID}" --quiet 2>/dev/null || true

echo ">>> 删除 Pub/Sub 订阅"
gcloud pubsub subscriptions delete "${PUBSUB_SUB_ICEBERG}" --project="${PROJECT_ID}" --quiet 2>/dev/null || true
gcloud pubsub subscriptions delete "rednote-cdc-bq-sub" --project="${PROJECT_ID}" --quiet 2>/dev/null || true

echo ">>> 从 Composer(demo) 删除 DAG + BQ 连接"
gcloud composer environments storage dags delete rednote_spark_sql_to_bq_dag.py \
  --environment=demo --location=us-central1 --project="${PROJECT_ID}" --quiet 2>/dev/null || true
bq rm --connection --location=us-central1 --project_id="${PROJECT_ID}" --force rednote_conn 2>/dev/null || true

if [[ "${PURGE}" == "--purge-data" ]]; then
  echo ">>> 清理数据: BQ dataset + Iceberg warehouse + MySQL 库"
  bq rm -r -f -d "${PROJECT_ID}:${BQ_CDC_DATASET}" 2>/dev/null || true
  bq rm -r -f -d "${PROJECT_ID}:${NS_ODS}" 2>/dev/null || true
  bq rm -r -f -d "${PROJECT_ID}:${NS_DW}" 2>/dev/null || true
  gsutil -q -m rm -r "${WAREHOUSE}" 2>/dev/null || true
  gsutil -q -m rm -r "gs://${LAKEHOUSE_BUCKET}/${NS_ODS}" 2>/dev/null || true
  gsutil -q -m rm -r "gs://${GCS_CDC_BUCKET}/${GCS_CDC_PREFIX}/rednote-cdc" 2>/dev/null || true
  gcloud storage buckets delete "gs://binggang-lab-rednote-lakehouse" --quiet 2>/dev/null || true
  echo "    (MySQL rednote 库请手动 DROP DATABASE rednote; 以防误删)"
fi

echo ">>> teardown 完成。"
