#!/usr/bin/env bash
# ============================================================================
# 【已退役 / 保留参考】此脚本用 Google 模板做 Job B。
#   现改为：Job B 与 Job A 跑同一套自定义 Beam 代码，仅 --sink 不同：
#       bash job_a_iceberg_java/launch.sh bigquery
#   好处：两个 job 的读取/解析 DAG 完全一致，只有 write IO 不同（BigQueryIO vs Iceberg）。
#   下面模板版仅作为「零代码」备选保留。
# ============================================================================
# 阶段 3 — (备选) CDC 作业 B：Google 官方 Datastream-to-BigQuery flex 模板
#   读 GCS Avro + Pub/Sub 通知 → 直接写 BigQuery 原生表（自带 CDC upsert/delete 合并）
#   输出到 dataset ${BQ_CDC_DATASET}
# ============================================================================
set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "${SCRIPT_DIR}/../config.env"

SUB="rednote-cdc-bq-sub"
DLQ="gs://${LAKEHOUSE_BUCKET}/temp/dlq/rednote-bq"
TEMPLATE="gs://dataflow-templates-${REGION}/latest/flex/Cloud_Datastream_to_BigQuery"

echo ">>> 确保订阅 ${SUB} 存在 (topic ${PUBSUB_TOPIC})"
gcloud pubsub subscriptions create "${SUB}" \
  --topic="${PUBSUB_TOPIC}" --project="${PROJECT_ID}" \
  --ack-deadline=60 --message-retention-duration=7d 2>/dev/null || echo "    已存在"

echo ">>> 启动 Dataflow flex 模板作业 job-b-datastream-to-bq ..."
gcloud dataflow flex-template run "job-b-datastream-to-bq-$(date +%s 2>/dev/null || echo run)" \
  --template-file-gcs-location="${TEMPLATE}" \
  --project="${PROJECT_ID}" --region="${REGION}" \
  --subnetwork="https://www.googleapis.com/compute/v1/${SUBNET}" \
  --disable-public-ips \
  --temp-location="${DF_TEMP}/job-b" \
  --service-account-email="${WORKER_SA}" \
  --parameters \
inputFilePattern="gs://${GCS_CDC_BUCKET}/${GCS_CDC_PREFIX}/rednote-cdc/",\
inputFileFormat="avro",\
gcsPubSubSubscription="projects/${PROJECT_ID}/subscriptions/${SUB}",\
outputStagingDatasetTemplate="${BQ_CDC_DATASET}",\
outputDatasetTemplate="${BQ_CDC_DATASET}",\
deadLetterQueueDirectory="${DLQ}",\
applyMerge="false"

# 说明：applyMerge=false → 只做 append（写 changelog staging 表 note_interactions_log），
# 不做 staging→replica 的 MERGE。这样与 Job A(追加 Iceberg changelog) 处理语义对齐，
# Job B 的 DAG 去掉有状态 BigQueryMerger，两者都变简单。
# 当前态(去重/过滤删除)交给下游 BQ 视图/加工完成。

echo ">>> 作业 B 已提交(append-only)。changelog 落在 BigQuery ${BQ_CDC_DATASET}.note_interactions_log。"
