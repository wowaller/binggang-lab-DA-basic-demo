#!/usr/bin/env bash
# ============================================================================
# 阶段 3 — CDC 作业 A：自定义 Beam Python 流作业 → Iceberg (BigLake REST catalog)
#   建议在有 python venv 的机器提交（需 apache-beam[gcp]）。
# ============================================================================
set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "${SCRIPT_DIR}/../../config.env"

SUB="${PUBSUB_SUB_ICEBERG}"

echo ">>> 确保订阅 ${SUB} 存在 (topic ${PUBSUB_TOPIC})"
gcloud pubsub subscriptions create "${SUB}" \
  --topic="${PUBSUB_TOPIC}" --project="${PROJECT_ID}" \
  --ack-deadline=120 --message-retention-duration=7d 2>/dev/null || echo "    已存在"

echo ">>> 提交 Dataflow 流作业 job-a-cdc-to-iceberg ..."
python3 "${SCRIPT_DIR}/pipeline.py" \
  --runner=DataflowRunner \
  --project="${PROJECT_ID}" \
  --region="${REGION}" \
  --subnetwork="https://www.googleapis.com/compute/v1/${SUBNET}" \
  --no_use_public_ips \
  --service_account_email="${WORKER_SA}" \
  --temp_location="${DF_TEMP}/job-a" \
  --staging_location="${DF_TEMP}/job-a/staging" \
  --requirements_file="${SCRIPT_DIR}/requirements.txt" \
  --job_name="job-a-cdc-to-iceberg" \
  --subscription="projects/${PROJECT_ID}/subscriptions/${SUB}" \
  --iceberg_table="${NS_ODS}.note_interactions_cdc" \
  --catalog_name="${ICEBERG_CATALOG}" \
  --warehouse="${WAREHOUSE}" \
  --rest_uri="${BLMS_REST_URI}" \
  --gcp_project="${PROJECT_ID}" \
  --triggering_seconds=60

echo ">>> 作业 A 已提交。稍后 BigQuery ${NS_ODS}.note_interactions_cdc 会随 CDC 增长。"
