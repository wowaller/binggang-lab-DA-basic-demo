#!/usr/bin/env bash
# ============================================================================
# 批量导入(托管) —— Datastream backfill：MySQL 全量快照 → GCS
#   用 Datastream 的 backfill（全量历史加载）作为「MySQL→GCS 批量导入」手段。
#   （Data Transfer Service 不支持 MySQL→GCS，故用 Datastream。）
#   复用现有 MySQL 源 profile(xd-poc-load) 与 GCS 目标 profile(mysql-stream-gcs-bigquery)。
#   落到 gs://bwo-lab/mysql-gcs/batch-load/...，backfill 完成后可 pause。
# ============================================================================
set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "${SCRIPT_DIR}/../config.env"

STREAM_ID="rednote-batch-load"
SRC_CP="xd-poc-load"
DST_CP="mysql-stream-gcs-bigquery"
DS_PATH="batch-load"
TABLE="${DIM_TABLE}"          # 批量导入维表 dim_note（也可换成其它表）

TMP=$(mktemp -d)
cat > "${TMP}/src.json" <<JSON
{ "includeObjects": { "mysqlDatabases": [
    { "database": "${MYSQL_DB}", "mysqlTables": [ { "table": "${TABLE}" } ] } ] },
  "maxConcurrentBackfillTasks": 12 }
JSON
cat > "${TMP}/dst.json" <<JSON
{ "path": "${DS_PATH}", "avroFileFormat": {}, "fileRotationInterval": "15s", "fileRotationMb": 50 }
JSON

if gcloud datastream streams describe "${STREAM_ID}" --location="${DS_LOCATION}" --project="${PROJECT_ID}" >/dev/null 2>&1; then
  echo ">>> 流 ${STREAM_ID} 已存在，跳过创建。"
else
  echo ">>> 创建批量流 ${STREAM_ID}（backfill-all 全量→GCS）..."
  gcloud datastream streams create "${STREAM_ID}" \
    --location="${DS_LOCATION}" --project="${PROJECT_ID}" --display-name="rednote-batch-load" \
    --source="${SRC_CP}" --mysql-source-config="${TMP}/src.json" \
    --destination="${DST_CP}" --gcs-destination-config="${TMP}/dst.json" \
    --backfill-all
fi
rm -rf "${TMP}"

# 等创建完成再启动
for i in $(seq 1 30); do
  ST=$(gcloud datastream streams describe "${STREAM_ID}" --location="${DS_LOCATION}" --project="${PROJECT_ID}" --format="value(state)" 2>/dev/null || true)
  [ "$ST" = "NOT_STARTED" ] && break
  [ "$ST" = "RUNNING" ] && break
  sleep 8
done
echo ">>> 启动流（跑 backfill 全量）..."
gcloud datastream streams update "${STREAM_ID}" --location="${DS_LOCATION}" --project="${PROJECT_ID}" \
  --state=RUNNING --update-mask=state 2>&1 | tail -2 || true

echo ">>> backfill 数据将落到 gs://${GCS_CDC_BUCKET}/${GCS_CDC_PREFIX}/${DS_PATH}/"
echo ">>> 全量完成后可暂停以省成本：gcloud datastream streams update ${STREAM_ID} --location=${DS_LOCATION} --state=PAUSED --update-mask=state"
