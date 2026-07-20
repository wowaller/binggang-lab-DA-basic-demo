#!/usr/bin/env bash
# ============================================================================
# 阶段 3 — 为 mock CDC 表新建专用 Datastream 流 rednote-cdc
#   复用现有 MySQL 源 profile (xd-poc-load) 与 GCS 目标 profile
#   (mysql-stream-gcs-bigquery, rootPath=/mysql-gcs/)。
#   落到 gs://bwo-lab/mysql-gcs/rednote-cdc/... —— 仍在 "mysql-gcs/" 前缀下，
#   现有 GCS→Pub/Sub 通知(topic mysql-datastream-to-bq)会自动触发。
#   不改动现有 session_summary 流。
# ============================================================================
set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "${SCRIPT_DIR}/../config.env"

STREAM_ID="rednote-cdc"
SRC_CP="xd-poc-load"                       # MySQL test-ca 源 profile
DST_CP="mysql-stream-gcs-bigquery"         # GCS 目标 profile (root /mysql-gcs/)
DS_PATH="rednote-cdc"                      # 追加路径 → /mysql-gcs/rednote-cdc/

TMP=$(mktemp -d)
cat > "${TMP}/src.json" <<JSON
{
  "includeObjects": {
    "mysqlDatabases": [
      { "database": "${MYSQL_DB}",
        "mysqlTables": [ { "table": "${CDC_TABLE}" } ] }
    ]
  },
  "maxConcurrentCdcTasks": 5,
  "maxConcurrentBackfillTasks": 12
}
JSON
cat > "${TMP}/dst.json" <<JSON
{
  "path": "${DS_PATH}",
  "avroFileFormat": {},
  "fileRotationInterval": "15s",
  "fileRotationMb": 5
}
JSON

if gcloud datastream streams describe "${STREAM_ID}" --location="${DS_LOCATION}" \
     --project="${PROJECT_ID}" >/dev/null 2>&1; then
  echo ">>> 流 ${STREAM_ID} 已存在，跳过创建。"
else
  echo ">>> 创建流 ${STREAM_ID} ..."
  gcloud datastream streams create "${STREAM_ID}" \
    --location="${DS_LOCATION}" --project="${PROJECT_ID}" \
    --display-name="rednote-cdc" \
    --source="${SRC_CP}" --mysql-source-config="${TMP}/src.json" \
    --destination="${DST_CP}" --gcs-destination-config="${TMP}/dst.json" \
    --backfill-all
fi

echo ">>> 启动流 ..."
gcloud datastream streams update "${STREAM_ID}" \
  --location="${DS_LOCATION}" --project="${PROJECT_ID}" \
  --state=RUNNING --update-mask=state || true

gcloud datastream streams describe "${STREAM_ID}" \
  --location="${DS_LOCATION}" --project="${PROJECT_ID}" \
  --format="value(name,state)"
rm -rf "${TMP}"
echo ">>> CDC Avro 将落到 gs://${GCS_CDC_BUCKET}/${GCS_CDC_PREFIX}/${DS_PATH}/"
