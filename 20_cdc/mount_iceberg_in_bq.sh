#!/usr/bin/env bash
# ============================================================================
# 把 Job A 写到单桶湖仓的 Iceberg 表挂到 BigQuery（BigLake 外部表，指向最新 metadata）
#
# 背景（实测结论）：
#  - 单桶(gcs-bucket)Lakehouse REST catalog 写 Iceberg 正常，但【不会自动映射到 BQ】。
#  - 要「自动关联 BQ」需多桶(CATALOG_TYPE_BIGLAKE, warehouse=bl://...)catalog。
#  - 本脚本用一次性 BigLake 外部表把单桶 Iceberg 表在 BQ 挂出来（快照钉住、非自动跟随）。
#    若要自动跟随新快照，请改用多桶 bl:// catalog。
# ============================================================================
set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "${SCRIPT_DIR}/../config.env"

CONN="rednote_conn"
TBL_PATH="gs://${LAKEHOUSE_BUCKET}/${NS_ODS}/note_interactions_cdc"

echo ">>> 确保 us-central1 CLOUD_RESOURCE 连接 ${CONN} 存在"
bq mk --connection --location=us-central1 --project_id="${PROJECT_ID}" \
  --connection_type=CLOUD_RESOURCE "${CONN}" 2>/dev/null || echo "    已存在"
CONN_SA=$(bq show --connection --location=us-central1 --project_id="${PROJECT_ID}" \
  --format=prettyjson "${CONN}" | python3 -c "import sys,json;print(json.load(sys.stdin)['cloudResource']['serviceAccountId'])")
echo "    连接 SA: ${CONN_SA}"

echo ">>> 授权连接 SA 读湖仓桶"
gcloud storage buckets add-iam-policy-binding "gs://${LAKEHOUSE_BUCKET}" \
  --member="serviceAccount:${CONN_SA}" --role="roles/storage.objectViewer" >/dev/null 2>&1 || true
sleep 20

LATEST=$(gcloud storage ls "${TBL_PATH}/metadata/*.metadata.json" 2>/dev/null | sort | tail -1)
echo ">>> 最新 metadata: ${LATEST}"

bq query --project_id="${PROJECT_ID}" --location=us-central1 --use_legacy_sql=false "
CREATE OR REPLACE EXTERNAL TABLE \`${PROJECT_ID}.${NS_ODS}.note_interactions_cdc\`
WITH CONNECTION \`us-central1.${CONN}\`
OPTIONS (format='ICEBERG', uris=['${LATEST}'])"

echo ">>> 完成。验证："
bq query --project_id="${PROJECT_ID}" --location=us-central1 --use_legacy_sql=false \
  "SELECT COUNT(*) rows, COUNTIF(op_type='DELETE') deletes FROM \`${PROJECT_ID}.${NS_ODS}.note_interactions_cdc\`"
echo ">>> 注：如 Job A 又写了新快照，重跑本脚本刷新指针。"
