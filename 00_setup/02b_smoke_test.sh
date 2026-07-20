#!/usr/bin/env bash
# ============================================================================
# 阶段 1 冒烟验证 — 证明「Lakehouse 桥接」核心卖点：
#   spark-sql 经 BigQueryMetastoreCatalog 建 Iceberg 表
#   → BigQuery 自动出现同名 dataset/表并可查
# ============================================================================
set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "${SCRIPT_DIR}/../config.env"

SQL=$(cat <<SQL
CREATE NAMESPACE IF NOT EXISTS ${ICEBERG_CATALOG}.${NS_ODS};
CREATE TABLE IF NOT EXISTS ${ICEBERG_CATALOG}.${NS_ODS}.smoke_test (id INT, msg STRING) USING ICEBERG;
INSERT INTO ${ICEBERG_CATALOG}.${NS_ODS}.smoke_test VALUES (1,'hello-lakehouse'),(2,'iceberg->bq');
SELECT * FROM ${ICEBERG_CATALOG}.${NS_ODS}.smoke_test;
SQL
)

echo ">>> [1/2] 在 Dataproc 上执行 spark-sql 建 Iceberg 表 ..."
gcloud dataproc jobs submit spark-sql \
  --project="${PROJECT_ID}" --region="${REGION}" --cluster="${CLUSTER}" \
  --jars="${BQMS_JAR}" \
  --properties="$(bqms_props)" \
  --execute="${SQL}"

echo ">>> [2/2] 从 BigQuery 侧查询同一张表（应自动出现在 dataset ${NS_ODS}, 区域 ${GCP_LOCATION}）"
bq query --project_id="${PROJECT_ID}" --location="${GCP_LOCATION}" --use_legacy_sql=false \
  "SELECT * FROM \`${PROJECT_ID}.${NS_ODS}.smoke_test\` ORDER BY id"

echo ">>> 桥接验证通过：Iceberg 写入自动关联到 BigQuery。"
