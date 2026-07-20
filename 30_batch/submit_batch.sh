#!/usr/bin/env bash
# ============================================================================
# 阶段 4 — 提交批量 Spark 作业到 Dataproc 集群
#   1) JDBC 读 dim_note → Iceberg ODS
#   2) CDC 现态 + 维表 → Iceberg DW
#   自动把 MySQL JDBC 驱动 jar 暂存到 GCS 供集群使用（集群无公网）。
# ============================================================================
set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "${SCRIPT_DIR}/../config.env"

DB_USER="$(get_secret "${DB_USER_SECRET}")"
DB_PASS="$(get_secret "${DB_PASSWORD_SECRET}")"
JDBC_URL="jdbc:mysql://${MYSQL_HOST}:${MYSQL_PORT}/${MYSQL_DB}"

# ---- 暂存 MySQL JDBC 驱动到 GCS（集群 internal-ip-only 无法直连 Maven）----
DRIVER_VER="8.4.0"
DRIVER_JAR="mysql-connector-j-${DRIVER_VER}.jar"
GCS_DRIVER="gs://${LAKEHOUSE_BUCKET}/jars/${DRIVER_JAR}"
if ! gsutil -q stat "${GCS_DRIVER}" 2>/dev/null; then
  echo ">>> 下载并暂存 MySQL JDBC 驱动到 ${GCS_DRIVER}"
  TMP=$(mktemp -d)
  curl -fsSL -o "${TMP}/${DRIVER_JAR}" \
    "https://repo1.maven.org/maven2/com/mysql/mysql-connector-j/${DRIVER_VER}/${DRIVER_JAR}"
  gsutil -q cp "${TMP}/${DRIVER_JAR}" "${GCS_DRIVER}"
  rm -rf "${TMP}"
fi

echo ">>> [1/2] JDBC dim_note → Iceberg ${NS_ODS}.dim_note"
gcloud dataproc jobs submit pyspark "${SCRIPT_DIR}/spark_jdbc_to_iceberg_ods.py" \
  --project="${PROJECT_ID}" --region="${REGION}" --cluster="${CLUSTER}" \
  --jars="${GCS_DRIVER},${BQMS_JAR}" \
  --properties="$(bqms_props)" \
  -- \
  --jdbc_url="${JDBC_URL}" --db_user="${DB_USER}" --db_password="${DB_PASS}" \
  --source_table="${DIM_TABLE}" --catalog="${ICEBERG_CATALOG}" \
  --namespace="${NS_ODS}" --target_table="${DIM_TABLE}"

echo ">>> [2/2] CDC 现态 + 维表 → Iceberg DW ${NS_DW}.note_daily_metrics"
gcloud dataproc jobs submit pyspark "${SCRIPT_DIR}/spark_dw_transform.py" \
  --project="${PROJECT_ID}" --region="${REGION}" --cluster="${CLUSTER}" \
  --jars="${BQMS_JAR}" \
  --properties="$(bqms_props)" \
  -- \
  --catalog="${ICEBERG_CATALOG}" --ns_ods="${NS_ODS}" --ns_dw="${NS_DW}"

echo ">>> 批量完成。BigQuery: SELECT * FROM ${NS_DW}.note_daily_metrics"
