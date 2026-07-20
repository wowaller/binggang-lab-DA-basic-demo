#!/usr/bin/env bash
# ============================================================================
# 部署 Airflow DAG + PySpark 到 Cloud Composer(demo) 与 GCS
# ============================================================================
set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "${SCRIPT_DIR}/../config.env"

COMPOSER_ENV="demo"
COMPOSER_LOCATION="us-central1"
ARTIFACT_URI="gs://${LAKEHOUSE_BUCKET}/rednote/artifacts/spark_sql_process_to_bq.py"

echo ">>> [1/2] 上传 PySpark 到 ${ARTIFACT_URI}"
gsutil cp "${SCRIPT_DIR}/spark_sql_process_to_bq.py" "${ARTIFACT_URI}"

echo ">>> [2/2] 上传 DAG 到 Composer(${COMPOSER_ENV}) dags 桶"
gcloud composer environments storage dags import \
  --environment="${COMPOSER_ENV}" --location="${COMPOSER_LOCATION}" \
  --project="${PROJECT_ID}" \
  --source="${SCRIPT_DIR}/rednote_spark_sql_to_bq_dag.py"

echo ">>> 完成。DAG 需 1-2 分钟被 Airflow 解析。"
echo "    手动触发：gcloud composer environments run ${COMPOSER_ENV} --location=${COMPOSER_LOCATION} dags trigger -- rednote_spark_sql_to_bq"
