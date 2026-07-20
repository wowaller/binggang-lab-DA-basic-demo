#!/usr/bin/env bash
# ============================================================================
# CDC 作业（Java Beam / Dataflow）—— 同一套代码，--sink 切换落地 IO
#   用法:  bash launch.sh iceberg     # Job A → Iceberg 湖仓 (Managed.write ICEBERG)
#          bash launch.sh bigquery    # Job B → BigQuery 原生 (BigQueryIO.write)
#   两者的 ReadPubSub→ParseNotify→Reshuffle→ReadAvro 完全相同，仅 write 分支不同。
#   需 JDK 11/17 + Maven。
# ============================================================================
set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "${SCRIPT_DIR}/../../config.env"

SINK="${1:-iceberg}"

echo ">>> [1/2] Maven 打 fat jar"
( cd "${SCRIPT_DIR}" && mvn -q -DskipTests clean package )
JAR="${SCRIPT_DIR}/target/cdc-to-iceberg-bundled-1.0.jar"

COMMON=(
  --runner=DataflowRunner --streaming --experiments=enable_streaming_engine
  --project="${PROJECT_ID}" --region="${REGION}"
  --subnetwork="https://www.googleapis.com/compute/v1/${SUBNET}"
  --usePublicIps=false --serviceAccount="${WORKER_SA}"
)

if [[ "${SINK}" == "bigquery" ]]; then
  echo ">>> [2/2] 提交 Job B (sink=bigquery) → rednote_bq_cdc.note_interactions_beam"
  gcloud pubsub subscriptions create rednote-cdc-bq-sub --topic="${PUBSUB_TOPIC}" \
    --project="${PROJECT_ID}" --ack-deadline=120 --message-retention-duration=7d 2>/dev/null || true
  java -cp "${JAR}" com.rednote.demo.CdcToIceberg "${COMMON[@]}" \
    --gcpTempLocation="${DF_TEMP}/job-b-beam" --stagingLocation="${DF_TEMP}/job-b-beam/staging" \
    --jobName="job-b-cdc-to-bigquery" --sink=bigquery \
    --subscription="projects/${PROJECT_ID}/subscriptions/rednote-cdc-bq-sub" \
    --bqTable="binggang-lab.${BQ_CDC_DATASET}.note_interactions_beam"
else
  echo ">>> [2/2] 提交 Job A (sink=iceberg) → ${NS_ODS}.note_interactions_cdc"
  gcloud pubsub subscriptions create "${PUBSUB_SUB_ICEBERG}" --topic="${PUBSUB_TOPIC}" \
    --project="${PROJECT_ID}" --ack-deadline=120 --message-retention-duration=7d 2>/dev/null || true
  java -cp "${JAR}" com.rednote.demo.CdcToIceberg "${COMMON[@]}" \
    --gcpTempLocation="${DF_TEMP}/job-a" --stagingLocation="${DF_TEMP}/job-a/staging" \
    --jobName="job-a-cdc-to-iceberg" --sink=iceberg \
    --subscription="projects/${PROJECT_ID}/subscriptions/${PUBSUB_SUB_ICEBERG}" \
    --icebergTable="${NS_ODS}.note_interactions_cdc" --catalogName="${ICEBERG_CATALOG}" \
    --warehouse="${REST_WAREHOUSE}" --gcpProject="${PROJECT_ID}" --gcpLocation="${GCP_LOCATION}" \
    --triggeringSeconds=60
fi
echo ">>> 已提交。"
