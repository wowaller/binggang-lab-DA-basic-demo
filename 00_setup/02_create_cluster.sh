#!/usr/bin/env bash
# ============================================================================
# 阶段 1 — 创建专用 Dataproc 集群 rednote-lakehouse
#   - image 2.3 (含 ICEBERG 组件)
#   - 子网 local-lab-us (已开 PGA, internal-ip-only) → 可达 MySQL 私网 + Google APIs
#   - 小规格演示用；用完请 90_teardown/teardown.sh 删除
# ============================================================================
set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "${SCRIPT_DIR}/../config.env"

echo ">>> 创建集群 ${CLUSTER} (region=${REGION}) ..."
gcloud dataproc clusters create "${CLUSTER}" \
  --project="${PROJECT_ID}" \
  --region="${REGION}" \
  --zone="${ZONE}" \
  --subnet="${SUBNET}" \
  --no-address \
  --image-version="${DP_IMAGE}" \
  --optional-components=ICEBERG,JUPYTER \
  --enable-component-gateway \
  --master-machine-type=n2-standard-4 \
  --master-boot-disk-size=100 \
  --num-workers=2 \
  --worker-machine-type=n2-standard-4 \
  --worker-boot-disk-size=200 \
  --service-account="${WORKER_SA}" \
  --scopes=cloud-platform \
  --properties="\
dataproc:dataproc.logging.stackdriver.enable=true,\
spark:spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions"

# 说明：Iceberg BQMS catalog 的具体配置（catalog-impl / gcp_project / gcp_location /
# warehouse）与 add-on jar 在每个作业提交时通过 --jars + --properties 传入
# （见 config.env 的 bqms_props()），保持集群通用。

echo ">>> 集群就绪。运行冒烟验证：bash 00_setup/02b_smoke_test.sh"
