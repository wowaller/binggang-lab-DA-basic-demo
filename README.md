# RedNote DA 数据生产 DEMO

演示一套面向 rednote 场景的现代数仓「数据生产 / 数据准备」链路：MySQL 里的业务数据，
无论**批量**还是**流式 (CDC)**，都低代价进入 **Iceberg 湖仓**（用 Spark 做 ODS/DW 加工，
贴合国内基于 Spark 的数仓栈，避免大规模 BQ 迁移），再通过 **GCP Lakehouse（BigLake
metastore Iceberg REST catalog）自动关联到 BigQuery**——原始数据不搬迁，新的分析/计算
直接落在 BigQuery。

## 架构

```
                              ┌──── Dataproc Spark (批量, PySpark JDBC) ────┐
MySQL test-ca ──(JDBC 全量)───┤                                             ├─► Iceberg (BigLake REST catalog)
  db: rednote                 └─────────────────────────────────────────────┘        │ 自动关联
   │                                                                                  ▼
   │(binlog CDC)                                                              BigQuery (BigLake Iceberg 表, 免搬迁)
   ▼                                                                                  ▲
Datastream(rednote-cdc) ─► GCS Avro (gs://bwo-lab/mysql-gcs/rednote-cdc/) ─► GCS 通知 ─► Pub/Sub
                                                                          │            (mysql-datastream-to-bq)
                          ┌───────────────────────────────────────────────┴────────┐
                          ▼ 作业 A (自定义 Beam/Python)              作业 B (Google 模板)▼
                  Dataflow → Iceberg CDC changelog          Dataflow Datastream-to-BigQuery
                  (自动关联 BQ, rednote_ods)                 → BQ 原生表(CDC 合并) rednote_bq_cdc

  新 use case: 在 BigQuery 直接 JOIN 湖仓(Iceberg) DW 表 + 新建 BQ 原生表 —— 新计算落在 BQ
```

**两条 CDC 作业同源双写对比**：作业 A 走湖仓（Iceberg，追加 changelog + BQ 视图取现态），
作业 B 直接写 BQ 原生表（模板自带 upsert/delete 合并）。

## 复用的现有资产

| 资产 | 标识 |
|---|---|
| 源库 | Cloud SQL MySQL `test-ca`（私网 `10.13.160.3`），新增库 `rednote` |
| 凭据 | Secret Manager `DB_USER`(admin) / `DB_PASSWORD` |
| GCS→PubSub 通知 | `bwo-lab/mysql-gcs/` → topic `mysql-datastream-to-bq`（已配） |
| 湖仓存储 | `gs://binggang-lab-lakehouse/rednote`（Iceberg warehouse） |
| 网络 | 子网 `local-lab-us`（us-central1，PGA，internal-ip-only） |

新建：Dataproc 集群 `rednote-lakehouse`、Datastream 流 `rednote-cdc`、两个 Dataflow 作业、
BQ dataset `rednote_ods` / `rednote_dw`（Iceberg 自动生成）/ `rednote_bq_cdc`。

## 运行顺序

```bash
cd rednote_demo

# 阶段 0：IAM + API + 目标 dataset（幂等）
bash 00_setup/01_bootstrap.sh

# 阶段 1：建集群 + 湖仓桥接冒烟验证（核心卖点）
bash 00_setup/02_create_cluster.sh
bash 00_setup/02b_smoke_test.sh

# 阶段 2：MySQL mock 表 + 维表；须在可达 MySQL 私网的主机运行
pip install -r 10_mock_data/requirements.txt
bash 00_setup/03b_apply_schema.sh
PROJECT_ID=binggang-lab python3 10_mock_data/seed_dim.py

# 阶段 3：流式入湖 —— MySQL CDC → Iceberg 湖仓（主链路）
bash 20_cdc/extend_datastream.sh
bash 20_cdc/job_a_iceberg_java/launch.sh iceberg   # Dataflow CDC → rednote_ods.note_interactions_cdc (Iceberg 湖仓)
#   changelog schema = op_type/is_deleted/source_ts；当前态由下游(方案A/B)按主键 dedup。
#   湖仓单桶挂载 BQ(快照钉住)，灌新数后可重挂刷新：
bash 20_cdc/mount_iceberg_in_bq.sh
#
#   [旁路/备选] 同一套 Beam 代码 --sink=bigquery 可直入 BQ 原生(不经湖仓)，非主链路：
#     bash 20_cdc/job_a_iceberg_java/launch.sh bigquery   # → rednote_bq_cdc.note_interactions_beam
#   (job_b_datastream_to_bq.sh = Google 模板零代码备选，已退役)

# 灌数（真 CDC）：可调速；从可达 MySQL 私网的主机运行
PROJECT_ID=binggang-lab python3 10_mock_data/generate_load.py --mb-per-sec 3 --threads 10 --duration 120

# 把 Job A 写到单桶湖仓的 Iceberg 表挂到 BQ（单桶不自动映射，一次性 BigLake 外部表）
bash 20_cdc/mount_iceberg_in_bq.sh

# 阶段 4：批量入湖 —— MySQL 批量 → Lakehouse（两种手段）
#  (a) Spark JDBC → Iceberg 湖仓（dim_note，自动入 BQ）
bash 30_batch/submit_batch.sh
#  (b) 托管：Datastream backfill 全量 → GCS（Data Transfer 不支持 MySQL→GCS，故用 Datastream）
bash 30_batch/datastream_batch_to_gcs.sh           # backfill dim_note → gs://bwo-lab/mysql-gcs/batch-load/
#  批量 Spark 任务也已挂到 Airflow(可见/不调度)：DAG rednote_batch_jdbc_to_iceberg（schedule=None+已暂停）

# 阶段 5：BigQuery 新 use case（DW 聚合 + 目标达成率，计算落在 BQ）
bq query --location=us-central1 --use_legacy_sql=false < 40_bq_usecase/new_analysis.sql

# 阶段 6：从 Iceberg 湖仓加工 → BigQuery（两种引擎都读湖仓，产出同一张 category_engagement）
#
#  BigQuery Studio notebook（推荐演示，含架构图 + 两引擎对照 + 图表）：
#    60_bq_studio_notebook/rednote_lakehouse_demo.ipynb  → 导入 BQ Studio, Run all
#      · 方案A: BigQuery SQL 直接读 Iceberg 湖仓表
#      · 方案B: Dataproc Spark SQL 读同一 Iceberg 湖仓表
#
#  开源编排备选（Airflow+Dataproc Spark，当前已暂停）：
bash 50_airflow/deploy.sh
gcloud composer environments run demo --location=us-central1 dags unpause -- rednote_spark_sql_to_bq
gcloud composer environments run demo --location=us-central1 dags trigger  -- rednote_spark_sql_to_bq
# 验证：
bq query --location=us-central1 --use_legacy_sql=false \
  'SELECT * FROM `binggang-lab.rednote_dw.category_engagement` ORDER BY interactions DESC'

# 清理（停止计费）
bash 90_teardown/teardown.sh                     # 加 --purge-data 连数据一起删
```

## 验证要点

1. **桥接**：`02b_smoke_test.sh` 里 Spark 建的 Iceberg 表，BQ 侧 `rednote_ods.smoke_test` 立即可查。
2. **批量**：`bq query 'SELECT * FROM rednote_dw.note_daily_metrics'` 有数。
3. **CDC**：灌数后 `gs://bwo-lab/mysql-gcs/rednote-cdc/` 出现 Avro；作业 A 使
   `rednote_ods.note_interactions_cdc`（BQ 侧）增长，作业 B 使 `rednote_bq_cdc.note_interactions`
   随 update/delete 合并变化。
4. **吞吐**：`generate_load.py` 实时打印实际 MB/s。

## 注意事项 / 已知约束

- **10 MB/s 上限**：源库 `test-ca` 为 4 vCPU，且本 DEMO 主机与 MySQL 跨区（us-central1↔us-east4）。
  单机生成器逼近上限时受 DB 写入与网络 RTT 限制；要稳定 10 MB/s 需临时上调 test-ca 规格
  或多主机并行灌数。脚本会**打印真实吞吐**，不静默限速。
- **湖仓→BQ 映射机制（重要实测结论）**：
  - **Spark 批量**用 **BQMS 自定义 catalog**（`catalog-impl=BigQueryMetastoreCatalog` + 官方
    `iceberg-bigquery-catalog` add-on jar，见 `config.env` 的 `bqms_props()`）→ 写 Iceberg **自动**
    出现在 BQ（`dim_note` 即为 BQ EXTERNAL 表）。Dataproc 2.3 默认 Iceberg=1.6.1，ICEBERG 组件
    只带 GCS FileIO，故需该 add-on jar。
  - **Dataflow 作业 A**用 **BigLake Iceberg REST catalog**（`type=rest` +
    `rest.auth.type=org.apache.iceberg.gcp.auth.GoogleAuthManager`，该类需 **iceberg-gcp 1.10**；
    `io-impl=GCSFileIO` + `fs.gs.impl` 桥接）。Beam 里加不了 BQMS 自定义 catalog jar，故走 REST。
  - **单桶 vs 多桶（决定是否自动进 BQ）**：
    - **单桶** gcs-bucket catalog：warehouse=`gs://BUCKET`（**整桶、不能子路径**，否则 RPC error）；
      写 Iceberg 正常但**不自动映射 BQ**。本 DEMO 用它 + `mount_iceberg_in_bq.sh` 一次性挂 BQ 外部表。
    - **多桶** CATALOG_TYPE_BIGLAKE：warehouse=`bl://projects/PROJECT/catalogs/CATALOG`（可子路径），
      表**自动**出现在 BQ。需 `gcloud biglake iceberg catalogs create ... --catalog-type biglake`
      （本环境 gcloud 无该命令）。要「Job A 自动进 BQ」就用这种。
- **作业 A 依赖组合（Java Beam，已验证）**：Beam **2.74** + 两个 BOM 统一版本 + iceberg-gcp(-bundle)
  **1.10** + hadoop **3.3.4**（排 `slf4j-reload4j` 避免 SLF4J 死循环）。见 `job_a_iceberg_java/pom.xml`。
  `20_cdc/job_a_iceberg/`（Python 版）仅作参考，实际以 `job_a_iceberg_java/` 为准。
- **DW 聚合放在 BQ**：因 Job A(REST 单桶) 与批量(BQMS) 属不同 catalog，DW 不在 Spark 跨 catalog，
  而在 BQ SQL 完成（`40_bq_usecase/new_analysis.sql`）——正好贴合「原始留湖仓、新计算落 BQ」。
- **成本**：集群与两个常驻 Dataflow 流作业持续计费，DEMO 后务必 `teardown.sh`。

所有变量集中在 `config.env`。
```
