#!/usr/bin/env python3
"""
Airflow 调度的 Spark SQL 数据处理作业（运行在 Dataproc rednote-lakehouse 集群）。

演示能力：Spark SQL 同时读【Iceberg 湖仓表】和【BigQuery 原生表】，做 join/聚合处理，
          再把结果写回【BigQuery 原生表】。

数据源（都在 Iceberg 湖仓；数据流 MySQL 批量/流式 → Lakehouse → 本作业 → BQ）：
  - bqms.rednote_ods.dim_note                     (Iceberg 湖仓维表, BQMS catalog, 批量 Spark JDBC 同步)
  - binggang-lab.rednote_ods.note_interactions_cdc(Iceberg 湖仓 CDC changelog, 流式 Dataflow 同步;
                                                   BigLake 表, 经 spark-bigquery 连接器读)
输出：
  - binggang-lab.rednote_dw.category_engagement   (BQ 原生表, Spark 用 Storage Write API 直写)

注：湖仓 changelog schema = op_type/is_deleted/source_ts。本作业按主键取最新、过滤删除，
    在 Spark 侧算「当前态」再聚合。方案A(BQ SQL) 读同一湖仓表，两者等价。
"""
import argparse
from pyspark.sql import SparkSession


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--project", default="binggang-lab")
    ap.add_argument("--catalog", default="bqms")
    ap.add_argument("--ns_ods", default="rednote_ods")
    ap.add_argument("--cdc_table", default="binggang-lab.rednote_ods.note_interactions_cdc")
    ap.add_argument("--out_table", default="binggang-lab.rednote_dw.category_engagement")
    args = ap.parse_args()

    spark = (SparkSession.builder
             .appName("rednote-airflow-spark-sql-to-bq")
             .config("viewsEnabled", "true")
             .getOrCreate())

    # 1) 读 Iceberg 湖仓维表（BQMS catalog 由集群/作业属性提供）
    dim = spark.table(f"{args.catalog}.{args.ns_ods}.dim_note")
    dim.createOrReplaceTempView("dim_note")

    # 2) 读 Iceberg 湖仓 CDC changelog（BigLake 表，经 spark-bigquery 连接器 Storage Read API）
    fact = (spark.read.format("bigquery")
            .option("table", args.cdc_table)
            .load())
    fact.createOrReplaceTempView("cdc")

    # 3) Spark SQL 处理：CDC changelog 按主键取最新→过滤删除→join 维表→按类目聚合
    result = spark.sql("""
        WITH cur AS (
          SELECT * FROM (
            SELECT *, ROW_NUMBER() OVER (
                       PARTITION BY interaction_id
                       ORDER BY source_ts DESC) AS rn
            FROM cdc
          ) WHERE rn = 1 AND COALESCE(is_deleted, false) = false
        )
        SELECT
          d.category                                       AS category,
          COUNT(*)                                         AS interactions,
          COUNT(DISTINCT c.user_id)                        AS uniq_users,
          COUNT(DISTINCT c.note_id)                        AS active_notes,
          SUM(CASE WHEN c.action_type='like'    THEN 1 ELSE 0 END) AS likes,
          SUM(CASE WHEN c.action_type='comment' THEN 1 ELSE 0 END) AS comments,
          SUM(CASE WHEN c.action_type='collect' THEN 1 ELSE 0 END) AS collects,
          ROUND(COUNT(*) / NULLIF(COUNT(DISTINCT c.note_id),0), 2)  AS interactions_per_note,
          CURRENT_TIMESTAMP()                              AS processed_at
        FROM cur c
        JOIN dim_note d ON c.note_id = d.note_id
        GROUP BY d.category
    """)

    n = result.count()
    print(f">>> Spark SQL 处理完成，共 {n} 个类目")
    result.show(truncate=False)

    # 4) 写回 BQ 原生表（直写，无需临时 GCS 桶）
    (result.write.format("bigquery")
     .option("table", args.out_table)
     .option("writeMethod", "direct")
     .mode("overwrite")
     .save())
    print(f">>> 已写入 BigQuery: {args.out_table}")

    spark.stop()


if __name__ == "__main__":
    main()
