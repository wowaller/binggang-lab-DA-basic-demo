#!/usr/bin/env python3
"""
批量链路 (2/2): 用 Iceberg 上的 CDC changelog 现态 + dim_note 维表，
聚合出 DW 层 rednote_dw.note_daily_metrics（按 note/日 统计互动指标）。

CDC 现态 = 对 note_interactions_cdc 按 interaction_id 取 _source_ts 最新一条，
          过滤 _is_deleted=true。若 CDC 表尚未产生，则退化为空聚合（不报错）。
"""
import argparse
from pyspark.sql import SparkSession


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--catalog", default="blms")
    ap.add_argument("--ns_ods", default="rednote_ods")
    ap.add_argument("--ns_dw", default="rednote_dw")
    args = ap.parse_args()

    spark = SparkSession.builder.appName("rednote-batch-dw-transform").getOrCreate()
    c, ods, dw = args.catalog, args.ns_ods, args.ns_dw

    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {c}.{dw}")

    cdc_tbl = f"{c}.{ods}.note_interactions_cdc"
    tables = [r.tableName for r in spark.sql(f"SHOW TABLES IN {c}.{ods}").collect()]
    if "note_interactions_cdc" not in tables:
        print(f">>> 警告: {cdc_tbl} 尚不存在（CDC 作业未产生数据）。"
              f"将创建空的 DW 表结构以便演示后续增量。")
        spark.sql(f"""
            CREATE TABLE IF NOT EXISTS {c}.{dw}.note_daily_metrics (
              dt STRING, note_id BIGINT, category STRING,
              interactions BIGINT, likes BIGINT, comments BIGINT,
              collects BIGINT, shares BIGINT, uniq_users BIGINT
            ) USING iceberg
        """)
        spark.stop(); return

    # CDC 现态
    spark.sql(f"""
        CREATE OR REPLACE TEMP VIEW cur AS
        SELECT * FROM (
          SELECT *, ROW_NUMBER() OVER (
                     PARTITION BY interaction_id
                     ORDER BY source_ts DESC) rn
          FROM {cdc_tbl}
        ) WHERE rn = 1 AND is_deleted = false
    """)

    # join 维表 + 聚合
    df = spark.sql(f"""
        SELECT
          SUBSTR(f.created_at, 1, 10)                          AS dt,
          f.note_id                                            AS note_id,
          COALESCE(d.category, 'unknown')                      AS category,
          COUNT(*)                                             AS interactions,
          SUM(CASE WHEN f.action_type='like'    THEN 1 ELSE 0 END) AS likes,
          SUM(CASE WHEN f.action_type='comment' THEN 1 ELSE 0 END) AS comments,
          SUM(CASE WHEN f.action_type='collect' THEN 1 ELSE 0 END) AS collects,
          SUM(CASE WHEN f.action_type='share'   THEN 1 ELSE 0 END) AS shares,
          COUNT(DISTINCT f.user_id)                            AS uniq_users
        FROM cur f
        LEFT JOIN {c}.{ods}.dim_note d ON f.note_id = d.note_id
        GROUP BY 1, 2, 3
    """)

    fqn = f"{c}.{dw}.note_daily_metrics"
    df.writeTo(fqn).using("iceberg").createOrReplace()
    print(f">>> DW 表 {fqn} 已生成 {df.count()} 行（BigQuery 中自动出现 {dw}.note_daily_metrics）")
    spark.stop()


if __name__ == "__main__":
    main()
