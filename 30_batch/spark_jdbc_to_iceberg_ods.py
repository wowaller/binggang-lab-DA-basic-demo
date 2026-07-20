#!/usr/bin/env python3
"""
批量链路：Spark JDBC 全量读取 MySQL rednote.dim_note → 写 Iceberg 湖仓 ODS。
（MySQL 批量 → Lakehouse 的一种手段；另一种托管手段见 30_batch/datastream_batch_to_gcs.sh。）

凭据：优先用 --db_user/--db_password；未提供则从 Secret Manager 取（作业以集群 SA 运行，
      需 secretmanager.secretAccessor）。这样 Airflow DAG 提交时无需传密码。
"""
import argparse
import subprocess
from pyspark.sql import SparkSession


def get_secret(name, project="binggang-lab"):
    return subprocess.check_output(
        ["gcloud", "secrets", "versions", "access", "latest",
         "--secret", name, "--project", project]).decode().strip()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--jdbc_url", default="jdbc:mysql://10.13.160.3:3306/rednote")
    ap.add_argument("--db_user", default=None)
    ap.add_argument("--db_password", default=None)
    ap.add_argument("--db_user_secret", default="DB_USER")
    ap.add_argument("--db_password_secret", default="DB_PASSWORD")
    ap.add_argument("--project", default="binggang-lab")
    ap.add_argument("--source_table", default="dim_note")
    ap.add_argument("--catalog", default="bqms")
    ap.add_argument("--namespace", default="rednote_ods")
    ap.add_argument("--target_table", default="dim_note")
    args = ap.parse_args()

    db_user = args.db_user or get_secret(args.db_user_secret, args.project)
    db_password = args.db_password or get_secret(args.db_password_secret, args.project)

    spark = SparkSession.builder.appName("rednote-batch-jdbc-to-iceberg-ods").getOrCreate()

    df = (spark.read.format("jdbc")
          .option("url", args.jdbc_url)
          .option("dbtable", args.source_table)
          .option("user", db_user)
          .option("password", db_password)
          .option("driver", "com.mysql.cj.jdbc.Driver")
          .option("numPartitions", "8")
          .option("partitionColumn", "note_id")
          .option("lowerBound", "1")
          .option("upperBound", "5000")
          .load())

    print(f">>> 从 MySQL 读到 {df.count()} 行 {args.source_table}")

    fqn = f"{args.catalog}.{args.namespace}.{args.target_table}"
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {args.catalog}.{args.namespace}")
    (df.writeTo(fqn).using("iceberg").createOrReplace())
    print(f">>> 已写入 Iceberg 表 {fqn}（BigQuery 中自动出现 {args.namespace}.{args.target_table}）")

    spark.stop()


if __name__ == "__main__":
    main()
