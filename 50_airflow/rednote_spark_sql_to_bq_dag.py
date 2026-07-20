"""
Airflow DAG（Cloud Composer 3 / Airflow 2.11）：
  定时调度 Dataproc 上的 Spark SQL 作业 —— 读 Iceberg 湖仓 + BQ 原生 CDC 表，
  Spark SQL 处理后写入 BigQuery 原生表 rednote_dw.category_engagement。

部署：把本文件上传到 Composer 的 dags 桶；PySpark 脚本上传到 PYSPARK_URI。
      （见 50_airflow/deploy.sh）
"""
from datetime import datetime, timedelta

from airflow import models
from airflow.providers.google.cloud.operators.dataproc import DataprocSubmitJobOperator

PROJECT_ID = "binggang-lab"
REGION = "us-central1"
CLUSTER = "rednote-lakehouse"
PYSPARK_URI = "gs://binggang-lab-lakehouse/rednote/artifacts/spark_sql_process_to_bq.py"
BQMS_JAR = "gs://spark-lib/bigquery/iceberg-bigquery-catalog-1.6.1-1.0.3.jar"
WAREHOUSE = "gs://binggang-lab-lakehouse/rednote"
OUT_TABLE = "binggang-lab.rednote_dw.category_engagement"

# BQMS Iceberg catalog 配置（让 Spark 能读 bqms.rednote_ods.dim_note）
CATALOG_PROPS = {
    "spark.sql.catalog.bqms": "org.apache.iceberg.spark.SparkCatalog",
    "spark.sql.catalog.bqms.catalog-impl": "org.apache.iceberg.gcp.bigquery.BigQueryMetastoreCatalog",
    "spark.sql.catalog.bqms.gcp_project": PROJECT_ID,
    "spark.sql.catalog.bqms.gcp_location": REGION,
    "spark.sql.catalog.bqms.warehouse": WAREHOUSE,
    "spark.sql.extensions": "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
}

PYSPARK_JOB = {
    "reference": {"project_id": PROJECT_ID},
    "placement": {"cluster_name": CLUSTER},
    "pyspark_job": {
        "main_python_file_uri": PYSPARK_URI,
        "jar_file_uris": [BQMS_JAR],
        "properties": CATALOG_PROPS,
        "args": [
            f"--project={PROJECT_ID}",
            "--catalog=bqms",
            "--ns_ods=rednote_ods",
            "--cdc_table=binggang-lab.rednote_ods.note_interactions_cdc",
            f"--out_table={OUT_TABLE}",
        ],
    },
}

default_args = {
    "retries": 1,
    "retry_delay": timedelta(minutes=3),
}

with models.DAG(
    dag_id="rednote_spark_sql_to_bq",
    description="Spark SQL 处理 Iceberg+BQ 数据并写回 BigQuery",
    schedule="0 2 * * *",              # 每天 02:00
    start_date=datetime(2026, 7, 1),
    catchup=False,
    default_args=default_args,
    tags=["rednote", "demo", "dataproc", "spark-sql", "bigquery"],
) as dag:

    spark_sql_to_bq = DataprocSubmitJobOperator(
        task_id="spark_sql_process_to_bq",
        job=PYSPARK_JOB,
        region=REGION,
        project_id=PROJECT_ID,
    )
