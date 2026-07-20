"""
Airflow DAG（Cloud Composer 3 / Airflow 2.11）：
  批量导入 —— Dataproc Spark JDBC 读 MySQL → 写 Iceberg 湖仓 (rednote_ods.dim_note)。

特意设置：schedule=None（**不调度**，只能手动触发），部署后会被 pause（可见但不自动运行）。
凭据：Spark 作业内部从 Secret Manager 取（以集群 SA 运行），DAG 不传密码。
"""
from datetime import datetime, timedelta

from airflow import models
from airflow.providers.google.cloud.operators.dataproc import DataprocSubmitJobOperator

PROJECT_ID = "binggang-lab"
REGION = "us-central1"
CLUSTER = "rednote-lakehouse"
PYSPARK_URI = "gs://binggang-lab-lakehouse/rednote/artifacts/spark_jdbc_to_iceberg_ods.py"
BQMS_JAR = "gs://spark-lib/bigquery/iceberg-bigquery-catalog-1.6.1-1.0.3.jar"
MYSQL_JAR = "gs://binggang-lab-lakehouse/jars/mysql-connector-j-8.4.0.jar"
WAREHOUSE = "gs://binggang-lab-lakehouse/rednote"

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
        "jar_file_uris": [BQMS_JAR, MYSQL_JAR],
        "properties": CATALOG_PROPS,
        "args": [
            "--source_table=dim_note", "--catalog=bqms",
            "--namespace=rednote_ods", "--target_table=dim_note",
        ],
    },
}

default_args = {"retries": 1, "retry_delay": timedelta(minutes=3)}

with models.DAG(
    dag_id="rednote_batch_jdbc_to_iceberg",
    description="批量: Spark JDBC MySQL → Iceberg 湖仓 (手动触发, 不调度)",
    schedule=None,                 # 不调度：只能手动触发
    start_date=datetime(2026, 7, 1),
    catchup=False,
    default_args=default_args,
    tags=["rednote", "demo", "batch", "dataproc", "iceberg"],
) as dag:

    batch_jdbc_to_iceberg = DataprocSubmitJobOperator(
        task_id="batch_jdbc_to_iceberg",
        job=PYSPARK_JOB,
        region=REGION,
        project_id=PROJECT_ID,
    )
