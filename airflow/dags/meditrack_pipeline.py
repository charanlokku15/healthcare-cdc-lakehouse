"""
MediTrack — full pipeline orchestration

Chains together everything that's been run manually up to this point:

    drive_cdc_changes  ->  bronze  ->  silver  ->  gold

drive_cdc_changes runs directly in this Airflow container (it has its own
psycopg2 install and reaches Postgres over the internal Docker network at
postgres:5432, not the host-mapped port used from a laptop terminal).

bronze/silver/gold each run via `docker exec` against the already-running
meditrack-spark container — reusing its warm state (cached Ivy/Maven
packages) rather than spinning up a fresh Spark container per task, which
would re-download ~400MB of jars on every single run.

This DAG has no schedule (schedule=None) — it's meant to be triggered
manually, mirroring how the pipeline has been run by hand throughout this
project, just as a single button/CLI trigger now instead of four separate
long commands.
"""

from datetime import datetime

from airflow import DAG
from airflow.operators.bash import BashOperator

SPARK_CONTAINER = "meditrack-spark"

ICEBERG_CATALOG_CONF = (
    "--conf spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions "
    "--conf spark.sql.defaultCatalog=meditrack "
    "--conf spark.sql.catalog.meditrack=org.apache.iceberg.spark.SparkCatalog "
    "--conf spark.sql.catalog.meditrack.type=rest "
    "--conf spark.sql.catalog.meditrack.uri=http://iceberg-rest:8181 "
    "--conf spark.sql.catalog.meditrack.warehouse=s3://meditrack-lakehouse/ "
    "--conf spark.sql.catalog.meditrack.s3.endpoint=http://minio:9000 "
    "--conf spark.sql.catalog.meditrack.s3.path-style-access=true"
)

S3A_CONF = (
    "--conf spark.hadoop.fs.s3a.impl=org.apache.hadoop.fs.s3a.S3AFileSystem "
    "--conf spark.hadoop.fs.s3a.endpoint=http://minio:9000 "
    "--conf spark.hadoop.fs.s3a.path.style.access=true "
    "--conf spark.hadoop.fs.s3a.access.key=meditrack "
    "--conf spark.hadoop.fs.s3a.secret.key=meditrack_dev_pw "
    "--conf spark.hadoop.fs.s3a.connection.ssl.enabled=false"
)

BRONZE_PACKAGES = (
    "org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.8.1,"
    "org.apache.iceberg:iceberg-aws-bundle:1.8.1,"
    "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.5,"
    "org.apache.hadoop:hadoop-aws:3.3.4"
)
SILVER_GOLD_PACKAGES = (
    "org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.8.1,"
    "org.apache.iceberg:iceberg-aws-bundle:1.8.1"
)

with DAG(
    dag_id="meditrack_pipeline",
    description="CDC change-driver -> Bronze -> Silver -> Gold",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["meditrack"],
) as dag:

    drive_cdc_changes = BashOperator(
        task_id="drive_cdc_changes",
        bash_command=(
            "PGHOST=postgres PGPORT=5432 PGDATABASE=meditrack "
            "PGUSER=meditrack PGPASSWORD=meditrack_dev_pw "
            "python3 /opt/airflow/data_generator/drive_cdc_changes.py --batch-size 100"
        ),
    )

    bronze = BashOperator(
        task_id="bronze",
        bash_command=(
            f"docker exec {SPARK_CONTAINER} spark-submit "
            f"--packages {BRONZE_PACKAGES} {ICEBERG_CATALOG_CONF} {S3A_CONF} "
            "/home/iceberg/spark-jobs/bronze/kafka_to_bronze.py"
        ),
    )

    silver = BashOperator(
        task_id="silver",
        bash_command=(
            f"docker exec {SPARK_CONTAINER} spark-submit "
            f"--packages {SILVER_GOLD_PACKAGES} {ICEBERG_CATALOG_CONF} "
            "/home/iceberg/spark-jobs/silver/bronze_to_silver.py"
        ),
    )

    gold = BashOperator(
        task_id="gold",
        bash_command=(
            f"docker exec {SPARK_CONTAINER} spark-submit "
            f"--packages {SILVER_GOLD_PACKAGES} {ICEBERG_CATALOG_CONF} "
            "/home/iceberg/spark-jobs/gold/silver_to_gold.py"
        ),
    )

    drive_cdc_changes >> bronze >> silver >> gold
