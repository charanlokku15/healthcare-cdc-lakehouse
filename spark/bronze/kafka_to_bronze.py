"""
MediTrack — Bronze layer ingestion

Reads Debezium CDC events from each source-table's Kafka topic and writes
them, essentially as-is, into an Iceberg table under the `bronze` namespace.
Bronze is intentionally "dumb" — full fidelity over structure. Every event
is preserved (insert, update, delete), including the raw JSON payload, so
nothing is lost before Silver does the real parsing/deduping/validation.

This is a real Spark Structured Streaming job, not a batch script pretending
to be one — it uses the `availableNow` trigger, which processes everything
currently sitting in Kafka and then stops. That's a legitimate production
pattern (used when a streaming job is invoked periodically by an
orchestrator like Airflow, rather than left running forever), and it fits
this project's on-demand CDC generation model: run the mutation driver,
then run this job to catch Bronze up to whatever just happened.

Usage:
    spark-submit \
      --packages org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.8.1,\
org.apache.iceberg:iceberg-aws-bundle:1.8.1,\
org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.5 \
      --conf spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions \
      --conf spark.sql.catalog.meditrack=org.apache.iceberg.spark.SparkCatalog \
      --conf spark.sql.catalog.meditrack.type=rest \
      --conf spark.sql.catalog.meditrack.uri=http://iceberg-rest:8181 \
      --conf spark.sql.catalog.meditrack.warehouse=s3://meditrack-lakehouse/ \
      --conf spark.sql.catalog.meditrack.s3.endpoint=http://minio:9000 \
      --conf spark.sql.catalog.meditrack.s3.path-style-access=true \
      /home/iceberg/spark-jobs/bronze/kafka_to_bronze.py
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, get_json_object, current_timestamp,
)

KAFKA_BOOTSTRAP = "kafka:9092"
CATALOG = "meditrack"
BRONZE_NAMESPACE = f"{CATALOG}.bronze"

# (kafka topic, bronze table name)
SOURCE_TABLES = [
    ("meditrack.meditrack.patients", "patients"),
    ("meditrack.meditrack.providers", "providers"),
    ("meditrack.meditrack.claims", "claims"),
    ("meditrack.meditrack.prescriptions", "prescriptions"),
    ("meditrack.meditrack.appointments", "appointments"),
]

CHECKPOINT_ROOT = "s3a://meditrack-lakehouse/checkpoints/bronze"


def build_spark():
    return (
        SparkSession.builder.appName("meditrack-bronze-ingestion")
        .getOrCreate()
    )


def ensure_namespace(spark):
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {BRONZE_NAMESPACE}")


def process_table(spark, topic, table_name):
    bronze_table = f"{BRONZE_NAMESPACE}.{table_name}"
    checkpoint_path = f"{CHECKPOINT_ROOT}/{table_name}"

    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", topic)
        .option("startingOffsets", "earliest")
        .load()
    )

    events = raw.select(
        col("topic").alias("kafka_topic"),
        col("partition").alias("kafka_partition"),
        col("offset").alias("kafka_offset"),
        col("timestamp").alias("kafka_timestamp"),
        col("value").cast("string").alias("raw_value"),
    ).select(
        "*",
        get_json_object(col("raw_value"), "$.payload.op").alias("op"),
        get_json_object(col("raw_value"), "$.payload.source.table").alias("source_table"),
        get_json_object(col("raw_value"), "$.payload.source.ts_ms").cast("long").alias("source_ts_ms"),
        get_json_object(col("raw_value"), "$.payload.source.lsn").cast("long").alias("lsn"),
        get_json_object(col("raw_value"), "$.payload.before").alias("before_json"),
        get_json_object(col("raw_value"), "$.payload.after").alias("after_json"),
    ).withColumn("ingested_at", current_timestamp())

    query = (
        events.writeStream
        .format("iceberg")
        .outputMode("append")
        .trigger(availableNow=True)
        .option("checkpointLocation", checkpoint_path)
        .toTable(bronze_table)
    )
    return query


def main():
    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")

    ensure_namespace(spark)

    print(f"Starting Bronze ingestion for {len(SOURCE_TABLES)} tables...")
    for topic, table_name in SOURCE_TABLES:
        print(f"  -> {topic} => {BRONZE_NAMESPACE}.{table_name}")
        query = process_table(spark, topic, table_name)
        query.awaitTermination()
        result_count = spark.table(f"{BRONZE_NAMESPACE}.{table_name}").count()
        print(f"     done. {BRONZE_NAMESPACE}.{table_name} now has {result_count:,} total rows.")

    print("Bronze ingestion complete for all tables.")
    spark.stop()


if __name__ == "__main__":
    main()
