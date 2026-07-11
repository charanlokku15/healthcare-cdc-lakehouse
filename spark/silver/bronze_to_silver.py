"""
MediTrack — Silver layer transformation

Bronze holds every CDC event ever captured (full history, raw JSON strings,
duplicates by design). Silver resolves that down to the *current* state of
each entity: one row per primary key, typed columns instead of JSON blobs,
and explicit data-quality flags instead of silently accepting bad data.

Unlike the Bronze job (a streaming job with an availableNow trigger), this
is a batch job: it re-reads all of Bronze and recomputes Silver from
scratch on every run (`createOrReplace`). That's a deliberate choice for
this project's scale — Bronze is at most a few hundred thousand rows per
table, so a full recompute is fast and, more importantly, trivially
correct and idempotent. A production system at larger scale would instead
do an incremental MERGE keyed on primary key + a high-water-mark on
source_ts_ms; that's a legitimate follow-up if this project's data volume
ever grows enough to justify it.

Usage:
    spark-submit \
      --packages org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.8.1,org.apache.iceberg:iceberg-aws-bundle:1.8.1 \
      --conf spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions \
      --conf spark.sql.defaultCatalog=meditrack \
      --conf spark.sql.catalog.meditrack=org.apache.iceberg.spark.SparkCatalog \
      --conf spark.sql.catalog.meditrack.type=rest \
      --conf spark.sql.catalog.meditrack.uri=http://iceberg-rest:8181 \
      --conf spark.sql.catalog.meditrack.warehouse=s3://meditrack-lakehouse/ \
      --conf spark.sql.catalog.meditrack.s3.endpoint=http://minio:9000 \
      --conf spark.sql.catalog.meditrack.s3.path-style-access=true \
      /home/iceberg/spark-jobs/silver/bronze_to_silver.py
"""

from pyspark.sql import SparkSession, Window
from pyspark.sql.types import (
    StructType, StructField, LongType, StringType, IntegerType, BooleanType,
)
from pyspark.sql.functions import (
    col, from_json, coalesce, row_number, to_timestamp, date_add, lit,
    filter as sql_filter, array, when, size, expr,
)

CATALOG = "meditrack"
BRONZE_NS = f"{CATALOG}.bronze"
SILVER_NS = f"{CATALOG}.silver"

EPOCH = "1970-01-01"
TS_FORMAT = "yyyy-MM-dd'T'HH:mm:ss.SSSSSS'Z'"


def build_spark():
    return SparkSession.builder.appName("meditrack-silver-transform").getOrCreate()


def ensure_namespace(spark):
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {SILVER_NS}")


def dq_column(rules):
    """rules: list of (boolean_column_expr, label). Returns an array<string>
    column listing every rule that failed (empty array = fully valid row)."""
    flagged = [when(cond, lit(label)) for cond, label in rules]
    return sql_filter(array(*flagged), lambda x: x.isNotNull())


TABLE_CONFIGS = {
    "patients": {
        "pk": "patient_id",
        "schema": StructType([
            StructField("patient_id", LongType()),
            StructField("first_name", StringType()),
            StructField("last_name", StringType()),
            StructField("date_of_birth", IntegerType()),
            StructField("gender", StringType()),
            StructField("address_line1", StringType()),
            StructField("city", StringType()),
            StructField("state", StringType()),
            StructField("zip_code", StringType()),
            StructField("insurance_provider", StringType()),
            StructField("insurance_plan_type", StringType()),
            StructField("member_id", StringType()),
            StructField("created_at", StringType()),
            StructField("updated_at", StringType()),
        ]),
        "date_fields": ["date_of_birth"],
        "dq_rules": lambda df: [
            (col("state").isNull() | (expr("length(state)") != 2), "invalid_state"),
            (col("zip_code").isNull(), "missing_zip_code"),
        ],
    },
    "providers": {
        "pk": "provider_id",
        "schema": StructType([
            StructField("provider_id", LongType()),
            StructField("npi_number", StringType()),
            StructField("first_name", StringType()),
            StructField("last_name", StringType()),
            StructField("specialty", StringType()),
            StructField("practice_name", StringType()),
            StructField("network_status", StringType()),
            StructField("state", StringType()),
            StructField("accepting_patients", BooleanType()),
            StructField("created_at", StringType()),
            StructField("updated_at", StringType()),
        ]),
        "date_fields": [],
        "dq_rules": lambda df: [
            (~col("network_status").isin("in_network", "out_of_network", "pending"), "invalid_network_status"),
        ],
    },
    "claims": {
        "pk": "claim_id",
        "schema": StructType([
            StructField("claim_id", LongType()),
            StructField("patient_id", LongType()),
            StructField("provider_id", LongType()),
            StructField("claim_date", IntegerType()),
            StructField("diagnosis_code", StringType()),
            StructField("procedure_code", StringType()),
            StructField("billed_amount", StringType()),
            StructField("allowed_amount", StringType()),
            StructField("paid_amount", StringType()),
            StructField("status", StringType()),
            StructField("denial_reason", StringType()),
            StructField("created_at", StringType()),
            StructField("updated_at", StringType()),
        ]),
        "date_fields": ["claim_date"],
        "decimal_fields": ["billed_amount", "allowed_amount", "paid_amount"],
        "dq_rules": lambda df: [
            (~col("status").isin("submitted", "under_review", "approved", "denied", "paid", "resubmitted"), "invalid_status"),
            (col("diagnosis_code").isNull() | col("procedure_code").isNull(), "missing_required_code"),
            (col("paid_amount").isNotNull() & col("allowed_amount").isNotNull() & (col("paid_amount") > col("allowed_amount")), "paid_exceeds_allowed"),
            (col("allowed_amount").isNotNull() & col("billed_amount").isNotNull() & (col("allowed_amount") > col("billed_amount")), "allowed_exceeds_billed"),
        ],
    },
    "prescriptions": {
        "pk": "prescription_id",
        "schema": StructType([
            StructField("prescription_id", LongType()),
            StructField("patient_id", LongType()),
            StructField("provider_id", LongType()),
            StructField("medication_name", StringType()),
            StructField("dosage", StringType()),
            StructField("quantity", IntegerType()),
            StructField("refills_authorized", IntegerType()),
            StructField("refills_used", IntegerType()),
            StructField("prescribed_date", IntegerType()),
            StructField("status", StringType()),
            StructField("created_at", StringType()),
            StructField("updated_at", StringType()),
        ]),
        "date_fields": ["prescribed_date"],
        "dq_rules": lambda df: [
            (~col("status").isin("active", "filled", "refill_requested", "expired", "cancelled"), "invalid_status"),
            (col("refills_used") > col("refills_authorized"), "refills_exceed_authorized"),
        ],
    },
    "appointments": {
        "pk": "appointment_id",
        "schema": StructType([
            StructField("appointment_id", LongType()),
            StructField("patient_id", LongType()),
            StructField("provider_id", LongType()),
            StructField("scheduled_at", StringType()),
            StructField("appointment_type", StringType()),
            StructField("status", StringType()),
            StructField("cancellation_reason", StringType()),
            StructField("created_at", StringType()),
            StructField("updated_at", StringType()),
        ]),
        "date_fields": [],
        "dq_rules": lambda df: [
            (~col("status").isin("scheduled", "completed", "cancelled", "no_show"), "invalid_status"),
            ((col("status") == "cancelled") & col("cancellation_reason").isNull(), "missing_cancellation_reason"),
        ],
    },
}


def process_table(spark, table_name, cfg):
    bronze_table = f"{BRONZE_NS}.{table_name}"
    silver_table = f"{SILVER_NS}.{table_name}"
    pk = cfg["pk"]
    schema = cfg["schema"]

    bronze = spark.table(bronze_table)

    # Non-delete events: the current row image lives in `after`.
    # Delete events: `after` is null, so fall back to `before` to at least
    # recover the primary key and mark the row as deleted.
    parsed = bronze.select(
        "kafka_offset", "source_ts_ms", "op",
        from_json(coalesce(col("after_json"), col("before_json")), schema).alias("row"),
    ).select("kafka_offset", "source_ts_ms", "op", "row.*") \
     .withColumn("is_deleted", col("op") == lit("d"))

    # Dedup: keep only the latest event per primary key, using source_ts_ms
    # (the actual Postgres commit time) with kafka_offset as a tiebreaker.
    w = Window.partitionBy(pk).orderBy(col("source_ts_ms").desc(), col("kafka_offset").desc())
    current = (
        parsed.withColumn("_rn", row_number().over(w))
        .filter(col("_rn") == 1)
        .drop("_rn", "kafka_offset", "op")
    )

    # Convert Debezium epoch-day integers into real dates.
    for date_field in cfg.get("date_fields", []):
        current = current.withColumn(date_field, date_add(lit(EPOCH), col(date_field)))

    # Convert decimal-as-string fields into actual decimals for arithmetic
    # and DQ comparisons.
    for dec_field in cfg.get("decimal_fields", []):
        current = current.withColumn(dec_field, col(dec_field).cast("decimal(10,2)"))

    # Timestamps arrive as Debezium ZonedTimestamp strings.
    for ts_field in ["created_at", "updated_at", "scheduled_at"]:
        if ts_field in current.columns:
            current = current.withColumn(ts_field, to_timestamp(col(ts_field), TS_FORMAT))

    rules = cfg["dq_rules"](current)
    current = current.withColumn("dq_issues", dq_column(rules))
    current = current.withColumn("is_valid", size(col("dq_issues")) == 0)

    current.writeTo(silver_table).createOrReplace()
    return current


def main():
    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")
    ensure_namespace(spark)

    print(f"Starting Silver transformation for {len(TABLE_CONFIGS)} tables...")
    for table_name, cfg in TABLE_CONFIGS.items():
        print(f"  -> {BRONZE_NS}.{table_name} => {SILVER_NS}.{table_name}")
        result = process_table(spark, table_name, cfg)
        total = result.count()
        invalid = result.filter(~col("is_valid")).count()
        print(f"     done. {total:,} current rows, {invalid:,} flagged with data-quality issues.")

    print("Silver transformation complete for all tables.")
    spark.stop()


if __name__ == "__main__":
    main()
