"""
MediTrack — Gold layer aggregates

Silver gives us clean, typed, deduped, DQ-flagged current-state data.
Gold answers actual business questions on top of it: how are claims
trending by status, how is each provider performing, what does each
patient's care journey look like.

Deliberate choice: every Gold table filters to `is_valid = true` rows from
Silver. This is where the DQ flag we validated separately actually gets
used for something concrete, rather than just existing as an unused column
— bad data gets excluded from business-facing aggregates rather than
silently skewing them.

Same batch/createOrReplace pattern as Silver: full recompute on every run.
At this data volume that's fast and trivially correct; a production system
processing this incrementally would maintain running aggregates instead.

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
      /home/iceberg/spark-jobs/gold/silver_to_gold.py
"""

from pyspark.sql import SparkSession

CATALOG = "meditrack"
SILVER_NS = f"{CATALOG}.silver"
GOLD_NS = f"{CATALOG}.gold"


def build_spark():
    return SparkSession.builder.appName("meditrack-gold-aggregates").getOrCreate()


def ensure_namespace(spark):
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {GOLD_NS}")


def register_valid_views(spark):
    """Temp views over Silver, filtered to is_valid = true, so every Gold
    query below is automatically working from trusted data only."""
    for table in ["patients", "providers", "claims", "prescriptions", "appointments"]:
        spark.sql(f"""
            CREATE OR REPLACE TEMP VIEW valid_{table} AS
            SELECT * FROM {SILVER_NS}.{table} WHERE is_valid = true
        """)


def build_claims_by_status(spark):
    return spark.sql("""
        SELECT
            status,
            COUNT(*) AS claim_count,
            ROUND(SUM(billed_amount), 2) AS total_billed,
            ROUND(SUM(allowed_amount), 2) AS total_allowed,
            ROUND(SUM(paid_amount), 2) AS total_paid,
            ROUND(AVG(billed_amount), 2) AS avg_billed_amount,
            ROUND(100.0 * COUNT(*) / SUM(COUNT(*)) OVER (), 1) AS pct_of_all_claims
        FROM valid_claims
        GROUP BY status
        ORDER BY claim_count DESC
    """)


def build_provider_performance(spark):
    return spark.sql("""
        WITH claim_stats AS (
            SELECT
                provider_id,
                COUNT(*) AS total_claims,
                SUM(CASE WHEN status = 'approved' THEN 1 ELSE 0 END) AS approved_claims,
                SUM(CASE WHEN status = 'denied' THEN 1 ELSE 0 END) AS denied_claims,
                SUM(CASE WHEN status = 'paid' THEN 1 ELSE 0 END) AS paid_claims,
                ROUND(AVG(billed_amount), 2) AS avg_billed_amount,
                ROUND(SUM(paid_amount), 2) AS total_paid_amount
            FROM valid_claims
            GROUP BY provider_id
        ),
        appointment_stats AS (
            SELECT
                provider_id,
                COUNT(*) AS total_appointments,
                SUM(CASE WHEN status = 'completed' THEN 1 ELSE 0 END) AS completed_appointments,
                SUM(CASE WHEN status = 'no_show' THEN 1 ELSE 0 END) AS no_show_appointments,
                SUM(CASE WHEN status = 'cancelled' THEN 1 ELSE 0 END) AS cancelled_appointments
            FROM valid_appointments
            GROUP BY provider_id
        )
        SELECT
            p.provider_id,
            p.first_name,
            p.last_name,
            p.specialty,
            p.network_status,
            COALESCE(c.total_claims, 0) AS total_claims,
            COALESCE(c.approved_claims, 0) AS approved_claims,
            COALESCE(c.denied_claims, 0) AS denied_claims,
            COALESCE(c.paid_claims, 0) AS paid_claims,
            CASE WHEN c.total_claims > 0
                 THEN ROUND(100.0 * c.approved_claims / c.total_claims, 1)
                 ELSE NULL END AS approval_rate_pct,
            CASE WHEN c.total_claims > 0
                 THEN ROUND(100.0 * c.denied_claims / c.total_claims, 1)
                 ELSE NULL END AS denial_rate_pct,
            c.avg_billed_amount,
            c.total_paid_amount,
            COALESCE(a.total_appointments, 0) AS total_appointments,
            CASE WHEN a.total_appointments > 0
                 THEN ROUND(100.0 * a.completed_appointments / a.total_appointments, 1)
                 ELSE NULL END AS appointment_completion_rate_pct,
            CASE WHEN a.total_appointments > 0
                 THEN ROUND(100.0 * a.no_show_appointments / a.total_appointments, 1)
                 ELSE NULL END AS no_show_rate_pct
        FROM valid_providers p
        LEFT JOIN claim_stats c ON p.provider_id = c.provider_id
        LEFT JOIN appointment_stats a ON p.provider_id = a.provider_id
    """)


def build_patient_journey(spark):
    return spark.sql("""
        WITH claim_stats AS (
            SELECT
                patient_id,
                COUNT(*) AS total_claims,
                ROUND(SUM(billed_amount), 2) AS total_billed,
                ROUND(SUM(paid_amount), 2) AS total_paid,
                MIN(claim_date) AS first_claim_date,
                MAX(claim_date) AS most_recent_claim_date
            FROM valid_claims
            GROUP BY patient_id
        ),
        prescription_stats AS (
            SELECT
                patient_id,
                COUNT(*) AS total_prescriptions,
                SUM(CASE WHEN status = 'active' THEN 1 ELSE 0 END) AS active_prescriptions
            FROM valid_prescriptions
            GROUP BY patient_id
        ),
        appointment_stats AS (
            SELECT
                patient_id,
                COUNT(*) AS total_appointments,
                SUM(CASE WHEN status = 'completed' THEN 1 ELSE 0 END) AS completed_appointments,
                MAX(scheduled_at) AS most_recent_appointment
            FROM valid_appointments
            GROUP BY patient_id
        )
        SELECT
            p.patient_id,
            p.first_name,
            p.last_name,
            p.insurance_provider,
            p.insurance_plan_type,
            COALESCE(c.total_claims, 0) AS total_claims,
            c.total_billed,
            c.total_paid,
            c.first_claim_date,
            c.most_recent_claim_date,
            COALESCE(rx.total_prescriptions, 0) AS total_prescriptions,
            COALESCE(rx.active_prescriptions, 0) AS active_prescriptions,
            COALESCE(a.total_appointments, 0) AS total_appointments,
            COALESCE(a.completed_appointments, 0) AS completed_appointments,
            a.most_recent_appointment
        FROM valid_patients p
        LEFT JOIN claim_stats c ON p.patient_id = c.patient_id
        LEFT JOIN prescription_stats rx ON p.patient_id = rx.patient_id
        LEFT JOIN appointment_stats a ON p.patient_id = a.patient_id
    """)


GOLD_TABLES = {
    "claims_by_status": build_claims_by_status,
    "provider_performance": build_provider_performance,
    "patient_journey": build_patient_journey,
}


def main():
    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")
    ensure_namespace(spark)
    register_valid_views(spark)

    print(f"Starting Gold aggregation for {len(GOLD_TABLES)} tables...")
    for table_name, builder in GOLD_TABLES.items():
        gold_table = f"{GOLD_NS}.{table_name}"
        print(f"  -> building {gold_table}")
        df = builder(spark)
        df.writeTo(gold_table).createOrReplace()
        count = spark.table(gold_table).count()
        print(f"     done. {gold_table} has {count:,} rows.")

    print("Gold aggregation complete for all tables.")
    spark.stop()


if __name__ == "__main__":
    main()
