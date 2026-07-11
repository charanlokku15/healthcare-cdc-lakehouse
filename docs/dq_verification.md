# Silver Layer Data Quality Verification

Proof that the Silver layer's data-quality flagging actually catches bad
data, not just theoretically defined rules that never fire. Modeled on the
same principle Project 1 used: deliberately inject known-bad rows and
confirm the pipeline notices.

## Why this test matters

Our own data generator and CDC change-driver both enforce the same
business rules the DQ checks look for (refills never exceed the cap, paid
never exceeds allowed, etc.), so under normal operation `is_valid` is
always true for every row — that's expected, not a bug, but it's also not
proof the DQ logic works. A rule that's never been tripped is an
unverified claim. This test closes that gap.

## Test procedure

Four rows were updated directly in Postgres, each violating a specific
Silver-layer DQ rule that Postgres's own schema constraints don't catch:

```sql
-- claims: paid_amount exceeds allowed_amount (no DB constraint links these two)
UPDATE meditrack.claims SET allowed_amount = 100.00, paid_amount = 5000.00,
  updated_at = now() WHERE claim_id = 2;

-- patients: invalid state code (VARCHAR(2) allows a 1-character value)
UPDATE meditrack.patients SET state = 'C', updated_at = now() WHERE patient_id = 2;

-- prescriptions: refills_used exceeds refills_authorized (no DB constraint links these)
UPDATE meditrack.prescriptions SET refills_used = 99, refills_authorized = 1,
  updated_at = now() WHERE prescription_id = 2;

-- appointments: cancelled with no reason recorded (no DB constraint requires one)
UPDATE meditrack.appointments SET status = 'cancelled', cancellation_reason = NULL,
  updated_at = now() WHERE appointment_id = 2;
```

These were then carried through the full pipeline exactly as any real
change would be: captured by Debezium into Kafka, ingested into Bronze via
the streaming job, then transformed into Silver via the batch job.

## Result
meditrack.silver.patients:      50,000 current rows, 1 flagged
meditrack.silver.providers:     10,000 current rows, 0 flagged
meditrack.silver.claims:       500,000 current rows, 1 flagged
meditrack.silver.prescriptions:200,000 current rows, 1 flagged
meditrack.silver.appointments: 300,000 current rows, 1 flagged
Exactly one flagged row in each table that received a bad update, zero
everywhere else (including `providers`, which was never touched) — meaning
the rules aren't over-triggering on clean data either.

## Spot-checked content

```sql
SELECT claim_id, allowed_amount, paid_amount, dq_issues
FROM meditrack.silver.claims WHERE NOT is_valid;
-- 2  100.00  5000.00  ["paid_exceeds_allowed"]

SELECT patient_id, state, dq_issues
FROM meditrack.silver.patients WHERE NOT is_valid;
-- 2  C  ["invalid_state"]

SELECT prescription_id, refills_used, refills_authorized, dq_issues
FROM meditrack.silver.prescriptions WHERE NOT is_valid;
-- 2  99  1  ["refills_exceed_authorized"]

SELECT appointment_id, status, cancellation_reason, dq_issues
FROM meditrack.silver.appointments WHERE NOT is_valid;
-- 2  cancelled  NULL  ["missing_cancellation_reason"]
```

Each bad row was caught by exactly the rule designed to catch it, with the
correct row identified and the correct issue label attached — not a
partial match, a fully verified result.

## What this confirms

- The dedup logic (window function over `source_ts_ms`) correctly still
  resolves to the row's *current* state after multiple updates — the bad
  values weren't accidentally overwritten or lost in the collapse from
  Bronze's full history down to Silver's one-row-per-key.
- Bad data isn't silently dropped or rejected. It stays in Silver, tagged
  with `is_valid = false` and a specific `dq_issues` reason — a downstream
  consumer (Gold layer, a dashboard, an analyst) can choose to filter it
  out, alert on it, or investigate it, rather than having it vanish
  without a trace.
- The DQ rules are specific enough to name the actual problem
  (`paid_exceeds_allowed`, not just "invalid row"), which is what makes
  this useful for real triage rather than just a pass/fail flag.

## Reproduce it

```bash
# 1. Inject the four bad updates (see SQL above)

# 2. Re-run Bronze to capture the new CDC events
docker exec -it meditrack-spark spark-submit \
  --packages org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.8.1,org.apache.iceberg:iceberg-aws-bundle:1.8.1,org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.5,org.apache.hadoop:hadoop-aws:3.3.4 \
  --conf spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions \
  --conf spark.sql.defaultCatalog=meditrack \
  --conf spark.sql.catalog.meditrack=org.apache.iceberg.spark.SparkCatalog \
  --conf spark.sql.catalog.meditrack.type=rest \
  --conf spark.sql.catalog.meditrack.uri=http://iceberg-rest:8181 \
  --conf spark.sql.catalog.meditrack.warehouse=s3://meditrack-lakehouse/ \
  --conf spark.sql.catalog.meditrack.s3.endpoint=http://minio:9000 \
  --conf spark.sql.catalog.meditrack.s3.path-style-access=true \
  --conf spark.hadoop.fs.s3a.impl=org.apache.hadoop.fs.s3a.S3AFileSystem \
  --conf spark.hadoop.fs.s3a.endpoint=http://minio:9000 \
  --conf spark.hadoop.fs.s3a.path.style.access=true \
  --conf spark.hadoop.fs.s3a.access.key=meditrack \
  --conf spark.hadoop.fs.s3a.secret.key=meditrack_dev_pw \
  --conf spark.hadoop.fs.s3a.connection.ssl.enabled=false \
  /home/iceberg/spark-jobs/bronze/kafka_to_bronze.py

# 3. Re-run Silver to recompute current state + DQ flags
docker exec -it meditrack-spark spark-submit \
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
```
