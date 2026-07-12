# MediTrack — Healthcare Claims CDC Lakehouse

A healthcare claims processing platform built to demonstrate change data
capture (CDC), Apache Iceberg, and medallion-architecture data engineering
end to end — every claim in this README is backed by a real, reproduced
test, linked below, not just a description of intended behavior.

This is Project 2 in a three-project data engineering portfolio. Project 1
([enterprise-retail-platform](https://github.com/charanlokku15/enterprise-retail-platform))
proved a full batch + streaming platform could be built end to end.
MediTrack exists to prove the three things that project didn't cover: CDC,
Iceberg, and a true three-layer medallion architecture.

## What this project demonstrates

- **Change Data Capture** — Debezium reading Postgres's write-ahead log
  directly, not polling or re-querying the source table
- **Apache Iceberg** — ACID transactions, schema evolution without
  rewriting existing data, and time travel to query a table exactly as it
  existed at a past point in time
- **Medallion architecture** — Bronze (raw CDC history), Silver (deduped,
  typed, data-quality-flagged current state), Gold (business aggregates)
- **Orchestration** — a single Airflow DAG runs the entire pipeline
  end to end, instead of triggering each stage by hand
- **dbt on the lakehouse** — dbt-duckdb attaches directly to the Iceberg
  REST catalog, adding schema tests and a small amount of real business
  logic on top of what Spark already computed

## Architecturecat > README.md << 'DOCEOF'
# MediTrack — Healthcare Claims CDC Lakehouse

A healthcare claims processing platform built to demonstrate change data
capture (CDC), Apache Iceberg, and medallion-architecture data engineering
end to end — every claim in this README is backed by a real, reproduced
test, linked below, not just a description of intended behavior.

This is Project 2 in a three-project data engineering portfolio. Project 1
([enterprise-retail-platform](https://github.com/charanlokku15/enterprise-retail-platform))
proved a full batch + streaming platform could be built end to end.
MediTrack exists to prove the three things that project didn't cover: CDC,
Iceberg, and a true three-layer medallion architecture.

## What this project demonstrates

- **Change Data Capture** — Debezium reading Postgres's write-ahead log
  directly, not polling or re-querying the source table
- **Apache Iceberg** — ACID transactions, schema evolution without
  rewriting existing data, and time travel to query a table exactly as it
  existed at a past point in time
- **Medallion architecture** — Bronze (raw CDC history), Silver (deduped,
  typed, data-quality-flagged current state), Gold (business aggregates)
- **Orchestration** — a single Airflow DAG runs the entire pipeline
  end to end, instead of triggering each stage by hand
- **dbt on the lakehouse** — dbt-duckdb attaches directly to the Iceberg
  REST catalog, adding schema tests and a small amount of real business
  logic on top of what Spark already computed

## Architecture
Postgres (source, WAL logical replication)
|
v
Debezium  --------------------->  Kafka
(reads WAL via pgoutput)          (one topic per source table)
|                                  |
|                                  v
|                       Spark Structured Streaming
|                       (kafka_to_bronze.py, availableNow trigger)
|                                  |
|                                  v
|                          Iceberg Bronze
|                    (full raw CDC history, every insert/update/delete)
|                                  |
|                                  v
|                      Spark batch (bronze_to_silver.py)
|                (dedup to current state, typed columns, DQ flagging)
|                                  |
|                                  v
|                          Iceberg Silver
|                                  |
|                                  v
|                      Spark batch (silver_to_gold.py)
|                    (business aggregates, DQ-valid rows only)
|                                  |
|                                  v
|                          Iceberg Gold
|                                  |
|                                  v
|                        dbt (via DuckDB + Iceberg REST catalog)
|                    (schema tests, provider risk categorization)
|
+--> drive_cdc_changes.py (realistic ongoing mutations, for demo/testing)
Airflow DAG (meditrack_pipeline) orchestrates:
drive_cdc_changes -> bronze -> silver -> gold
## Tech stack

- **Source database:** PostgreSQL 16, logical replication (`wal_level=logical`)
- **CDC:** Debezium 2.7, Kafka Connect, `pgoutput` plugin
- **Streaming:** Apache Kafka (KRaft mode, no Zookeeper)
- **Processing:** Apache Spark 3.5 (Structured Streaming for Bronze, batch for Silver/Gold)
- **Table format:** Apache Iceberg 1.8, REST catalog
- **Object storage:** MinIO (S3-compatible)
- **Transformation/testing:** dbt-core + dbt-duckdb, attached directly to the Iceberg REST catalog
- **Orchestration:** Apache Airflow 2.9, custom image with Docker CLI for controlling sibling containers
- **Infrastructure:** Docker Compose, all services pinned to specific versions

## Source data

Five tables modeling a healthcare claims platform: `patients`, `providers`,
`claims`, `prescriptions`, `appointments`. Seeded with ~1.06M rows using
realistic weighted distributions (e.g. claims skew toward "paid" status,
matching what a historical claims dataset would actually look like) rather
than uniform random data.

## Verified proof points

Every one of these is a real, reproduced test with actual command output,
not a description of expected behavior:

- **[CDC verification](docs/cdc_verification.md)** — a real Postgres
  `UPDATE` captured by Debezium and landed in Kafka in ~1.2 seconds,
  with the actual before/after event shown
- **[Data quality verification](docs/dq_verification.md)** — four
  deliberately bad rows (paid amount exceeding allowed, invalid state
  code, refills exceeding the authorized cap, a cancelled appointment
  with no reason) injected into Postgres and carried through the full
  live pipeline; every one flagged correctly, zero false positives
- **[Gold layer verification](docs/gold_verification.md)** — confirms
  Gold's business aggregates are correct, and that the DQ flag from
  Silver has a real effect: a flagged patient is automatically excluded
  from Gold's aggregates
- **[Schema evolution & time travel](docs/schema_evolution_time_travel.md)**
  — a column added to a live table with 1,000 existing rows, proven not
  to have rewritten any of them, plus a `VERSION AS OF` query proven to
  return the table's genuinely different historical schema

## Repository structure
postgres/          Source schema (5 tables, REPLICA IDENTITY FULL for CDC)
debezium/           Debezium connector configuration
spark/
bronze/           Kafka -> Iceberg Bronze (Structured Streaming)
silver/           Bronze -> Iceberg Silver (dedup, typing, DQ flagging)
gold/             Silver -> Iceberg Gold (business aggregates)
dbt/meditrack/      dbt project (attaches to Iceberg via DuckDB)
airflow/dags/       Orchestration DAG for the full pipeline
data_generator/     Initial seed script + ongoing CDC change-driver script
docs/               Verification write-ups for every major claim above
docker-compose.yml  Full local stack
Dockerfile.airflow  Custom Airflow image (Docker CLI + psycopg2)
## Running it locally

Requires Docker Desktop. From the repo root:

```bash
# 1. Start Postgres, seed it, bring up the rest of the stack
docker compose up -d postgres
cd data_generator && python3 -m venv venv && source venv/bin/activate
pip install -r requirements.txt
PGHOST=localhost PGPORT=5434 PGDATABASE=meditrack PGUSER=meditrack PGPASSWORD=meditrack_dev_pw python3 generate_source_data.py
cd ..

docker compose up -d kafka minio minio-init iceberg-rest kafka-connect spark

# 2. Register the Debezium connector
curl -i -X POST -H "Accept:application/json" -H "Content-Type:application/json" \
  http://localhost:8083/connectors/ -d @debezium/connectors/postgres-source.json

# 3. Bring up Airflow and trigger the pipeline
docker compose up -d --build airflow
# open http://localhost:8081, or trigger from the CLI:
docker exec meditrack-airflow airflow dags test meditrack_pipeline 2026-01-01

# 4. Run dbt on top of the result
cd dbt/meditrack
pip install dbt-core dbt-duckdb
dbt run --profiles-dir . && dbt test --profiles-dir .
```

Postgres runs on host port 5434, Kafka on 29093, MinIO on 9002/9003, and
Airflow on 8081 — remapped from their defaults to avoid colliding with
other local projects/services; internal container-to-container
communication is unaffected.

## Design decisions worth knowing about

- **Iceberg REST catalog over Nessie** — REST is the protocol AWS Glue and
  Snowflake speak, making it the more broadly applicable choice.
- **Debezium + Kafka Connect over Debezium Server** — Kafka Connect's REST
  API for registering connectors is the standard production pattern.
- **`REPLICA IDENTITY FULL`** on every source table — without it, Postgres's
  logical replication only includes primary-key columns in the "before"
  image of an UPDATE/DELETE, which would silently produce incomplete CDC
  events.
- **Silver and Gold fully recompute on every run** (`createOrReplace`)
  rather than incrementally merging. At this data volume that's fast and
  trivially correct; a system at much larger scale would maintain
  incremental state instead.
- **Airflow runs as root with the Docker socket mounted**, so it can
  `docker exec` into the already-running Spark container (reusing its
  warm dependency cache) rather than launching a fresh container per task.
  This is a standard pattern for host-level orchestration, and a
  deliberate simplification for local development — a production
  deployment would map the host's Docker group GID instead of running as
  root.
- **dbt attaches directly to the Iceberg REST catalog** rather than
  globbing raw Parquet files in MinIO — Iceberg keeps old data files
  around after every `createOrReplace`, so reading files directly would
  double-count rows; going through the catalog always resolves the
  current snapshot correctly.

## Possible extensions

- Incremental Silver/Gold processing (`MERGE INTO`) instead of full
  recompute, for larger data volumes
- A schema registry and non-verbose Kafka message format (the current
  connector config embeds full schema definitions per message, which is
  simple but not space-efficient at scale)
- CI/CD via GitHub Actions, matching Project 1's linting/testing pipeline
