# Schema Evolution and Time Travel Demo

Real, reproduced proof of two core Iceberg capabilities: adding a column
to an existing table without rewriting its data, and querying a table
exactly as it existed at a past point in time.

## The realistic scenario

Healthcare systems periodically upgrade diagnosis coding standards (for
example, ICD-10 to ICD-11). A claims table built before the upgrade will
not have a column for the new coding version; claims submitted after the
upgrade need one. This demo simulates exactly that mid-stream schema
change on a real subset of claims data.

## Setup

A dedicated table, meditrack.demo.claims_evolution, was seeded with 1,000
real, DQ-valid rows pulled from meditrack.silver.claims. A dedicated
table was used (rather than modifying Silver or Bronze directly) so this
demo cannot affect the already-verified production pipeline.

## Step 1: baseline, before the schema change

  DESCRIBE TABLE meditrack.demo.claims_evolution;

Ten columns: claim_id, patient_id, provider_id, claim_date,
diagnosis_code, procedure_code, billed_amount, allowed_amount,
paid_amount, status. No version column.

  SELECT snapshot_id, committed_at, operation
  FROM meditrack.demo.claims_evolution.snapshots;

  6020473151680808911   2026-07-11 22:32:47.684   append

This snapshot ID is the reference point used later for time travel.

## Step 2: the schema change

  ALTER TABLE meditrack.demo.claims_evolution ADD COLUMN diagnosis_code_version STRING;

  INSERT INTO meditrack.demo.claims_evolution
  SELECT claim_id, patient_id, provider_id, claim_date, diagnosis_code, procedure_code,
         billed_amount, allowed_amount, paid_amount, status, 'ICD-11' AS diagnosis_code_version
  FROM meditrack.silver.claims
  WHERE is_valid = true
  LIMIT 20 OFFSET 1000;

This adds 20 new claims that include the new column, simulating claims
submitted after the coding-standard upgrade, while the original 1,000
rows are left completely untouched on disk.

## Result: existing data was not rewritten

  SELECT COUNT(*) AS total_rows,
         SUM(CASE WHEN diagnosis_code_version IS NULL THEN 1 ELSE 0 END) AS old_rows_no_version,
         SUM(CASE WHEN diagnosis_code_version IS NOT NULL THEN 1 ELSE 0 END) AS new_rows_with_version
  FROM meditrack.demo.claims_evolution;

  total_rows: 1020   old_rows_no_version: 1000   new_rows_with_version: 20

Exactly the 1,000 original rows show NULL for the new column (correct:
they predate it and were never touched), and exactly the 20 new rows have
it populated. A schema change on a table with real data did not require
rewriting a single existing row.

## Step 3: time travel, querying the table as it existed before the change

  SELECT COUNT(*) AS current_row_count
  FROM meditrack.demo.claims_evolution;
  -- 1020

  SELECT COUNT(*) AS historical_row_count
  FROM meditrack.demo.claims_evolution VERSION AS OF 6020473151680808911;
  -- 1000

  SELECT * FROM meditrack.demo.claims_evolution VERSION AS OF 6020473151680808911 LIMIT 3;
  -- rows returned have exactly 10 fields, ending in status (e.g. "...paid")
  -- no diagnosis_code_version field present at all in these historical rows

The current query and the time-travel query against the exact same table
return genuinely different row counts and genuinely different schemas,
because Iceberg is reading two different snapshots of the same table, not
applying a filter.

## Full snapshot history

  SELECT snapshot_id, committed_at, operation
  FROM meditrack.demo.claims_evolution.snapshots ORDER BY committed_at;

  6020473151680808911   2026-07-11 22:32:47.684   append
  7007514291752240356   2026-07-11 22:34:22.893   append

Worth noting: the ALTER TABLE ADD COLUMN step itself does not produce a
new snapshot. Iceberg snapshots track data files, not schema; a pure
schema change is metadata-only and touches zero data files, which is
exactly why it is instantaneous and does not require a table rewrite
regardless of table size. Only the subsequent INSERT, which actually adds
data files, created the second snapshot.

## What this confirms

- Iceberg's ADD COLUMN is a real, low-cost metadata operation, not a
  rewrite disguised as one - confirmed by row counts, not just by the
  command succeeding without error.
- Time travel via VERSION AS OF queries a genuinely different, historical
  version of the table, including its schema at that point in time, not
  just a row-level filter on the current data.
- This is the kind of guarantee that matters in a real regulated,
  auditable domain like healthcare claims: you can reconstruct exactly
  what a record looked like at a specific past moment, which plain
  Parquet or CSV files cannot do without separately versioning entire
  file sets by hand.
