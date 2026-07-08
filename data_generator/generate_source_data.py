"""
MediTrack — Source data generator

Seeds the five Postgres source tables (patients, providers, claims,
prescriptions, appointments) with ~1M realistic, referentially-consistent
rows. This is the initial "bulk load" — separate from the ongoing CDC
change-driver script (drive_cdc_changes.py, Phase 2) that mutates rows
after this seed to generate live CDC events.

Usage:
    # Load straight into Postgres (uses PG* env vars, defaults match docker-compose.yml)
    python generate_source_data.py

    # Write CSVs to ./output/ instead of touching a database — useful for
    # validating row counts / referential integrity without a running stack
    python generate_source_data.py --dry-run

Row counts (fixed, not configurable via CLI on purpose — these numbers are
referenced in the project README and interview talking points):
    patients       50,000
    providers      10,000
    claims        500,000
    prescriptions 200,000
    appointments  300,000
"""

import argparse
import csv
import io
import os
import random
import sys
from datetime import datetime, timedelta, timezone

from faker import Faker
import psycopg2

SEED = 42
random.seed(SEED)
fake = Faker()
Faker.seed(SEED)

N_PATIENTS = 50_000
N_PROVIDERS = 10_000
N_CLAIMS = 500_000
N_PRESCRIPTIONS = 200_000
N_APPOINTMENTS = 300_000

BATCH_SIZE = 50_000

US_STATES = [
    "AL", "AK", "AZ", "AR", "CA", "CO", "CT", "DE", "FL", "GA", "HI", "ID",
    "IL", "IN", "IA", "KS", "KY", "LA", "ME", "MD", "MA", "MI", "MN", "MS",
    "MO", "MT", "NE", "NV", "NH", "NJ", "NM", "NY", "NC", "ND", "OH", "OK",
    "OR", "PA", "RI", "SC", "SD", "TN", "TX", "UT", "VT", "VA", "WA", "WV",
    "WI", "WY",
]

INSURANCE_PROVIDERS = [
    "Blue Cross Blue Shield", "UnitedHealthcare", "Aetna", "Cigna",
    "Humana", "Kaiser Permanente", "Anthem", "Molina Healthcare",
]

INSURANCE_PLAN_TYPES = ["HMO", "PPO", "EPO", "POS", "HDHP"]
PLAN_TYPE_WEIGHTS = [0.30, 0.35, 0.10, 0.10, 0.15]

SPECIALTIES = [
    "Family Medicine", "Internal Medicine", "Pediatrics", "Cardiology",
    "Orthopedics", "Dermatology", "Psychiatry", "OB/GYN",
    "Endocrinology", "Neurology", "Gastroenterology", "Oncology",
    "Radiology", "Emergency Medicine", "Ophthalmology",
]

DIAGNOSIS_CODES = [
    "E11.9", "I10", "J45.909", "M54.5", "F41.1", "F32.9", "K21.9", "M17.9",
    "N39.0", "J06.9", "E78.5", "I25.10", "G43.909", "M25.50", "R51",
    "Z00.00", "E66.9", "J02.9", "L20.9", "H52.4",
]

PROCEDURE_CODES = [
    "99213", "99214", "99203", "80053", "85025", "93000", "71046", "36415",
    "90471", "97110", "20610", "45378", "76700", "99396", "J1885",
]

CLAIM_STATUSES = ["submitted", "under_review", "approved", "denied", "paid", "resubmitted"]
CLAIM_STATUS_WEIGHTS = [0.06, 0.05, 0.10, 0.07, 0.68, 0.04]

DENIAL_REASONS = [
    "Prior authorization not obtained",
    "Service not covered under plan",
    "Duplicate claim submission",
    "Missing or invalid diagnosis code",
    "Provider out of network",
    "Timely filing limit exceeded",
]

PRESCRIPTION_STATUSES = ["active", "filled", "refill_requested", "expired", "cancelled"]
PRESCRIPTION_STATUS_WEIGHTS = [0.20, 0.45, 0.10, 0.20, 0.05]

MEDICATIONS = [
    ("Lisinopril", "10mg"), ("Metformin", "500mg"), ("Atorvastatin", "20mg"),
    ("Levothyroxine", "50mcg"), ("Amlodipine", "5mg"), ("Metoprolol", "25mg"),
    ("Omeprazole", "20mg"), ("Albuterol", "90mcg"), ("Sertraline", "50mg"),
    ("Gabapentin", "300mg"), ("Losartan", "50mg"), ("Amoxicillin", "500mg"),
    ("Hydrochlorothiazide", "25mg"), ("Simvastatin", "20mg"), ("Escitalopram", "10mg"),
]

APPOINTMENT_TYPES = ["new_patient", "follow_up", "annual_physical", "urgent_care", "telehealth"]
APPOINTMENT_TYPE_WEIGHTS = [0.10, 0.45, 0.15, 0.15, 0.15]

APPOINTMENT_STATUSES = ["scheduled", "completed", "cancelled", "no_show"]
APPOINTMENT_STATUS_WEIGHTS = [0.15, 0.70, 0.10, 0.05]

CANCELLATION_REASONS = [
    "Patient rescheduled", "Provider unavailable", "Insurance issue",
    "Patient no longer needs appointment", "Weather / travel disruption",
]

NOW = datetime.now(timezone.utc)
TWO_YEARS_AGO = NOW - timedelta(days=730)


def random_datetime_between(start, end):
    delta = end - start
    seconds = random.randint(0, int(delta.total_seconds()))
    return start + timedelta(seconds=seconds)


def weighted_choice(options, weights):
    return random.choices(options, weights=weights, k=1)[0]


def gen_patients(n):
    for _ in range(n):
        created = random_datetime_between(TWO_YEARS_AGO, NOW)
        updated = random_datetime_between(created, NOW)
        yield (
            fake.first_name(),
            fake.last_name(),
            fake.date_of_birth(minimum_age=0, maximum_age=95).isoformat(),
            weighted_choice(["male", "female", "other", "unspecified"], [0.48, 0.48, 0.02, 0.02]),
            fake.street_address(),
            fake.city(),
            random.choice(US_STATES),
            fake.postcode(),
            random.choice(INSURANCE_PROVIDERS),
            weighted_choice(INSURANCE_PLAN_TYPES, PLAN_TYPE_WEIGHTS),
            fake.bothify(text="MBR#########"),
            created.isoformat(),
            updated.isoformat(),
        )


def gen_providers(n):
    seen_npi = set()
    for _ in range(n):
        while True:
            npi = fake.numerify(text="##########")
            if npi not in seen_npi:
                seen_npi.add(npi)
                break
        created = random_datetime_between(TWO_YEARS_AGO, NOW)
        updated = random_datetime_between(created, NOW)
        yield (
            npi,
            fake.first_name(),
            fake.last_name(),
            random.choice(SPECIALTIES),
            fake.company() + " Medical Group",
            weighted_choice(["in_network", "out_of_network", "pending"], [0.80, 0.15, 0.05]),
            random.choice(US_STATES),
            random.random() < 0.85,
            created.isoformat(),
            updated.isoformat(),
        )


def gen_claims(n, n_patients, n_providers):
    for _ in range(n):
        claim_date = random_datetime_between(TWO_YEARS_AGO, NOW).date()
        created = datetime.combine(claim_date, datetime.min.time(), tzinfo=timezone.utc) + timedelta(hours=random.randint(0, 23))
        created = min(created, NOW)
        status = weighted_choice(CLAIM_STATUSES, CLAIM_STATUS_WEIGHTS)
        updated = random_datetime_between(created, NOW)

        billed = round(random.uniform(75, 8500), 2)
        if status in ("approved", "paid"):
            allowed = round(billed * random.uniform(0.55, 0.95), 2)
            paid = round(allowed * random.uniform(0.85, 1.0), 2) if status == "paid" else None
        elif status == "denied":
            allowed = 0.0
            paid = 0.0
        else:
            allowed = None
            paid = None

        denial_reason = random.choice(DENIAL_REASONS) if status == "denied" else None

        yield (
            random.randint(1, n_patients),
            random.randint(1, n_providers),
            claim_date.isoformat(),
            random.choice(DIAGNOSIS_CODES),
            random.choice(PROCEDURE_CODES),
            billed,
            allowed,
            paid,
            status,
            denial_reason,
            created.isoformat(),
            updated.isoformat(),
        )


def gen_prescriptions(n, n_patients, n_providers):
    for _ in range(n):
        prescribed_date = random_datetime_between(TWO_YEARS_AGO, NOW).date()
        created = datetime.combine(prescribed_date, datetime.min.time(), tzinfo=timezone.utc)
        updated = random_datetime_between(created, NOW)
        medication, dosage = random.choice(MEDICATIONS)
        refills_authorized = random.randint(0, 5)
        refills_used = random.randint(0, refills_authorized)
        status = weighted_choice(PRESCRIPTION_STATUSES, PRESCRIPTION_STATUS_WEIGHTS)

        yield (
            random.randint(1, n_patients),
            random.randint(1, n_providers),
            medication,
            dosage,
            random.choice([30, 60, 90]),
            refills_authorized,
            refills_used,
            prescribed_date.isoformat(),
            status,
            created.isoformat(),
            updated.isoformat(),
        )


def gen_appointments(n, n_patients, n_providers):
    for _ in range(n):
        scheduled_at = random_datetime_between(TWO_YEARS_AGO, NOW + timedelta(days=30))
        created = scheduled_at - timedelta(days=random.randint(1, 21))
        if created > NOW:
            created = NOW - timedelta(days=1)
        updated = random_datetime_between(created, NOW) if created < NOW else created

        if scheduled_at > NOW:
            status = "scheduled"
        else:
            status = weighted_choice(APPOINTMENT_STATUSES, APPOINTMENT_STATUS_WEIGHTS)

        cancellation_reason = random.choice(CANCELLATION_REASONS) if status == "cancelled" else None

        yield (
            random.randint(1, n_patients),
            random.randint(1, n_providers),
            scheduled_at.isoformat(),
            weighted_choice(APPOINTMENT_TYPES, APPOINTMENT_TYPE_WEIGHTS),
            status,
            cancellation_reason,
            created.isoformat(),
            updated.isoformat(),
        )


TABLES = {
    "patients": {
        "columns": [
            "first_name", "last_name", "date_of_birth", "gender", "address_line1",
            "city", "state", "zip_code", "insurance_provider", "insurance_plan_type",
            "member_id", "created_at", "updated_at",
        ],
        "generator": lambda: gen_patients(N_PATIENTS),
        "count": N_PATIENTS,
    },
    "providers": {
        "columns": [
            "npi_number", "first_name", "last_name", "specialty", "practice_name",
            "network_status", "state", "accepting_patients", "created_at", "updated_at",
        ],
        "generator": lambda: gen_providers(N_PROVIDERS),
        "count": N_PROVIDERS,
    },
    "claims": {
        "columns": [
            "patient_id", "provider_id", "claim_date", "diagnosis_code", "procedure_code",
            "billed_amount", "allowed_amount", "paid_amount", "status", "denial_reason",
            "created_at", "updated_at",
        ],
        "generator": lambda: gen_claims(N_CLAIMS, N_PATIENTS, N_PROVIDERS),
        "count": N_CLAIMS,
    },
    "prescriptions": {
        "columns": [
            "patient_id", "provider_id", "medication_name", "dosage", "quantity",
            "refills_authorized", "refills_used", "prescribed_date", "status",
            "created_at", "updated_at",
        ],
        "generator": lambda: gen_prescriptions(N_PRESCRIPTIONS, N_PATIENTS, N_PROVIDERS),
        "count": N_PRESCRIPTIONS,
    },
    "appointments": {
        "columns": [
            "patient_id", "provider_id", "scheduled_at", "appointment_type", "status",
            "cancellation_reason", "created_at", "updated_at",
        ],
        "generator": lambda: gen_appointments(N_APPOINTMENTS, N_PATIENTS, N_PROVIDERS),
        "count": N_APPOINTMENTS,
    },
}

TABLE_ORDER = ["patients", "providers", "claims", "prescriptions", "appointments"]


def rows_to_csv_buffer(rows_batch):
    buf = io.StringIO()
    writer = csv.writer(buf)
    for row in rows_batch:
        writer.writerow(["" if v is None else v for v in row])
    buf.seek(0)
    return buf


def load_table_to_postgres(conn, table_name, columns, row_generator, total):
    batch = []
    loaded = 0
    with conn.cursor() as cur:
        for row in row_generator:
            batch.append(row)
            if len(batch) >= BATCH_SIZE:
                buf = rows_to_csv_buffer(batch)
                cur.copy_expert(
                    f"COPY meditrack.{table_name} ({', '.join(columns)}) FROM STDIN WITH (FORMAT csv)",
                    buf,
                )
                loaded += len(batch)
                print(f"  {table_name}: {loaded:,} / {total:,} rows loaded", flush=True)
                batch = []
        if batch:
            buf = rows_to_csv_buffer(batch)
            cur.copy_expert(
                f"COPY meditrack.{table_name} ({', '.join(columns)}) FROM STDIN WITH (FORMAT csv)",
                buf,
            )
            loaded += len(batch)
            print(f"  {table_name}: {loaded:,} / {total:,} rows loaded", flush=True)
    conn.commit()


def write_table_to_csv(output_dir, table_name, columns, row_generator, total):
    path = os.path.join(output_dir, f"{table_name}.csv")
    loaded = 0
    with open(path, "w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(columns)
        for row in row_generator:
            writer.writerow(["" if v is None else v for v in row])
            loaded += 1
            if loaded % BATCH_SIZE == 0:
                print(f"  {table_name}: {loaded:,} / {total:,} rows written", flush=True)
    print(f"  {table_name}: {loaded:,} / {total:,} rows written -> {path}", flush=True)


def get_pg_connection():
    return psycopg2.connect(
        host=os.environ.get("PGHOST", "localhost"),
        port=os.environ.get("PGPORT", "5432"),
        dbname=os.environ.get("PGDATABASE", "meditrack"),
        user=os.environ.get("PGUSER", "meditrack"),
        password=os.environ.get("PGPASSWORD", "meditrack_dev_pw"),
    )


def main():
    parser = argparse.ArgumentParser(description="Seed MediTrack source data")
    parser.add_argument("--dry-run", action="store_true", help="Write CSVs to ./output/ instead of loading into Postgres")
    parser.add_argument("--output-dir", default="output", help="Directory for CSV output when --dry-run is set (default: ./output)")
    args = parser.parse_args()

    print(f"MediTrack data generator — seed={SEED}")
    for name in TABLE_ORDER:
        print(f"  planned: {name:<15} {TABLES[name]['count']:>8,} rows")
    print()

    if args.dry_run:
        os.makedirs(args.output_dir, exist_ok=True)
        for name in TABLE_ORDER:
            spec = TABLES[name]
            write_table_to_csv(args.output_dir, name, spec["columns"], spec["generator"](), spec["count"])
        print("\nDry run complete. CSVs written to", args.output_dir)
        return

    conn = get_pg_connection()
    try:
        for name in TABLE_ORDER:
            spec = TABLES[name]
            print(f"Loading {name}...")
            load_table_to_postgres(conn, name, spec["columns"], spec["generator"](), spec["count"])
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()

    print("\nSeed complete.")


if __name__ == "__main__":
    sys.exit(main())
