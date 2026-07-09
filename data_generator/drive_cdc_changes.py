"""
MediTrack — CDC change driver

The bulk seed (generate_source_data.py) only produces Debezium's initial
snapshot — there's nothing to stream after that. This script is what
actually generates ongoing CDC events: it applies realistic UPDATEs to
existing rows (claim status transitions, address changes, refill status,
etc.), each one committed as its own transaction so Debezium/WAL emits a
distinct change event per update.

Two ways to run it:

    # One-shot batch — apply N updates per entity type, then exit.
    # Good for a single demo burst you can immediately inspect in Kafka.
    python drive_cdc_changes.py --batch-size 200

    # Continuous — keep applying small batches on an interval, simulating
    # a live system. Good for a recorded demo / screen capture.
    python drive_cdc_changes.py --continuous --interval 5 --batch-size 20

    # Validate the transition logic itself with no database at all —
    # run this before pointing the script at real Postgres.
    python drive_cdc_changes.py --self-test
"""

import argparse
import os
import random
import sys
import time
from datetime import datetime, timezone

import psycopg2
import psycopg2.extras

random.seed()  # intentionally NOT the fixed seed — mutations should vary run to run


# ---------------------------------------------------------------------------
# Pure transition logic — no DB dependency, so it can be validated with
# --self-test against synthetic rows before ever touching Postgres.
# ---------------------------------------------------------------------------

CLAIM_TRANSITIONS = {
    "submitted": ["under_review"],
    "under_review": ["approved", "denied"],
    "approved": ["paid"],
    "denied": ["resubmitted"],
    "resubmitted": ["under_review"],
    # "paid" is terminal — no further transition
}

DENIAL_REASONS = [
    "Prior authorization not obtained",
    "Service not covered under plan",
    "Duplicate claim submission",
    "Missing or invalid diagnosis code",
    "Provider out of network",
    "Timely filing limit exceeded",
]


def next_claim_state(row):
    """Given a claim row (dict with at least status/billed_amount/allowed_amount),
    return (new_status, extra_fields_dict) or None if the claim is terminal."""
    options = CLAIM_TRANSITIONS.get(row["status"])
    if not options:
        return None
    new_status = random.choice(options)
    extra = {}
    if new_status == "approved":
        allowed = round(row["billed_amount"] * random.uniform(0.55, 0.95), 2)
        extra["allowed_amount"] = allowed
    elif new_status == "paid":
        allowed = row.get("allowed_amount") or round(row["billed_amount"] * 0.75, 2)
        extra["paid_amount"] = round(allowed * random.uniform(0.85, 1.0), 2)
    elif new_status == "denied":
        extra["allowed_amount"] = 0.0
        extra["paid_amount"] = 0.0
        extra["denial_reason"] = random.choice(DENIAL_REASONS)
    elif new_status == "resubmitted":
        extra["denial_reason"] = None
    return new_status, extra


PRESCRIPTION_TRANSITIONS = {
    "active": ["filled", "expired", "cancelled"],
    "filled": ["refill_requested", "expired"],
    "refill_requested": ["filled", "expired"],
    # "expired" / "cancelled" are terminal
}


def next_prescription_state(row):
    options = PRESCRIPTION_TRANSITIONS.get(row["status"])
    if not options:
        return None
    new_status = random.choice(options)
    extra = {}
    if new_status == "filled" and row["status"] == "refill_requested":
        if row["refills_used"] < row["refills_authorized"]:
            extra["refills_used"] = row["refills_used"] + 1
    return new_status, extra


def next_appointment_state(row, now=None):
    """Only appointments whose scheduled_at has passed are eligible to
    resolve from 'scheduled' into a terminal outcome."""
    now = now or datetime.now(timezone.utc)
    if row["status"] != "scheduled":
        return None
    if row["scheduled_at"] > now:
        return None  # still in the future — nothing to transition yet
    new_status = random.choices(
        ["completed", "cancelled", "no_show"],
        weights=[0.80, 0.13, 0.07],
        k=1,
    )[0]
    extra = {}
    if new_status == "cancelled":
        extra["cancellation_reason"] = random.choice([
            "Patient rescheduled", "Provider unavailable", "Insurance issue",
            "Patient no longer needs appointment", "Weather / travel disruption",
        ])
    return new_status, extra


PATIENT_MUTATION_KINDS = ["address_change", "insurance_change"]

US_STATES = ["CA", "TX", "NY", "FL", "WA", "IL", "OH", "PA", "GA", "NC"]
INSURANCE_PROVIDERS = [
    "Blue Cross Blue Shield", "UnitedHealthcare", "Aetna", "Cigna",
    "Humana", "Kaiser Permanente", "Anthem", "Molina Healthcare",
]
INSURANCE_PLAN_TYPES = ["HMO", "PPO", "EPO", "POS", "HDHP"]


def next_patient_mutation():
    """Patients don't have a state machine — just periodic real-world
    changes. Returns (kind, fields_dict)."""
    kind = random.choice(PATIENT_MUTATION_KINDS)
    if kind == "address_change":
        return kind, {
            "address_line1": f"{random.randint(100, 9999)} {random.choice(['Main St', 'Oak Ave', 'Elm Dr', 'Park Blvd'])}",
            "state": random.choice(US_STATES),
        }
    return kind, {
        "insurance_provider": random.choice(INSURANCE_PROVIDERS),
        "insurance_plan_type": random.choice(INSURANCE_PLAN_TYPES),
    }


PROVIDER_NETWORK_TRANSITIONS = {
    "pending": ["in_network", "out_of_network"],
    "in_network": ["out_of_network"],
    "out_of_network": ["in_network", "pending"],
}


def next_provider_mutation(row):
    options = PROVIDER_NETWORK_TRANSITIONS.get(row["network_status"], ["in_network"])
    return random.choice(options)


# ---------------------------------------------------------------------------
# Self-test — exercises the pure logic above against synthetic rows.
# No database required. This is the quality gate: run this before ever
# pointing the script at a real Postgres instance.
# ---------------------------------------------------------------------------

def self_test():
    failures = []

    # Claims: every non-terminal status must reach a valid next state, and
    # money fields must stay internally consistent.
    for status in CLAIM_TRANSITIONS:
        row = {"status": status, "billed_amount": 1000.0, "allowed_amount": None}
        result = next_claim_state(row)
        if result is None:
            failures.append(f"claim status '{status}' should be able to transition but got None")
            continue
        new_status, extra = result
        if new_status not in ["submitted", "under_review", "approved", "denied", "paid", "resubmitted"]:
            failures.append(f"claim '{status}' -> invalid status '{new_status}'")
        if new_status == "paid" and "paid_amount" in extra:
            if extra["paid_amount"] > row["billed_amount"]:
                failures.append(f"claim '{status}' -> paid_amount exceeds billed_amount")
    if next_claim_state({"status": "paid", "billed_amount": 1000.0}) is not None:
        failures.append("claim status 'paid' is terminal but produced a transition")

    # Prescriptions: refills_used must never exceed refills_authorized after mutation
    row = {"status": "refill_requested", "refills_used": 2, "refills_authorized": 3}
    result = next_prescription_state(row)
    if result:
        new_status, extra = result
        used = extra.get("refills_used", row["refills_used"])
        if used > row["refills_authorized"]:
            failures.append("prescription refills_used exceeded refills_authorized")

    row_maxed = {"status": "refill_requested", "refills_used": 3, "refills_authorized": 3}
    result = next_prescription_state(row_maxed)
    if result:
        new_status, extra = result
        if extra.get("refills_used", row_maxed["refills_used"]) > row_maxed["refills_authorized"]:
            failures.append("prescription allowed refills_used to exceed cap when already maxed")

    for status in ["expired", "cancelled"]:
        if next_prescription_state({"status": status, "refills_used": 0, "refills_authorized": 3}) is not None:
            failures.append(f"prescription status '{status}' is terminal but produced a transition")

    # Appointments: future appointments must never transition
    from datetime import timedelta
    now = datetime.now(timezone.utc)
    future_row = {"status": "scheduled", "scheduled_at": now + timedelta(days=5)}
    if next_appointment_state(future_row, now=now) is not None:
        failures.append("future appointment was allowed to transition")

    past_row = {"status": "scheduled", "scheduled_at": now - timedelta(days=1)}
    if next_appointment_state(past_row, now=now) is None:
        failures.append("past scheduled appointment should be eligible to transition but got None")

    non_scheduled_row = {"status": "completed", "scheduled_at": now - timedelta(days=1)}
    if next_appointment_state(non_scheduled_row, now=now) is not None:
        failures.append("non-'scheduled' appointment should never transition again")

    # Providers: transition must always land in a different, valid status
    for status in PROVIDER_NETWORK_TRANSITIONS:
        new_status = next_provider_mutation({"network_status": status})
        if new_status not in ["in_network", "out_of_network", "pending"]:
            failures.append(f"provider '{status}' -> invalid status '{new_status}'")

    # Patients: mutation always returns a known kind with non-empty fields
    for _ in range(20):
        kind, fields = next_patient_mutation()
        if kind not in PATIENT_MUTATION_KINDS or not fields:
            failures.append(f"patient mutation produced invalid kind/fields: {kind}, {fields}")

    if failures:
        print(f"SELF-TEST FAILED — {len(failures)} issue(s):")
        for f in failures:
            print(f"  - {f}")
        return False

    print("SELF-TEST PASSED — all transition logic checks succeeded.")
    return True


# ---------------------------------------------------------------------------
# Database-driving logic
# ---------------------------------------------------------------------------

def get_pg_connection():
    return psycopg2.connect(
        host=os.environ.get("PGHOST", "localhost"),
        port=os.environ.get("PGPORT", "5432"),
        dbname=os.environ.get("PGDATABASE", "meditrack"),
        user=os.environ.get("PGUSER", "meditrack"),
        password=os.environ.get("PGPASSWORD", "meditrack_dev_pw"),
    )


def mutate_claims(conn, batch_size):
    updated = 0
    with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
        cur.execute(
            """
            SELECT claim_id, status, billed_amount, allowed_amount
            FROM meditrack.claims
            WHERE status != 'paid'
            ORDER BY random()
            LIMIT %s
            """,
            (batch_size,),
        )
        rows = cur.fetchall()

    for row in rows:
        row["billed_amount"] = float(row["billed_amount"])
        row["allowed_amount"] = float(row["allowed_amount"]) if row["allowed_amount"] is not None else None
        result = next_claim_state(row)
        if result is None:
            continue
        new_status, extra = result
        set_clauses = ["status = %s", "updated_at = now()"]
        params = [new_status]
        for col, val in extra.items():
            set_clauses.append(f"{col} = %s")
            params.append(val)
        params.append(row["claim_id"])
        with conn.cursor() as cur:
            cur.execute(
                f"UPDATE meditrack.claims SET {', '.join(set_clauses)} WHERE claim_id = %s",
                params,
            )
        conn.commit()
        updated += 1
    return updated


def mutate_prescriptions(conn, batch_size):
    updated = 0
    with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
        cur.execute(
            """
            SELECT prescription_id, status, refills_used, refills_authorized
            FROM meditrack.prescriptions
            WHERE status IN ('active', 'filled', 'refill_requested')
            ORDER BY random()
            LIMIT %s
            """,
            (batch_size,),
        )
        rows = cur.fetchall()

    for row in rows:
        result = next_prescription_state(row)
        if result is None:
            continue
        new_status, extra = result
        set_clauses = ["status = %s", "updated_at = now()"]
        params = [new_status]
        for col, val in extra.items():
            set_clauses.append(f"{col} = %s")
            params.append(val)
        params.append(row["prescription_id"])
        with conn.cursor() as cur:
            cur.execute(
                f"UPDATE meditrack.prescriptions SET {', '.join(set_clauses)} WHERE prescription_id = %s",
                params,
            )
        conn.commit()
        updated += 1
    return updated


def mutate_appointments(conn, batch_size):
    updated = 0
    with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
        cur.execute(
            """
            SELECT appointment_id, status, scheduled_at
            FROM meditrack.appointments
            WHERE status = 'scheduled' AND scheduled_at <= now()
            ORDER BY random()
            LIMIT %s
            """,
            (batch_size,),
        )
        rows = cur.fetchall()

    for row in rows:
        result = next_appointment_state(row)
        if result is None:
            continue
        new_status, extra = result
        set_clauses = ["status = %s", "updated_at = now()"]
        params = [new_status]
        for col, val in extra.items():
            set_clauses.append(f"{col} = %s")
            params.append(val)
        params.append(row["appointment_id"])
        with conn.cursor() as cur:
            cur.execute(
                f"UPDATE meditrack.appointments SET {', '.join(set_clauses)} WHERE appointment_id = %s",
                params,
            )
        conn.commit()
        updated += 1
    return updated


def mutate_patients(conn, batch_size):
    updated = 0
    with conn.cursor() as cur:
        cur.execute(
            "SELECT patient_id FROM meditrack.patients ORDER BY random() LIMIT %s",
            (batch_size,),
        )
        ids = [r[0] for r in cur.fetchall()]

    for patient_id in ids:
        _, fields = next_patient_mutation()
        set_clauses = [f"{col} = %s" for col in fields] + ["updated_at = now()"]
        params = list(fields.values()) + [patient_id]
        with conn.cursor() as cur:
            cur.execute(
                f"UPDATE meditrack.patients SET {', '.join(set_clauses)} WHERE patient_id = %s",
                params,
            )
        conn.commit()
        updated += 1
    return updated


def mutate_providers(conn, batch_size):
    updated = 0
    with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
        cur.execute(
            "SELECT provider_id, network_status FROM meditrack.providers ORDER BY random() LIMIT %s",
            (batch_size,),
        )
        rows = cur.fetchall()

    for row in rows:
        new_status = next_provider_mutation(row)
        with conn.cursor() as cur:
            cur.execute(
                "UPDATE meditrack.providers SET network_status = %s, updated_at = now() WHERE provider_id = %s",
                (new_status, row["provider_id"]),
            )
        conn.commit()
        updated += 1
    return updated


MUTATORS = {
    "claims": mutate_claims,
    "prescriptions": mutate_prescriptions,
    "appointments": mutate_appointments,
    "patients": mutate_patients,
    "providers": mutate_providers,
}


def run_batch(conn, entities, batch_size):
    totals = {}
    for name in entities:
        totals[name] = MUTATORS[name](conn, batch_size)
    return totals


def main():
    parser = argparse.ArgumentParser(description="Drive ongoing CDC changes against MediTrack Postgres")
    parser.add_argument("--self-test", action="store_true", help="Run pure-logic validation with no database")
    parser.add_argument("--batch-size", type=int, default=50, help="Rows to mutate per entity per batch")
    parser.add_argument("--continuous", action="store_true", help="Keep running batches on an interval")
    parser.add_argument("--interval", type=int, default=5, help="Seconds between batches when --continuous")
    parser.add_argument(
        "--entities",
        default="claims,prescriptions,appointments,patients,providers",
        help="Comma-separated list of entities to mutate",
    )
    args = parser.parse_args()

    if args.self_test:
        ok = self_test()
        sys.exit(0 if ok else 1)

    entities = [e.strip() for e in args.entities.split(",") if e.strip()]
    for e in entities:
        if e not in MUTATORS:
            print(f"Unknown entity '{e}'. Valid options: {list(MUTATORS.keys())}")
            sys.exit(1)

    conn = get_pg_connection()
    try:
        while True:
            totals = run_batch(conn, entities, args.batch_size)
            ts = datetime.now().strftime("%H:%M:%S")
            summary = ", ".join(f"{k}={v}" for k, v in totals.items())
            print(f"[{ts}] batch applied — {summary}")
            if not args.continuous:
                break
            time.sleep(args.interval)
    finally:
        conn.close()


if __name__ == "__main__":
    sys.exit(main())
