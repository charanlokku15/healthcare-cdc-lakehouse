# Gold Layer Verification

Confirms the Gold layer produces correct, real business aggregates from
Silver, and specifically that the is_valid DQ flag from Silver actually
gets used to protect Gold from bad data, not just stored and ignored.

## What Gold contains

Three tables, each built from Silver filtered to is_valid = true:

- gold.claims_by_status: claim volume and dollar totals by status
- gold.provider_performance: per-provider claim approval/denial rates
  and appointment completion rates
- gold.patient_journey: per-patient claim/prescription/appointment summary

## Result

meditrack.gold.claims_by_status: 6 rows
meditrack.gold.provider_performance: 10,000 rows
meditrack.gold.patient_journey: 49,999 rows

provider_performance at exactly 10,000 matches every provider in the
system, including providers with zero claims (kept via LEFT JOIN plus
COALESCE(..., 0) rather than dropped).

patient_journey at 49,999, one short of the full 50,000 patients, is not
a bug. Patient 2 was deliberately flagged invalid_state in the Silver DQ
verification test, and patient_journey is built from valid_patients, a
view filtered to is_valid = true. Confirmed directly:

  SELECT patient_id FROM meditrack.gold.patient_journey WHERE patient_id = 2;
  -- 0 rows returned

This is the actual payoff of the DQ flagging work: a known-bad patient
record is automatically excluded from business-facing aggregates rather
than silently skewing them, with no special-case code required anywhere
in the Gold job itself.

## Spot-checked business numbers

Query: SELECT * FROM meditrack.gold.claims_by_status;

  status         claim_count   total_billed        total_paid          pct_of_all_claims
  paid           340,170       1,455,860,942.57    1,009,490,406.06    68.0%
  approved       49,769        213,670,748.61      NULL                10.0%
  denied         35,035        150,160,453.76      0.00                7.0%
  submitted      30,073        129,096,859.06      NULL                6.0%
  under_review   25,039        107,281,504.75       NULL               5.0%
  resubmitted    19,913        85,372,538.75        0.00               4.0%

Distribution matches what's been consistent since Phase 1's original seed
weights, confirming nothing got skewed or double-counted across the full
Bronze -> Silver -> Gold pipeline.

Query: SELECT provider_id, first_name, last_name, total_claims,
       approval_rate_pct, denial_rate_pct, appointment_completion_rate_pct
       FROM meditrack.gold.provider_performance
       ORDER BY total_claims DESC LIMIT 5;

Real variation across providers (approval rates from about 4% to 20%,
denial rates from about 2.5% to 6.4%), not a flat, suspiciously uniform
result, which would have suggested a join or grouping bug.

## What this confirms

- Three-way joins (claims + appointments + patients/providers) via CTEs
  resolve correctly, including providers/patients with no activity in one
  or more source tables.
- The is_valid DQ flag has a real, working downstream effect. It isn't
  a column that exists but goes unused.
- Business numbers are internally consistent with every earlier layer:
  same claim-status distribution seen since the original data generator,
  same total row counts (minus exactly the one deliberately-flagged
  patient).
