-- =====================================================================
-- Airflow's own metadata database -- kept separate from the application
-- database (meditrack) rather than sharing it. Orchestration metadata
-- and application data shouldn't live in the same database.
-- =====================================================================
CREATE DATABASE airflow;

-- =====================================================================
-- MediTrack — Healthcare Claims Processing Platform
-- Source schema for CDC capture via Debezium
-- =====================================================================

CREATE SCHEMA IF NOT EXISTS meditrack;
SET search_path TO meditrack;

-- ---------------------------------------------------------------------
-- patients
-- CDC events: address updates, insurance changes
-- ---------------------------------------------------------------------
CREATE TABLE patients (
    patient_id          BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    first_name          VARCHAR(100)  NOT NULL,
    last_name           VARCHAR(100)  NOT NULL,
    date_of_birth       DATE          NOT NULL,
    gender              VARCHAR(20)   NOT NULL CHECK (gender IN ('male', 'female', 'other', 'unspecified')),
    address_line1       VARCHAR(200)  NOT NULL,
    city                VARCHAR(100)  NOT NULL,
    state               VARCHAR(2)    NOT NULL,
    zip_code            VARCHAR(10)   NOT NULL,
    insurance_provider  VARCHAR(100)  NOT NULL,
    insurance_plan_type VARCHAR(50)   NOT NULL CHECK (insurance_plan_type IN ('HMO', 'PPO', 'EPO', 'POS', 'HDHP')),
    member_id           VARCHAR(50)   NOT NULL,
    created_at          TIMESTAMPTZ   NOT NULL DEFAULT now(),
    updated_at          TIMESTAMPTZ   NOT NULL DEFAULT now()
);

ALTER TABLE patients REPLICA IDENTITY FULL;

-- ---------------------------------------------------------------------
-- providers
-- CDC events: network status changes, specialty changes
-- ---------------------------------------------------------------------
CREATE TABLE providers (
    provider_id         BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    npi_number          VARCHAR(10)   NOT NULL UNIQUE,
    first_name          VARCHAR(100)  NOT NULL,
    last_name           VARCHAR(100)  NOT NULL,
    specialty           VARCHAR(100)  NOT NULL,
    practice_name       VARCHAR(200),
    network_status      VARCHAR(20)   NOT NULL CHECK (network_status IN ('in_network', 'out_of_network', 'pending')),
    state               VARCHAR(2)    NOT NULL,
    accepting_patients  BOOLEAN       NOT NULL DEFAULT true,
    created_at          TIMESTAMPTZ   NOT NULL DEFAULT now(),
    updated_at          TIMESTAMPTZ   NOT NULL DEFAULT now()
);

ALTER TABLE providers REPLICA IDENTITY FULL;

-- ---------------------------------------------------------------------
-- claims
-- CDC events: status transitions (submitted -> under_review -> approved/denied -> paid)
-- ---------------------------------------------------------------------
CREATE TABLE claims (
    claim_id            BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    patient_id          BIGINT        NOT NULL REFERENCES patients(patient_id),
    provider_id         BIGINT        NOT NULL REFERENCES providers(provider_id),
    claim_date          DATE          NOT NULL,
    diagnosis_code      VARCHAR(10)   NOT NULL,
    procedure_code      VARCHAR(10)   NOT NULL,
    billed_amount       NUMERIC(10,2) NOT NULL CHECK (billed_amount >= 0),
    allowed_amount      NUMERIC(10,2) CHECK (allowed_amount >= 0),
    paid_amount         NUMERIC(10,2) CHECK (paid_amount >= 0),
    status              VARCHAR(20)   NOT NULL DEFAULT 'submitted'
                            CHECK (status IN ('submitted', 'under_review', 'approved', 'denied', 'paid', 'resubmitted')),
    denial_reason       VARCHAR(200),
    created_at          TIMESTAMPTZ   NOT NULL DEFAULT now(),
    updated_at          TIMESTAMPTZ   NOT NULL DEFAULT now()
);

ALTER TABLE claims REPLICA IDENTITY FULL;

-- ---------------------------------------------------------------------
-- prescriptions
-- CDC events: refill status, dosage changes
-- ---------------------------------------------------------------------
CREATE TABLE prescriptions (
    prescription_id     BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    patient_id          BIGINT        NOT NULL REFERENCES patients(patient_id),
    provider_id         BIGINT        NOT NULL REFERENCES providers(provider_id),
    medication_name     VARCHAR(200)  NOT NULL,
    dosage              VARCHAR(50)   NOT NULL,
    quantity            INT           NOT NULL CHECK (quantity > 0),
    refills_authorized  INT           NOT NULL DEFAULT 0 CHECK (refills_authorized >= 0),
    refills_used        INT           NOT NULL DEFAULT 0 CHECK (refills_used >= 0),
    prescribed_date     DATE          NOT NULL,
    status              VARCHAR(20)   NOT NULL DEFAULT 'active'
                            CHECK (status IN ('active', 'filled', 'refill_requested', 'expired', 'cancelled')),
    created_at          TIMESTAMPTZ   NOT NULL DEFAULT now(),
    updated_at          TIMESTAMPTZ   NOT NULL DEFAULT now()
);

ALTER TABLE prescriptions REPLICA IDENTITY FULL;

-- ---------------------------------------------------------------------
-- appointments
-- CDC events: scheduled -> completed -> cancelled
-- ---------------------------------------------------------------------
CREATE TABLE appointments (
    appointment_id      BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    patient_id          BIGINT        NOT NULL REFERENCES patients(patient_id),
    provider_id         BIGINT        NOT NULL REFERENCES providers(provider_id),
    scheduled_at         TIMESTAMPTZ  NOT NULL,
    appointment_type    VARCHAR(50)   NOT NULL CHECK (appointment_type IN ('new_patient', 'follow_up', 'annual_physical', 'urgent_care', 'telehealth')),
    status               VARCHAR(20)  NOT NULL DEFAULT 'scheduled'
                            CHECK (status IN ('scheduled', 'completed', 'cancelled', 'no_show')),
    cancellation_reason  VARCHAR(200),
    created_at           TIMESTAMPTZ  NOT NULL DEFAULT now(),
    updated_at           TIMESTAMPTZ  NOT NULL DEFAULT now()
);

ALTER TABLE appointments REPLICA IDENTITY FULL;

-- ---------------------------------------------------------------------
-- Indexes to support common query/join patterns downstream
-- ---------------------------------------------------------------------
CREATE INDEX idx_claims_patient_id   ON claims(patient_id);
CREATE INDEX idx_claims_provider_id  ON claims(provider_id);
CREATE INDEX idx_claims_status       ON claims(status);
CREATE INDEX idx_prescriptions_patient_id ON prescriptions(patient_id);
CREATE INDEX idx_appointments_patient_id  ON appointments(patient_id);
CREATE INDEX idx_appointments_provider_id ON appointments(provider_id);

-- ---------------------------------------------------------------------
-- Publication for Debezium's pgoutput plugin
-- ---------------------------------------------------------------------
CREATE PUBLICATION meditrack_publication FOR TABLE
    meditrack.patients,
    meditrack.providers,
    meditrack.claims,
    meditrack.prescriptions,
    meditrack.appointments;
