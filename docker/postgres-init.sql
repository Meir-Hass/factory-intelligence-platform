-- =============================================================================
-- Factory Intelligence Platform – PostgreSQL Schema
-- Run automatically by docker-entrypoint-initdb.d on first container start.
-- =============================================================================

-- ─── Extensions ──────────────────────────────────────────────────────────────
CREATE EXTENSION IF NOT EXISTS "pgcrypto";  -- for gen_random_uuid()

-- ─── Replication user (used by slave for streaming replication) ───────────────
DO $$
BEGIN
  IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'replicator') THEN
    CREATE ROLE replicator WITH REPLICATION LOGIN PASSWORD 'repl_secret';
  END IF;
END $$;

-- =============================================================================
-- machine_metrics
-- Time-series table: one row per MachineMetrics snapshot.
-- batch_id has a UNIQUE constraint to enforce idempotent inserts.
-- =============================================================================
CREATE TABLE IF NOT EXISTS machine_metrics (
    id              BIGSERIAL PRIMARY KEY,

    -- Identifies which transmission batch this row came from.
    -- UNIQUE ensures a re-delivered Kafka message is safely ignored.
    batch_id        VARCHAR(255) NOT NULL,

    machine_id      INT          NOT NULL,
    captured_at     TIMESTAMPTZ  NOT NULL,   -- timestamp from edge node
    ingested_at     TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    state           VARCHAR(50)  NOT NULL,   -- RUNNING | IDLE | FAULT | MAINTENANCE | OFFLINE
    error_code      VARCHAR(50),             -- NULL when not faulted
    cycle_count     INT          NOT NULL DEFAULT 0,

    -- JSONB column for flexible sensor readings (temperature, pressure, …).
    -- Example: {"temperature": 385.5, "spindle_speed": 3020.0}
    sensor_readings JSONB        NOT NULL DEFAULT '{}'
);

-- Partial unique index: only one row per (batch_id, machine_id) pair.
-- This is the idempotency guard described in the design.
CREATE UNIQUE INDEX IF NOT EXISTS uq_batch_machine
    ON machine_metrics (batch_id, machine_id);

-- Index on machine_id + captured_at to speed up per-machine time-series queries.
CREATE INDEX IF NOT EXISTS idx_metrics_machine_time
    ON machine_metrics (machine_id, captured_at DESC);

-- Index used by the analytics engine to scan recent data across all machines.
CREATE INDEX IF NOT EXISTS idx_metrics_ingested
    ON machine_metrics (ingested_at DESC);

-- =============================================================================
-- maintenance_logs
-- Free-text notes added by maintenance technicians via the Dashboard API.
-- =============================================================================
CREATE TABLE IF NOT EXISTS maintenance_logs (
    id          BIGSERIAL   PRIMARY KEY,
    machine_id  INT         NOT NULL,
    log_entry   TEXT        NOT NULL,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    created_by  VARCHAR(255)            -- userId of the technician
);

CREATE INDEX IF NOT EXISTS idx_logs_machine
    ON maintenance_logs (machine_id, created_at DESC);

-- =============================================================================
-- users
-- Persisted user accounts (mirrors UserDatabaseManagement in-memory store).
-- Added for completeness; UserDatabaseManagement may still operate in-memory.
-- =============================================================================
CREATE TABLE IF NOT EXISTS users (
    user_id     VARCHAR(50)  PRIMARY KEY,
    username    VARCHAR(100) NOT NULL UNIQUE,
    password    VARCHAR(255) NOT NULL,   -- bcrypt hash in production
    role        VARCHAR(50)  NOT NULL,
    email       VARCHAR(255),
    full_name   VARCHAR(255),
    facility_id VARCHAR(100),
    active      BOOLEAN      NOT NULL DEFAULT TRUE,
    created_at  TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    last_login  TIMESTAMPTZ
);

-- =============================================================================
-- analytics_results
-- Stores the latest output of each analytics pass so the Dashboard API can
-- serve cached results without re-running heavy queries.
-- =============================================================================
CREATE TABLE IF NOT EXISTS analytics_results (
    id            BIGSERIAL    PRIMARY KEY,
    machine_id    INT          NOT NULL,
    computed_at   TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    result_type   VARCHAR(50)  NOT NULL,   -- ANOMALY | PREDICTION | DRIFT | CAPACITY
    result_data   JSONB        NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_analytics_machine_type
    ON analytics_results (machine_id, result_type, computed_at DESC);

-- =============================================================================
-- Seed: default admin account  (password: admin123)
-- Replace with a properly hashed password before production use.
-- =============================================================================
INSERT INTO users (user_id, username, password, role, full_name, active)
VALUES ('USER-0001', 'admin', 'admin123', 'ADMIN', 'System Administrator', TRUE)
ON CONFLICT (user_id) DO NOTHING;
