CREATE TABLE IF NOT EXISTS student_status_audit (
    audit_id     SERIAL PRIMARY KEY,
    event_id     UUID UNIQUE NOT NULL,   -- the UNIQUE constraint is what makes the consumer idempotent
    student_id   INT NOT NULL,
    email        TEXT NOT NULL,
    old_status   TEXT NOT NULL,
    new_status   TEXT NOT NULL,
    occurred_at  TIMESTAMPTZ NOT NULL,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT now()
);