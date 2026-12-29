CREATE SCHEMA staging;
CREATE SCHEMA rpt;

-- Staging: raw copies, emptied on every run
CREATE TABLE staging.students (
    student_id INT, email TEXT, status TEXT
);
CREATE TABLE staging.status_history (
    history_id INT, student_id INT, old_status TEXT, new_status TEXT, changed_at TIMESTAMPTZ
);

-- Reporting: the clean tables people query
CREATE TABLE rpt.dim_student (
    student_id     INT PRIMARY KEY,
    email          TEXT,
    current_status TEXT,
    updated_at     TIMESTAMPTZ DEFAULT now()
);
CREATE TABLE rpt.fact_status_change (
    history_id  INT PRIMARY KEY,
    student_id  INT,
    old_status  TEXT,
    new_status  TEXT,
    changed_at  TIMESTAMPTZ
);

-- Audit of each batch run
CREATE TABLE rpt.etl_run (
    run_id        SERIAL PRIMARY KEY,
    started_at    TIMESTAMPTZ DEFAULT now(),
    finished_at   TIMESTAMPTZ,
    status        TEXT NOT NULL,
    students_read INT,
    history_read  INT,
    facts_added   INT,
    error         TEXT
);