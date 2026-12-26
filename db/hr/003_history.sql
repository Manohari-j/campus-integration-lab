CREATE TABLE IF NOT EXISTS student_status_history (
    history_id      SERIAL PRIMARY KEY,
    kafka_partition INT         NOT NULL,
    kafka_offset    BIGINT      NOT NULL,
    student_id      INT,
    email           TEXT,
    old_status      TEXT,
    new_status      TEXT,
    changed_at      TIMESTAMPTZ,
    processed_at    TIMESTAMPTZ DEFAULT now(),
    UNIQUE (kafka_partition, kafka_offset)
);