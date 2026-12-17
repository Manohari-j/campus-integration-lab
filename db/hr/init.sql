-- HR system: deliberately DIFFERENT schema and naming from the student system,
-- so the data-mapping work in Phase 2 is real.
CREATE TABLE employees (
    emp_no        SERIAL PRIMARY KEY,
    full_name     TEXT NOT NULL,
    work_email    TEXT UNIQUE NOT NULL,
    department    TEXT,
    emp_type      TEXT NOT NULL,          -- STAFF / FACULTY / STUDENT_WORKER
    hire_date     DATE NOT NULL
);

CREATE TABLE student_workers (
    id            SERIAL PRIMARY KEY,
    emp_no        INT NOT NULL REFERENCES employees(emp_no),
    student_email TEXT NOT NULL,           -- the link back to the student system
    hourly_rate   NUMERIC(6,2) NOT NULL
);

INSERT INTO employees (full_name, work_email, department, emp_type, hire_date) VALUES
  ('Grace Hopper',   'grace@example.edu', 'Library IT', 'STUDENT_WORKER', '2026-08-20'),
  ('Katherine Johnson', 'kjohnson@example.edu', 'Registrar', 'STAFF', '2020-01-15');

INSERT INTO student_workers (emp_no, student_email, hourly_rate) VALUES
  (1, 'grace@example.edu', 15.50);
