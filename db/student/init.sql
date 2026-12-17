-- Student system (plays the role of Banner): its own schema and naming style
CREATE TABLE students (
    student_id   SERIAL PRIMARY KEY,
    first_name   TEXT NOT NULL,
    last_name    TEXT NOT NULL,
    email        TEXT UNIQUE NOT NULL,
    major        TEXT,
    status       TEXT NOT NULL DEFAULT 'ACTIVE',   -- ACTIVE / GRADUATED / WITHDRAWN
    updated_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE courses (
    course_id    SERIAL PRIMARY KEY,
    code         TEXT UNIQUE NOT NULL,
    title        TEXT NOT NULL,
    credits      INT NOT NULL
);

CREATE TABLE enrollments (
    enrollment_id SERIAL PRIMARY KEY,
    student_id    INT NOT NULL REFERENCES students(student_id),
    course_id     INT NOT NULL REFERENCES courses(course_id),
    term          TEXT NOT NULL,
    UNIQUE (student_id, course_id, term)
);

INSERT INTO students (first_name, last_name, email, major) VALUES
  ('Ada',   'Lovelace', 'ada@example.edu',   'Computer Science'),
  ('Grace', 'Hopper',   'grace@example.edu', 'Computer Science'),
  ('Alan',  'Turing',   'alan@example.edu',  'Mathematics');

INSERT INTO courses (code, title, credits) VALUES
  ('CS101', 'Intro to Programming', 4),
  ('CS240', 'Data Structures', 3),
  ('MA201', 'Discrete Math', 3);

INSERT INTO enrollments (student_id, course_id, term) VALUES
  (1, 1, 'FA2026'), (1, 2, 'FA2026'), (2, 1, 'FA2026'), (3, 3, 'FA2026');
