# Campus Integration Lab

A zero-cost, local learning project that simulates how university systems exchange data: separate databases with different schemas, a REST data-exchange API, event-driven messaging with Kafka, change data capture with Debezium, and (in later phases) batch ETL, automated tests, CI/CD, monitoring and runbooks.

> Personal learning project. Everything runs locally in Docker. No cloud resources and no cost. It is a single-broker lab, not a production deployment.

## Progress

| Phase | Focus | Status |
| --- | --- | --- |
| 1 | Foundation: Docker Compose, two PostgreSQL databases, first REST endpoints | Done |
| 2 | API design: paging, problem-details errors, student-to-HR data mapping, mapping document | Done |
| 3 | Messaging with Kafka: producer, consumer, retries, idempotency, dead-letter topic | Done |
| 4 | Change data capture with Debezium, a CDC history consumer, and a dead-letter replay tool | Done |
| 5 | Batch ETL/ELT into a reporting database | Next |
| 6 | Automated tests (API, data validation) and GitHub Actions CI | Planned |
| 7 | Observability and a Tier 2 troubleshooting runbook | Planned |
| 8 | Bash/PowerShell scripts and an Ansible playbook | Planned |

## What it demonstrates so far

- **REST API design (.NET):** versioned routes, paging, consistent error responses (problem details), OpenAPI/Swagger documentation.
- **Data mapping between systems:** two databases with different schemas merged into one clean contract. See [docs/data-mapping.md](docs/data-mapping.md).
- **Event-driven integration with Kafka:** an API that publishes events and a separate worker that consumes them, with no direct calls between them.
- **Reliability patterns:**
  - **Idempotent consumer:** a `UNIQUE event_id` plus `ON CONFLICT DO NOTHING`, so the same event processed twice leaves one row.
  - **Retries with backoff** for transient failures; **no retry** for messages that can never succeed (invalid JSON).
  - **Dead-letter topic** with diagnostic headers (error, source topic, partition, offset).
  - **Manual offset commits** after the work is done, so a crash causes a redelivery and not a lost message.
  - **Message keys** (student ID) so events for one student stay in order.
- **Change data capture (Debezium):** a connector reads the PostgreSQL write-ahead log and publishes every row change to Kafka, so downstream systems see changes even when nothing goes through the API. A second consumer builds a `student_status_history` table (old status, new status, time of change) from those events.
- **Dead-letter replay tool:** a small console app that lists dead-lettered messages (dry run by default) and, with `--replay`, republishes them to their original topic once the root cause is fixed.
- **Local infrastructure as code:** Docker Compose for two PostgreSQL databases (source one with logical replication enabled), a single-node Kafka (KRaft mode) and Kafka Connect with Debezium.

## Architecture (through Phase 4)

```mermaid
flowchart LR
  C["Client / Swagger"] -->|"PATCH status"| A["Exchange API (.NET)"]
  A -->|"update"| S[("student-db")]
  A -->|"publish event"| K["Kafka topic: student.status.changed"]
  K --> W["StatusConsumer worker (.NET)"]
  W -->|"idempotent insert"| H[("hr-db: student_status_audit")]
  W -->|"failures"| D["Kafka topic: student.status.changed.dlq"]
  S -->|"WAL (logical replication)"| DBZ["Debezium (Kafka Connect)"]
  DBZ --> CK["Kafka topic: studentdb.public.students"]
  CK --> CW["CdcHistoryWorker (.NET)"]
  CW -->|"idempotent insert"| HH[("hr-db: student_status_history")]
  CW -->|"failures"| CD["Kafka topic: studentdb.public.students.dlq"]
  R["DlqReplay tool"] -.->|"replay"| D
  R -.->|"replay"| CD
```

## Repository layout

```
campus-integration-lab/
  docker-compose.yml          # student-db, hr-db, kafka, Kafka Connect (Debezium)
  connectors/
    student-connector.json    # Debezium PostgreSQL connector config
  db/
    student/init.sql          # student system schema and sample data
    hr/init.sql               # HR system schema and sample data
    hr/002_audit.sql          # audit table used by the consumer
    hr/003_history.sql        # status history table built from CDC events
  docs/
    data-mapping.md           # student-to-HR field mapping
  src/
    ExchangeApi/              # REST API and Kafka producer
    StatusConsumer/           # Worker Service: event consumer and CDC history consumer
    DlqReplay/                # console tool to list and replay dead-lettered messages
```

## Run it

Prerequisites: Docker Desktop and the .NET SDK.

```bash
# 1. Start the databases and Kafka
docker compose up -d

# 2. Create the Kafka topics (first run only)
docker exec kafka /opt/kafka/bin/kafka-topics.sh --create --topic student.status.changed --bootstrap-server localhost:9092
docker exec kafka /opt/kafka/bin/kafka-topics.sh --create --topic student.status.changed.dlq --bootstrap-server localhost:9092

# 2b. Enable full before-images, then register the Debezium connector (Phase 4)
docker exec student-db psql -U lab -d student -c "ALTER TABLE students REPLICA IDENTITY FULL;"
curl -X POST -H "Content-Type: application/json" -d @connectors/student-connector.json http://localhost:8083/connectors
# (also apply db/hr/003_history.sql to hr-db)

# 3. Start the consumer (terminal 1)
cd src/StatusConsumer
dotnet run

# 4. Start the API (terminal 2)
cd src/ExchangeApi
dotnet run
```

Open the Swagger URL printed in the API console. Local ports: student-db `5433`, hr-db `5434`, Kafka `9092`, Kafka Connect `8083`. The database passwords in this repo are local-only placeholders.

## Try the behaviors

1. **Happy path:** call `PATCH /api/v1/students/1/status` with `{"status":"GRADUATED"}`. The consumer logs "Recorded event" and a row appears in `student_status_audit`.
2. **Duplicate event:** publish the same `eventId` twice. Only one audit row exists, and the consumer logs "Duplicate event ignored".
3. **Poison message:** publish text that is not JSON. The consumer sends it to `student.status.changed.dlq` with error headers instead of retrying.

4. **Change data capture:** update a row directly in SQL (no API involved), for example `UPDATE students SET status='GRADUATED' WHERE student_id=1;`. Debezium publishes the change and a row appears in `student_status_history`.
5. **Outage and replay:** run `docker stop hr-db`, call the PATCH endpoint, and watch the consumers retry and dead-letter. Then `docker start hr-db`, run `dotnet run --project src/DlqReplay` (dry run), and `dotnet run --project src/DlqReplay -- --replay`. For the CDC dead letters, pass the topic name: `-- studentdb.public.students.dlq --replay`.

Check the audit and history tables:

```bash
docker exec hr-db psql -U lab -d hr -c "SELECT * FROM student_status_audit;"
docker exec hr-db psql -U lab -d hr -c "SELECT * FROM student_status_history;"
```

## Known limitations and what comes next

- **Dual write:** the API still updates the database and then publishes to Kafka as two separate steps, so that path can lose an event. The CDC path (Debezium reading the database's own change log) does not have this gap, and the history table is built from it. A production design would pick one source of truth, or use the outbox pattern.
- **Replay and idempotency:** the history table de-duplicates on Kafka partition and offset. A replayed message gets a new offset, so replaying a message that had partly succeeded could insert a second row. A key built from the event itself (primary key plus source timestamp or LSN) would be sturdier.
- **Replay tool scope:** it reads partition 0 only and writes back into the Debezium-owned topic. Fine for a single-partition lab, not for production.
- The `StatusChangedEvent` type is duplicated in the API and the consumer. A shared contracts project, or a schema registry, would be a natural improvement.
- Credentials live in `appsettings.json` for convenience. A real deployment would use a secrets store.

## Write-ups

- [Kafka vs Azure Service Bus vs Event Hubs: Which One to Choose, and Why](https://www.techstackblog.com/post.html?slug=kafka-vs-azure-service-bus-vs-event-hubs)
- Building a Kafka Lab in .NET: Idempotent Consumers, Retries and Dead-Letter Topics (coming soon)
