# Campus Integration Lab

A zero-cost, local learning project that simulates how university systems exchange data: separate databases with different schemas, a REST data-exchange API, event-driven messaging with Kafka, and (in later phases) change data capture, batch ETL, automated tests, CI/CD, monitoring and runbooks.

> Personal learning project. Everything runs locally in Docker. No cloud resources and no cost. It is a single-broker lab, not a production deployment.

## Progress

| Phase | Focus | Status |
| --- | --- | --- |
| 1 | Foundation: Docker Compose, two PostgreSQL databases, first REST endpoints | Done |
| 2 | API design: paging, problem-details errors, student-to-HR data mapping, mapping document | Done |
| 3 | Messaging with Kafka: producer, consumer, retries, idempotency, dead-letter topic | Done |
| 4 | Change data capture with Debezium, plus a dead-letter replay tool | Next |
| 5 | Batch ETL/ELT into a reporting database | Planned |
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
- **Local infrastructure as code:** Docker Compose for two PostgreSQL databases and a single-node Kafka (KRaft mode).

## Architecture (through Phase 3)

```mermaid
flowchart LR
  C["Client / Swagger"] -->|"PATCH status"| A["Exchange API (.NET)"]
  A -->|"update"| S[("student-db")]
  A -->|"publish event"| K["Kafka topic: student.status.changed"]
  K --> W["StatusConsumer worker (.NET)"]
  W -->|"idempotent insert"| H[("hr-db: student_status_audit")]
  W -->|"failures"| D["Kafka topic: student.status.changed.dlq"]
```

## Repository layout

```
campus-integration-lab/
  docker-compose.yml          # student-db, hr-db, kafka
  db/
    student/init.sql          # student system schema and sample data
    hr/init.sql               # HR system schema and sample data
    hr/002_audit.sql          # audit table used by the consumer
  docs/
    data-mapping.md           # student-to-HR field mapping
  src/
    ExchangeApi/              # REST API and Kafka producer
    StatusConsumer/           # Worker Service and Kafka consumer
```

## Run it

Prerequisites: Docker Desktop and the .NET SDK.

```bash
# 1. Start the databases and Kafka
docker compose up -d

# 2. Create the Kafka topics (first run only)
docker exec kafka /opt/kafka/bin/kafka-topics.sh --create --topic student.status.changed --bootstrap-server localhost:9092
docker exec kafka /opt/kafka/bin/kafka-topics.sh --create --topic student.status.changed.dlq --bootstrap-server localhost:9092

# 3. Start the consumer (terminal 1)
cd src/StatusConsumer
dotnet run

# 4. Start the API (terminal 2)
cd src/ExchangeApi
dotnet run
```

Open the Swagger URL printed in the API console. Local ports: student-db `5433`, hr-db `5434`, Kafka `9092`. The database passwords in this repo are local-only placeholders.

## Try the three behaviors

1. **Happy path:** call `PATCH /api/v1/students/1/status` with `{"status":"GRADUATED"}`. The consumer logs "Recorded event" and a row appears in `student_status_audit`.
2. **Duplicate event:** publish the same `eventId` twice. Only one audit row exists, and the consumer logs "Duplicate event ignored".
3. **Poison message:** publish text that is not JSON. The consumer sends it to `student.status.changed.dlq` with error headers instead of retrying.

Check the audit table:

```bash
docker exec hr-db psql -U lab -d hr -c "SELECT * FROM student_status_audit;"
```

## Known limitations and what comes next

- **Dual write:** the API updates the database and then publishes to Kafka as two separate steps. If the publish fails after the update, the event is lost. **Phase 4 addresses this with change data capture** (Debezium), which reads the database's own change log.
- The `StatusChangedEvent` type is duplicated in the API and the consumer. A shared contracts project, or a schema registry, would be a natural improvement.
- Credentials live in `appsettings.json` for convenience. A real deployment would use a secrets store.

## Write-ups

- [Kafka vs Azure Service Bus vs Event Hubs: Which One to Choose, and Why](https://www.techstackblog.com/post.html?slug=kafka-vs-azure-service-bus-vs-event-hubs)
- Building a Kafka Lab in .NET: Idempotent Consumers, Retries and Dead-Letter Topics (coming soon)
