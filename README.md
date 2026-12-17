# Campus Integration Lab

A zero-cost, local learning project that simulates how university systems exchange data:
separate databases with different schemas, a REST data-exchange API, and (in later phases)
Kafka events, change data capture, batch ETL, automated tests, CI/CD, monitoring and runbooks.

> Personal learning project. Everything runs locally in Docker. No cloud resources, no cost.

## Roadmap
- [x] Phase 1: Foundation (two databases, first REST endpoints)
- [ ] Phase 2: REST design, OpenAPI, versioning, data mapping (Student to HR)
- [ ] Phase 3: Messaging with Kafka (producer/consumer, retries)
- [ ] Phase 4: CDC with Debezium + dead-letter topic and replay tool
- [ ] Phase 5: Batch ETL/ELT into a reporting database
- [ ] Phase 6: Automated tests and GitHub Actions CI
- [ ] Phase 7: Observability and a Tier 2 troubleshooting runbook
- [ ] Phase 8: Bash/PowerShell scripts and an Ansible playbook

## Run it
```bash
docker compose up -d
cd src/ExchangeApi
dotnet run
```
Then open the Swagger page printed in the console (for example `http://localhost:5000/swagger`).

## Architecture (Phase 1)
```mermaid
flowchart LR
  C[Client / Swagger] --> A[Exchange API .NET]
  A --> S[(student-db Postgres)]
  H[(hr-db Postgres)]
```
