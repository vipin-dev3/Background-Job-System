# ADR 002: Redis as Broker + PostgreSQL as Source of Truth

## Status
Accepted

## Context
Redis excels at low-latency queuing (`LPUSH`/`BRPOP`) and transient locks, whereas PostgreSQL excels at ACID durability, relational audit trails, indexed filtering (`GET /jobs?status=FAILED&job_type=csv_report`), and uniqueness constraints (`Idempotency-Key`).

## Decision
Use **Redis** strictly as the Celery message broker and ephemeral result transport, while storing all canonical job records, lifecycle transitions, progress percentages, and `job_attempts` audit rows in **PostgreSQL** via SQLAlchemy 2.0.

## Consequences
- **Resilience to Redis loss**: If Redis restarts or is flushed, job history, inputs, outputs, and `PENDING` intent remain intact in PostgreSQL. Beat's `reconcile_pending_jobs_task` automatically re-queues `PENDING` jobs once Redis recovers.
- **Clean API queries**: Pagination, status filtering, and aggregate duration metrics run via indexed SQL queries rather than scanning Redis keys.
- **Trade-off**: Workers perform short transactional DB updates on state changes (`STARTED`, `PROCESSING`, `RETRYING`, `SUCCESS`/`FAILED`/`DEAD_LETTER`), adding a small per-transition Postgres round-trip in exchange for strong durability and observability.
