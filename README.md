# Async Background Job System

[![CI](https://github.com/vipin-dev3/Background-Job-System/actions/workflows/ci.yml/badge.svg)](https://github.com/vipin-dev3/Background-Job-System/actions/workflows/ci.yml)
[![Version](https://img.shields.io/github/v/tag/vipin-dev3/Background-Job-System?label=version)](https://github.com/vipin-dev3/Background-Job-System/tags)
[![Python 3.12 | 3.13](https://img.shields.io/badge/python-3.12%20%7C%203.13-blue.svg)](https://www.python.org/downloads/)
[![Code style: ruff](https://img.shields.io/badge/code%20style-ruff-261230.svg)](https://github.com/astral-sh/ruff)
[![Typechecked: mypy](https://img.shields.io/badge/typechecked-mypy-blue.svg)](https://mypy-lang.org/)
[![License: MIT](https://img.shields.io/badge/License-MIT-green.svg)](LICENSE)

> **Distributed asynchronous background job platform** built with FastAPI, Celery, Redis, and PostgreSQL—featuring an enforced lifecycle state machine, priority queues, crash-safe retries, dead-letter handling, and signed webhook delivery.

## What Does It Do?

Long-running workloads—validating and summarizing uploaded CSV datasets, generating JSON/HTML reports, resizing images into thumbnails, or delivering webhook callbacks—must not block HTTP request threads. Naively running work in-process drops jobs when containers restart, lacks priority isolation, and hides retry or progress state.

This service separates the **HTTP control plane** (FastAPI + PostgreSQL) from **horizontally scalable workers** (Celery + Redis) so clients receive an immediate `202 Accepted` with a `job_id`, poll live progress (`0–100%`) or download results when complete, and rely on deterministic failure handling.

### Real API Demo (Captured Run)

Submit `sample_data/valid_sales.csv`:

```bash
curl -X POST http://localhost:8000/jobs \
  -H "Idempotency-Key: sales-2026-12-16" \
  -H "X-Correlation-ID: corr-demo-001" \
  -F "file=@sample_data/valid_sales.csv" \
  -F "job_type=csv_report" \
  -F "priority=high"
```

```json
{
  "job_id": "a2b17448-8166-4bdc-bbfa-718ab45fe11c",
  "status": "QUEUED",
  "job_type": "csv_report",
  "priority": "high",
  "idempotency_key": "sales-2026-12-16",
  "duplicate": false,
  "status_url": "/jobs/a2b17448-8166-4bdc-bbfa-718ab45fe11c"
}
```

*(Regenerable verbatim outputs from real runs live in [docs/demo/sample_responses.md](docs/demo/sample_responses.md) via `python docs/demo/generate_demo_output.py`, plus a VHS tape in [docs/demo/demo.tape](docs/demo/demo.tape).)*

## Key Features

- **Priority Task Queues**: Redis-backed Celery broker with `high`, `default`, and `low` queues using Kombu direct routing.
- **Explicit Lifecycle State Machine**: Enforced transitions (`PENDING → QUEUED → STARTED → PROCESSING → SUCCESS | FAILED | RETRYING | CANCELLED | DEAD_LETTER`) rejecting illegal jumps.
- **Dual-Store Durability**: PostgreSQL (SQLAlchemy 2.0 + Alembic) as the source of truth for job history, attempts, and idempotency keys; Redis as the broker and ephemeral result backend.
- **Crash Safety & Idempotency**: `task_acks_late=True`, `task_reject_on_worker_lost=True`, `worker_prefetch_multiplier=1`, `Idempotency-Key` deduplication, and terminal-state worker guards.
- **Typed Failure Classification**: Exponential backoff with jitter for `TransientJobError`; immediate `FAILED` for `PermanentJobError`; soft/hard time-limit enforcement; `DEAD_LETTER` state + `CRITICAL` alert log when retries exhaust.
- **Pluggable Processing Registry**: Built-in `csv_report` (validation, column stats, JSON + HTML reports) and `image_thumbnail` (Pillow resize) handlers.
- **Pluggable Notifications**: `WebhookNotifier` (HMAC-SHA256 signed JSON payloads + exponential backoff retries), `LogNotifier`, and `EmailStubNotifier`.
- **Structured Observability**: JSON logs binding `correlation_id` and `job_id` across API and workers, plus `/health`, `/metrics`, and Flower UI.

## How It Works

1. A client uploads a file via `POST /jobs` (`job_type`, `priority`, optional `webhook_url`, optional `Idempotency-Key`).
2. FastAPI validates file type/size, writes the file to storage, inserts a `Job(status=PENDING)` row in PostgreSQL, publishes the task to Redis (`high`/`default`/`low`), and transitions the job to `QUEUED`.
3. A Celery worker consumes the task with `acks_late=True`, transitions `STARTED → PROCESSING (0..95%)`, runs the registered `JobHandler`, records a `JobAttempt` row, and commits `SUCCESS` (or `RETRYING`/`FAILED`/`DEAD_LETTER`).
4. On terminal states, `deliver_webhook_task` runs registered notifiers (`LogNotifier`, `EmailStubNotifier`, and `WebhookNotifier` with HMAC-SHA256 signing and retries).
5. Celery Beat runs periodic retention cleanup and reconciles orphaned `PENDING` jobs after temporary Redis outages.

### System Architecture

```mermaid
flowchart LR
    Client[Client / Caller] -->|POST /jobs + File| API[FastAPI Control Plane]
    API -->|Persist Job & Attempts| PG[(PostgreSQL Source of Truth)]
    API -->|Store Upload| Store[(Shared Job Storage)]
    API -->|Send Task high/default/low| Redis[(Redis Broker)]
    Redis -->|Consume acks_late| Worker[Celery Workers xN]
    Beat[Celery Beat] -->|Cleanup & Pending Recovery| Redis
    Worker -->|Read/Write Artifacts| Store
    Worker -->|State, Progress & Attempts| PG
    Worker -->|Notify on Terminal State| Hook[Webhook / Log / Email Stub]
    Flower[Flower UI] -->|Inspect| Redis
```

### Job Lifecycle State Machine

```mermaid
stateDiagram-v2
    [*] --> PENDING
    PENDING --> QUEUED: Enqueued to Redis
    PENDING --> CANCELLED: User cancel
    PENDING --> FAILED: Enqueue error
    QUEUED --> STARTED: Worker pickup
    QUEUED --> CANCELLED: User cancel
    STARTED --> PROCESSING: Handler running
    PROCESSING --> PROCESSING: Progress % update
    PROCESSING --> SUCCESS: Completed (100%)
    PROCESSING --> RETRYING: TransientJobError
    PROCESSING --> FAILED: PermanentJobError / Timeout
    PROCESSING --> DEAD_LETTER: Retries exhausted
    PROCESSING --> CANCELLED: Cancelled mid-flight
    RETRYING --> STARTED: Retry attempt starts
    RETRYING --> DEAD_LETTER: Exhausted
    FAILED --> PENDING: Manual retry
    DEAD_LETTER --> PENDING: Manual retry
    SUCCESS --> [*]
    CANCELLED --> [*]
```

### Sequence Flows

<details>
<summary>Happy Path & Retry/Dead-Letter Sequence Diagrams</summary>

```mermaid
sequenceDiagram
    actor C as Client
    participant A as FastAPI API
    participant DB as PostgreSQL
    participant R as Redis Broker
    participant W as Celery Worker
    participant H as Webhook Endpoint

    C->>A: POST /jobs (file, job_type, priority, webhook_url)
    A->>DB: Insert Job (PENDING)
    A->>R: Enqueue process_job_task (queue=priority)
    A->>DB: Update Job -> QUEUED
    A-->>C: 202 Accepted {job_id, status: QUEUED}
    R->>W: Deliver task (acks_late=True)
    W->>DB: STARTED -> PROCESSING (10%..95%)
    W->>DB: Update -> SUCCESS (100%) + JobAttempt
    W->>R: Enqueue deliver_webhook_task
    W->>H: POST callback (X-Webhook-Signature)
    H-->>W: 200 OK
    C->>A: GET /jobs/{id}/result
    A-->>C: 200 FileResponse (report.json / thumbnail.png)
```

```mermaid
sequenceDiagram
    participant R as Redis Broker
    participant W as Celery Worker
    participant DB as PostgreSQL
    participant Log as Structured Alert Log

    R->>W: Deliver task (attempt 1)
    W->>DB: STARTED -> PROCESSING
    W--xW: TransientJobError
    W->>DB: Update -> RETRYING + JobAttempt(RETRYING)
    W->>R: Schedule retry (exp backoff + jitter)
    R->>W: Redeliver task (final attempt)
    W--xW: TransientJobError (retries exhausted)
    W->>DB: Update -> DEAD_LETTER + dead_letter_reason
    W->>Log: CRITICAL {"event": "job_dead_lettered", "alert": true}
```

</details>

## How Do I Run It?

### Option A: Quick Start with Docker Compose (< 60 seconds)

```bash
cp .env.example .env
docker compose up -d --build
python scripts/demo.py
```

- **Swagger / OpenAPI UI**: http://localhost:8000/docs
- **Flower Worker Monitor**: http://localhost:5555

### Option B: Install & Run from Source (Local Python 3.12+)

Requires a running PostgreSQL and Redis instance (or `docker compose up -d postgres redis`):

```bash
git clone https://github.com/vipin-dev3/Background-Job-System.git
cd Background-Job-System
python -m venv .venv
source .venv/bin/activate  # Windows PowerShell: .\.venv\Scripts\Activate.ps1
pip install -e ".[dev]"
cp .env.example .env      # Point DATABASE_URL / SYNC_DATABASE_URL / CELERY_* to localhost
alembic upgrade head
```

Run the API and worker in separate terminals:

```bash
uvicorn app.main:app --reload --port 8000
celery -A app.workers.celery_app:celery_app worker --loglevel=INFO -Q high,default,low
```

Run tests locally (uses isolated SQLite + `fakeredis` + Celery eager mode—no external services required):

```bash
pytest --cov=src/app --cov-report=term-missing
```

## Reference Tables

### API Endpoints

| Method & Path | Purpose | Success Status |
| :--- | :--- | :--- |
| `POST /jobs` | Upload file (`csv_report` / `image_thumbnail`), set `priority`, optional `webhook_url` & `Idempotency-Key` | `202 Accepted` |
| `GET /jobs` | List jobs with optional `status`, `job_type`, `limit`, `offset` pagination | `200 OK` |
| `GET /jobs/{job_id}` | Full status, progress `%`, timestamps, errors, result link, and `attempt_records` | `200 OK` |
| `POST /jobs/{job_id}/cancel` | Cancel a non-terminal job and revoke its Celery task | `200 OK` |
| `POST /jobs/{job_id}/retry` | Manually re-queue a `FAILED` or `DEAD_LETTER` job | `200 OK` |
| `GET /jobs/{job_id}/result` | Download processed output (`report.json`, `report.html`, or `thumbnail.*`) | `200 OK` |
| `GET /health` | Probe PostgreSQL, Redis broker, and online workers | `200` / `503` |
| `GET /metrics` | Queue depths (`high`/`default`/`low`), online workers, counts by status, average duration | `200 OK` |

### Makefile Commands

| Command | Action |
| :--- | :--- |
| `make up` / `make down` | Start or tear down the full Compose stack (`api`, `worker`, `beat`, `redis`, `postgres`, `flower`) |
| `make test` | Run full `pytest` suite with branch coverage (`>= 85%` gate) |
| `make lint` / `make typecheck` | Run `ruff check` + `ruff format --check` and strict `mypy src` |
| `make migrate` | Apply Alembic database migrations (`alembic upgrade head`) |
| `make demo` | Run end-to-end demo (`scripts/demo.py`) including worker `SIGKILL` recovery |

### Environment Variables

All variables are documented in [`.env.example`](.env.example):

| Variable | Default | Purpose |
| :--- | :--- | :--- |
| `APP_ENV`, `LOG_LEVEL`, `LOG_JSON` | `development`, `INFO`, `true` | Runtime mode and structured JSON logging format |
| `WEBHOOK_SIGNING_SECRET`, `API_KEY` | dev secret / empty | HMAC-SHA256 webhook signature key and optional `X-API-Key` auth |
| `DATABASE_URL`, `SYNC_DATABASE_URL` | Postgres URLs | Async (`asyncpg`) API engine and sync (`psycopg`) worker engine |
| `DB_ECHO`, `DB_POOL_SIZE`, `DB_MAX_OVERFLOW` | `false`, `10`, `20` | SQLAlchemy query logging and connection pool sizing |
| `CELERY_BROKER_URL`, `CELERY_RESULT_BACKEND` | `redis://redis:6379/0`, `/1` | Redis broker and result backend URLs |
| `CELERY_TASK_ALWAYS_EAGER`, `CELERY_WORKER_CONCURRENCY` | `false`, `4` | In-process test mode toggle and prefork worker concurrency |
| `JOB_DEFAULT_MAX_RETRIES`, `JOB_RETRY_BASE_DELAY_SECONDS`, `JOB_RETRY_MAX_DELAY_SECONDS` | `3`, `2`, `60` | Exponential backoff + jitter retry policy |
| `JOB_SOFT_TIME_LIMIT_SECONDS`, `JOB_HARD_TIME_LIMIT_SECONDS` | `120`, `150` | Worker soft/hard execution timeouts |
| `WEBHOOK_MAX_RETRIES`, `WEBHOOK_TIMEOUT_SECONDS` | `4`, `10` | Webhook callback timeout and retry count |
| `STORAGE_BASE_DIR`, `MAX_UPLOAD_SIZE_BYTES`, `JOB_RETENTION_HOURS` | `/data/jobs`, `10485760`, `168` | Local storage root, max upload size (10 MiB), and Beat retention TTL |

## Additional API Examples

Poll completed job status (`GET /jobs/{job_id}`):

```bash
curl http://localhost:8000/jobs/a2b17448-8166-4bdc-bbfa-718ab45fe11c
```

```json
{
  "id": "a2b17448-8166-4bdc-bbfa-718ab45fe11c",
  "job_type": "csv_report",
  "status": "SUCCESS",
  "priority": "high",
  "progress": 100,
  "attempts": 1,
  "result_url": "/jobs/a2b17448-8166-4bdc-bbfa-718ab45fe11c/result",
  "result_metadata": {
    "row_count": 8,
    "column_count": 6,
    "columns": ["order_id", "region", "category", "units", "unit_price", "revenue"]
  }
}
```

Download the generated JSON report (`GET /jobs/{job_id}/result`) or check operational metrics (`GET /metrics`):

```bash
curl -OJ http://localhost:8000/jobs/a2b17448-8166-4bdc-bbfa-718ab45fe11c/result
curl http://localhost:8000/metrics
```

```json
{
  "queue_depth": { "high": 0, "default": 0, "low": 0 },
  "workers_online": 2,
  "jobs_by_status": { "FAILED": 1, "SUCCESS": 1 },
  "success_count": 1,
  "failure_count": 1,
  "dead_letter_count": 0,
  "average_duration_ms": 25.0
}
```

## Tech Stack & Dependencies

| Dependency | Version Spec | Why It Was Chosen |
| :--- | :--- | :--- |
| **FastAPI** + **Uvicorn** | `>=0.115.0,<1.0.0` | Async ASGI control plane with automatic OpenAPI schemas and dependency injection |
| **Celery** | `>=5.4.0,<6.0.0` | Distributed task queue supporting priority routing, `acks_late`, time limits, and Beat |
| **Redis** | `>=6.1.0,<8.0.0` | Low-latency Celery message broker and ephemeral result backend |
| **SQLAlchemy 2.0** + **asyncpg** / **psycopg** | `>=2.0.36,<3.0.0` | Typed ORM with async API sessions and sync worker sessions over PostgreSQL |
| **Alembic** | `>=1.14.0,<2.0.0` | Versioned schema migrations for `jobs` and `job_attempts` |
| **Pydantic v2** + **pydantic-settings** | `>=2.9.0,<3.0.0` | Strict request/response validation and typed env configuration |
| **structlog** | `>=24.4.0,<26.0.0` | Contextvar-bound structured JSON logging across HTTP and worker processes |
| **httpx** | `>=0.27.2,<1.0.0` | Synchronous webhook delivery client and async ASGI test client |
| **Pillow** | `>=13.0.0,<14.0.0` | Safe, patched image decoding and aspect-preserving thumbnail generation |
| **Flower** | `>=2.0.1,<3.0.0` | Real-time Celery worker and queue monitoring UI |
| **Ruff**, **mypy**, **pytest**, **pip-audit** | dev tools | Strict linting, static type checking, >=85% branch coverage, and CVE scanning |

## Project Structure

```text
.
├── .github/                  # CI matrix, release workflow, Dependabot, issue & PR templates
├── docker/                   # Multi-stage Dockerfile & migration entrypoint
├── docs/                     # ADRs, scaling/worker guides, failure playbook, reproducible demo assets
├── sample_data/              # Sample valid CSV, malformed CSV, and PNG image
├── scripts/                  # Live Compose demo & failure scenario runner
├── src/app/
│   ├── api/                  # FastAPI routers, Pydantic schemas, middleware, DI deps
│   ├── core/                 # Settings, structured logging, error handlers, HMAC security
│   ├── db/                   # SQLAlchemy models, async/sync sessions, repositories, Alembic
│   ├── domain/               # JobStatus enum, finite state machine, typed job exceptions
│   ├── services/             # JobService, MetricsService, StorageBackend, Notifier plugins, Broker
│   └── workers/              # Celery app, priority queues, retry policy, signals, handlers, tasks
├── tests/                    # unit/, integration/, failure/, and e2e/ test suites
├── CHANGELOG.md
├── CONTRIBUTING.md
├── Makefile
├── docker-compose.yml
└── pyproject.toml
```

## Documentation & Design Decisions

- [ADR 001: Why Celery](docs/adr/001-why-celery.md)
- [ADR 002: Redis Broker + PostgreSQL Source of Truth](docs/adr/002-redis-broker-postgres-truth.md)
- [ADR 003: `acks_late` and Idempotent Tasks](docs/adr/003-acks-late-and-idempotency.md)
- [Failure Scenarios & Recovery Playbook](docs/failure-scenarios.md)
- [Worker Setup](docs/worker-setup.md) · [Scaling Guide](docs/scaling.md)

## Roadmap

- [ ] S3 / GCS `StorageBackend` implementation for multi-host worker clusters
- [ ] Chunked streaming CSV aggregation for multi-GB uploads
- [ ] OpenTelemetry distributed trace propagation across FastAPI → Kombu → Celery
- [ ] Prometheus `/metrics/prometheus` exposition format alongside JSON `/metrics`

## Contributing

Contributions are welcome! See [CONTRIBUTING.md](CONTRIBUTING.md) for local setup, quality gates, and Conventional Commit guidelines. Security issues should follow [SECURITY.md](SECURITY.md).

## License

Released under the [MIT License](LICENSE).
