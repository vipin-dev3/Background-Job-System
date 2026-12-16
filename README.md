# Async Background Job System

[![CI](https://github.com/vipin-dev3/Background-Job-System/actions/workflows/ci.yml/badge.svg)](https://github.com/vipin-dev3/Background-Job-System/actions/workflows/ci.yml)
[![Python 3.12](https://img.shields.io/badge/python-3.12-blue.svg)](https://www.python.org/downloads/release/python-3120/)
[![Code style: ruff](https://img.shields.io/badge/code%20style-ruff-261230.svg)](https://github.com/astral-sh/ruff)
[![Typechecked: mypy](https://img.shields.io/badge/typechecked-mypy-blue.svg)](https://mypy-lang.org/)
[![License: MIT](https://img.shields.io/badge/License-MIT-green.svg)](LICENSE)

A production-style, distributed asynchronous background job processing platform built with **FastAPI**, **Celery**, **Redis**, and **PostgreSQL**.

## Problem Statement

Long-running workloads—parsing and summarizing uploaded datasets, generating HTML/JSON reports, resizing images, or delivering webhook callbacks—must not block HTTP request threads. Naively wrapping work in an in-process background task loses jobs on container restarts, lacks priority isolation, and provides no visibility into retries or partial progress.

This system separates the **HTTP control plane** (FastAPI + PostgreSQL) from **horizontally scalable workers** (Celery + Redis) with explicit finite-state-machine lifecycle guarantees, `acks_late` crash recovery, idempotent execution, dead-letter handling, and signed webhook retries.

## Key Features

- **Priority Task Queues**: Redis-backed Celery broker with `high`, `default`, and `low` priority queues and Kombu direct routing.
- **Explicit Lifecycle State Machine**: Enforced transitions (`PENDING → QUEUED → STARTED → PROCESSING (0–100%) → SUCCESS | FAILED | RETRYING | CANCELLED | DEAD_LETTER`) rejecting illegal jumps.
- **Dual-Store Durability**: PostgreSQL (SQLAlchemy 2.0 + Alembic) as the source of truth for job records, attempts, and idempotency keys; Redis as the high-throughput broker and ephemeral result store.
- **Crash Safety & Idempotency**: `task_acks_late=True`, `task_reject_on_worker_lost=True`, `worker_prefetch_multiplier=1`, `Idempotency-Key` deduplication, and terminal-state worker guards.
- **Typed Failure Classification**: Exponential backoff with jitter for `TransientJobError`; immediate failure for `PermanentJobError`; soft/hard time-limit enforcement; dead-letter transition + `CRITICAL` alert log when retries exhaust.
- **Pluggable Processing Registry**: Built-in `csv_report` (validation, statistics, JSON + HTML reports) and `image_thumbnail` (Pillow aspect-preserving resize) handlers.
- **Pluggable Notifications**: `WebhookNotifier` (HMAC-SHA256 signed payloads + exponential backoff retries), `LogNotifier`, and `EmailStubNotifier`.
- **Observability**: Structured JSON logs with `correlation_id` and `job_id` bound across API and workers, plus `/health`, `/metrics`, and Flower UI.

## Quickstart (< 3 Commands)

```bash
cp .env.example .env
docker compose up -d --build
python scripts/demo.py
```

- **API & OpenAPI Docs**: http://localhost:8000/docs
- **Flower Worker Monitor**: http://localhost:5555

## Architecture Overview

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

## Job Lifecycle State Machine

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

## Sequence Diagrams

### Happy Path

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

### Retry & Dead-Letter Path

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

## API Examples (`curl`)

Submit a CSV report job:

```bash
curl -X POST http://localhost:8000/jobs \
  -H "Idempotency-Key: sales-2026-12-16" \
  -F "file=@sample_data/valid_sales.csv" \
  -F "job_type=csv_report" \
  -F "priority=high"
```

Poll job status:

```bash
curl http://localhost:8000/jobs/<job_id>
```

Download processed result:

```bash
curl -OJ http://localhost:8000/jobs/<job_id>/result
```

List failed or dead-lettered jobs and manually retry:

```bash
curl "http://localhost:8000/jobs?status=DEAD_LETTER&limit=10"
curl -X POST http://localhost:8000/jobs/<job_id>/retry
```

Check health and operational metrics:

```bash
curl http://localhost:8000/health
curl http://localhost:8000/metrics
```

## Design Decisions & Trade-offs

- **Postgres + Redis Split**: PostgreSQL owns durability, indexed filtering, and idempotency uniqueness; Redis owns low-latency queuing. See [ADR 002](docs/adr/002-redis-broker-postgres-truth.md).
- **`acks_late` + Idempotent Workers**: Protects against silent job loss on `SIGKILL`/`OOMKilled` at the cost of requiring handlers to be safe under at-least-once delivery. See [ADR 003](docs/adr/003-acks-late-and-idempotency.md).
- **Local Shared Volume Storage**: Keeps Compose self-contained; swapping `LocalStorageBackend` for S3 requires implementing the 4-method `StorageBackend` protocol.

## Limitations & Future Work

- **Multi-node storage**: Multi-host worker clusters require replacing `LocalStorageBackend` with an S3/GCS backend.
- **Streaming very large CSVs**: Current `CsvReportHandler` loads rows into memory; chunked streaming aggregation would support multi-GB files.
- **OpenTelemetry tracing**: Adding OTel span propagation across FastAPI -> Kombu headers -> Celery tasks would complement the existing `correlation_id` structured logs.

## Documentation

- [Worker Setup & Operations](docs/worker-setup.md)
- [Scaling Guide](docs/scaling.md)
- [Failure Scenarios & Recovery](docs/failure-scenarios.md)
- [ADRs](docs/adr/001-why-celery.md)
