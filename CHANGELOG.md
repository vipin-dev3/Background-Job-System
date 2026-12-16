# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.1.0] - 2026-12-16

### Added
- FastAPI HTTP control plane (`POST /jobs`, `GET /jobs`, `GET /jobs/{id}`, `POST /jobs/{id}/cancel`, `POST /jobs/{id}/retry`, `GET /jobs/{id}/result`, `GET /health`, `GET /metrics`) with OpenAPI examples and consistent error envelopes.
- Explicit finite state machine (`PENDING`, `QUEUED`, `STARTED`, `PROCESSING`, `SUCCESS`, `FAILED`, `RETRYING`, `CANCELLED`, `DEAD_LETTER`) rejecting illegal lifecycle transitions.
- PostgreSQL persistence via SQLAlchemy 2.0 and Alembic (`jobs` and `job_attempts` tables) paired with Redis/Celery priority queues (`high`, `default`, `low`).
- Pluggable handler registry with `csv_report` (validation, statistics, JSON + HTML reports) and `image_thumbnail` (Pillow resize) implementations.
- Worker reliability features: `task_acks_late`, `task_reject_on_worker_lost`, exponential backoff with jitter, dead-letter transitions with alert logging, soft/hard time limits, `Idempotency-Key` deduplication, and Beat periodic cleanup + Redis-outage recovery.
- Pluggable notification architecture (`WebhookNotifier` with HMAC-SHA256 signatures and retries, `LogNotifier`, and `EmailStubNotifier`).
- Structured JSON logging binding `correlation_id` and `job_id` across API and workers.
- Full Docker Compose stack (`api`, `worker`, `beat`, `redis`, `postgres`, `flower`), Architecture Decision Records, failure playbook, demo scripts, and >=85% test coverage gate.
