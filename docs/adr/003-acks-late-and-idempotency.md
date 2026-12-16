# ADR 003: `acks_late`, `reject_on_worker_lost`, and Idempotent Tasks

## Status
Accepted

## Context
With default Celery settings (`acks_late=False`), a worker acknowledges a message as soon as it is popped from Redis. If the worker crashes (`OOMKilled` or `SIGKILL`) mid-task, that job is silently lost forever.

## Decision
Enable `task_acks_late=True`, `task_reject_on_worker_lost=True`, and `worker_prefetch_multiplier=1`, paired with **idempotent task execution** in `process_job_task`:
1. Jobs are only acknowledged after the handler completes or reaches a terminal DB state.
2. On startup, `process_job_task` inspects the PostgreSQL `Job.status`:
   - Already `SUCCESS` or `CANCELLED` -> skip without duplicating work.
   - Left in `STARTED` or `PROCESSING` (meaning a prior worker died mid-flight) -> log redelivery warning and safely re-execute, overwriting deterministic output paths (`<job_id>/output/...`).
3. API submissions accept an `Idempotency-Key` header backed by a unique index on `jobs.idempotency_key`.

## Consequences
- Guarantees **at-least-once** execution even under abrupt worker termination.
- Prevents duplicate side effects on client retries or broker redeliveries.
- Requires `visibility_timeout` (configured to 3600s) to exceed `job_hard_time_limit_seconds` so long-running jobs are not prematurely redelivered while still alive.
