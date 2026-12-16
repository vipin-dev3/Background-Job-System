# ADR 001: Why Celery for Background Task Execution

## Status
Accepted

## Context
We need a distributed background job runner in Python 3.12 that supports priority queues (`high`, `default`, `low`), worker concurrency scaling, soft/hard task time limits, exponential backoff retries, late acknowledgements (`acks_late`), graceful shutdown on `SIGTERM`, periodic cleanup/reconciliation scheduling, and live operational inspection.

## Decision
Use **Celery 5** with Redis as the broker and Kombu direct exchanges for priority queue routing (`high`, `default`, `low`), paired with Celery Beat for scheduled maintenance and Flower for worker visibility.

## Alternatives Considered
- **RQ (Redis Queue)**: Simpler API, but lacks native Beat scheduling, built-in soft/hard time-limit enforcement across prefork pools, and mature inspection/control primitives.
- **Dramatiq / Taskiq**: Clean modern designs, but smaller ecosystem and less industry familiarity for operational tooling (Flower, worker pool control, visibility timeout tuning).
- **FastAPI `BackgroundTasks`**: Runs in-process inside the API event loop/threadpool; tasks are lost if the API container restarts and cannot scale independently of HTTP traffic.

## Consequences
- Workers scale independently from the API (`docker compose up --scale worker=4`).
- `task_acks_late=True` + `task_reject_on_worker_lost=True` ensures tasks survive `SIGKILL` worker crashes.
- Celery's global task registration requires explicit signal configuration (`worker_process_init`) so structured JSON logging initializes cleanly in every forked child process.
