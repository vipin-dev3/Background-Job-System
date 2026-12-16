# Failure Scenarios & Recovery Playbook

This project implements and tests **8 production failure scenarios** (automated in `tests/failure/test_failure_scenarios.py` and runnable live via `scripts/failure_demos/run_failure_scenarios.py`).

## 1. Worker Crash Mid-Task (`SIGKILL`)
- **Mechanism**: `task_acks_late=True`, `task_reject_on_worker_lost=True`, `worker_prefetch_multiplier=1`.
- **Behavior**: If a worker dies while `Job.status == PROCESSING`, Redis never receives an `ACK` and redelivers the task to a surviving worker. The surviving worker detects `PROCESSING` state, logs `job_redelivered_after_worker_interruption`, and completes the job idempotently.
- **Sample Log**:
```json
{"celery_task_id":"8d2a...","event":"job_redelivered_after_worker_interruption","job_id":"3c9b...","level":"warning","status":"PROCESSING"}
```

## 2. Transient Error -> Exponential Backoff + Jitter -> Success
- **Mechanism**: `TransientJobError` triggers `evaluate_retry_policy()` with `base * 2^attempt` + jitter.
- **Behavior**: Transitions `PROCESSING -> RETRYING -> STARTED -> PROCESSING -> SUCCESS`, recording each `JobAttempt` row (`RETRYING`, `RETRYING`, `SUCCESS`).

## 3. Permanent Error -> Immediate `FAILED`
- **Mechanism**: Validation errors (malformed CSV, corrupt image, empty file) raise `PermanentJobError`.
- **Behavior**: Zero retries burned; job immediately transitions to `FAILED` with machine-readable `error_code` (e.g. `MALFORMED_CSV_ROW`, `INVALID_IMAGE`) and triggers notifications.

## 4. Retries Exhausted -> `DEAD_LETTER` + Alert Log
- **Mechanism**: When `retries_used >= max_retries`, job transitions to `DEAD_LETTER`, populates `dead_letter_reason` and `dead_lettered_at`, and logs at `CRITICAL` level with `alert=true`.
- **Sample Log**:
```json
{"alert":true,"attempts":3,"error_code":"SIMULATED_TRANSIENT","event":"job_dead_lettered","job_id":"7a11...","level":"critical"}
```
- **Recovery**: Operators can inspect `GET /jobs?status=DEAD_LETTER` and replay via `POST /jobs/{id}/retry`.

## 5. Task Exceeding Time Limit
- **Mechanism**: `SoftTimeLimitExceeded` (`JOB_SOFT_TIME_LIMIT_SECONDS`) is caught and mapped to `FAILED` with `error_code="TIME_LIMIT_EXCEEDED"`.

## 6. Redis Temporarily Unavailable -> API Behavior + Recovery
- **Mechanism**: `POST /jobs` persists the uploaded file and `Job(status=PENDING)` in PostgreSQL *before* publishing to Redis. If Redis is down, API returns `503 BROKER_UNAVAILABLE` with the persisted `job_id`.
- **Recovery**: Once Redis recovers, Celery Beat runs `reconcile_pending_jobs_task` (every 30s) and transitions orphaned `PENDING` jobs to `QUEUED`.

## 7. Duplicate Submission (`Idempotency-Key`)
- **Mechanism**: Unique constraint on `jobs.idempotency_key` plus worker-side terminal state guard (`SUCCESS`/`CANCELLED` skips re-execution).
- **Behavior**: Repeated `POST /jobs` with the same `Idempotency-Key` returns `202` with `duplicate: true` and the original `job_id` without creating extra storage files or tasks.

## 8. Webhook Endpoint Down -> Notification Retries
- **Mechanism**: `WebhookNotifier` maps network timeouts and HTTP `429`/`5xx` to `TransientJobError`. `deliver_webhook_task` retries up to `WEBHOOK_MAX_RETRIES` with exponential backoff and updates `webhook_status` (`RETRYING -> DELIVERED` or `FAILED`).
