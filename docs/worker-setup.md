# Worker Setup & Operations Guide

## Running Workers Locally

Start PostgreSQL and Redis (or bring up just dependencies via Compose):

```bash
docker compose up -d postgres redis
alembic upgrade head
```

Start a Celery worker listening to all priority queues (`high`, `default`, `low`):

```bash
celery -A app.workers.celery_app:celery_app worker --loglevel=INFO --concurrency=4 -Q high,default,low
```

Start Celery Beat for periodic retention cleanup and `PENDING` job reconciliation:

```bash
celery -A app.workers.celery_app:celery_app beat --loglevel=INFO
```

Start Flower monitoring UI on `http://localhost:5555`:

```bash
celery -A app.workers.celery_app:celery_app flower --port=5555
```

## Key Worker Settings

| Variable | Default | Purpose |
| :--- | :--- | :--- |
| `CELERY_WORKER_CONCURRENCY` | `4` | Prefork worker processes per container |
| `JOB_DEFAULT_MAX_RETRIES` | `3` | Maximum automatic retries for transient errors |
| `JOB_RETRY_BASE_DELAY_SECONDS` | `2` | Initial exponential backoff base delay |
| `JOB_RETRY_MAX_DELAY_SECONDS` | `60` | Upper bound for backoff delay |
| `JOB_SOFT_TIME_LIMIT_SECONDS` | `120` | Raises `SoftTimeLimitExceeded` so job fails cleanly |
| `JOB_HARD_TIME_LIMIT_SECONDS` | `150` | Force-kills stuck worker child process |

## Graceful Shutdown

Workers are configured with `stop_grace_period: 30s` in `docker-compose.yml` and connect to Celery's `worker_shutting_down` signal. On `SIGTERM`:
1. The worker stops fetching new tasks (`worker_prefetch_multiplier=1`).
2. Currently running tasks finish and acknowledge before exit.
3. If the grace period expires and a worker is force-killed (`SIGKILL`), `task_acks_late=True` + `task_reject_on_worker_lost=True` ensures the unacknowledged task is requeued for another worker.
