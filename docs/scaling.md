# Scaling Guide

## Horizontal Worker Scaling

Because API nodes and worker nodes are decoupled via Redis and PostgreSQL, workers scale horizontally with zero API downtime:

```bash
docker compose up -d --scale worker=4
```

## Queue Isolation (Dedicated Priority Pools)

For strict SLA isolation between latency-sensitive (`high`) and batch (`low`) workloads, run dedicated worker pools per queue:

```bash
# Latency-critical pool (CSV reports with SLAs, webhook callbacks)
celery -A app.workers.celery_app:celery_app worker -Q high --concurrency=4 -n high@%h

# General & batch pool
celery -A app.workers.celery_app:celery_app worker -Q default,low --concurrency=2 -n batch@%h
```

## Database & Broker Tuning

- **Postgres Connection Pooling**: `DB_POOL_SIZE` (default `10`) and `DB_MAX_OVERFLOW` (default `20`) apply per process. When scaling to many prefork worker processes, pair PostgreSQL with PgBouncer in transaction pooling mode.
- **Prefetch Multiplier**: Kept at `1` so long-running jobs on one worker do not starve idle workers waiting for short jobs.
- **Storage Backend**: Swap `LocalStorageBackend` (`STORAGE_BASE_DIR`) for an S3-compatible `StorageBackend` implementation when deploying across multi-host worker fleets without a shared POSIX volume.
