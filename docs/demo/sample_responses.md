# Reproducible API Sample Outputs

Generated automatically by `python docs/demo/generate_demo_output.py` from real FastAPI + Celery eager-mode execution over `sample_data/`.

## 1. `POST /jobs` (202 Accepted)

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

## 2. `GET /jobs/{job_id}` (Completed CSV Report)

```json
{
  "id": "a2b17448-8166-4bdc-bbfa-718ab45fe11c",
  "job_type": "csv_report",
  "status": "SUCCESS",
  "priority": "high",
  "progress": 100,
  "idempotency_key": "sales-2026-12-16",
  "correlation_id": "corr-demo-001",
  "celery_task_id": "e949e387-8a34-49ae-9276-ba439e5ae699",
  "input_filename": "valid_sales.csv",
  "input_size_bytes": 350,
  "attempts": 1,
  "max_retries": 3,
  "error_code": null,
  "error_message": null,
  "dead_letter_reason": null,
  "result_url": "/jobs/a2b17448-8166-4bdc-bbfa-718ab45fe11c/result",
  "result_metadata": {
    "row_count": 8,
    "column_count": 6,
    "columns": [
      "order_id",
      "region",
      "category",
      "units",
      "unit_price",
      "revenue"
    ],
    "artifacts": {
      "json": "a2b17448-8166-4bdc-bbfa-718ab45fe11c/output/report.json",
      "html": "a2b17448-8166-4bdc-bbfa-718ab45fe11c/output/report.html"
    }
  },
  "webhook_url": null,
  "webhook_status": null,
  "created_at": "2026-12-16T11:54:57.519001",
  "queued_at": "2026-12-16T11:54:57.528904",
  "started_at": "2026-12-16T11:54:57.594380",
  "completed_at": "2026-12-16T11:54:57.632060",
  "duration_ms": 37,
  "attempt_records": [
    {
      "id": "7b6ddc04-55d6-4e9c-9286-d9f6b4b0e9ab",
      "attempt_number": 1,
      "worker_hostname": "LAPTOP-GTOTCQM5",
      "celery_task_id": "e949e387-8a34-49ae-9276-ba439e5ae699",
      "status": "SUCCESS",
      "error_type": null,
      "error_message": null,
      "started_at": "2026-12-16T11:54:57.583201",
      "finished_at": "2026-12-16T11:54:57.634054",
      "duration_ms": 44
    }
  ]
}
```

## 3. `GET /jobs/{job_id}/result` (Generated `report.json`)

```json
{
  "job_id": "a2b17448-8166-4bdc-bbfa-718ab45fe11c",
  "source_file": "valid_sales.csv",
  "row_count": 8,
  "column_count": 6,
  "columns": {
    "order_id": {
      "non_null_count": 8,
      "null_count": 0,
      "unique_count": 8,
      "type": "numeric",
      "min": 1001.0,
      "max": 1008.0,
      "sum": 8036.0,
      "mean": 1004.5
    },
    "region": {
      "non_null_count": 8,
      "null_count": 0,
      "unique_count": 5,
      "type": "categorical",
      "sample_values": [
        "us-east",
        "eu-west",
        "us-west",
        "apac",
        "eu-central"
      ]
    },
    "category": {
      "non_null_count": 8,
      "null_count": 0,
      "unique_count": 3,
      "type": "categorical",
      "sample_values": [
        "hardware",
        "software",
        "services",
        "hardware",
        "software"
      ]
    },
    "units": {
      "non_null_count": 8,
      "null_count": 0,
      "unique_count": 8,
      "type": "numeric",
      "min": 1.0,
      "max": 15.0,
      "sum": 50.0,
      "mean": 6.25
    },
    "unit_price": {
      "non_null_count": 8,
      "null_count": 0,
      "unique_count": 5,
      "type": "numeric",
      "min": 49.5,
      "max": 450.0,
      "sum": 1253.5,
      "mean": 156.6875
    },
    "revenue": {
      "non_null_count": 8,
      "null_count": 0,
      "unique_count": 8,
      "type": "numeric",
      "min": 360.0,
      "max": 805.0,
      "sum": 4328.5,
      "mean": 541.0625
    }
  }
}
```

## 4. `GET /jobs/{bad_job_id}` (Permanent Validation Failure)

```json
{
  "id": "85cece47-6832-4dae-a847-8b1608852c28",
  "job_type": "csv_report",
  "status": "FAILED",
  "priority": "default",
  "progress": 10,
  "idempotency_key": null,
  "correlation_id": "01be3ef0-0d10-4735-962b-f7dc70dbab4f",
  "celery_task_id": "a0d62eff-9f67-4da2-8d68-5e137cf6cd54",
  "input_filename": "malformed.csv",
  "input_size_bytes": 104,
  "attempts": 1,
  "max_retries": 3,
  "error_code": "MALFORMED_CSV_ROW",
  "error_message": "Malformed CSV row 3: unexpected extra columns",
  "dead_letter_reason": null,
  "result_url": null,
  "result_metadata": null,
  "webhook_url": null,
  "webhook_status": null,
  "created_at": "2026-12-16T11:54:57.729590",
  "queued_at": "2026-12-16T11:54:57.736515",
  "started_at": "2026-12-16T11:54:57.744732",
  "completed_at": "2026-12-16T11:54:57.757982",
  "duration_ms": 13,
  "attempt_records": [
    {
      "id": "87a41320-7ba0-4221-b8bf-c5787014409f",
      "attempt_number": 1,
      "worker_hostname": "LAPTOP-GTOTCQM5",
      "celery_task_id": "a0d62eff-9f67-4da2-8d68-5e137cf6cd54",
      "status": "FAILED",
      "error_type": "PermanentJobError",
      "error_message": "Malformed CSV row 3: unexpected extra columns",
      "started_at": "2026-12-16T11:54:57.744194",
      "finished_at": "2026-12-16T11:54:57.759982",
      "duration_ms": 13
    }
  ]
}
```

## 5. `GET /health` & `GET /metrics`

```json
{
  "status": "ok",
  "dependencies": {
    "postgres": {
      "healthy": true,
      "detail": "reachable"
    },
    "redis": {
      "healthy": true,
      "detail": "reachable"
    },
    "workers": {
      "healthy": true,
      "detail": "2 online"
    }
  }
}
```

```json
{
  "queue_depth": {
    "high": 0,
    "default": 0,
    "low": 0
  },
  "workers_online": 2,
  "jobs_by_status": {
    "FAILED": 1,
    "SUCCESS": 1
  },
  "success_count": 1,
  "failure_count": 1,
  "dead_letter_count": 0,
  "average_duration_ms": 25.0
}
```
