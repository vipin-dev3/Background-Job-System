"""Pydantic v2 request and response schemas for Job endpoints."""

import uuid
from datetime import datetime
from typing import Any

from pydantic import BaseModel, ConfigDict, Field

from app.domain.job_states import JobPriority, JobStatus


class JobCreateResponse(BaseModel):
    """Response returned with HTTP 202 when a job is accepted."""

    model_config = ConfigDict(
        json_schema_extra={
            "example": {
                "job_id": "2c8d3f24-7b8e-4e43-8a6b-1f1b2b3c4d5e",
                "status": "QUEUED",
                "job_type": "csv_report",
                "priority": "high",
                "idempotency_key": "upload-sales-2026-12-16",
                "duplicate": False,
                "status_url": "/jobs/2c8d3f24-7b8e-4e43-8a6b-1f1b2b3c4d5e",
            }
        }
    )

    job_id: uuid.UUID
    status: JobStatus
    job_type: str
    priority: JobPriority
    idempotency_key: str | None = None
    duplicate: bool = False
    status_url: str


class JobAttemptResponse(BaseModel):
    """Audit record for one worker execution attempt."""

    id: uuid.UUID
    attempt_number: int
    worker_hostname: str | None = None
    celery_task_id: str | None = None
    status: str
    error_type: str | None = None
    error_message: str | None = None
    started_at: datetime
    finished_at: datetime | None = None
    duration_ms: int | None = None


class JobDetailResponse(BaseModel):
    """Detailed job status, progress, timestamps, error info, and result link."""

    model_config = ConfigDict(
        json_schema_extra={
            "example": {
                "id": "2c8d3f24-7b8e-4e43-8a6b-1f1b2b3c4d5e",
                "job_type": "csv_report",
                "status": "SUCCESS",
                "priority": "default",
                "progress": 100,
                "idempotency_key": "sales-001",
                "correlation_id": "corr-abc-123",
                "celery_task_id": "a7d2b570-9c88-4c55-b10e-72a906be3f81",
                "input_filename": "sales.csv",
                "input_size_bytes": 2048,
                "attempts": 1,
                "max_retries": 3,
                "error_code": None,
                "error_message": None,
                "dead_letter_reason": None,
                "result_url": "/jobs/2c8d3f24-7b8e-4e43-8a6b-1f1b2b3c4d5e/result",
                "result_metadata": {"row_count": 100, "columns": ["date", "amount"]},
                "webhook_url": "https://example.com/webhook",
                "webhook_status": "DELIVERED",
                "created_at": "2026-12-16T11:00:00Z",
                "queued_at": "2026-12-16T11:00:00Z",
                "started_at": "2026-12-16T11:00:01Z",
                "completed_at": "2026-12-16T11:00:02Z",
                "duration_ms": 940,
                "attempt_records": [],
            }
        }
    )

    id: uuid.UUID
    job_type: str
    status: JobStatus
    priority: JobPriority
    progress: int = Field(ge=0, le=100)
    idempotency_key: str | None = None
    correlation_id: str | None = None
    celery_task_id: str | None = None
    input_filename: str
    input_size_bytes: int
    attempts: int
    max_retries: int
    error_code: str | None = None
    error_message: str | None = None
    dead_letter_reason: str | None = None
    result_url: str | None = None
    result_metadata: dict[str, Any] | None = None
    webhook_url: str | None = None
    webhook_status: str | None = None
    created_at: datetime
    queued_at: datetime | None = None
    started_at: datetime | None = None
    completed_at: datetime | None = None
    duration_ms: int | None = None
    attempt_records: list[JobAttemptResponse] = Field(default_factory=list)


class JobSummaryResponse(BaseModel):
    """Compact job representation for paginated list responses."""

    id: uuid.UUID
    job_type: str
    status: JobStatus
    priority: JobPriority
    progress: int
    input_filename: str
    attempts: int
    created_at: datetime
    completed_at: datetime | None = None
    duration_ms: int | None = None


class JobListResponse(BaseModel):
    """Paginated list of jobs."""

    items: list[JobSummaryResponse]
    total: int
    limit: int
    offset: int


class JobActionResponse(BaseModel):
    """Response for cancel or manual retry actions."""

    job_id: uuid.UUID
    status: JobStatus
    message: str
