"""Job lifecycle HTTP endpoints."""

import uuid

from fastapi import APIRouter, Depends, File, Form, Header, Query, Request, UploadFile, status
from fastapi.responses import FileResponse

from app.api.deps import get_job_service
from app.api.schemas.common import ErrorResponse
from app.api.schemas.job import (
    JobActionResponse,
    JobAttemptResponse,
    JobCreateResponse,
    JobDetailResponse,
    JobListResponse,
    JobSummaryResponse,
)
from app.core.security import verify_api_key
from app.db.models import Job
from app.domain.job_states import JobPriority, JobStatus
from app.services.job_service import JobService

router = APIRouter(
    prefix="/jobs",
    tags=["jobs"],
    dependencies=[Depends(verify_api_key)],
    responses={
        400: {"model": ErrorResponse},
        404: {"model": ErrorResponse},
        409: {"model": ErrorResponse},
        422: {"model": ErrorResponse},
        503: {"model": ErrorResponse},
    },
)


def _to_detail_response(job: Job) -> JobDetailResponse:
    result_url = (
        f"/jobs/{job.id}/result"
        if job.status == JobStatus.SUCCESS and job.output_path
        else None
    )
    attempts = [
        JobAttemptResponse(
            id=a.id,
            attempt_number=a.attempt_number,
            worker_hostname=a.worker_hostname,
            celery_task_id=a.celery_task_id,
            status=a.status,
            error_type=a.error_type,
            error_message=a.error_message,
            started_at=a.started_at,
            finished_at=a.finished_at,
            duration_ms=a.duration_ms,
        )
        for a in job.attempt_records
    ]
    return JobDetailResponse(
        id=job.id,
        job_type=job.job_type,
        status=job.status,
        priority=job.priority,
        progress=job.progress,
        idempotency_key=job.idempotency_key,
        correlation_id=job.correlation_id,
        celery_task_id=job.celery_task_id,
        input_filename=job.input_filename,
        input_size_bytes=job.input_size_bytes,
        attempts=job.attempts,
        max_retries=job.max_retries,
        error_code=job.error_code,
        error_message=job.error_message,
        dead_letter_reason=job.dead_letter_reason,
        result_url=result_url,
        result_metadata=job.result_metadata,
        webhook_url=job.webhook_url,
        webhook_status=job.webhook_status,
        created_at=job.created_at,
        queued_at=job.queued_at,
        started_at=job.started_at,
        completed_at=job.completed_at,
        duration_ms=job.duration_ms,
        attempt_records=attempts,
    )


@router.post(
    "",
    response_model=JobCreateResponse,
    status_code=status.HTTP_202_ACCEPTED,
    summary="Submit an asynchronous background job",
)
async def create_job(
    request: Request,
    file: UploadFile = File(..., description="Input file to process (CSV or image)"),
    job_type: str = Form(
        ..., description="Registered handler type (e.g. csv_report, image_thumbnail)"
    ),
    priority: JobPriority = Form(default=JobPriority.DEFAULT, description="Queue priority"),
    webhook_url: str | None = Form(default=None, description="Optional callback URL"),
    options: str | None = Form(default=None, description="Optional JSON object of handler options"),
    idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
    service: JobService = Depends(get_job_service),
) -> JobCreateResponse:
    """Upload a file and enqueue an asynchronous background job."""
    correlation_id: str | None = getattr(request.state, "correlation_id", None)
    job, duplicate = await service.submit_job(
        upload=file,
        job_type=job_type,
        priority=priority,
        webhook_url=webhook_url,
        idempotency_key=idempotency_key,
        correlation_id=correlation_id,
        raw_options=options,
    )
    return JobCreateResponse(
        job_id=job.id,
        status=job.status,
        job_type=job.job_type,
        priority=job.priority,
        idempotency_key=job.idempotency_key,
        duplicate=duplicate,
        status_url=f"/jobs/{job.id}",
    )


@router.get(
    "",
    response_model=JobListResponse,
    summary="List jobs with optional filtering and pagination",
)
async def list_jobs(
    status_filter: JobStatus | None = Query(default=None, alias="status"),
    job_type: str | None = Query(default=None),
    limit: int = Query(default=20, ge=1, le=100),
    offset: int = Query(default=0, ge=0),
    service: JobService = Depends(get_job_service),
) -> JobListResponse:
    """List persisted jobs ordered newest first."""
    items, total = await service.list_jobs(
        status_filter=status_filter,
        job_type=job_type,
        limit=limit,
        offset=offset,
    )
    return JobListResponse(
        items=[
            JobSummaryResponse(
                id=j.id,
                job_type=j.job_type,
                status=j.status,
                priority=j.priority,
                progress=j.progress,
                input_filename=j.input_filename,
                attempts=j.attempts,
                created_at=j.created_at,
                completed_at=j.completed_at,
                duration_ms=j.duration_ms,
            )
            for j in items
        ],
        total=total,
        limit=limit,
        offset=offset,
    )


@router.get(
    "/{job_id}",
    response_model=JobDetailResponse,
    summary="Get job status, progress, timestamps, and error details",
)
async def get_job(
    job_id: uuid.UUID,
    service: JobService = Depends(get_job_service),
) -> JobDetailResponse:
    """Retrieve full status and attempt history for a specific job."""
    job = await service.get_job(job_id)
    return _to_detail_response(job)


@router.post(
    "/{job_id}/cancel",
    response_model=JobActionResponse,
    summary="Cancel a pending, queued, or running job",
)
async def cancel_job(
    job_id: uuid.UUID,
    service: JobService = Depends(get_job_service),
) -> JobActionResponse:
    """Transition a non-terminal job to CANCELLED and revoke its worker task."""
    job = await service.cancel_job(job_id)
    return JobActionResponse(
        job_id=job.id,
        status=job.status,
        message="Job cancelled",
    )


@router.post(
    "/{job_id}/retry",
    response_model=JobActionResponse,
    summary="Manually retry a FAILED or DEAD_LETTER job",
)
async def retry_job(
    job_id: uuid.UUID,
    service: JobService = Depends(get_job_service),
) -> JobActionResponse:
    """Re-enqueue a failed or dead-lettered job onto its priority queue."""
    job = await service.retry_job(job_id)
    return JobActionResponse(
        job_id=job.id,
        status=job.status,
        message="Job re-queued for execution",
    )


@router.get(
    "/{job_id}/result",
    summary="Download the processed output artifact for a succeeded job",
)
async def download_result(
    job_id: uuid.UUID,
    service: JobService = Depends(get_job_service),
) -> FileResponse:
    """Download the generated output file for a completed job."""
    file_path, filename, content_type = await service.get_result_file(job_id)
    return FileResponse(
        path=file_path,
        filename=filename,
        media_type=content_type,
    )
