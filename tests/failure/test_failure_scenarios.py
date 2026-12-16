"""Failure injection tests covering worker crash, retries, DLQ, timeouts, and broker outage."""

import json
import logging
import sys
import uuid
from collections.abc import Iterator
from pathlib import Path

import pytest
from celery.exceptions import SoftTimeLimitExceeded
from sqlalchemy import create_engine
from sqlalchemy.orm import Session, sessionmaker

from app.core.config import get_settings
from app.core.logging import configure_logging
from app.db.base import Base
from app.db.models import Job
from app.db.repositories.job_repo import SyncJobRepository
from app.db.session import get_sync_engine, get_sync_session_factory
from app.domain.exceptions import TransientJobError
from app.domain.job_states import JobPriority, JobStatus
from app.services.broker import BrokerUnavailableError
from app.services.storage import LocalStorageBackend
from app.workers.celery_app import celery_app
from app.workers.handlers.base import HandlerResult, JobContext
from app.workers.tasks.cleanup import reconcile_pending_jobs_task
from app.workers.tasks.process_job import process_job_task


@pytest.fixture
def failure_env(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> Iterator[tuple[Path, sessionmaker[Session]]]:
    db_path = tmp_path / "failure.db"
    storage_dir = tmp_path / "storage"
    monkeypatch.setenv("SYNC_DATABASE_URL", f"sqlite:///{db_path}")
    monkeypatch.setenv("STORAGE_BASE_DIR", str(storage_dir))
    monkeypatch.setenv("CELERY_TASK_ALWAYS_EAGER", "true")
    monkeypatch.setenv("JOB_RETRY_BASE_DELAY_SECONDS", "1")
    monkeypatch.setenv("JOB_RETRY_MAX_DELAY_SECONDS", "2")
    monkeypatch.setenv("LOG_JSON", "false")

    get_settings.cache_clear()
    get_sync_engine.cache_clear()
    get_sync_session_factory.cache_clear()

    engine = create_engine(f"sqlite:///{db_path}")
    Base.metadata.create_all(engine)
    factory = sessionmaker(engine, expire_on_commit=False)
    celery_app.conf.task_always_eager = True
    monkeypatch.setattr(
        "app.workers.tasks.process_job._trigger_notifications",
        lambda *_args, **_kwargs: None,
    )

    yield storage_dir, factory

    celery_app.conf.task_always_eager = False
    engine.dispose()
    get_settings.cache_clear()
    get_sync_engine.cache_clear()
    get_sync_session_factory.cache_clear()


def _seed_csv_job(
    storage_dir: Path,
    factory: sessionmaker[Session],
    *,
    content: str = "col1,col2\n1,2\n",
    status: JobStatus = JobStatus.QUEUED,
    max_retries: int = 2,
    options: dict[str, object] | None = None,
) -> uuid.UUID:
    job_id = uuid.uuid4()
    in_file = storage_dir / str(job_id) / "input" / "data.csv"
    in_file.parent.mkdir(parents=True, exist_ok=True)
    in_file.write_text(content, encoding="utf-8")

    with factory() as session:
        session.add(
            Job(
                id=job_id,
                job_type="csv_report",
                status=status,
                priority=JobPriority.DEFAULT,
                input_filename="data.csv",
                input_size_bytes=in_file.stat().st_size,
                input_path=f"{job_id}/input/data.csv",
                max_retries=max_retries,
                options=options,
            )
        )
        session.commit()
    return job_id


@pytest.mark.failure
def test_worker_crash_mid_task_recovers_on_redelivery(
    failure_env: tuple[Path, sessionmaker[Session]],
) -> None:
    """Scenario 1: Worker dies mid-task (status=PROCESSING); acks_late redelivers and succeeds."""
    storage_dir, factory = failure_env
    job_id = _seed_csv_job(storage_dir, factory, status=JobStatus.PROCESSING)

    result = process_job_task.apply(args=[str(job_id)]).get()
    assert result["status"] == "SUCCESS"

    with factory() as session:
        job = SyncJobRepository(session).get_by_id(job_id)
        assert job is not None
        assert job.status == JobStatus.SUCCESS
        assert job.progress == 100
        assert job.output_path is not None


@pytest.mark.failure
def test_transient_error_retries_then_succeeds(
    failure_env: tuple[Path, sessionmaker[Session]],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Scenario 2: Handler raises TransientJobError twice, then succeeds on 3rd attempt."""
    storage_dir, factory = failure_env
    job_id = _seed_csv_job(storage_dir, factory, max_retries=3)

    calls = {"count": 0}
    real_handler = LocalStorageBackend(storage_dir)
    from app.workers.handlers.csv_report import CsvReportHandler

    orig_execute = CsvReportHandler.execute

    def flaky_execute(self: CsvReportHandler, ctx: JobContext) -> HandlerResult:
        calls["count"] += 1
        if calls["count"] < 3:
            raise TransientJobError(f"Transient failure #{calls['count']}")
        return orig_execute(self, ctx)

    monkeypatch.setattr(CsvReportHandler, "execute", flaky_execute)
    assert real_handler is not None

    res = process_job_task.apply(args=[str(job_id)]).get()
    assert res["status"] == "SUCCESS"
    assert calls["count"] == 3

    with factory() as session:
        job = session.get(Job, job_id)
        assert job is not None
        assert job.status == JobStatus.SUCCESS
        assert job.attempts == 3
        assert [a.status for a in job.attempt_records] == ["RETRYING", "RETRYING", "SUCCESS"]


@pytest.mark.failure
def test_permanent_error_fails_immediately_without_retry(
    failure_env: tuple[Path, sessionmaker[Session]],
) -> None:
    """Scenario 3: Malformed CSV fails immediately without burning retries."""
    storage_dir, factory = failure_env
    job_id = _seed_csv_job(storage_dir, factory, content="a,b\n1,2,3\n", max_retries=3)

    res = process_job_task.apply(args=[str(job_id)]).get()
    assert res["status"] == "FAILED"
    assert res["error_code"] == "MALFORMED_CSV_ROW"

    with factory() as session:
        job = session.get(Job, job_id)
        assert job is not None
        assert job.status == JobStatus.FAILED
        assert job.attempts == 1
        assert len(job.attempt_records) == 1
        assert job.attempt_records[0].status == "FAILED"


@pytest.mark.failure
def test_retries_exhausted_transitions_to_dead_letter_with_alert_log(
    failure_env: tuple[Path, sessionmaker[Session]],
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Scenario 4: Exhausted transient retries transition job to DEAD_LETTER and emit alert log."""
    storage_dir, factory = failure_env
    configure_logging(log_level="INFO", log_json=True)
    for handler in logging.getLogger().handlers:
        if isinstance(handler, logging.StreamHandler):
            handler.setStream(sys.stdout)

    job_id = _seed_csv_job(
        storage_dir,
        factory,
        max_retries=2,
        options={"simulate_error": "transient"},
    )

    res = process_job_task.apply(args=[str(job_id)]).get()
    assert res["status"] == "DEAD_LETTER"

    with factory() as session:
        job = session.get(Job, job_id)
        assert job is not None
        assert job.status == JobStatus.DEAD_LETTER
        assert job.attempts == 3
        assert job.dead_lettered_at is not None
        assert job.dead_letter_reason is not None
        assert [a.status for a in job.attempt_records] == ["RETRYING", "RETRYING", "DEAD_LETTER"]

    log_lines = [line for line in capsys.readouterr().out.splitlines() if line.strip()]
    parsed_events = [json.loads(line) for line in log_lines if line.startswith("{")]
    dlq_alerts = [e for e in parsed_events if e.get("event") == "job_dead_lettered"]
    assert len(dlq_alerts) == 1
    assert dlq_alerts[0]["alert"] is True
    assert dlq_alerts[0]["job_id"] == str(job_id)


@pytest.mark.failure
def test_task_exceeding_soft_time_limit_fails_clearly(
    failure_env: tuple[Path, sessionmaker[Session]],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Scenario 5: SoftTimeLimitExceeded transitions job to FAILED with TIME_LIMIT_EXCEEDED."""
    storage_dir, factory = failure_env
    job_id = _seed_csv_job(storage_dir, factory, max_retries=3)

    from app.workers.handlers.csv_report import CsvReportHandler

    def timeout_execute(self: CsvReportHandler, ctx: JobContext) -> HandlerResult:
        raise SoftTimeLimitExceeded()

    monkeypatch.setattr(CsvReportHandler, "execute", timeout_execute)

    res = process_job_task.apply(args=[str(job_id)]).get()
    assert res["status"] == "FAILED"
    assert res["error_code"] == "TIME_LIMIT_EXCEEDED"

    with factory() as session:
        job = session.get(Job, job_id)
        assert job is not None
        assert job.status == JobStatus.FAILED
        assert job.error_code == "TIME_LIMIT_EXCEEDED"


@pytest.mark.failure
def test_redis_outage_recovery_reconciles_pending_jobs(
    failure_env: tuple[Path, sessionmaker[Session]],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Scenario 6: PENDING jobs left during Redis outage are re-queued when Redis recovers."""
    storage_dir, factory = failure_env
    job_id = _seed_csv_job(storage_dir, factory, status=JobStatus.PENDING)

    # First reconcile run while Redis is still down -> stays PENDING
    def fail_enqueue(*_args: object, **_kwargs: object) -> str:
        raise BrokerUnavailableError("Redis still down")

    monkeypatch.setattr(
        "app.workers.tasks.cleanup.CeleryTaskDispatcher.enqueue_job",
        fail_enqueue,
    )
    res_down = reconcile_pending_jobs_task.apply().get()
    assert res_down["requeued"] == 0

    with factory() as session:
        job = session.get(Job, job_id)
        assert job is not None
        assert job.status == JobStatus.PENDING

    # Redis recovers -> job transitions to QUEUED
    monkeypatch.setattr(
        "app.workers.tasks.cleanup.CeleryTaskDispatcher.enqueue_job",
        lambda *_args, **_kwargs: "recovered-celery-task-1",
    )
    res_up = reconcile_pending_jobs_task.apply().get()
    assert res_up["requeued"] == 1

    with factory() as session:
        job = session.get(Job, job_id)
        assert job is not None
        assert job.status == JobStatus.QUEUED
        assert job.celery_task_id == "recovered-celery-task-1"


@pytest.mark.failure
def test_webhook_down_retries_then_succeeds_and_exhausts(
    failure_env: tuple[Path, sessionmaker[Session]],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Scenario 8: Webhook retries when endpoint is down, then delivers or marks FAILED."""
    storage_dir, factory = failure_env
    monkeypatch.setenv("WEBHOOK_MAX_RETRIES", "2")
    get_settings.cache_clear()

    from app.services.notifier import WebhookNotifier
    from app.workers.tasks.notifications import deliver_webhook_task

    # 8a. Fails twice with 503, succeeds on 3rd attempt
    job_id = _seed_csv_job(storage_dir, factory, status=JobStatus.SUCCESS)
    with factory() as session:
        job = session.get(Job, job_id)
        assert job is not None
        job.webhook_url = "https://callback.example.com/hook"
        job.webhook_status = "PENDING"
        session.commit()

    calls = {"n": 0}

    def flaky_notify(self: WebhookNotifier, event: object) -> bool:
        calls["n"] += 1
        if calls["n"] < 3:
            raise TransientJobError("503 Service Unavailable")
        return True

    monkeypatch.setattr(WebhookNotifier, "notify", flaky_notify)
    res = deliver_webhook_task.apply(args=[str(job_id)]).get()
    assert res["status"] == "DELIVERED"
    assert res["attempts"] == 3

    with factory() as session:
        job = session.get(Job, job_id)
        assert job is not None
        assert job.webhook_status == "DELIVERED"
        assert job.webhook_attempts == 3

    # 8b. Always down -> exhausts retries and sets webhook_status=FAILED
    job_id_down = _seed_csv_job(storage_dir, factory, status=JobStatus.SUCCESS)
    with factory() as session:
        job2 = session.get(Job, job_id_down)
        assert job2 is not None
        job2.webhook_url = "https://down.example.com/hook"
        job2.webhook_status = "PENDING"
        session.commit()

    def always_down(self: WebhookNotifier, event: object) -> bool:
        raise TransientJobError("Connection refused")

    monkeypatch.setattr(WebhookNotifier, "notify", always_down)
    res2 = deliver_webhook_task.apply(args=[str(job_id_down)]).get()
    assert res2["status"] == "FAILED"
    assert res2["attempts"] == 3

    with factory() as session:
        job2 = session.get(Job, job_id_down)
        assert job2 is not None
        assert job2.webhook_status == "FAILED"

