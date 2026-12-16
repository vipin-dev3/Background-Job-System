"""Integration tests for FastAPI endpoints, persistence, idempotency, and error paths."""

import uuid
from collections.abc import AsyncIterator
from pathlib import Path

import httpx
import pytest
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from app.core.config import Settings
from app.db.base import Base
from app.db.repositories.job_repo import AsyncJobRepository
from app.db.session import get_async_session
from app.domain.job_states import JobPriority, JobStatus
from app.main import create_app
from app.services.broker import BrokerUnavailableError
from app.services.storage import LocalStorageBackend


class FakeDispatcher:
    """In-memory TaskDispatcher test double recording dispatched and revoked tasks."""

    def __init__(self, *, broker_up: bool = True) -> None:
        self.broker_up = broker_up
        self.enqueued: list[tuple[uuid.UUID, JobPriority, str | None]] = []
        self.revoked: list[str] = []

    def enqueue_job(
        self,
        job_id: uuid.UUID,
        *,
        priority: JobPriority,
        correlation_id: str | None = None,
    ) -> str:
        if not self.broker_up:
            raise BrokerUnavailableError("Simulated Redis outage")
        self.enqueued.append((job_id, priority, correlation_id))
        return f"task-{job_id}"

    def revoke_task(self, celery_task_id: str) -> None:
        self.revoked.append(celery_task_id)

    def ping_broker(self) -> bool:
        return self.broker_up

    def get_queue_depths(self) -> dict[str, int]:
        return {"high": 1, "default": 2, "low": 0}

    def get_workers_online(self) -> int:
        return 2 if self.broker_up else 0


ApiContext = tuple[
    httpx.AsyncClient,
    async_sessionmaker[AsyncSession],
    FakeDispatcher,
    LocalStorageBackend,
]


@pytest.fixture
async def api_context(tmp_path: Path) -> AsyncIterator[ApiContext]:
    db_file = tmp_path / "api_test.db"
    engine = create_async_engine(f"sqlite+aiosqlite:///{db_file}")
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)

    session_factory = async_sessionmaker(engine, expire_on_commit=False)
    storage = LocalStorageBackend(tmp_path / "storage")
    dispatcher = FakeDispatcher(broker_up=True)
    settings = Settings(
        log_json=False,
        storage_base_dir=tmp_path / "storage",
        max_upload_size_bytes=1024,
    )
    app = create_app(settings)
    app.state.storage_backend = storage
    app.state.task_dispatcher = dispatcher

    async def override_session() -> AsyncIterator[AsyncSession]:
        async with session_factory() as session:
            yield session

    app.dependency_overrides[get_async_session] = override_session
    app.dependency_overrides[type(settings)] = lambda: settings

    from app.core.config import get_settings

    app.dependency_overrides[get_settings] = lambda: settings

    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        yield client, session_factory, dispatcher, storage

    await engine.dispose()


@pytest.mark.integration
async def test_submit_get_list_cancel_and_idempotency(api_context: ApiContext) -> None:
    client, _, dispatcher, _ = api_context

    # 1. Submit job with idempotency key
    resp = await client.post(
        "/jobs",
        files={"file": ("sales.csv", b"region,amount\nus,100\n", "text/csv")},
        data={"job_type": "csv_report", "priority": "high", "webhook_url": "https://example.com/hook"},
        headers={"Idempotency-Key": "sales-batch-1", "X-Correlation-ID": "corr-900"},
    )
    assert resp.status_code == 202
    created = resp.json()
    job_id = created["job_id"]
    assert created["status"] == "QUEUED"
    assert created["priority"] == "high"
    assert created["duplicate"] is False
    assert len(dispatcher.enqueued) == 1

    # 2. Duplicate submission returns same job without enqueuing again
    dup = await client.post(
        "/jobs",
        files={"file": ("sales.csv", b"region,amount\nus,100\n", "text/csv")},
        data={"job_type": "csv_report", "priority": "high"},
        headers={"Idempotency-Key": "sales-batch-1"},
    )
    assert dup.status_code == 202
    assert dup.json()["job_id"] == job_id
    assert dup.json()["duplicate"] is True
    assert len(dispatcher.enqueued) == 1

    # 3. Get job details
    detail = await client.get(f"/jobs/{job_id}")
    assert detail.status_code == 200
    assert detail.json()["correlation_id"] == "corr-900"
    assert detail.json()["status"] == "QUEUED"

    # 4. List jobs with filters
    listed = await client.get(
        "/jobs", params={"status": "QUEUED", "job_type": "csv_report", "limit": 10}
    )
    assert listed.status_code == 200
    assert listed.json()["total"] == 1
    assert listed.json()["items"][0]["id"] == job_id

    # 5. Result not ready yet -> 409
    not_ready = await client.get(f"/jobs/{job_id}/result")
    assert not_ready.status_code == 409
    assert not_ready.json()["error"]["code"] == "RESULT_NOT_READY"

    # 6. Cancel job
    cancelled = await client.post(f"/jobs/{job_id}/cancel")
    assert cancelled.status_code == 200
    assert cancelled.json()["status"] == "CANCELLED"
    assert len(dispatcher.revoked) == 1

    # 7. Cancelling again -> 409 conflict
    cancel_again = await client.post(f"/jobs/{job_id}/cancel")
    assert cancel_again.status_code == 409


@pytest.mark.integration
async def test_manual_retry_and_result_download(api_context: ApiContext) -> None:
    client, session_factory, dispatcher, storage = api_context

    resp = await client.post(
        "/jobs",
        files={"file": ("data.csv", b"a,b\n1,2\n", "text/csv")},
        data={"job_type": "csv_report"},
    )
    job_id = uuid.UUID(resp.json()["job_id"])

    # Simulate worker failure
    async with session_factory() as session:
        repo = AsyncJobRepository(session)
        job = await repo.get_by_id(job_id)
        assert job is not None
        await repo.transition(job, JobStatus.STARTED)
        await repo.transition(
            job, JobStatus.FAILED, error_code="BOOM", error_message="Temporary issue"
        )
        await session.commit()

    # Manual retry succeeds
    retried = await client.post(f"/jobs/{job_id}/retry")
    assert retried.status_code == 200
    assert retried.json()["status"] == "QUEUED"
    assert len(dispatcher.enqueued) == 2

    # Simulate worker completion + output file
    out_file = storage.save_output_bytes(
        job_id, "report.json", b'{"ok":true}', content_type="application/json"
    )
    async with session_factory() as session:
        repo = AsyncJobRepository(session)
        job = await repo.get_by_id(job_id)
        assert job is not None
        await repo.transition(job, JobStatus.STARTED)
        await repo.transition(
            job,
            JobStatus.SUCCESS,
            output_path=out_file.relative_path,
            output_content_type="application/json",
            result_metadata={"rows": 1},
        )
        await session.commit()

    dl = await client.get(f"/jobs/{job_id}/result")
    assert dl.status_code == 200
    assert dl.content == b'{"ok":true}'


@pytest.mark.integration
async def test_validation_errors_broker_outage_health_and_metrics(
    api_context: ApiContext,
) -> None:
    client, session_factory, dispatcher, _ = api_context

    # Unsupported job type
    bad_type = await client.post(
        "/jobs",
        files={"file": ("a.csv", b"x\n1\n", "text/csv")},
        data={"job_type": "unknown_type"},
    )
    assert bad_type.status_code == 400
    assert bad_type.json()["error"]["code"] == "UNSUPPORTED_JOB_TYPE"

    # File too large
    too_big = await client.post(
        "/jobs",
        files={"file": ("big.csv", b"x" * 2048, "text/csv")},
        data={"job_type": "csv_report"},
    )
    assert too_big.status_code == 413
    assert too_big.json()["error"]["code"] == "FILE_TOO_LARGE"

    # Health & Metrics when healthy
    health = await client.get("/health")
    assert health.status_code == 200
    assert health.json()["status"] == "ok"

    metrics = await client.get("/metrics")
    assert metrics.status_code == 200
    assert metrics.json()["queue_depth"] == {"high": 1, "default": 2, "low": 0}
    assert metrics.json()["workers_online"] == 2

    # Broker outage returns 503 and leaves job persisted in PENDING state
    dispatcher.broker_up = False
    outage = await client.post(
        "/jobs",
        files={"file": ("ok.csv", b"a\n1\n", "text/csv")},
        data={"job_type": "csv_report"},
    )
    assert outage.status_code == 503
    outage_body = outage.json()
    assert outage_body["error"]["code"] == "BROKER_UNAVAILABLE"
    pending_id = uuid.UUID(outage_body["error"]["details"]["job_id"])

    async with session_factory() as session:
        repo = AsyncJobRepository(session)
        persisted = await repo.get_by_id(pending_id)
        assert persisted is not None
        assert persisted.status == JobStatus.PENDING

    degraded = await client.get("/health")
    assert degraded.status_code == 503
    assert degraded.json()["status"] == "degraded"
