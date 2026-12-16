"""End-to-end workflow test: upload -> enqueue -> worker -> webhook -> result download."""

from collections.abc import AsyncIterator
from pathlib import Path

import httpx
import pytest
from sqlalchemy import create_engine
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from app.core.config import Settings, get_settings
from app.db.base import Base
from app.db.session import get_async_session, get_sync_engine, get_sync_session_factory
from app.domain.job_states import JobPriority
from app.main import create_app
from app.services.storage import LocalStorageBackend
from app.workers.celery_app import celery_app
from app.workers.tasks.process_job import process_job_task


class EagerDispatcher:
    """Dispatcher recording enqueued job IDs so the E2E test runs Celery after 202."""

    def __init__(self) -> None:
        self.queued: list[tuple[str, str | None]] = []

    def enqueue_job(
        self,
        job_id: object,
        *,
        priority: JobPriority,
        correlation_id: str | None = None,
    ) -> str:
        self.queued.append((str(job_id), correlation_id))
        return f"eager-task-{job_id}"

    def revoke_task(self, celery_task_id: str) -> None:
        return None

    def ping_broker(self) -> bool:
        return True

    def get_queue_depths(self) -> dict[str, int]:
        return {"high": 0, "default": 0, "low": 0}

    def get_workers_online(self) -> int:
        return 1


@pytest.mark.e2e
async def test_full_job_lifecycle_upload_process_and_download(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    db_file = tmp_path / "e2e.db"
    storage_dir = tmp_path / "storage"
    monkeypatch.setenv("DATABASE_URL", f"sqlite+aiosqlite:///{db_file}")
    monkeypatch.setenv("SYNC_DATABASE_URL", f"sqlite:///{db_file}")
    monkeypatch.setenv("STORAGE_BASE_DIR", str(storage_dir))
    monkeypatch.setenv("CELERY_TASK_ALWAYS_EAGER", "true")
    monkeypatch.setenv("LOG_JSON", "false")

    get_settings.cache_clear()
    get_sync_engine.cache_clear()
    get_sync_session_factory.cache_clear()

    sync_engine = create_engine(f"sqlite:///{db_file}")
    Base.metadata.create_all(sync_engine)
    sync_engine.dispose()

    async_engine = create_async_engine(f"sqlite+aiosqlite:///{db_file}")
    async_factory = async_sessionmaker(async_engine, expire_on_commit=False)

    settings = Settings(
        database_url=f"sqlite+aiosqlite:///{db_file}",
        sync_database_url=f"sqlite:///{db_file}",
        storage_base_dir=storage_dir,
        celery_task_always_eager=True,
        log_json=False,
    )
    dispatcher = EagerDispatcher()
    app = create_app(settings)
    app.state.storage_backend = LocalStorageBackend(storage_dir)
    app.state.task_dispatcher = dispatcher

    async def override_session() -> AsyncIterator[AsyncSession]:
        async with async_factory() as session:
            yield session

    app.dependency_overrides[get_async_session] = override_session
    app.dependency_overrides[get_settings] = lambda: settings
    celery_app.conf.task_always_eager = True

    delivered_webhooks: list[str] = []
    monkeypatch.setattr(
        "app.workers.tasks.notifications.WebhookNotifier.notify",
        lambda _self, event: delivered_webhooks.append(str(event.job_id)) or True,
    )

    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        resp = await client.post(
            "/jobs",
            files={"file": ("orders.csv", b"product,qty,price\nA,2,10\nB,3,20\n", "text/csv")},
            data={
                "job_type": "csv_report",
                "priority": "high",
                "webhook_url": "https://hooks.example.com/done",
            },
            headers={"Idempotency-Key": "e2e-orders-1"},
        )
        assert resp.status_code == 202
        job_id = resp.json()["job_id"]
        assert resp.json()["status"] == "QUEUED"

        # Worker executes the queued job in eager mode
        queued_id, queued_corr = dispatcher.queued.pop(0)
        process_job_task.apply(args=[queued_id], kwargs={"correlation_id": queued_corr}).get()

        detail = await client.get(f"/jobs/{job_id}")
        assert detail.status_code == 200
        body = detail.json()
        assert body["status"] == "SUCCESS"
        assert body["progress"] == 100
        assert body["webhook_status"] == "DELIVERED"
        assert body["result_metadata"]["row_count"] == 2
        assert delivered_webhooks == [job_id]

        result_resp = await client.get(f"/jobs/{job_id}/result")
        assert result_resp.status_code == 200
        assert b'"row_count": 2' in result_resp.content

        metrics = await client.get("/metrics")
        assert metrics.status_code == 200
        assert metrics.json()["success_count"] == 1

    celery_app.conf.task_always_eager = False
    await async_engine.dispose()
    get_settings.cache_clear()
    get_sync_engine.cache_clear()
    get_sync_session_factory.cache_clear()
