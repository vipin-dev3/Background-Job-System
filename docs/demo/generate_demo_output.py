"""Reproducibly execute real API requests and capture verbatim JSON outputs to docs/demo/.

Run with:
    python docs/demo/generate_demo_output.py
"""

from __future__ import annotations

import asyncio
import json
import os
import tempfile
from collections.abc import AsyncIterator
from pathlib import Path

import httpx
from sqlalchemy import create_engine
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

ROOT_DIR = Path(__file__).resolve().parents[2]
SAMPLE_CSV = ROOT_DIR / "sample_data" / "valid_sales.csv"
MALFORMED_CSV = ROOT_DIR / "sample_data" / "malformed.csv"
OUTPUT_MD = Path(__file__).resolve().parent / "sample_responses.md"


class _DemoDispatcher:
    def __init__(self) -> None:
        self.queued: list[tuple[str, str | None]] = []

    def enqueue_job(
        self,
        job_id: object,
        *,
        priority: object,
        correlation_id: str | None = None,
    ) -> str:
        self.queued.append((str(job_id), correlation_id))
        return f"celery-demo-{str(job_id)[:8]}"

    def revoke_task(self, celery_task_id: str) -> None:
        return None

    def ping_broker(self) -> bool:
        return True

    def get_queue_depths(self) -> dict[str, int]:
        return {"high": len(self.queued), "default": 0, "low": 0}

    def get_workers_online(self) -> int:
        return 2


async def _capture() -> str:
    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
        tmp_path = Path(tmp)
        db_file = tmp_path / "demo_capture.db"
        storage_dir = tmp_path / "storage"

        os.environ["DATABASE_URL"] = f"sqlite+aiosqlite:///{db_file}"
        os.environ["SYNC_DATABASE_URL"] = f"sqlite:///{db_file}"
        os.environ["STORAGE_BASE_DIR"] = str(storage_dir)
        os.environ["CELERY_TASK_ALWAYS_EAGER"] = "true"
        os.environ["LOG_JSON"] = "false"

        from app.core.config import Settings, get_settings
        from app.db.base import Base
        from app.db.session import get_async_session, get_sync_engine, get_sync_session_factory
        from app.main import create_app
        from app.services.storage import LocalStorageBackend
        from app.workers.celery_app import celery_app
        from app.workers.tasks.process_job import process_job_task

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
        dispatcher = _DemoDispatcher()
        app = create_app(settings)
        app.state.storage_backend = LocalStorageBackend(storage_dir)
        app.state.task_dispatcher = dispatcher

        async def override_session() -> AsyncIterator[AsyncSession]:
            async with async_factory() as session:
                yield session

        app.dependency_overrides[get_async_session] = override_session
        app.dependency_overrides[get_settings] = lambda: settings
        celery_app.conf.task_always_eager = True

        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(
            transport=transport, base_url="http://localhost:8000"
        ) as client:
            with SAMPLE_CSV.open("rb") as f:
                submit_resp = await client.post(
                    "/jobs",
                    files={"file": ("valid_sales.csv", f, "text/csv")},
                    data={"job_type": "csv_report", "priority": "high"},
                    headers={
                        "Idempotency-Key": "sales-2026-12-16",
                        "X-Correlation-ID": "corr-demo-001",
                    },
                )
            submit_json = submit_resp.json()
            job_id = submit_json["job_id"]

            queued_id, queued_corr = dispatcher.queued.pop(0)
            process_job_task.apply(args=[queued_id], kwargs={"correlation_id": queued_corr}).get()

            detail_resp = await client.get(f"/jobs/{job_id}")
            result_resp = await client.get(f"/jobs/{job_id}/result")

            with MALFORMED_CSV.open("rb") as f:
                await client.post(
                    "/jobs",
                    files={"file": ("malformed.csv", f, "text/csv")},
                    data={"job_type": "csv_report", "priority": "default"},
                )
            bad_id, bad_corr = dispatcher.queued.pop(0)
            process_job_task.apply(args=[bad_id], kwargs={"correlation_id": bad_corr}).get()
            bad_detail = await client.get(f"/jobs/{bad_id}")

            health_resp = await client.get("/health")
            metrics_resp = await client.get("/metrics")

        await async_engine.dispose()
        get_sync_engine().dispose()

    def fmt(obj: object) -> str:
        return json.dumps(obj, indent=2)

    sections = [
        "# Reproducible API Sample Outputs",
        "",
        "Generated automatically by `python docs/demo/generate_demo_output.py` "
        "from real FastAPI + Celery eager-mode execution over `sample_data/`.",
        "",
        "## 1. `POST /jobs` (202 Accepted)",
        "",
        "```json",
        fmt(submit_json),
        "```",
        "",
        "## 2. `GET /jobs/{job_id}` (Completed CSV Report)",
        "",
        "```json",
        fmt(detail_resp.json()),
        "```",
        "",
        "## 3. `GET /jobs/{job_id}/result` (Generated `report.json`)",
        "",
        "```json",
        fmt(result_resp.json()),
        "```",
        "",
        "## 4. `GET /jobs/{bad_job_id}` (Permanent Validation Failure)",
        "",
        "```json",
        fmt(bad_detail.json()),
        "```",
        "",
        "## 5. `GET /health` & `GET /metrics`",
        "",
        "```json",
        fmt(health_resp.json()),
        "```",
        "",
        "```json",
        fmt(metrics_resp.json()),
        "```",
        "",
    ]
    return "\n".join(sections)


if __name__ == "__main__":
    rendered = asyncio.run(_capture())
    OUTPUT_MD.write_text(rendered, encoding="utf-8")
    print(f"Wrote {OUTPUT_MD}")
