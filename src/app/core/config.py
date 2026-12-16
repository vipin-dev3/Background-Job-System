"""Application settings loaded from environment variables."""

from functools import lru_cache
from pathlib import Path
from typing import Literal

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Typed application configuration via pydantic-settings."""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
        case_sensitive=False,
    )

    # Application
    app_name: str = "async-job-system"
    app_env: Literal["development", "testing", "staging", "production"] = "development"
    debug: bool = False
    log_level: str = "INFO"
    log_json: bool = True
    api_host: str = "0.0.0.0"
    api_port: int = 8000

    # Security & Webhooks
    webhook_signing_secret: str = "dev-webhook-secret-change-in-production"
    api_key: str | None = None

    # Database
    database_url: str = "postgresql+asyncpg://jobuser:jobpass@localhost:5432/jobsystem"
    sync_database_url: str = "postgresql+psycopg://jobuser:jobpass@localhost:5432/jobsystem"
    db_echo: bool = False
    db_pool_size: int = 10
    db_max_overflow: int = 20

    # Redis & Celery
    celery_broker_url: str = "redis://localhost:6379/0"
    celery_result_backend: str = "redis://localhost:6379/1"
    celery_task_always_eager: bool = False
    celery_worker_concurrency: int = 4

    # Retry & Timeout Policies
    job_default_max_retries: int = Field(default=3, ge=0, le=20)
    job_retry_base_delay_seconds: int = Field(default=2, ge=1)
    job_retry_max_delay_seconds: int = Field(default=60, ge=1)
    job_soft_time_limit_seconds: int = Field(default=120, ge=1)
    job_hard_time_limit_seconds: int = Field(default=150, ge=2)

    # Webhooks
    webhook_max_retries: int = Field(default=4, ge=0, le=10)
    webhook_timeout_seconds: float = Field(default=10.0, gt=0.1)

    # Storage & Retention
    storage_base_dir: Path = Path("./data/jobs")
    max_upload_size_bytes: int = Field(default=10 * 1024 * 1024, ge=1)
    job_retention_hours: int = Field(default=168, ge=1)

    @property
    def is_production(self) -> bool:
        """Return True when running in production mode."""
        return self.app_env == "production"


@lru_cache
def get_settings() -> Settings:
    """Return a cached Settings instance."""
    return Settings()
