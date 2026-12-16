"""Async (FastAPI) and sync (Celery worker) SQLAlchemy session management."""

from collections.abc import AsyncIterator, Iterator
from contextlib import contextmanager
from functools import lru_cache

from sqlalchemy import Engine, create_engine
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)
from sqlalchemy.orm import Session, sessionmaker

from app.core.config import get_settings


@lru_cache
def get_async_engine() -> AsyncEngine:
    """Create and cache the async SQLAlchemy engine for FastAPI."""
    settings = get_settings()
    kwargs: dict[str, object] = {"echo": settings.db_echo, "pool_pre_ping": True}
    if not settings.database_url.startswith("sqlite"):
        kwargs["pool_size"] = settings.db_pool_size
        kwargs["max_overflow"] = settings.db_max_overflow
    return create_async_engine(settings.database_url, **kwargs)


@lru_cache
def get_async_session_factory() -> async_sessionmaker[AsyncSession]:
    """Return cached async session maker."""
    return async_sessionmaker(
        bind=get_async_engine(),
        expire_on_commit=False,
        autoflush=False,
    )


async def get_async_session() -> AsyncIterator[AsyncSession]:
    """FastAPI dependency yielding an async database session."""
    factory = get_async_session_factory()
    async with factory() as session:
        yield session


@lru_cache
def get_sync_engine() -> Engine:
    """Create and cache the synchronous SQLAlchemy engine for Celery workers."""
    settings = get_settings()
    kwargs: dict[str, object] = {"echo": settings.db_echo, "pool_pre_ping": True}
    if not settings.sync_database_url.startswith("sqlite"):
        kwargs["pool_size"] = settings.db_pool_size
        kwargs["max_overflow"] = settings.db_max_overflow
    return create_engine(settings.sync_database_url, **kwargs)


@lru_cache
def get_sync_session_factory() -> sessionmaker[Session]:
    """Return cached sync session maker."""
    return sessionmaker(
        bind=get_sync_engine(),
        expire_on_commit=False,
        autoflush=False,
    )


@contextmanager
def get_sync_session() -> Iterator[Session]:
    """Context manager yielding a synchronous session with commit/rollback handling."""
    factory = get_sync_session_factory()
    session = factory()
    try:
        yield session
        session.commit()
    except Exception:
        session.rollback()
        raise
    finally:
        session.close()
