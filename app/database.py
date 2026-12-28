"""Async SQLAlchemy engine, session factory, and lifecycle helpers."""

from collections.abc import AsyncIterator

from sqlalchemy import event
from sqlalchemy.engine import Engine
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)
from sqlalchemy.orm import DeclarativeBase

from app.config import get_settings


class Base(DeclarativeBase):
    """Declarative base shared by all ORM models."""


def _normalize_database_url(url: str) -> str:
    """Ensure postgres:// URLs use the asyncpg driver when supplied."""
    if url.startswith("postgres://"):
        return url.replace("postgres://", "postgresql+asyncpg://", 1)
    if url.startswith("postgresql://") and "+asyncpg" not in url:
        return url.replace("postgresql://", "postgresql+asyncpg://", 1)
    return url


@event.listens_for(Engine, "connect")
def _set_sqlite_pragma(dbapi_connection, _connection_record) -> None:
    """Enable foreign key enforcement for SQLite connections."""
    module_name = dbapi_connection.__class__.__module__
    if "sqlite" in module_name:
        cursor = dbapi_connection.cursor()
        cursor.execute("PRAGMA foreign_keys=ON")
        cursor.close()


_engine: AsyncEngine | None = None
_session_factory: async_sessionmaker[AsyncSession] | None = None
_configured_url: str | None = None


def get_engine(database_url: str | None = None) -> AsyncEngine:
    """Return (or lazily initialize) the async SQLAlchemy engine."""
    global _engine, _session_factory, _configured_url
    target_url = _normalize_database_url(database_url or get_settings().database_url)
    if _engine is None or _configured_url != target_url:
        connect_args = {"check_same_thread": False} if target_url.startswith("sqlite") else {}
        _engine = create_async_engine(target_url, future=True, connect_args=connect_args)
        _session_factory = async_sessionmaker(
            bind=_engine,
            class_=AsyncSession,
            expire_on_commit=False,
        )
        _configured_url = target_url
    return _engine


def get_session_factory(database_url: str | None = None) -> async_sessionmaker[AsyncSession]:
    """Return the async session maker bound to the current engine."""
    get_engine(database_url)
    assert _session_factory is not None
    return _session_factory


async def dispose_engine() -> None:
    """Dispose the active engine cleanly (used on shutdown and between tests)."""
    global _engine, _session_factory, _configured_url
    if _engine is not None:
        await _engine.dispose()
    _engine = None
    _session_factory = None
    _configured_url = None


async def init_db(database_url: str | None = None) -> None:
    """Create database tables if they do not already exist."""
    import app.models  # noqa: F401 - register ORM models on Base.metadata

    engine = get_engine(database_url)
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)


async def get_db() -> AsyncIterator[AsyncSession]:
    """FastAPI dependency yielding an async database session."""
    session_factory = get_session_factory()
    async with session_factory() as session:
        yield session
