from collections.abc import AsyncIterator

from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.orm import DeclarativeBase

from app.config import get_settings


class Base(DeclarativeBase):
    pass


_engine: AsyncEngine | None = None
_session_factory: async_sessionmaker[AsyncSession] | None = None


def init_engine(url: str | None = None) -> AsyncEngine:
    """Create (or replace) the global engine. Tests call this with a SQLite URL."""
    global _engine, _session_factory
    url = url or get_settings().database_url
    kwargs = {} if url.startswith("sqlite") else {"pool_size": 10, "max_overflow": 20, "pool_pre_ping": True}
    _engine = create_async_engine(url, **kwargs)
    _session_factory = async_sessionmaker(_engine, expire_on_commit=False)
    return _engine


def get_engine() -> AsyncEngine:
    if _engine is None:
        init_engine()
    assert _engine is not None
    return _engine


def session_factory() -> async_sessionmaker[AsyncSession]:
    if _session_factory is None:
        init_engine()
    assert _session_factory is not None
    return _session_factory


async def create_tables() -> None:
    from app import models  # noqa: F401  (register models)

    async with get_engine().begin() as conn:
        await conn.run_sync(Base.metadata.create_all)


async def create_tables_with_retry(attempts: int = 30, delay: float = 2.0) -> None:
    """Wait for the database to accept connections, then create tables.

    The API and several workers often start together (docker compose, VS Code compound
    launch). Retrying covers both "database not ready yet" and two processes racing
    to create the same tables.
    """
    import asyncio
    import logging

    for attempt in range(1, attempts + 1):
        try:
            await create_tables()
            return
        except Exception as exc:  # connection refused, duplicate object during a race, ...
            if attempt == attempts:
                raise
            logging.getLogger("db").warning("database not ready (%s); retrying in %.0fs", type(exc).__name__, delay)
            await asyncio.sleep(delay)


async def get_session() -> AsyncIterator[AsyncSession]:
    async with session_factory()() as session:
        yield session
