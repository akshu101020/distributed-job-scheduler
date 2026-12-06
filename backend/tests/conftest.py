import pytest
import pytest_asyncio
from fakeredis import FakeAsyncRedis
from httpx import ASGITransport, AsyncClient

from app.config import Settings
from app.db import create_tables, init_engine, session_factory
from app.main import app
from app.queue import JobQueue
from app.worker import Worker


@pytest_asyncio.fixture
async def redis():
    r = FakeAsyncRedis()
    yield r
    await r.flushall()
    await r.aclose()


@pytest_asyncio.fixture
async def db(tmp_path):
    engine = init_engine(f"sqlite+aiosqlite:///{tmp_path / 'test.db'}")
    await create_tables()
    yield session_factory()
    await engine.dispose()


@pytest.fixture
def queue(redis):
    return JobQueue(redis)


@pytest.fixture
def settings():
    return Settings(worker_poll_interval=0.01, retry_backoff_base=2.0, visibility_timeout=30)


@pytest.fixture
def worker(queue, db, settings):
    return Worker(queue, db, settings, concurrency=2, worker_id="test-worker")


@pytest_asyncio.fixture
async def client(redis, db):
    app.state.testing = True
    app.state.redis = redis
    async with app.router.lifespan_context(app):
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as c:
            yield c
