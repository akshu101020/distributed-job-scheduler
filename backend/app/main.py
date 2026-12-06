import asyncio
from contextlib import asynccontextmanager

from fastapi import Depends, FastAPI, HTTPException, Query, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from redis.asyncio import Redis
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from app import service
from app.config import get_settings
from app.db import create_tables_with_retry, get_session, init_engine
from app.models import JobStatus
from app.queue import JobQueue
from app.schemas import JobCreate, JobOut, JobPage, Stats, TaskTypeInfo, WorkerInfo
from app.tasks import REGISTRY


def _connect_redis(url: str):
    if url.startswith("fakeredis"):
        from fakeredis import FakeAsyncRedis  # dev dependency, used only in local demo mode

        return FakeAsyncRedis()
    return Redis.from_url(url)


@asynccontextmanager
async def lifespan(app: FastAPI):
    settings = get_settings()
    testing = getattr(app.state, "testing", False)
    if not testing:
        init_engine(settings.database_url)
        await create_tables_with_retry()
        app.state.redis = _connect_redis(settings.redis_url)
    app.state.queue = JobQueue(app.state.redis)

    worker_task = worker = None
    if not testing and settings.embedded_workers > 0:
        from app.db import session_factory
        from app.worker import Worker

        worker = Worker(app.state.queue, session_factory(), settings, concurrency=settings.embedded_workers)
        worker_task = asyncio.create_task(worker.run())
    yield
    if worker is not None:
        worker.stop()
        await worker_task
    if not testing:
        await app.state.redis.aclose()


settings = get_settings()
app = FastAPI(
    title=settings.app_name,
    version="1.0.0",
    description="Create, schedule and monitor background jobs processed by distributed workers.",
    lifespan=lifespan,
)
app.add_middleware(
    CORSMiddleware,
    allow_origins=settings.cors_origin_list,
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.exception_handler(service.JobError)
async def job_error_handler(_: Request, exc: service.JobError):
    return JSONResponse(status_code=exc.status_code, content={"detail": exc.message})


def get_queue(request: Request) -> JobQueue:
    return request.app.state.queue


@app.get("/health", tags=["system"])
async def health(request: Request, session: AsyncSession = Depends(get_session)):
    checks = {}
    try:
        await session.execute(text("SELECT 1"))
        checks["database"] = "ok"
    except Exception as exc:  # pragma: no cover - depends on infra
        checks["database"] = f"error: {exc}"
    try:
        await request.app.state.redis.ping()
        checks["redis"] = "ok"
    except Exception as exc:  # pragma: no cover
        checks["redis"] = f"error: {exc}"
    healthy = all(v == "ok" for v in checks.values())
    return JSONResponse(status_code=200 if healthy else 503, content={"status": "ok" if healthy else "degraded", **checks})


@app.get("/api/task-types", response_model=list[TaskTypeInfo], tags=["jobs"])
async def task_types():
    return [TaskTypeInfo(name=t.name, description=t.description, example_payload=t.example_payload) for t in REGISTRY.values()]


@app.post("/api/jobs", response_model=JobOut, status_code=201, tags=["jobs"])
async def create_job(data: JobCreate, session: AsyncSession = Depends(get_session), queue: JobQueue = Depends(get_queue)):
    return await service.create_job(session, queue, data)


@app.post("/api/jobs/batch", response_model=list[JobOut], status_code=201, tags=["jobs"])
async def create_jobs(
    data: list[JobCreate], session: AsyncSession = Depends(get_session), queue: JobQueue = Depends(get_queue)
):
    if len(data) > 500:
        raise HTTPException(422, "At most 500 jobs per batch")
    return [await service.create_job(session, queue, item) for item in data]


@app.get("/api/jobs", response_model=JobPage, tags=["jobs"])
async def list_jobs(
    status: JobStatus | None = None,
    task_type: str | None = None,
    limit: int = Query(50, ge=1, le=500),
    offset: int = Query(0, ge=0),
    session: AsyncSession = Depends(get_session),
):
    items, total = await service.list_jobs(session, status, task_type, limit, offset)
    return JobPage(items=items, total=total, limit=limit, offset=offset)


@app.get("/api/jobs/{job_id}", response_model=JobOut, tags=["jobs"])
async def get_job(job_id: str, session: AsyncSession = Depends(get_session)):
    return await service.get_job(session, job_id)


@app.post("/api/jobs/{job_id}/cancel", response_model=JobOut, tags=["jobs"])
async def cancel_job(job_id: str, session: AsyncSession = Depends(get_session), queue: JobQueue = Depends(get_queue)):
    return await service.cancel_job(session, queue, job_id)


@app.post("/api/jobs/{job_id}/retry", response_model=JobOut, tags=["jobs"])
async def retry_job(job_id: str, session: AsyncSession = Depends(get_session), queue: JobQueue = Depends(get_queue)):
    return await service.retry_job(session, queue, job_id)


@app.get("/api/stats", response_model=Stats, tags=["observability"])
async def stats(session: AsyncSession = Depends(get_session), queue: JobQueue = Depends(get_queue)):
    return await service.compute_stats(session, queue)


@app.get("/api/workers", response_model=list[WorkerInfo], tags=["observability"])
async def workers(queue: JobQueue = Depends(get_queue)):
    raw = await queue.list_workers()
    return [
        WorkerInfo(
            id=w.get("id", "?"),
            hostname=w.get("hostname", "?"),
            concurrency=int(w.get("concurrency", 0)),
            active_jobs=int(w.get("active_jobs", 0)),
            processed=int(w.get("processed", 0)),
            failed=int(w.get("failed", 0)),
            started_at=w.get("started_at", ""),
            last_heartbeat=w.get("last_heartbeat", ""),
        )
        for w in raw
    ]
