"""Business logic shared by the REST API. Keeps routers thin and testable."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.models import Job, JobStatus
from app.queue import JobQueue
from app.schemas import JobCreate
from app.tasks import get_task


class JobError(Exception):
    def __init__(self, message: str, status_code: int = 400):
        super().__init__(message)
        self.message = message
        self.status_code = status_code


async def create_job(session: AsyncSession, queue: JobQueue, data: JobCreate) -> Job:
    if get_task(data.task_type) is None:
        raise JobError(f"Unknown task_type '{data.task_type}'", 422)

    now = datetime.now(UTC)
    run_at = now + timedelta(seconds=data.delay_seconds) if data.delay_seconds > 0 else None
    job = Job(
        name=data.name,
        task_type=data.task_type,
        payload=data.payload,
        priority=data.priority,
        max_retries=data.max_retries,
        timeout_seconds=data.timeout_seconds,
        status=JobStatus.SCHEDULED if run_at else JobStatus.QUEUED,
        run_at=run_at,
        created_at=now,
    )
    session.add(job)
    # Commit to Postgres *before* publishing to Redis so a worker can never claim
    # a job whose row does not exist yet.
    await session.commit()
    await queue.enqueue(job.id, job.priority, run_at.timestamp() if run_at else None)
    return job


async def list_jobs(
    session: AsyncSession,
    status: JobStatus | None = None,
    task_type: str | None = None,
    limit: int = 50,
    offset: int = 0,
) -> tuple[list[Job], int]:
    query = select(Job)
    count_query = select(func.count()).select_from(Job)
    if status:
        query = query.where(Job.status == status)
        count_query = count_query.where(Job.status == status)
    if task_type:
        query = query.where(Job.task_type == task_type)
        count_query = count_query.where(Job.task_type == task_type)
    query = query.order_by(Job.created_at.desc()).limit(limit).offset(offset)
    items = (await session.execute(query)).scalars().all()
    total = (await session.execute(count_query)).scalar_one()
    return list(items), total


async def get_job(session: AsyncSession, job_id: str) -> Job:
    job = await session.get(Job, job_id)
    if job is None:
        raise JobError("Job not found", 404)
    return job


async def cancel_job(session: AsyncSession, queue: JobQueue, job_id: str) -> Job:
    job = await get_job(session, job_id)
    if job.status.is_terminal:
        raise JobError(f"Job is already {job.status.value}", 409)

    if job.status == JobStatus.RUNNING:
        # The worker running it polls this flag and stops the handler.
        await queue.request_cancel(job.id)
    else:
        await queue.remove(job.id)
    job.status = JobStatus.CANCELLED
    job.finished_at = datetime.now(UTC)
    await session.commit()
    return job


async def retry_job(session: AsyncSession, queue: JobQueue, job_id: str) -> Job:
    """Manually re-run a job that failed or was cancelled."""
    job = await get_job(session, job_id)
    if job.status not in {JobStatus.FAILED, JobStatus.CANCELLED}:
        raise JobError("Only failed or cancelled jobs can be retried", 409)
    job.status = JobStatus.QUEUED
    job.attempts = 0
    job.error = None
    job.result = None
    job.started_at = None
    job.finished_at = None
    job.worker_id = None
    await session.commit()
    await queue.enqueue(job.id, job.priority)
    return job


async def compute_stats(session: AsyncSession, queue: JobQueue) -> dict:
    rows = (await session.execute(select(Job.status, func.count()).group_by(Job.status))).all()
    by_status = {s.value: 0 for s in JobStatus}
    for status, count in rows:
        by_status[status.value if isinstance(status, JobStatus) else status] = count

    finished = (
        await session.execute(
            select(Job.started_at, Job.finished_at)
            .where(Job.status == JobStatus.SUCCEEDED)
            .order_by(Job.finished_at.desc())
            .limit(200)
        )
    ).all()
    durations = []
    for started, ended in finished:
        if started and ended:
            if started.tzinfo is None:
                started = started.replace(tzinfo=UTC)
            if ended.tzinfo is None:
                ended = ended.replace(tzinfo=UTC)
            durations.append((ended - started).total_seconds())

    return {
        "by_status": by_status,
        "total": sum(by_status.values()),
        "queue": await queue.depths(),
        "active_workers": len(await queue.list_workers()),
        "avg_duration_seconds": round(sum(durations) / len(durations), 3) if durations else None,
    }
