"""Worker process: claims jobs from Redis and executes them concurrently.

Run with:  python -m app.worker --concurrency 4

Each worker runs ``concurrency`` slot loops on one asyncio event loop, plus a heartbeat
loop and a maintenance loop (promoting due scheduled/retry jobs and re-queuing jobs whose
worker died). Start as many worker processes or containers as you need:
``docker compose up --scale worker=5``.
"""

from __future__ import annotations

import argparse
import asyncio
import logging
import os
import signal
import socket
import time
import uuid
from datetime import UTC, datetime, timedelta

from redis.asyncio import Redis
from sqlalchemy import update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.config import Settings, get_settings
from app.db import create_tables_with_retry, init_engine, session_factory
from app.models import Job, JobStatus
from app.queue import JobQueue
from app.tasks import PermanentTaskError, get_task

log = logging.getLogger("worker")


class JobCancelled(Exception):
    pass


def backoff_seconds(attempt: int, base: float, maximum: float) -> float:
    """Exponential backoff: base^attempt, capped (attempt is 1-based)."""
    return min(maximum, base**attempt)


class Worker:
    def __init__(
        self,
        queue: JobQueue,
        sessions: async_sessionmaker[AsyncSession],
        settings: Settings | None = None,
        concurrency: int | None = None,
        worker_id: str | None = None,
    ):
        self.queue = queue
        self.sessions = sessions
        self.settings = settings or get_settings()
        self.concurrency = concurrency or self.settings.worker_concurrency
        self.id = worker_id or f"{socket.gethostname()}-{os.getpid()}-{uuid.uuid4().hex[:6]}"
        self.started_at = datetime.now(UTC).isoformat()
        self.active = 0
        self._stop = asyncio.Event()

    # ------------------------------------------------------------------ lifecycle
    def stop(self) -> None:
        self._stop.set()

    async def run(self) -> None:
        log.info("worker %s starting with concurrency=%d", self.id, self.concurrency)
        await self._heartbeat()
        loops = [asyncio.create_task(self._slot_loop(i)) for i in range(self.concurrency)]
        loops.append(asyncio.create_task(self._heartbeat_loop()))
        loops.append(asyncio.create_task(self._maintenance_loop()))
        await self._stop.wait()
        log.info("worker %s shutting down, waiting for %d active job(s)", self.id, self.active)
        for t in loops:
            t.cancel()
        await asyncio.gather(*loops, return_exceptions=True)
        await self.queue.remove_worker(self.id)

    async def _slot_loop(self, slot: int) -> None:
        while not self._stop.is_set():
            try:
                worked = await self.run_one()
            except asyncio.CancelledError:
                raise
            except Exception:  # never let one bad job kill the slot
                log.exception("slot %d: unexpected error", slot)
                worked = False
            if not worked:
                await asyncio.sleep(self.settings.worker_poll_interval)

    async def _heartbeat(self) -> None:
        await self.queue.heartbeat(
            self.id,
            {
                "id": self.id,
                "hostname": socket.gethostname(),
                "concurrency": self.concurrency,
                "active_jobs": self.active,
                "started_at": self.started_at,
                "last_heartbeat": datetime.now(UTC).isoformat(),
            },
            ttl=self.settings.worker_heartbeat_ttl,
        )

    async def _heartbeat_loop(self) -> None:
        while True:
            try:
                await self._heartbeat()
            except Exception:
                log.exception("heartbeat failed")
            await asyncio.sleep(max(1.0, self.settings.worker_heartbeat_ttl / 3))

    async def _maintenance_loop(self) -> None:
        while True:
            try:
                await self.maintenance()
            except Exception:
                log.exception("maintenance failed")
            await asyncio.sleep(self.settings.worker_poll_interval)

    async def maintenance(self, now: float | None = None) -> None:
        promoted = await self.queue.promote_due(now)
        reaped = await self.queue.reap_expired(now)
        if reaped:
            log.warning("re-queued %d job(s) whose worker stopped responding: %s", len(reaped), reaped)
        async with self.sessions() as session:
            if promoted:
                await session.execute(
                    update(Job)
                    .where(Job.id.in_(promoted), Job.status.in_([JobStatus.SCHEDULED, JobStatus.RETRYING]))
                    .values(status=JobStatus.QUEUED)
                )
            if reaped:
                await session.execute(
                    update(Job)
                    .where(Job.id.in_(reaped), Job.status == JobStatus.RUNNING)
                    .values(status=JobStatus.QUEUED, worker_id=None)
                )
            await session.commit()

    # ------------------------------------------------------------------ job execution
    async def run_one(self) -> bool:
        """Claim and fully process a single job. Returns False when the queue was empty."""
        job_id = await self.queue.claim(self.settings.visibility_timeout)
        if job_id is None:
            return False
        self.active += 1
        try:
            await self.process(job_id)
        finally:
            self.active -= 1
        return True

    async def process(self, job_id: str) -> None:
        async with self.sessions() as session:
            job = await session.get(Job, job_id)
            if job is None or job.status in {JobStatus.CANCELLED, JobStatus.SUCCEEDED}:
                await self.queue.ack(job_id)
                return

            task_def = get_task(job.task_type)
            job.status = JobStatus.RUNNING
            job.attempts += 1
            job.worker_id = self.id
            job.started_at = datetime.now(UTC)
            job.error = None
            await session.commit()
            log.info("job %s (%s) attempt %d started", job.id, job.task_type, job.attempts)

            outcome: str
            result: dict | None = None
            error: str | None = None
            permanent = False
            try:
                if task_def is None:
                    raise PermanentTaskError(f"No handler registered for task type '{job.task_type}'")
                result = await self._execute(job, task_def.handler)
                outcome = "succeeded"
            except JobCancelled:
                outcome = "cancelled"
            except TimeoutError:
                outcome, error = "failed", f"Timed out after {job.timeout_seconds}s"
            except PermanentTaskError as exc:
                outcome, error, permanent = "failed", str(exc), True
            except Exception as exc:
                outcome, error = "failed", f"{type(exc).__name__}: {exc}"

            await session.refresh(job)
            now = datetime.now(UTC)

            if job.status == JobStatus.CANCELLED or outcome == "cancelled":
                job.status = JobStatus.CANCELLED
                job.finished_at = job.finished_at or now
                await session.commit()
                await self.queue.ack(job.id)
                log.info("job %s cancelled", job.id)
                return

            if outcome == "succeeded":
                job.status = JobStatus.SUCCEEDED
                job.result = result
                job.finished_at = now
                await session.commit()
                await self.queue.ack(job.id)
                await self.queue.incr_worker_counter(self.id, "processed")
                log.info("job %s succeeded", job.id)
                return

            job.error = error
            await self.queue.incr_worker_counter(self.id, "failed")
            if permanent or job.attempts > job.max_retries:
                job.status = JobStatus.FAILED
                job.finished_at = now
                await session.commit()
                await self.queue.ack(job.id)
                log.warning("job %s failed permanently: %s", job.id, error)
            else:
                delay = backoff_seconds(job.attempts, self.settings.retry_backoff_base, self.settings.retry_backoff_max)
                job.status = JobStatus.RETRYING
                job.run_at = now + timedelta(seconds=delay)
                await session.commit()
                await self.queue.retry_later(job.id, time.time() + delay)
                log.info("job %s failed (%s); retry %d/%d in %.1fs", job.id, error, job.attempts, job.max_retries, delay)

    async def _execute(self, job: Job, handler) -> dict:
        """Run the handler, enforcing the timeout and watching for cancellation."""
        task = asyncio.create_task(handler(dict(job.payload or {})))
        deadline = time.monotonic() + job.timeout_seconds
        last_extend = time.monotonic()
        try:
            while True:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise TimeoutError
                done, _ = await asyncio.wait({task}, timeout=min(1.0, remaining))
                if done:
                    return task.result() or {}
                if await self.queue.is_cancel_requested(job.id):
                    raise JobCancelled
                if time.monotonic() - last_extend > self.settings.visibility_timeout / 3:
                    await self.queue.extend(job.id, self.settings.visibility_timeout)
                    last_extend = time.monotonic()
        finally:
            if not task.done():
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)


async def main(concurrency: int | None) -> None:
    settings = get_settings()
    init_engine(settings.database_url)
    await create_tables_with_retry()
    redis = Redis.from_url(settings.redis_url)
    worker = Worker(JobQueue(redis), session_factory(), settings, concurrency)

    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, worker.stop)
        except NotImplementedError:  # Windows
            pass
    try:
        await worker.run()
    finally:
        await redis.aclose()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Job scheduler worker")
    parser.add_argument("--concurrency", type=int, default=None)
    args = parser.parse_args()
    logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"), format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    asyncio.run(main(args.concurrency))
