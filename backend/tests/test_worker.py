import asyncio
import time

from app.models import Job, JobStatus
from app.schemas import JobCreate
from app.service import cancel_job, create_job
from app.worker import backoff_seconds


async def _make(db, queue, **kwargs) -> str:
    async with db() as s:
        job = await create_job(s, queue, JobCreate(**kwargs))
        return job.id


async def _get(db, job_id) -> Job:
    async with db() as s:
        return await s.get(Job, job_id)


async def test_successful_job(worker, db, queue):
    job_id = await _make(db, queue, task_type="fibonacci", payload={"n": 10})

    assert await worker.run_one() is True

    job = await _get(db, job_id)
    assert job.status == JobStatus.SUCCEEDED
    assert job.result["value_preview"] == "55"
    assert job.attempts == 1
    assert job.worker_id == "test-worker"
    assert job.started_at and job.finished_at
    assert (await queue.depths()) == {"ready": 0, "delayed": 0, "processing": 0}


async def test_run_one_returns_false_on_empty_queue(worker):
    assert await worker.run_one() is False


async def test_failing_job_is_retried_with_backoff(worker, db, queue):
    job_id = await _make(db, queue, task_type="always_fail", max_retries=2)

    await worker.run_one()
    job = await _get(db, job_id)
    assert job.status == JobStatus.RETRYING
    assert job.attempts == 1
    assert "always fails" in job.error
    assert (await queue.depths())["delayed"] == 1

    # Not due yet...
    assert await worker.run_one() is False
    # ...but it is after the backoff has elapsed.
    await worker.maintenance(now=time.time() + 10)
    assert (await _get(db, job_id)).status == JobStatus.QUEUED
    await worker.run_one()
    assert (await _get(db, job_id)).attempts == 2


async def test_job_fails_permanently_after_max_retries(worker, db, queue):
    job_id = await _make(db, queue, task_type="always_fail", max_retries=1)

    await worker.run_one()  # attempt 1 -> retrying
    await worker.maintenance(now=time.time() + 100)
    await worker.run_one()  # attempt 2 -> failed

    job = await _get(db, job_id)
    assert job.status == JobStatus.FAILED
    assert job.attempts == 2
    assert (await queue.depths()) == {"ready": 0, "delayed": 0, "processing": 0}


async def test_permanent_error_is_not_retried(worker, db, queue):
    job_id = await _make(db, queue, task_type="sleep", payload={"seconds": -1}, max_retries=5)
    await worker.run_one()
    job = await _get(db, job_id)
    assert job.status == JobStatus.FAILED
    assert job.attempts == 1


async def test_timeout_marks_attempt_failed(worker, db, queue):
    job_id = await _make(db, queue, task_type="sleep", payload={"seconds": 5}, timeout_seconds=1, max_retries=0)
    await worker.run_one()
    job = await _get(db, job_id)
    assert job.status == JobStatus.FAILED
    assert "Timed out" in job.error


async def test_cancel_running_job(worker, db, queue):
    job_id = await _make(db, queue, task_type="sleep", payload={"seconds": 10})
    run = asyncio.create_task(worker.run_one())

    for _ in range(50):  # wait until the worker marks it running
        await asyncio.sleep(0.05)
        if (await _get(db, job_id)).status == JobStatus.RUNNING:
            break
    async with db() as s:
        await cancel_job(s, queue, job_id)

    await asyncio.wait_for(run, timeout=5)
    assert (await _get(db, job_id)).status == JobStatus.CANCELLED


async def test_cancelled_job_is_skipped_by_worker(worker, db, queue):
    job_id = await _make(db, queue, task_type="sleep")
    async with db() as s:
        job = await s.get(Job, job_id)
        job.status = JobStatus.CANCELLED
        await s.commit()
    await worker.run_one()
    assert (await _get(db, job_id)).attempts == 0


async def test_scheduled_job_promoted_by_maintenance(worker, db, queue):
    job_id = await _make(db, queue, task_type="sleep", payload={"seconds": 0}, delay_seconds=30)
    assert await worker.run_one() is False

    await worker.maintenance(now=time.time() + 31)
    assert (await _get(db, job_id)).status == JobStatus.QUEUED
    await worker.run_one()
    assert (await _get(db, job_id)).status == JobStatus.SUCCEEDED


async def test_concurrent_slots_process_jobs_in_parallel(worker, db, queue):
    ids = [await _make(db, queue, task_type="sleep", payload={"seconds": 0.5}) for _ in range(4)]
    worker.concurrency = 4
    start = time.monotonic()
    runner = asyncio.create_task(worker.run())
    for _ in range(100):
        await asyncio.sleep(0.05)
        statuses = [(await _get(db, i)).status for i in ids]
        if all(s == JobStatus.SUCCEEDED for s in statuses):
            break
    worker.stop()
    await runner
    assert all(s == JobStatus.SUCCEEDED for s in statuses)
    assert time.monotonic() - start < 1.8  # 4 x 0.5s sequentially would be >= 2s


def test_backoff_is_exponential_and_capped():
    assert backoff_seconds(1, 2, 300) == 2
    assert backoff_seconds(3, 2, 300) == 8
    assert backoff_seconds(20, 2, 300) == 300
