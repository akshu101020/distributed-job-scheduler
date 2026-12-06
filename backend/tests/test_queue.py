import time

import pytest

from app.queue import DELAYED, PROCESSING, READY

pytestmark = pytest.mark.asyncio


async def test_enqueue_and_claim_moves_job_to_processing(queue, redis):
    await queue.enqueue("job-1", priority=5)
    assert await redis.zcard(READY) == 1

    claimed = await queue.claim(visibility_timeout=30)

    assert claimed == "job-1"
    assert await redis.zcard(READY) == 0
    assert await redis.zcard(PROCESSING) == 1


async def test_claim_returns_none_when_empty(queue):
    assert await queue.claim(visibility_timeout=30) is None


async def test_higher_priority_is_claimed_first(queue):
    await queue.enqueue("low", priority=9)
    await queue.enqueue("high", priority=1)
    await queue.enqueue("mid", priority=5)

    order = [await queue.claim(30) for _ in range(3)]

    assert order == ["high", "mid", "low"]


async def test_same_priority_is_fifo(queue):
    for i in range(3):
        await queue.enqueue(f"job-{i}", priority=5)
        time.sleep(0.002)
    assert [await queue.claim(30) for _ in range(3)] == ["job-0", "job-1", "job-2"]


async def test_delayed_job_not_claimable_until_due(queue, redis):
    run_at = time.time() + 60
    await queue.enqueue("later", priority=5, run_at=run_at)

    assert await queue.claim(30) is None
    assert await redis.zcard(DELAYED) == 1

    assert await queue.promote_due(now=run_at - 1) == []
    assert await queue.promote_due(now=run_at + 1) == ["later"]
    assert await queue.claim(30) == "later"


async def test_expired_processing_job_is_reaped_back_to_ready(queue, redis):
    await queue.enqueue("job-1")
    now = time.time()
    await queue.claim(visibility_timeout=10, now=now)

    assert await queue.reap_expired(now=now + 5) == []
    assert await queue.reap_expired(now=now + 11) == ["job-1"]
    assert await redis.zcard(PROCESSING) == 0
    assert await queue.claim(30) == "job-1"


async def test_ack_clears_all_state(queue, redis):
    await queue.enqueue("job-1")
    await queue.claim(30)
    await queue.request_cancel("job-1")
    await queue.ack("job-1")

    assert await redis.zcard(PROCESSING) == 0
    assert not await queue.is_cancel_requested("job-1")


async def test_remove_only_affects_waiting_jobs(queue):
    await queue.enqueue("waiting")
    assert await queue.remove("waiting") is True
    assert await queue.remove("waiting") is False


async def test_depths(queue):
    await queue.enqueue("a")
    await queue.enqueue("b", run_at=time.time() + 100)
    await queue.enqueue("c")
    await queue.claim(30)
    assert await queue.depths() == {"ready": 1, "delayed": 1, "processing": 1}


async def test_worker_heartbeat_registry(queue):
    await queue.heartbeat("w1", {"id": "w1", "concurrency": 4}, ttl=10)
    await queue.incr_worker_counter("w1", "processed")
    workers = await queue.list_workers()
    assert workers == [{"id": "w1", "concurrency": "4", "processed": "1"}]
    await queue.remove_worker("w1")
    assert await queue.list_workers() == []
