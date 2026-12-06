"""Reliable, priority-aware job queue on top of Redis.

Data layout
-----------
jq:ready        ZSET  job_id -> priority * 1e13 + enqueue_ms   (lowest score is claimed first)
jq:delayed      ZSET  job_id -> run_at (epoch seconds)          (scheduled jobs and retry backoff)
jq:processing   ZSET  job_id -> visibility deadline (epoch s)   (claimed but not yet acknowledged)
jq:priority     HASH  job_id -> priority                       (needed when a job moves back to ready)
jq:cancel:<id>  STR   cancellation flag polled by the worker that is running <id>
jq:worker:<id>  HASH  worker heartbeat + counters (expires if the worker dies)

Every state transition that touches more than one key runs in a Lua script so it is
atomic. A worker that crashes mid-job never loses that job: its entry in jq:processing
expires and the reaper moves it back to jq:ready (at-least-once delivery).
"""

from __future__ import annotations

import time

from redis.asyncio import Redis

READY = "jq:ready"
DELAYED = "jq:delayed"
PROCESSING = "jq:processing"
PRIORITY = "jq:priority"
CANCEL_PREFIX = "jq:cancel:"
WORKER_PREFIX = "jq:worker:"

PRIORITY_WEIGHT = 10**13  # bigger than any epoch-milliseconds value for centuries

_CLAIM = """
local popped = redis.call('ZPOPMIN', KEYS[1], 1)
if #popped == 0 then return false end
local job_id = popped[1]
redis.call('ZADD', KEYS[2], ARGV[1], job_id)
return job_id
"""

_PROMOTE_DUE = """
local due = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', ARGV[1], 'LIMIT', 0, tonumber(ARGV[3]))
for _, job_id in ipairs(due) do
  local prio = tonumber(redis.call('HGET', KEYS[3], job_id) or '5')
  redis.call('ZREM', KEYS[1], job_id)
  redis.call('ZADD', KEYS[2], prio * tonumber(ARGV[4]) + tonumber(ARGV[2]), job_id)
end
return due
"""

_REAP_EXPIRED = """
local expired = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', ARGV[1])
for _, job_id in ipairs(expired) do
  local prio = tonumber(redis.call('HGET', KEYS[3], job_id) or '5')
  redis.call('ZREM', KEYS[1], job_id)
  redis.call('ZADD', KEYS[2], prio * tonumber(ARGV[3]) + tonumber(ARGV[2]), job_id)
end
return expired
"""


def ready_score(priority: int, now: float | None = None) -> float:
    now = time.time() if now is None else now
    return priority * PRIORITY_WEIGHT + int(now * 1000)


class JobQueue:
    def __init__(self, redis: Redis):
        self.redis = redis
        self._claim = redis.register_script(_CLAIM)
        self._promote = redis.register_script(_PROMOTE_DUE)
        self._reap = redis.register_script(_REAP_EXPIRED)

    # ---------------------------------------------------------------- producers
    async def enqueue(self, job_id: str, priority: int = 5, run_at: float | None = None) -> None:
        """Make a job available to workers, now or at ``run_at`` (epoch seconds)."""
        now = time.time()
        pipe = self.redis.pipeline(transaction=True)
        pipe.hset(PRIORITY, job_id, priority)
        if run_at is not None and run_at > now:
            pipe.zadd(DELAYED, {job_id: run_at})
        else:
            pipe.zadd(READY, {job_id: ready_score(priority, now)})
        await pipe.execute()

    async def remove(self, job_id: str) -> bool:
        """Remove a job that has not been claimed yet. Returns True if it was waiting."""
        pipe = self.redis.pipeline(transaction=True)
        pipe.zrem(READY, job_id)
        pipe.zrem(DELAYED, job_id)
        removed_ready, removed_delayed = await pipe.execute()
        if removed_ready or removed_delayed:
            await self.redis.hdel(PRIORITY, job_id)
            return True
        return False

    async def request_cancel(self, job_id: str, ttl: int = 3600) -> None:
        await self.redis.set(f"{CANCEL_PREFIX}{job_id}", "1", ex=ttl)

    # ---------------------------------------------------------------- consumers
    async def claim(self, visibility_timeout: int, now: float | None = None) -> str | None:
        now = time.time() if now is None else now
        job_id = await self._claim(keys=[READY, PROCESSING], args=[now + visibility_timeout])
        if job_id is None:
            return None
        return job_id.decode() if isinstance(job_id, bytes) else job_id

    async def extend(self, job_id: str, visibility_timeout: int) -> None:
        """Push the visibility deadline forward for a long-running job."""
        await self.redis.zadd(PROCESSING, {job_id: time.time() + visibility_timeout}, xx=True)

    async def ack(self, job_id: str) -> None:
        """The job reached a terminal state: forget it entirely."""
        pipe = self.redis.pipeline(transaction=True)
        pipe.zrem(PROCESSING, job_id)
        pipe.hdel(PRIORITY, job_id)
        pipe.delete(f"{CANCEL_PREFIX}{job_id}")
        await pipe.execute()

    async def retry_later(self, job_id: str, run_at: float) -> None:
        """Move a claimed job back to the delayed set for a retry with backoff."""
        pipe = self.redis.pipeline(transaction=True)
        pipe.zrem(PROCESSING, job_id)
        pipe.zadd(DELAYED, {job_id: run_at})
        await pipe.execute()

    async def is_cancel_requested(self, job_id: str) -> bool:
        return bool(await self.redis.exists(f"{CANCEL_PREFIX}{job_id}"))

    # ---------------------------------------------------------------- maintenance
    async def promote_due(self, now: float | None = None, batch: int = 500) -> list[str]:
        now = time.time() if now is None else now
        due = await self._promote(
            keys=[DELAYED, READY, PRIORITY], args=[now, int(now * 1000), batch, PRIORITY_WEIGHT]
        )
        return [d.decode() if isinstance(d, bytes) else d for d in due]

    async def reap_expired(self, now: float | None = None) -> list[str]:
        now = time.time() if now is None else now
        expired = await self._reap(keys=[PROCESSING, READY, PRIORITY], args=[now, int(now * 1000), PRIORITY_WEIGHT])
        return [e.decode() if isinstance(e, bytes) else e for e in expired]

    async def depths(self) -> dict[str, int]:
        pipe = self.redis.pipeline()
        pipe.zcard(READY)
        pipe.zcard(DELAYED)
        pipe.zcard(PROCESSING)
        ready, delayed, processing = await pipe.execute()
        return {"ready": ready, "delayed": delayed, "processing": processing}

    # ---------------------------------------------------------------- workers
    async def heartbeat(self, worker_id: str, info: dict, ttl: int) -> None:
        key = f"{WORKER_PREFIX}{worker_id}"
        pipe = self.redis.pipeline(transaction=True)
        pipe.hset(key, mapping={k: str(v) for k, v in info.items()})
        pipe.expire(key, ttl)
        await pipe.execute()

    async def incr_worker_counter(self, worker_id: str, field: str) -> None:
        await self.redis.hincrby(f"{WORKER_PREFIX}{worker_id}", field, 1)

    async def remove_worker(self, worker_id: str) -> None:
        await self.redis.delete(f"{WORKER_PREFIX}{worker_id}")

    async def list_workers(self) -> list[dict]:
        workers = []
        async for key in self.redis.scan_iter(match=f"{WORKER_PREFIX}*"):
            data = await self.redis.hgetall(key)
            if data:
                workers.append({_s(k): _s(v) for k, v in data.items()})
        return sorted(workers, key=lambda w: w.get("id", ""))


def _s(v: bytes | str) -> str:
    return v.decode() if isinstance(v, bytes) else v
