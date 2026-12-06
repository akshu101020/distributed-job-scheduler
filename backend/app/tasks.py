"""Task handler registry.

A handler is an ``async def handler(payload: dict) -> dict``. Register new task types with
the ``@task`` decorator; workers discover them automatically. CPU-heavy handlers should
off-load work with ``asyncio.to_thread`` so they don't block the worker's event loop.
"""

from __future__ import annotations

import asyncio
import hashlib
import math
import random
from collections import Counter
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from typing import Any

Handler = Callable[[dict[str, Any]], Awaitable[dict[str, Any]]]


class PermanentTaskError(Exception):
    """Raise from a handler when retrying cannot help (bad input, etc.)."""


@dataclass
class TaskDef:
    name: str
    handler: Handler
    description: str
    example_payload: dict[str, Any] = field(default_factory=dict)


REGISTRY: dict[str, TaskDef] = {}


def task(name: str, description: str, example_payload: dict[str, Any] | None = None):
    def decorator(fn: Handler) -> Handler:
        REGISTRY[name] = TaskDef(name, fn, description, example_payload or {})
        return fn

    return decorator


def get_task(name: str) -> TaskDef | None:
    return REGISTRY.get(name)


# --------------------------------------------------------------------------- built-in tasks


@task("sleep", "Waits for N seconds. Useful for observing the RUNNING state.", {"seconds": 5})
async def sleep_task(payload: dict[str, Any]) -> dict[str, Any]:
    seconds = float(payload.get("seconds", 1))
    if seconds < 0 or seconds > 3600:
        raise PermanentTaskError("seconds must be between 0 and 3600")
    await asyncio.sleep(seconds)
    return {"slept": seconds}


def _fib(n: int) -> int:
    a, b = 0, 1
    for _ in range(n):
        a, b = b, a + b
    return a


@task("fibonacci", "Computes the n-th Fibonacci number (CPU-bound, runs in a thread).", {"n": 1000})
async def fibonacci_task(payload: dict[str, Any]) -> dict[str, Any]:
    n = int(payload.get("n", 10))
    if n < 0 or n > 200_000:
        raise PermanentTaskError("n must be between 0 and 200000")
    value = await asyncio.to_thread(_fib, n)
    text = str(value)
    return {"n": n, "digits": len(text), "value_preview": text[:40] + ("..." if len(text) > 40 else "")}


def _count_primes(limit: int) -> int:
    if limit < 2:
        return 0
    sieve = bytearray([1]) * (limit + 1)
    sieve[0:2] = b"\x00\x00"
    for i in range(2, int(math.isqrt(limit)) + 1):
        if sieve[i]:
            sieve[i * i :: i] = bytearray(len(sieve[i * i :: i]))
    return sum(sieve)


@task("prime_count", "Counts primes up to a limit with a sieve.", {"limit": 1_000_000})
async def prime_count_task(payload: dict[str, Any]) -> dict[str, Any]:
    limit = int(payload.get("limit", 1000))
    if limit < 0 or limit > 50_000_000:
        raise PermanentTaskError("limit must be between 0 and 50,000,000")
    return {"limit": limit, "primes": await asyncio.to_thread(_count_primes, limit)}


@task("word_count", "Counts words and reports the most common ones.", {"text": "the quick brown fox the end", "top": 3})
async def word_count_task(payload: dict[str, Any]) -> dict[str, Any]:
    text = str(payload.get("text", ""))
    top = int(payload.get("top", 5))
    words = [w.strip(".,!?;:\"'()").lower() for w in text.split()]
    words = [w for w in words if w]
    return {"total_words": len(words), "unique_words": len(set(words)), "top": Counter(words).most_common(top)}


@task("hash", "Iteratively SHA-256 hashes a string (simulates a key-derivation workload).", {"data": "hello", "rounds": 100000})
async def hash_task(payload: dict[str, Any]) -> dict[str, Any]:
    data = str(payload.get("data", "")).encode()
    rounds = int(payload.get("rounds", 1))
    if rounds < 1 or rounds > 5_000_000:
        raise PermanentTaskError("rounds must be between 1 and 5,000,000")

    def work() -> str:
        digest = data
        for _ in range(rounds):
            digest = hashlib.sha256(digest).digest()
        return digest.hex()

    return {"rounds": rounds, "digest": await asyncio.to_thread(work)}


@task("flaky", "Fails randomly with the given probability. Demonstrates retries with backoff.", {"failure_rate": 0.6})
async def flaky_task(payload: dict[str, Any]) -> dict[str, Any]:
    rate = float(payload.get("failure_rate", 0.5))
    await asyncio.sleep(float(payload.get("seconds", 0.5)))
    if random.random() < rate:
        raise RuntimeError(f"Simulated transient failure (failure_rate={rate})")
    return {"ok": True}


@task("always_fail", "Always raises. Demonstrates the FAILED state after retries are exhausted.", {})
async def always_fail_task(payload: dict[str, Any]) -> dict[str, Any]:
    raise RuntimeError(payload.get("message", "This task always fails"))
