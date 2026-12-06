import pytest

pytestmark = pytest.mark.asyncio


async def test_health(client):
    r = await client.get("/health")
    assert r.status_code == 200
    assert r.json()["status"] == "ok"


async def test_list_task_types(client):
    r = await client.get("/api/task-types")
    names = {t["name"] for t in r.json()}
    assert {"sleep", "fibonacci", "flaky", "prime_count"} <= names


async def test_create_job_persists_and_enqueues(client, queue):
    r = await client.post("/api/jobs", json={"task_type": "fibonacci", "payload": {"n": 20}, "priority": 2})
    assert r.status_code == 201
    job = r.json()
    assert job["status"] == "queued"
    assert job["priority"] == 2

    assert (await queue.depths())["ready"] == 1
    fetched = await client.get(f"/api/jobs/{job['id']}")
    assert fetched.json()["payload"] == {"n": 20}


async def test_create_delayed_job_is_scheduled(client, queue):
    r = await client.post("/api/jobs", json={"task_type": "sleep", "delay_seconds": 120})
    assert r.json()["status"] == "scheduled"
    assert r.json()["run_at"] is not None
    assert (await queue.depths())["delayed"] == 1


async def test_unknown_task_type_rejected(client):
    r = await client.post("/api/jobs", json={"task_type": "does_not_exist"})
    assert r.status_code == 422
    assert "Unknown task_type" in r.json()["detail"]


async def test_invalid_priority_rejected(client):
    r = await client.post("/api/jobs", json={"task_type": "sleep", "priority": 0})
    assert r.status_code == 422


async def test_get_missing_job_404(client):
    assert (await client.get("/api/jobs/nope")).status_code == 404


async def test_list_jobs_with_filter_and_pagination(client):
    for _ in range(3):
        await client.post("/api/jobs", json={"task_type": "sleep"})
    await client.post("/api/jobs", json={"task_type": "sleep", "delay_seconds": 60})

    page = (await client.get("/api/jobs", params={"limit": 2})).json()
    assert page["total"] == 4
    assert len(page["items"]) == 2

    scheduled = (await client.get("/api/jobs", params={"status": "scheduled"})).json()
    assert scheduled["total"] == 1


async def test_batch_create(client):
    r = await client.post("/api/jobs/batch", json=[{"task_type": "sleep"}, {"task_type": "fibonacci"}])
    assert r.status_code == 201
    assert len(r.json()) == 2


async def test_cancel_queued_job_removes_from_queue(client, queue):
    job = (await client.post("/api/jobs", json={"task_type": "sleep"})).json()
    r = await client.post(f"/api/jobs/{job['id']}/cancel")
    assert r.json()["status"] == "cancelled"
    assert (await queue.depths())["ready"] == 0

    again = await client.post(f"/api/jobs/{job['id']}/cancel")
    assert again.status_code == 409


async def test_retry_only_for_failed_or_cancelled(client, queue):
    job = (await client.post("/api/jobs", json={"task_type": "sleep"})).json()
    assert (await client.post(f"/api/jobs/{job['id']}/retry")).status_code == 409

    await client.post(f"/api/jobs/{job['id']}/cancel")
    r = await client.post(f"/api/jobs/{job['id']}/retry")
    assert r.json()["status"] == "queued"
    assert (await queue.depths())["ready"] == 1


async def test_stats(client):
    await client.post("/api/jobs", json={"task_type": "sleep"})
    await client.post("/api/jobs", json={"task_type": "sleep", "delay_seconds": 30})
    stats = (await client.get("/api/stats")).json()
    assert stats["total"] == 2
    assert stats["by_status"]["queued"] == 1
    assert stats["by_status"]["scheduled"] == 1
    assert stats["queue"] == {"ready": 1, "delayed": 1, "processing": 0}


async def test_workers_endpoint(client, queue):
    await queue.heartbeat("w-1", {"id": "w-1", "hostname": "h", "concurrency": 2, "active_jobs": 1,
                                   "started_at": "t", "last_heartbeat": "t"}, ttl=30)
    workers = (await client.get("/api/workers")).json()
    assert workers[0]["id"] == "w-1"
    assert workers[0]["concurrency"] == 2
