# Distributed Job Scheduling & Task Processing System

A distributed platform for creating, scheduling and monitoring background jobs over a REST API. Jobs are stored in **PostgreSQL**, dispatched through a **Redis** queue, and executed concurrently by horizontally scalable **Python worker processes**. A **React** dashboard shows queued, running and completed jobs in real time.

![stack](https://img.shields.io/badge/stack-FastAPI%20%7C%20Redis%20%7C%20PostgreSQL%20%7C%20React%20%7C%20Docker-4c8dff)

## Features

- **REST API (FastAPI):** create single or batch jobs, list and filter them, cancel, retry, view stats and workers. OpenAPI docs are at `/docs`.
- **Reliable Redis queue:**
  - Priority ordering (1–10), FIFO within a priority.
  - Atomic claims through Lua scripts.
  - At-least-once delivery: a job claimed by a worker that crashes goes back on the queue once its visibility timeout runs out.
- **Scheduling:** set `delay_seconds` to run a job later.
- **Retries:** exponential backoff (`2^attempt` seconds, capped). Handlers raise `PermanentTaskError` to skip retries.
- **Concurrent workers:** each process runs N async slots. CPU-bound handlers move to threads. Start as many processes or containers as you like.
- **Timeouts and cancellation:** each job has a timeout, and a running job can be cancelled. The worker polls a cancel flag and stops the handler.
- **Observability:** a worker heartbeat registry, queue depths, counts per status and average duration.
- **React dashboard:** live stat cards, a filterable job table, a job detail drawer (payload, result, error), a create-job form with batch copies, and a worker load view.
- **Tests:** 34 pytest tests cover the queue semantics, API and worker behaviour. They run on fakeredis and SQLite, so no infrastructure is needed.

## Architecture

```
 ┌──────────────┐   REST    ┌──────────────┐  INSERT   ┌──────────────┐
 │ React        │──────────▶│ FastAPI API  │──────────▶│ PostgreSQL   │◀─────┐
 │ dashboard    │◀──poll────│              │           │ (job state)  │      │ status updates
 └──────────────┘           └──────┬───────┘           └──────────────┘      │
                                   │ ZADD                                     │
                                   ▼                                          │
                            ┌──────────────┐   Lua claim (atomic)   ┌─────────┴──────┐
                            │ Redis        │◀──────────────────────▶│ Worker × N     │
                            │ ready/delayed│                        │ (async slots)  │
                            │ /processing  │   heartbeat, ack,      └────────────────┘
                            └──────────────┘   retry, reap
```

**Job lifecycle:** `scheduled → queued → running → succeeded`. A failed attempt goes `running → retrying → queued → …`; when retries run out the job ends in `failed`. Jobs can move to `cancelled` from any non-terminal state.

PostgreSQL is the source of truth for job metadata. Redis holds only job IDs and ordering. The API commits the row *before* publishing to Redis, so a worker never claims a job that doesn't exist yet.

| Redis key | Type | Purpose |
|---|---|---|
| `jq:ready` | ZSET | Claimable jobs. The score is `priority × 1e13 + enqueue_ms`. |
| `jq:delayed` | ZSET | Scheduled jobs and retry backoff. The score is `run_at`. |
| `jq:processing` | ZSET | Claimed jobs. The score is the visibility deadline. |
| `jq:worker:<id>` | HASH | Worker heartbeat (has a TTL) and counters. |
| `jq:cancel:<id>` | STRING | Cancellation flag for running jobs. |

## Run in VS Code

The repo includes VS Code configuration (`.vscode/`). Open the folder with **File → Open Folder**, accept the recommended extensions, then:

1. **Terminal → Run Task → `Setup: Python environment`** creates `.venv` and installs the backend.
2. **Terminal → Run Task → `Setup: dashboard dependencies`** runs `npm install`.
3. **Ctrl+Shift+P → Python: Select Interpreter** and choose `.venv`.
4. Open **Run and Debug** (Ctrl+Shift+D), pick **Full stack (Docker DBs): API + 2 workers + dashboard**, and press **F5**.
   - This starts PostgreSQL and Redis in Docker, then the API, two worker processes and the dashboard. Open http://localhost:5173.
   - Breakpoints work in the API and in both workers. Put one in `app/worker.py → process()` and submit a job to watch a worker claim it.
5. No Docker? Use **Demo without Docker: API + dashboard** instead. It runs on SQLite with an in-memory Redis and a worker inside the API process.

Tests appear in the **Testing** panel (beaker icon), or run **Terminal → Run Task → `Test: backend`**.

## Quick start (Docker)

```bash
docker compose up --build
# Dashboard: http://localhost:3000   API docs: http://localhost:8000/docs
docker compose up --scale worker=5     # scale workers horizontally
```

## Local development

```bash
# Postgres and Redis
docker compose up -d postgres redis

# API
cd backend
python -m venv .venv && source .venv/bin/activate
pip install -r requirements-dev.txt
cp .env.example .env
uvicorn app.main:app --reload

# Worker(s), in another terminal
python -m app.worker --concurrency 4

# Dashboard
cd ../frontend && npm install && npm run dev   # http://localhost:5173
```

## Running the tests

```bash
cd backend
pytest -v
```

## API examples

```bash
# Create a job
curl -X POST localhost:8000/api/jobs -H 'Content-Type: application/json' \
  -d '{"task_type":"prime_count","payload":{"limit":5000000},"priority":2}'

# Schedule a job 60s from now
curl -X POST localhost:8000/api/jobs -H 'Content-Type: application/json' \
  -d '{"task_type":"sleep","payload":{"seconds":3},"delay_seconds":60}'

# A flaky job that shows retries with backoff
curl -X POST localhost:8000/api/jobs -H 'Content-Type: application/json' \
  -d '{"task_type":"flaky","payload":{"failure_rate":0.7},"max_retries":5}'

curl localhost:8000/api/jobs?status=running
curl localhost:8000/api/stats
curl -X POST localhost:8000/api/jobs/<id>/cancel
```

| Method | Path | Description |
|---|---|---|
| POST | `/api/jobs` | Create a job |
| POST | `/api/jobs/batch` | Create up to 500 jobs |
| GET | `/api/jobs` | List jobs (`status`, `task_type`, `limit`, `offset`) |
| GET | `/api/jobs/{id}` | Job details |
| POST | `/api/jobs/{id}/cancel` | Cancel a queued, scheduled, retrying or running job |
| POST | `/api/jobs/{id}/retry` | Re-run a failed or cancelled job |
| GET | `/api/stats` | Counts per status, queue depths, average duration |
| GET | `/api/workers` | Live workers |
| GET | `/api/task-types` | Registered task types with example payloads |
| GET | `/health` | Database and Redis health |

## Adding a task type

```python
# backend/app/tasks.py
@task("resize_image", "Resizes an image", {"url": "...", "width": 300})
async def resize_image(payload: dict) -> dict:
    ...
    return {"ok": True}
```

Workers pick up new handlers on restart.

## Project structure

```
backend/
  app/
    main.py      # FastAPI routes
    service.py   # business logic (create, cancel, retry, stats)
    queue.py     # Redis queue + Lua scripts
    worker.py    # worker process: slots, heartbeat, maintenance
    tasks.py     # task handler registry
    models.py    # SQLAlchemy models
    schemas.py   # Pydantic schemas
  tests/         # pytest: queue, API, worker
frontend/        # React (Vite) dashboard
docker-compose.yml
```
