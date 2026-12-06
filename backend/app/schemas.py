from datetime import datetime
from typing import Any

from pydantic import BaseModel, ConfigDict, Field

from app.models import JobStatus


class JobCreate(BaseModel):
    task_type: str = Field(..., examples=["fibonacci"])
    name: str | None = Field(None, max_length=200)
    payload: dict[str, Any] = Field(default_factory=dict, examples=[{"n": 30}])
    priority: int = Field(5, ge=1, le=10, description="1 = highest priority, 10 = lowest")
    max_retries: int = Field(3, ge=0, le=20)
    timeout_seconds: int = Field(120, ge=1, le=3600)
    delay_seconds: float = Field(0, ge=0, le=7 * 24 * 3600, description="Schedule the job to run later")


class JobOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: str
    name: str | None
    task_type: str
    payload: dict[str, Any]
    status: JobStatus
    priority: int
    attempts: int
    max_retries: int
    timeout_seconds: int
    result: dict[str, Any] | None
    error: str | None
    worker_id: str | None
    created_at: datetime
    run_at: datetime | None
    started_at: datetime | None
    finished_at: datetime | None
    duration_seconds: float | None


class JobPage(BaseModel):
    items: list[JobOut]
    total: int
    limit: int
    offset: int


class QueueDepths(BaseModel):
    ready: int
    delayed: int
    processing: int


class Stats(BaseModel):
    by_status: dict[str, int]
    total: int
    queue: QueueDepths
    active_workers: int
    avg_duration_seconds: float | None


class WorkerInfo(BaseModel):
    id: str
    hostname: str
    concurrency: int
    active_jobs: int
    processed: int
    failed: int
    started_at: str
    last_heartbeat: str


class TaskTypeInfo(BaseModel):
    name: str
    description: str
    example_payload: dict[str, Any]
