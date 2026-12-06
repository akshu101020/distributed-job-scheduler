from functools import lru_cache

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Runtime configuration, read from environment variables (or a .env file)."""

    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    app_name: str = "Distributed Job Scheduler"
    database_url: str = "postgresql+asyncpg://scheduler:scheduler@localhost:5433/scheduler"
    redis_url: str = "redis://localhost:6380/0"
    cors_origins: str = "http://localhost:5173,http://localhost:3000"

    # Local demo mode (no Docker): REDIS_URL=fakeredis:// uses an in-process Redis, and
    # EMBEDDED_WORKERS > 0 runs a worker inside the API process (fakeredis can't be shared
    # across processes). Combine with DATABASE_URL=sqlite+aiosqlite:///./demo.db.
    embedded_workers: int = 0

    # Worker tuning
    worker_concurrency: int = 4
    worker_poll_interval: float = 0.5
    worker_heartbeat_ttl: int = 15
    visibility_timeout: int = 300  # seconds a claimed job may run before it is re-queued
    default_job_timeout: int = 120
    retry_backoff_base: float = 2.0
    retry_backoff_max: float = 300.0

    @property
    def cors_origin_list(self) -> list[str]:
        return [o.strip() for o in self.cors_origins.split(",") if o.strip()]


@lru_cache
def get_settings() -> Settings:
    return Settings()
