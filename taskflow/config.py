from functools import lru_cache
from typing import Optional
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore"
    )

    # Application
    APP_NAME: str = "TaskFlow"
    APP_ENV: str = "development"
    DEBUG: bool = True
    API_V1_PREFIX: str = "/api/v1"
    HOST: str = "0.0.0.0"
    PORT: int = 8000

    # PostgreSQL Database
    DATABASE_URL: str = "postgresql+asyncpg://postgres:postgres@localhost:5432/taskflow_db"
    DB_POOL_SIZE: int = 20
    DB_MAX_OVERFLOW: int = 10
    DB_POOL_TIMEOUT: int = 30

    # Redis Broker & State
    REDIS_URL: str = "redis://localhost:6379/0"
    REDIS_TASK_STREAM: str = "taskflow:stream:tasks"
    REDIS_WORKER_GROUP: str = "taskflow_worker_group"
    REDIS_DEAD_LETTER_STREAM: str = "taskflow:stream:dlq"
    REDIS_STREAM_TASKS_KEY: str = "taskflow:stream:tasks"
    REDIS_STREAM_DLQ_KEY: str = "taskflow:stream:dlq"

    # Scheduler Settings
    SCHEDULER_LOOP_INTERVAL_SECONDS: float = 1.0
    SCHEDULER_ORPHAN_SWEEPER_INTERVAL_SECONDS: float = 15.0
    SCHEDULER_HEARTBEAT_TIMEOUT_SECONDS: float = 10.0
    SCHEDULER_LEADER_LOCK_TTL_SECONDS: float = 10.0
    SCHEDULER_LEADER_LOCK_NAME: str = "taskflow:leader:lock"

    # Worker Settings
    WORKER_CONCURRENCY: int = 4
    WORKER_HEARTBEAT_INTERVAL_SECONDS: float = 3.0
    WORKER_DEFAULT_TIMEOUT_SECONDS: int = 300
    WORKER_MAX_RETRIES: int = 3
    WORKER_RETRY_DELAY_SECONDS: int = 30


@lru_cache()
def get_settings() -> Settings:
    return Settings()
