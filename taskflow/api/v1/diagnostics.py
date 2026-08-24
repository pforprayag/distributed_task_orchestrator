"""System cluster health diagnostics and telemetry dashboard endpoint."""

import time
from typing import Any, Dict, Optional
from fastapi import APIRouter, Depends
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from taskflow.api.dependencies import get_db
from taskflow.broker.redis_client import get_redis_client
from taskflow.config import get_settings

router = APIRouter(prefix="/system", tags=["Diagnostics"])
settings = get_settings()


@router.get(
    "/diagnostics",
    summary="Get complete cluster health and infrastructure diagnostics"
)
async def get_system_diagnostics(db: AsyncSession = Depends(get_db)):
    """
    Performs live latency probes on PostgreSQL and Redis, and queries stream depths, active workers,
    and scheduler leader status.
    """
    redis = get_redis_client()
    diagnostics: Dict[str, Any] = {
        "status": "healthy",
        "timestamp": time.time(),
        "components": {}
    }

    # 1. Database Probe
    db_start = time.perf_counter()
    db_ok = False
    try:
        await db.execute(text("SELECT 1"))
        db_latency_ms = round((time.perf_counter() - db_start) * 1000, 2)
        db_ok = True
        diagnostics["components"]["database"] = {
            "status": "connected",
            "latency_ms": db_latency_ms
        }
    except Exception as e:
        diagnostics["components"]["database"] = {
            "status": "error",
            "error": str(e)
        }

    # 2. Redis Probe & Stream Depths
    redis_start = time.perf_counter()
    redis_ok = False
    try:
        await redis.ping()
        redis_latency_ms = round((time.perf_counter() - redis_start) * 1000, 2)
        redis_ok = True

        task_stream_len = await redis.xlen(settings.REDIS_STREAM_TASKS_KEY)
        dlq_stream_len = await redis.xlen(settings.REDIS_STREAM_DLQ_KEY)

        # Count active workers
        worker_keys = []
        async for k in redis.scan_iter("taskflow:worker:*:heartbeat"):
            worker_keys.append(k)

        # Check leader lock
        leader_val = await redis.get(settings.SCHEDULER_LEADER_LOCK_NAME)
        leader_token = leader_val.decode("utf-8") if isinstance(leader_val, bytes) else str(leader_val) if leader_val else None

        diagnostics["components"]["redis"] = {
            "status": "connected",
            "latency_ms": redis_latency_ms,
            "task_stream_backlog": task_stream_len,
            "dlq_backlog": dlq_stream_len
        }
        diagnostics["components"]["cluster"] = {
            "active_workers_count": len(worker_keys),
            "scheduler_leader_active": leader_token is not None,
            "leader_token": leader_token
        }
    except Exception as e:
        diagnostics["components"]["redis"] = {
            "status": "error",
            "error": str(e)
        }

    if not db_ok or not redis_ok:
        diagnostics["status"] = "degraded"

    return diagnostics
