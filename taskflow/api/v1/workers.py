"""Worker fleet monitoring and telemetry endpoints."""

import json
from typing import Any, Dict, List, Optional
from fastapi import APIRouter
from pydantic import BaseModel

from taskflow.broker.redis_client import get_redis_client

router = APIRouter(prefix="/workers", tags=["Worker Fleet"])


class WorkerTelemetryResponse(BaseModel):
    worker_id: str
    hostname: Optional[str] = None
    concurrency: int = 10
    queues: List[str] = []
    ttl_remaining_seconds: int = 0
    last_heartbeat: Optional[str] = None
    is_alive: bool = True


@router.get(
    "",
    response_model=List[WorkerTelemetryResponse],
    summary="List all registered active worker nodes"
)
async def list_active_workers():
    """
    Scans active worker heartbeat keys in Redis and returns fleet telemetry status.
    """
    redis = get_redis_client()
    pattern = "taskflow:worker:*:heartbeat"
    workers = []

    try:
        keys = []
        async for key in redis.scan_iter(match=pattern):
            keys.append(key)

        for key in keys:
            key_str = key.decode("utf-8") if isinstance(key, bytes) else str(key)
            raw_val = await redis.get(key)
            ttl = await redis.ttl(key)

            if raw_val:
                try:
                    payload = json.loads(raw_val)
                except Exception:
                    payload = {}

                worker_id = payload.get("worker_id") or key_str.split(":")[2]
                workers.append(
                    WorkerTelemetryResponse(
                        worker_id=worker_id,
                        hostname=payload.get("hostname"),
                        concurrency=int(payload.get("concurrency", 10)),
                        queues=payload.get("queues", ["default"]),
                        ttl_remaining_seconds=max(0, ttl),
                        last_heartbeat=payload.get("timestamp"),
                        is_alive=ttl > 0
                    )
                )
    except Exception:
        pass

    return workers
