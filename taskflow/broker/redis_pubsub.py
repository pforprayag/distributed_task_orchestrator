"""Redis Pub/Sub event broadcaster for real-time task status and log streaming."""

import json
from datetime import datetime, timezone
from typing import Any, Dict, Optional
import redis.asyncio as aioredis
from taskflow.broker.redis_client import get_redis_client


class EventBroadcaster:
    """Publishes state change events and execution logs for WebSocket subscribers."""

    def __init__(self, redis_client: Optional[aioredis.Redis] = None):
        self.redis = redis_client or get_redis_client()

    async def publish_task_state(
        self,
        run_id: str,
        task_instance_id: str,
        task_id: str,
        status: str,
        error_message: Optional[str] = None,
        duration_ms: Optional[int] = None
    ):
        """
        Publishes a task state transition event to the DAG run channel.
        """
        channel = f"taskflow:events:run:{run_id}"
        event = {
            "type": "TASK_STATE_CHANGE",
            "run_id": str(run_id),
            "task_instance_id": str(task_instance_id),
            "task_id": str(task_id),
            "status": status,
            "error_message": error_message,
            "duration_ms": duration_ms,
            "timestamp": datetime.now(timezone.utc).isoformat()
        }
        await self.redis.publish(channel, json.dumps(event))

    async def publish_log_line(
        self,
        task_instance_id: str,
        attempt: int,
        log_level: str,
        message: str
    ):
        """
        Publishes an execution log line in real time to the task instance log channel.
        """
        channel = f"taskflow:events:task:{task_instance_id}:logs"
        log_event = {
            "type": "TASK_LOG_LINE",
            "task_instance_id": str(task_instance_id),
            "attempt": attempt,
            "log_level": log_level,
            "message": message,
            "timestamp": datetime.now(timezone.utc).isoformat()
        }
        await self.redis.publish(channel, json.dumps(log_event))

    async def publish_run_state(
        self,
        run_id: str,
        status: str,
        error_message: Optional[str] = None
    ):
        """
        Publishes a DAG run state transition event.
        """
        channel = f"taskflow:events:run:{run_id}"
        event = {
            "type": "DAG_RUN_STATE_CHANGE",
            "run_id": str(run_id),
            "status": status,
            "error_message": error_message,
            "timestamp": datetime.now(timezone.utc).isoformat()
        }
        await self.redis.publish(channel, json.dumps(event))
