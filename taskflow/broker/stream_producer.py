"""Redis Stream producer for publishing task execution messages."""

import json
from typing import Any, Dict, Optional
import redis.asyncio as aioredis
from taskflow.broker.redis_client import get_redis_client
from taskflow.config import get_settings

settings = get_settings()


class TaskStreamProducer:
    """Publishes task instances to Redis Streams for distributed worker consumption."""

    def __init__(self, redis_client: Optional[aioredis.Redis] = None):
        self.redis = redis_client or get_redis_client()
        self.stream_name = settings.REDIS_TASK_STREAM
        self.dlq_stream_name = settings.REDIS_DEAD_LETTER_STREAM

    async def publish_task(
        self,
        task_instance_id: str,
        dag_run_id: str,
        dag_id: str,
        task_id: str,
        operator_type: str,
        try_number: int,
        max_retries: int,
        timeout_seconds: int,
        input_payload: Dict[str, Any],
        stream_name: Optional[str] = None
    ) -> str:
        """
        Publishes a task payload to the Redis Stream.
        Returns the created message ID.
        """
        target_stream = stream_name or self.stream_name
        message_data = {
            "task_instance_id": str(task_instance_id),
            "dag_run_id": str(dag_run_id),
            "dag_id": str(dag_id),
            "task_id": str(task_id),
            "operator_type": str(operator_type),
            "try_number": str(try_number),
            "max_retries": str(max_retries),
            "timeout_seconds": str(timeout_seconds),
            "input_payload": json.dumps(input_payload or {})
        }

        # XADD target_stream * field1 val1 field2 val2 ...
        message_id = await self.redis.xadd(target_stream, message_data)
        return message_id

    async def publish_to_dlq(
        self,
        task_instance_id: str,
        dag_run_id: str,
        dag_id: str,
        task_id: str,
        operator_type: str,
        try_number: int,
        error_message: str,
        input_payload: Dict[str, Any]
    ) -> str:
        """
        Routes an exhausted or unrecoverable task to the Dead Letter Queue (DLQ).
        """
        message_data = {
            "task_instance_id": str(task_instance_id),
            "dag_run_id": str(dag_run_id),
            "dag_id": str(dag_id),
            "task_id": str(task_id),
            "operator_type": str(operator_type),
            "try_number": str(try_number),
            "error_message": str(error_message),
            "input_payload": json.dumps(input_payload or {})
        }
        return await self.redis.xadd(self.dlq_stream_name, message_data)
