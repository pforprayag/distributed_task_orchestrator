"""Redis Stream consumer group reader and message manager."""

import json
from typing import Any, Dict, List, Optional, Tuple
import redis.asyncio as aioredis
from taskflow.broker.redis_client import get_redis_client
from taskflow.config import get_settings

settings = get_settings()


class TaskStreamConsumer:
    """Consumes tasks from Redis Streams via consumer groups."""

    def __init__(
        self,
        worker_id: str,
        group_name: Optional[str] = None,
        stream_name: Optional[str] = None,
        redis_client: Optional[aioredis.Redis] = None
    ):
        self.worker_id = worker_id
        self.group_name = group_name or settings.REDIS_WORKER_GROUP
        self.stream_name = stream_name or settings.REDIS_TASK_STREAM
        self.redis = redis_client or get_redis_client()

    async def init_consumer_group(self):
        """
        Creates consumer group on the stream if it does not already exist.
        Uses MKSTREAM to create the stream automatically if empty.
        """
        try:
            await self.redis.xgroup_create(
                name=self.stream_name,
                groupname=self.group_name,
                id="0",
                mkstream=True
            )
        except aioredis.ResponseError as e:
            # BUSYGROUP Consumer Group name already exists
            if "BUSYGROUP" not in str(e):
                raise

    async def read_tasks(
        self,
        count: int = 1,
        block_ms: int = 2000
    ) -> List[Tuple[str, Dict[str, Any]]]:
        """
        Fetches pending or new tasks from the stream for this worker.
        Returns a list of tuples: (message_id, parsed_task_dict).
        """
        # XREADGROUP GROUP <group_name> <worker_id> BLOCK <block_ms> COUNT <count> STREAMS <stream_name> >
        streams = {self.stream_name: ">"}
        results = await self.redis.xreadgroup(
            groupname=self.group_name,
            consumername=self.worker_id,
            streams=streams,
            count=count,
            block=block_ms
        )

        tasks = []
        if not results:
            return tasks

        for stream, messages in results:
            for message_id, raw_fields in messages:
                # Parse fields
                parsed = {
                    "task_instance_id": raw_fields.get("task_instance_id"),
                    "dag_run_id": raw_fields.get("dag_run_id"),
                    "dag_id": raw_fields.get("dag_id"),
                    "task_id": raw_fields.get("task_id"),
                    "operator_type": raw_fields.get("operator_type"),
                    "try_number": int(raw_fields.get("try_number", 0)),
                    "max_retries": int(raw_fields.get("max_retries", 3)),
                    "timeout_seconds": int(raw_fields.get("timeout_seconds", 300)),
                    "input_payload": json.loads(raw_fields.get("input_payload", "{}"))
                }
                tasks.append((message_id, parsed))

        return tasks

    async def ack_task(self, message_id: str) -> int:
        """
        Acknowledges message processing completion.
        """
        return await self.redis.xack(self.stream_name, self.group_name, message_id)

    async def delete_task(self, message_id: str) -> int:
        """
        Deletes the message from the stream after acknowledgment.
        """
        return await self.redis.xdel(self.stream_name, message_id)

    async def get_pending_messages(self, count: int = 50) -> List[Dict[str, Any]]:
        """
        Fetches pending entries list (PEL) from consumer group.
        Returns empty list if stream or consumer group has not been created yet.
        """
        try:
            pending = await self.redis.xpending_range(
                name=self.stream_name,
                groupname=self.group_name,
                min="-",
                max="+",
                count=count
            )
            return pending
        except aioredis.ResponseError as e:
            if "NOGROUP" in str(e) or "no such key" in str(e).lower():
                return []
            raise

    async def claim_message(
        self,
        message_id: str,
        min_idle_time_ms: int = 30000
    ) -> List[Tuple[str, Dict[str, Any]]]:
        """
        Claims an orphaned pending message from another dead worker.
        """
        claimed = await self.redis.xclaim(
            name=self.stream_name,
            groupname=self.group_name,
            consumername=self.worker_id,
            min_idle_time=min_idle_time_ms,
            message_ids=[message_id]
        )
        return claimed
