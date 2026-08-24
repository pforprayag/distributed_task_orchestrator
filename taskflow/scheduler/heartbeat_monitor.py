"""Monitors worker heartbeats and reclaims orphaned tasks from crashed nodes."""

from datetime import datetime, timezone
from typing import Any, Dict, List, Optional
from uuid import UUID
import redis.asyncio as aioredis
from sqlalchemy import select

from taskflow.broker.redis_client import get_redis_client
from taskflow.broker.redis_pubsub import EventBroadcaster
from taskflow.broker.stream_consumer import TaskStreamConsumer
from taskflow.broker.stream_producer import TaskStreamProducer
from taskflow.config import get_settings
from taskflow.core.state_machine import TaskStatus
from taskflow.database.connection import AsyncSessionLocal
from taskflow.database.models import TaskInstanceModel

settings = get_settings()


class OrphanRecoveryMonitor:
    """Detects unresponsive worker nodes and recovers orphaned in-flight tasks."""

    def __init__(
        self,
        consumer: Optional[TaskStreamConsumer] = None,
        producer: Optional[TaskStreamProducer] = None,
        broadcaster: Optional[EventBroadcaster] = None,
        redis_client: Optional[aioredis.Redis] = None,
        session_factory=None
    ):
        self.redis = redis_client or get_redis_client()
        self.consumer = consumer or TaskStreamConsumer(worker_id="scheduler-monitor")
        self.producer = producer or TaskStreamProducer()
        self.broadcaster = broadcaster or EventBroadcaster()
        self.session_factory = session_factory or AsyncSessionLocal

    async def sweep_orphaned_tasks(self, min_idle_seconds: float = 30.0) -> int:
        """
        Scans Redis Stream pending entries list (PEL) and recovers tasks from dead workers.
        Returns the count of reclaimed tasks.
        """
        reclaimed_count = 0
        min_idle_ms = int(min_idle_seconds * 1000)

        try:
            # Ensure consumer group is initialized if stream exists
            await self.consumer.init_consumer_group()

            # 1. Fetch pending messages
            pending_entries = await self.consumer.get_pending_messages(count=50)
            if not pending_entries:
                return 0

            for entry in pending_entries:
                message_id = entry.get("message_id")
                consumer_name = entry.get("consumer")
                idle_time_ms = entry.get("idle_time", 0)

                if idle_time_ms < min_idle_ms:
                    continue

                # 2. Check if the assigned worker heartbeat is alive
                heartbeat_key = f"taskflow:worker:{consumer_name}:heartbeat"
                is_alive = await self.redis.exists(heartbeat_key)

                if not is_alive:
                    # Worker node is dead! Reclaim task
                    claimed = await self.consumer.claim_message(
                        message_id=message_id,
                        min_idle_time_ms=min_idle_ms
                    )

                    if claimed:
                        # Extract task payload
                        raw_fields = claimed[0][1] if isinstance(claimed[0], (list, tuple)) else claimed[0]
                        task_instance_id = raw_fields.get("task_instance_id")

                        if task_instance_id:
                            await self._handle_reclaimed_task(task_instance_id, message_id)
                            reclaimed_count += 1

        except Exception as e:
            # Log sweep errors without crashing scheduler loop
            print(f"[OrphanRecoveryMonitor] Error sweeping orphaned tasks: {e}")

        return reclaimed_count

    async def _handle_reclaimed_task(self, task_instance_id: str, message_id: str):
        """Updates task state in DB on recovery."""
        async with self.session_factory() as session:
            ti_uuid = UUID(task_instance_id) if isinstance(task_instance_id, str) else task_instance_id
            stmt = select(TaskInstanceModel).where(TaskInstanceModel.id == ti_uuid).with_for_update()
            res = await session.execute(stmt)
            task_instance = res.scalar_one_or_none()

            if not task_instance:
                return

            err_msg = "Assigned worker crashed during execution."
            now = datetime.now(timezone.utc)

            if task_instance.try_number < task_instance.max_retries:
                task_instance.status = TaskStatus.RETRYING
                task_instance.error_message = err_msg
                task_instance.finished_at = now
                await session.commit()
                await self.broadcaster.publish_task_state(
                    run_id=str(task_instance.dag_run_id),
                    task_instance_id=str(task_instance.id),
                    task_id=task_instance.task_id,
                    status=TaskStatus.RETRYING.value,
                    error_message=err_msg
                )
            else:
                task_instance.status = TaskStatus.FAILED
                task_instance.error_message = f"{err_msg} Max retries exceeded."
                task_instance.finished_at = now
                await session.commit()
                await self.broadcaster.publish_task_state(
                    run_id=str(task_instance.dag_run_id),
                    task_instance_id=str(task_instance.id),
                    task_id=task_instance.task_id,
                    status=TaskStatus.FAILED.value,
                    error_message=task_instance.error_message
                )
                # Send to DLQ
                try:
                    await self.producer.publish_to_dlq(
                        task_instance_id=str(task_instance.id),
                        dag_run_id=str(task_instance.dag_run_id),
                        dag_id=task_instance.dag_id,
                        task_id=task_instance.task_id,
                        operator_type=task_instance.operator_type,
                        try_number=task_instance.try_number,
                        error_message=task_instance.error_message,
                        input_payload=task_instance.input_payload
                    )
                except Exception:
                    pass

            # Acknowledge old message
            await self.consumer.ack_task(message_id)
            await self.consumer.delete_task(message_id)
