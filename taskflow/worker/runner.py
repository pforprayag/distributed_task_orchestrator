"""Distributed worker execution loop consuming tasks from Redis Streams."""

import asyncio
import signal
import sys
import uuid
from datetime import datetime, timezone
from typing import Any, Dict, Optional
from uuid import UUID
from sqlalchemy import select, update

from taskflow.broker.redis_client import get_redis_client
from taskflow.broker.redis_pubsub import EventBroadcaster
from taskflow.broker.stream_consumer import TaskStreamConsumer
from taskflow.broker.stream_producer import TaskStreamProducer
from taskflow.config import get_settings
from taskflow.core.hooks import execute_lifecycle_hook
from taskflow.core.state_machine import TaskStatus
from taskflow.database.connection import AsyncSessionLocal
from taskflow.database.models import TaskInstanceModel
from taskflow.worker.executor import TaskExecutor
from taskflow.worker.heartbeat import WorkerHeartbeat

settings = get_settings()


class WorkerRunner:
    """Consumes tasks from Redis Streams, updates DB state, and runs operator logic."""

    def __init__(
        self,
        worker_id: Optional[str] = None,
        concurrency: Optional[int] = None,
        session_factory=None
    ):
        self.worker_id = worker_id or f"worker-{uuid.uuid4().hex[:8]}"
        self.concurrency = concurrency or settings.WORKER_CONCURRENCY
        self.session_factory = session_factory or AsyncSessionLocal
        self.semaphore = asyncio.Semaphore(self.concurrency)
        self.consumer = TaskStreamConsumer(worker_id=self.worker_id)
        self.producer = TaskStreamProducer()
        self.broadcaster = EventBroadcaster()
        self.executor = TaskExecutor(broadcaster=self.broadcaster, session_factory=self.session_factory)
        self.heartbeat = WorkerHeartbeat(worker_id=self.worker_id)
        self._running = False
        self._active_tasks: set[asyncio.Task] = set()

    async def _update_task_state(
        self,
        task_instance_id: str,
        status: TaskStatus,
        worker_id: Optional[str] = None,
        started_at: Optional[datetime] = None,
        finished_at: Optional[datetime] = None,
        duration_ms: Optional[int] = None,
        output_payload: Optional[Dict[str, Any]] = None,
        error_message: Optional[str] = None,
        increment_try: bool = False
    ) -> Optional[TaskInstanceModel]:
        """Atomically updates task instance state in PostgreSQL."""
        async with self.session_factory() as session:
            ti_uuid = UUID(task_instance_id) if isinstance(task_instance_id, str) else task_instance_id
            stmt = select(TaskInstanceModel).where(TaskInstanceModel.id == ti_uuid).with_for_update()
            result = await session.execute(stmt)
            task_instance = result.scalar_one_or_none()

            if not task_instance:
                return None

            task_instance.status = status
            if worker_id:
                task_instance.worker_id = worker_id
            if started_at:
                task_instance.started_at = started_at
            if finished_at:
                task_instance.finished_at = finished_at
            if duration_ms is not None:
                task_instance.execution_duration_ms = duration_ms
            if output_payload is not None:
                task_instance.output_payload = output_payload
            if error_message is not None:
                task_instance.error_message = error_message
            if increment_try:
                task_instance.try_number += 1

            await session.commit()
            await session.refresh(task_instance)
            return task_instance

    async def process_task(self, message_id: str, task_data: Dict[str, Any]):
        """Processes a single task item pulled from Redis Stream."""
        async with self.semaphore:
            task_instance_id = task_data["task_instance_id"]
            dag_run_id = task_data["dag_run_id"]
            dag_id = task_data["dag_id"]
            task_id = task_data["task_id"]
            operator_type = task_data["operator_type"]
            try_number = task_data.get("try_number", 0) + 1
            max_retries = task_data.get("max_retries", 3)
            timeout_seconds = task_data.get("timeout_seconds", 300)
            input_payload = task_data.get("input_payload", {})

            # 1. Transition to RUNNING
            started_at = datetime.now(timezone.utc)
            await self._update_task_state(
                task_instance_id=task_instance_id,
                status=TaskStatus.RUNNING,
                worker_id=self.worker_id,
                started_at=started_at,
                increment_try=True
            )
            await self.broadcaster.publish_task_state(
                run_id=dag_run_id,
                task_instance_id=task_instance_id,
                task_id=task_id,
                status=TaskStatus.RUNNING.value
            )

            # 2. Execute Operator
            try:
                output = await self.executor.execute_task(
                    task_instance_id=task_instance_id,
                    dag_run_id=dag_run_id,
                    dag_id=dag_id,
                    task_id=task_id,
                    operator_type=operator_type,
                    try_number=try_number,
                    timeout_seconds=timeout_seconds,
                    input_payload=input_payload
                )

                finished_at = datetime.now(timezone.utc)
                duration_ms = output.pop("_duration_ms", None)

                # 3. Transition to SUCCESS
                await self._update_task_state(
                    task_instance_id=task_instance_id,
                    status=TaskStatus.SUCCESS,
                    finished_at=finished_at,
                    duration_ms=duration_ms,
                    output_payload=output
                )
                await self.broadcaster.publish_task_state(
                    run_id=dag_run_id,
                    task_instance_id=task_instance_id,
                    task_id=task_id,
                    status=TaskStatus.SUCCESS.value,
                    duration_ms=duration_ms
                )
                # Dispatch on_success_callback if configured
                success_hook = input_payload.get("on_success_callback")
                if success_hook:
                    asyncio.create_task(execute_lifecycle_hook("on_success", success_hook, {
                        "task_id": task_id, "dag_id": dag_id, "dag_run_id": dag_run_id,
                        "try_number": try_number, "output": output
                    }))

            except Exception as e:
                finished_at = datetime.now(timezone.utc)
                err_msg = str(e)

                # Decide if RETRYING or FAILED
                if try_number < max_retries:
                    new_status = TaskStatus.RETRYING
                    # Dispatch on_retry_callback if configured
                    retry_hook = input_payload.get("on_retry_callback")
                    if retry_hook:
                        asyncio.create_task(execute_lifecycle_hook("on_retry", retry_hook, {
                            "task_id": task_id, "dag_id": dag_id, "dag_run_id": dag_run_id,
                            "try_number": try_number, "error_message": err_msg
                        }))
                else:
                    new_status = TaskStatus.FAILED
                    # Send to Dead Letter Queue
                    try:
                        await self.producer.publish_to_dlq(
                            task_instance_id=task_instance_id,
                            dag_run_id=dag_run_id,
                            dag_id=dag_id,
                            task_id=task_id,
                            operator_type=operator_type,
                            try_number=try_number,
                            error_message=err_msg,
                            input_payload=input_payload
                        )
                    except Exception:
                        pass
                    # Dispatch on_failure_callback if configured
                    fail_hook = input_payload.get("on_failure_callback")
                    if fail_hook:
                        asyncio.create_task(execute_lifecycle_hook("on_failure", fail_hook, {
                            "task_id": task_id, "dag_id": dag_id, "dag_run_id": dag_run_id,
                            "try_number": try_number, "error_message": err_msg
                        }))

                await self._update_task_state(
                    task_instance_id=task_instance_id,
                    status=new_status,
                    finished_at=finished_at,
                    error_message=err_msg
                )
                await self.broadcaster.publish_task_state(
                    run_id=dag_run_id,
                    task_instance_id=task_instance_id,
                    task_id=task_id,
                    status=new_status.value,
                    error_message=err_msg
                )

            finally:
                # 4. Acknowledge and Delete Message from Redis Stream
                try:
                    await self.consumer.ack_task(message_id)
                    await self.consumer.delete_task(message_id)
                except Exception:
                    pass

    async def start(self):
        """Starts worker heartbeat and main consumer loop."""
        self._running = True
        print(f"[{self.worker_id}] Starting TaskFlow Worker (Concurrency: {self.concurrency})...")

        # Initialize consumer group
        await self.consumer.init_consumer_group()

        # Start heartbeat
        self.heartbeat.start()

        try:
            while self._running:
                # Read batch of tasks
                messages = await self.consumer.read_tasks(count=self.concurrency, block_ms=2000)
                for message_id, task_data in messages:
                    task = asyncio.create_task(self.process_task(message_id, task_data))
                    self._active_tasks.add(task)
                    task.add_done_callback(self._active_tasks.discard)

        except asyncio.CancelledError:
            pass
        finally:
            await self.stop()

    async def stop(self):
        """Gracefully shuts down worker."""
        if not self._running:
            return
        self._running = False
        print(f"[{self.worker_id}] Shutting down worker...")

        # Wait for active tasks
        if self._active_tasks:
            print(f"[{self.worker_id}] Waiting for {len(self._active_tasks)} active tasks to finish...")
            await asyncio.gather(*self._active_tasks, return_exceptions=True)

        # Stop heartbeat
        await self.heartbeat.stop()
        print(f"[{self.worker_id}] Worker stopped cleanly.")


def main():
    """Worker process CLI entrypoint."""
    worker = WorkerRunner()

    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)

    def handle_signal():
        loop.create_task(worker.stop())

    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, handle_signal)
        except NotImplementedError:
            pass

    try:
        loop.run_until_complete(worker.start())
    except KeyboardInterrupt:
        pass
    finally:
        loop.close()


if __name__ == "__main__":
    main()
