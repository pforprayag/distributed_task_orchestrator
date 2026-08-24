"""TaskExecutor running operators, logging to DB and broadcasting to Redis PubSub."""

import time
from typing import Any, Dict, Optional
from uuid import UUID
from sqlalchemy.ext.asyncio import AsyncSession

from taskflow.broker.redis_pubsub import EventBroadcaster
from taskflow.core.exceptions import OperatorExecutionError
from taskflow.database.connection import AsyncSessionLocal
from taskflow.database.models import TaskExecutionLogModel
from taskflow.worker.operators.base import BaseOperator
from taskflow.worker.operators.bash_operator import BashOperator
from taskflow.worker.operators.http_operator import HttpOperator
from taskflow.worker.operators.python_operator import PythonOperator


OPERATOR_MAP = {
    "PythonOperator": PythonOperator,
    "BashOperator": BashOperator,
    "HttpOperator": HttpOperator,
}


class TaskExecutor:
    """Instantiates and executes task operators with logging and telemetry broadcasting."""

    def __init__(
        self,
        broadcaster: Optional[EventBroadcaster] = None,
        session_factory=None
    ):
        self.broadcaster = broadcaster or EventBroadcaster()
        self.session_factory = session_factory or AsyncSessionLocal

    def resolve_operator(
        self,
        operator_type: str,
        task_id: str,
        timeout_seconds: int,
        input_payload: Dict[str, Any],
        log_callback
    ) -> BaseOperator:
        """Resolves and instantiates the matching operator."""
        operator_cls = OPERATOR_MAP.get(operator_type)
        if not operator_cls:
            raise OperatorExecutionError(f"Unknown operator type: '{operator_type}'.")

        return operator_cls(
            task_id=task_id,
            timeout_seconds=timeout_seconds,
            input_payload=input_payload,
            log_callback=log_callback
        )

    async def execute_task(
        self,
        task_instance_id: str,
        dag_run_id: str,
        dag_id: str,
        task_id: str,
        operator_type: str,
        try_number: int,
        timeout_seconds: int,
        input_payload: Dict[str, Any]
    ) -> Dict[str, Any]:
        """
        Executes a single task instance, persisting attempt logs and streaming events.
        """
        start_time = time.perf_counter()

        async def log_callback(level: str, message: str):
            # 1. Broadcast via Redis Pub/Sub for live WebSockets
            try:
                await self.broadcaster.publish_log_line(
                    task_instance_id=task_instance_id,
                    attempt=try_number,
                    log_level=level,
                    message=message
                )
            except Exception:
                pass

            # 2. Persist to PostgreSQL task_execution_logs
            try:
                async with self.session_factory() as session:
                    log_entry = TaskExecutionLogModel(
                        task_instance_id=UUID(task_instance_id) if isinstance(task_instance_id, str) else task_instance_id,
                        attempt=try_number,
                        log_level=level,
                        message=message
                    )
                    session.add(log_entry)
                    await session.commit()
            except Exception:
                pass

        operator = self.resolve_operator(
            operator_type=operator_type,
            task_id=task_id,
            timeout_seconds=timeout_seconds,
            input_payload=input_payload,
            log_callback=log_callback
        )

        context = {
            "dag_id": dag_id,
            "dag_run_id": dag_run_id,
            "task_id": task_id,
            "task_instance_id": task_instance_id,
            "try_number": try_number
        }

        output_payload = await operator.run(context)
        duration_ms = int((time.perf_counter() - start_time) * 1000)
        output_payload["_duration_ms"] = duration_ms
        return output_payload
