"""Evaluates workflow graph dependencies, enqueues ready tasks, and updates DAG run states."""

from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Set
from uuid import UUID
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from taskflow.broker.redis_pubsub import EventBroadcaster
from taskflow.broker.stream_producer import TaskStreamProducer
from taskflow.core.dag_parser import get_upstream_dependencies
from taskflow.core.state_machine import DAGRunStatus, TaskStatus
from taskflow.core.xcom import render_template_payload, resolve_upstream_outputs
from taskflow.database.connection import AsyncSessionLocal
from taskflow.database.models import DAGModel, DAGRunModel, TaskInstanceModel


class DependencyResolver:
    """Evaluates upstream dependencies for active DAG runs and dispatches ready tasks."""

    def __init__(
        self,
        producer: Optional[TaskStreamProducer] = None,
        broadcaster: Optional[EventBroadcaster] = None,
        session_factory=None
    ):
        self.producer = producer or TaskStreamProducer()
        self.broadcaster = broadcaster or EventBroadcaster()
        self.session_factory = session_factory or AsyncSessionLocal

    async def resolve_dag_run(self, run_id: UUID) -> Optional[DAGRunStatus]:
        """
        Evaluates dependencies and state transitions for a single DAG run instance.
        Returns the updated DAGRunStatus.
        """
        async with self.session_factory() as session:
            # 1. Fetch DAG Run with DAG definition
            stmt = select(DAGRunModel).where(DAGRunModel.id == run_id).with_for_update()
            res = await session.execute(stmt)
            dag_run = res.scalar_one_or_none()

            if not dag_run or dag_run.status not in (DAGRunStatus.PENDING, DAGRunStatus.RUNNING):
                return dag_run.status if dag_run else None

            # Fetch DAG metadata
            dag_stmt = select(DAGModel).where(DAGModel.id == dag_run.dag_id)
            dag_res = await session.execute(dag_stmt)
            dag_obj = dag_res.scalar_one_or_none()

            if not dag_obj:
                return dag_run.status

            # If DAG Run is PENDING, mark it RUNNING
            if dag_run.status == DAGRunStatus.PENDING:
                dag_run.status = DAGRunStatus.RUNNING
                dag_run.started_at = datetime.now(timezone.utc)
                await session.flush()
                await self.broadcaster.publish_run_state(
                    run_id=str(dag_run.id),
                    status=DAGRunStatus.RUNNING.value
                )

            # 2. Fetch all Task Instances for this run
            task_stmt = select(TaskInstanceModel).where(TaskInstanceModel.dag_run_id == run_id).with_for_update()
            task_res = await session.execute(task_stmt)
            task_instances = task_res.scalars().all()

            if not task_instances:
                return dag_run.status

            tasks_by_id: Dict[str, TaskInstanceModel] = {ti.task_id: ti for ti in task_instances}
            edges = dag_obj.dag_structure.get("edges", {})
            upstream_map: Dict[str, Set[str]] = get_upstream_dependencies(edges)
            now = datetime.now(timezone.utc)

            # 3. Evaluate each task
            for task in task_instances:
                # A. Handle BLOCKED tasks
                if task.status == TaskStatus.BLOCKED:
                    upstream_task_ids = upstream_map.get(task.task_id, set())

                    if not upstream_task_ids:
                        # Root task with no upstream dependencies
                        await self._enqueue_task(task, dag_run, session)
                    else:
                        upstream_tasks = [tasks_by_id.get(parent_id) for parent_id in upstream_task_ids]
                        upstream_statuses = [p.status for p in upstream_tasks if p]

                        # Check if any parent failed
                        if any(s in (TaskStatus.FAILED, TaskStatus.UPSTREAM_FAILED, TaskStatus.CANCELLED) for s in upstream_statuses):
                            task.status = TaskStatus.UPSTREAM_FAILED
                            task.finished_at = now
                            await session.flush()
                            await self.broadcaster.publish_task_state(
                                run_id=str(dag_run.id),
                                task_instance_id=str(task.id),
                                task_id=task.task_id,
                                status=TaskStatus.UPSTREAM_FAILED.value
                            )
                        # Check if all parents succeeded
                        elif all(s == TaskStatus.SUCCESS for s in upstream_statuses) and len(upstream_statuses) == len(upstream_task_ids):
                            await self._enqueue_task(task, dag_run, session, upstream_tasks=upstream_tasks)

                # B. Handle RETRYING tasks with exponential backoff
                elif task.status == TaskStatus.RETRYING:
                    delay_seconds = task.retry_delay_seconds * (2 ** max(0, task.try_number - 1))
                    base_time = task.finished_at or task.started_at or task.created_at
                    
                    # Ensure base_time is timezone-aware
                    if base_time.tzinfo is None:
                        base_time = base_time.replace(tzinfo=timezone.utc)

                    elapsed_seconds = (now - base_time).total_seconds()
                    if elapsed_seconds >= delay_seconds:
                        upstream_task_ids = upstream_map.get(task.task_id, set())
                        upstream_tasks = [tasks_by_id.get(p_id) for p_id in upstream_task_ids]
                        await self._enqueue_task(task, dag_run, session, upstream_tasks=upstream_tasks)

            # 4. Evaluate overall DAG Run completion / failure
            all_statuses = [t.status for t in task_instances]
            terminal_statuses = (
                TaskStatus.SUCCESS,
                TaskStatus.FAILED,
                TaskStatus.UPSTREAM_FAILED,
                TaskStatus.CANCELLED
            )

            if all(s == TaskStatus.SUCCESS for s in all_statuses):
                dag_run.status = DAGRunStatus.COMPLETED
                dag_run.finished_at = now
                await session.flush()
                await self.broadcaster.publish_run_state(
                    run_id=str(dag_run.id),
                    status=DAGRunStatus.COMPLETED.value
                )

            elif all(s in terminal_statuses for s in all_statuses):
                # All tasks are finished, and at least one failed
                dag_run.status = DAGRunStatus.FAILED
                dag_run.finished_at = now
                dag_run.error_message = "One or more tasks in workflow failed."
                await session.flush()
                await self.broadcaster.publish_run_state(
                    run_id=str(dag_run.id),
                    status=DAGRunStatus.FAILED.value,
                    error_message=dag_run.error_message
                )

            await session.commit()
            return dag_run.status

    async def _enqueue_task(
        self,
        task: TaskInstanceModel,
        dag_run: DAGRunModel,
        session: AsyncSession,
        upstream_tasks: Optional[List[TaskInstanceModel]] = None
    ):
        """Dispatches ready task to Redis Streams and updates DB status to QUEUED."""
        task.status = TaskStatus.PENDING
        await session.flush()

        # Resolve XCom upstream outputs and render templates
        upstream_outputs = resolve_upstream_outputs(upstream_tasks or [])
        final_payload = render_template_payload(task.input_payload or {}, upstream_outputs)

        # Publish to Redis Stream
        await self.producer.publish_task(
            task_instance_id=str(task.id),
            dag_run_id=str(dag_run.id),
            dag_id=dag_run.dag_id,
            task_id=task.task_id,
            operator_type=task.operator_type,
            try_number=task.try_number,
            max_retries=task.max_retries,
            timeout_seconds=task.timeout_seconds,
            input_payload=final_payload
        )

        task.status = TaskStatus.QUEUED
        await session.flush()

        await self.broadcaster.publish_task_state(
            run_id=str(dag_run.id),
            task_instance_id=str(task.id),
            task_id=task.task_id,
            status=TaskStatus.QUEUED.value
        )
