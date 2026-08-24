"""DAG Run endpoints for triggering, querying, cancelling, and monitoring workflow executions."""

import uuid
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional
from uuid import UUID
from fastapi import APIRouter, Body, Depends, HTTPException, Query, status
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from taskflow.api.dependencies import get_db
from taskflow.broker.redis_pubsub import EventBroadcaster
from taskflow.core.schemas import (
    DAGRunResponse,
    DAGRunTriggerRequest,
    TaskInstanceResponse
)
from taskflow.core.state_machine import DAGRunStatus, RunType, TaskStatus
from taskflow.database.models import DAGModel, DAGRunModel, TaskInstanceModel

router = APIRouter(tags=["DAG Runs"])
broadcaster = EventBroadcaster()


@router.post(
    "/dags/{dag_id}/trigger",
    response_model=DAGRunResponse,
    status_code=status.HTTP_201_CREATED,
    summary="Trigger a new execution run for a DAG"
)
async def trigger_dag_run(
    dag_id: str,
    payload: DAGRunTriggerRequest = Body(default_factory=DAGRunTriggerRequest),
    db: AsyncSession = Depends(get_db)
):
    """
    Triggers a new execution run of a DAG.
    Initializes all task nodes in BLOCKED status for the scheduler to evaluate.
    """
    # 1. Fetch DAG definition
    stmt = select(DAGModel).where(DAGModel.id == dag_id)
    res = await db.execute(stmt)
    dag_obj = res.scalar_one_or_none()

    if not dag_obj:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"DAG with id '{dag_id}' not found."
        )

    if dag_obj.is_paused:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=f"DAG '{dag_id}' is paused. Unpause before triggering."
        )

    # 2. Create DAG Run record
    run_id = uuid.uuid4()
    dag_run = DAGRunModel(
        id=run_id,
        dag_id=dag_id,
        run_type=payload.run_type,
        status=DAGRunStatus.PENDING,
        parameters=payload.parameters
    )
    db.add(dag_run)

    # 3. Initialize all Task Instances
    nodes = dag_obj.dag_structure.get("nodes", {})
    for task_id, node_def in nodes.items():
        ti = TaskInstanceModel(
            dag_run_id=run_id,
            dag_id=dag_id,
            task_id=task_id,
            operator_type=node_def.get("operator_type", "PythonOperator"),
            status=TaskStatus.BLOCKED,
            max_retries=node_def.get("max_retries", 3),
            retry_delay_seconds=node_def.get("retry_delay_seconds", 30),
            timeout_seconds=node_def.get("timeout_seconds", 300),
            input_payload=node_def.get("input_payload") or node_def
        )
        db.add(ti)

    await db.flush()
    await db.refresh(dag_run)

    # Broadcast trigger event
    try:
        await broadcaster.publish_run_state(
            run_id=str(dag_run.id),
            status=DAGRunStatus.PENDING.value
        )
    except Exception:
        pass

    return dag_run


@router.get(
    "/dag-runs/{run_id}",
    response_model=DAGRunResponse,
    summary="Get status and details of a DAG Run"
)
async def get_dag_run(
    run_id: UUID,
    db: AsyncSession = Depends(get_db)
):
    """
    Retrieves the status, start/finish timestamps, and execution details of a specific DAG run.
    """
    stmt = select(DAGRunModel).where(DAGRunModel.id == run_id)
    res = await db.execute(stmt)
    dag_run = res.scalar_one_or_none()

    if not dag_run:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"DAG run with id '{run_id}' not found."
        )

    return dag_run


@router.post(
    "/dag-runs/{run_id}/cancel",
    response_model=DAGRunResponse,
    summary="Cancel an active DAG Run"
)
async def cancel_dag_run(
    run_id: UUID,
    db: AsyncSession = Depends(get_db)
):
    """
    Cancels an active or pending DAG run and transitions all non-finished task instances to CANCELLED.
    """
    stmt = select(DAGRunModel).where(DAGRunModel.id == run_id).with_for_update()
    res = await db.execute(stmt)
    dag_run = res.scalar_one_or_none()

    if not dag_run:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"DAG run with id '{run_id}' not found."
        )

    if dag_run.status in (DAGRunStatus.COMPLETED, DAGRunStatus.FAILED, DAGRunStatus.CANCELLED):
        return dag_run

    now = datetime.now(timezone.utc)
    dag_run.status = DAGRunStatus.CANCELLED
    dag_run.finished_at = now
    dag_run.error_message = "Workflow was manually cancelled."

    # Cancel all non-terminal task instances
    task_stmt = select(TaskInstanceModel).where(TaskInstanceModel.dag_run_id == run_id).with_for_update()
    task_res = await db.execute(task_stmt)
    tasks = task_res.scalars().all()

    non_terminal = (
        TaskStatus.BLOCKED,
        TaskStatus.PENDING,
        TaskStatus.QUEUED,
        TaskStatus.RUNNING,
        TaskStatus.RETRYING
    )

    for task in tasks:
        if task.status in non_terminal:
            task.status = TaskStatus.CANCELLED
            task.finished_at = now

    await db.flush()
    await db.refresh(dag_run)

    # Broadcast run cancellation
    try:
        await broadcaster.publish_run_state(
            run_id=str(dag_run.id),
            status=DAGRunStatus.CANCELLED.value,
            error_message=dag_run.error_message
        )
    except Exception:
        pass

    return dag_run


@router.get(
    "/dag-runs/{run_id}/tasks",
    response_model=List[TaskInstanceResponse],
    summary="List all task instances for a DAG Run"
)
async def list_dag_run_tasks(
    run_id: UUID,
    db: AsyncSession = Depends(get_db)
):
    """
    Lists all task instances associated with a DAG run and their current execution statuses.
    """
    stmt = select(TaskInstanceModel).where(TaskInstanceModel.dag_run_id == run_id).order_by(TaskInstanceModel.created_at.asc())
    res = await db.execute(stmt)
    tasks = res.scalars().all()
    return tasks
