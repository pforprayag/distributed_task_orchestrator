"""DAG Run endpoints for triggering, querying, cancelling, subtree clearing, and backfilling."""

import uuid
from collections import deque
from datetime import date, datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, Set
from uuid import UUID
from fastapi import APIRouter, Body, Depends, HTTPException, Query, status
from pydantic import BaseModel, Field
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


class BackfillRequest(BaseModel):
    start_date: date = Field(..., description="Start date for backfill (YYYY-MM-DD)")
    end_date: date = Field(..., description="End date for backfill (YYYY-MM-DD)")
    step_days: int = Field(default=1, ge=1, le=30, description="Step days between consecutive runs")
    parameters: Dict[str, Any] = Field(default_factory=dict)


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

    run_id = uuid.uuid4()
    dag_run = DAGRunModel(
        id=run_id,
        dag_id=dag_id,
        run_type=payload.run_type,
        status=DAGRunStatus.PENDING,
        parameters=payload.parameters
    )
    db.add(dag_run)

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

    try:
        await broadcaster.publish_run_state(
            run_id=str(dag_run.id),
            status=DAGRunStatus.PENDING.value
        )
    except Exception:
        pass

    return dag_run


@router.post(
    "/dags/{dag_id}/backfill",
    response_model=List[DAGRunResponse],
    status_code=status.HTTP_201_CREATED,
    summary="Trigger historical date range backfill execution runs"
)
async def backfill_dag_runs(
    dag_id: str,
    payload: BackfillRequest,
    db: AsyncSession = Depends(get_db)
):
    """
    Triggers historical execution runs across a date range for backfilling.
    """
    stmt = select(DAGModel).where(DAGModel.id == dag_id)
    res = await db.execute(stmt)
    dag_obj = res.scalar_one_or_none()

    if not dag_obj:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=f"DAG '{dag_id}' not found.")

    if payload.end_date < payload.start_date:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="end_date cannot be earlier than start_date.")

    created_runs: List[DAGRunModel] = []
    curr_date = payload.start_date
    delta = timedelta(days=payload.step_days)

    nodes = dag_obj.dag_structure.get("nodes", {})

    while curr_date <= payload.end_date:
        run_id = uuid.uuid4()
        exec_dt = datetime(curr_date.year, curr_date.month, curr_date.day, tzinfo=timezone.utc)
        run_params = {**payload.parameters, "backfill_date": curr_date.isoformat()}

        dag_run = DAGRunModel(
            id=run_id,
            dag_id=dag_id,
            run_type=RunType.BACKFILL,
            status=DAGRunStatus.PENDING,
            execution_date=exec_dt,
            parameters=run_params
        )
        db.add(dag_run)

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

        created_runs.append(dag_run)
        curr_date += delta

    await db.flush()
    for run in created_runs:
        await db.refresh(run)

    return created_runs


@router.post(
    "/dag-runs/{run_id}/tasks/{task_id}/clear",
    response_model=DAGRunResponse,
    summary="Clear a failed task and all downstream child tasks to re-run"
)
async def clear_task_subtree(
    run_id: UUID,
    task_id: str,
    db: AsyncSession = Depends(get_db)
):
    """
    Clears the specified task and its entire downstream subtree back to BLOCKED status,
    resetting the DAG run back to RUNNING for partial re-execution.
    """
    stmt = select(DAGRunModel).where(DAGRunModel.id == run_id).with_for_update()
    res = await db.execute(stmt)
    dag_run = res.scalar_one_or_none()

    if not dag_run:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=f"DAG run '{run_id}' not found.")

    dag_stmt = select(DAGModel).where(DAGModel.id == dag_run.dag_id)
    dag_res = await db.execute(dag_stmt)
    dag_obj = dag_res.scalar_one_or_none()

    if not dag_obj:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=f"DAG definition '{dag_run.dag_id}' not found.")

    # Calculate downstream tasks using BFS on edges
    edges = dag_obj.dag_structure.get("edges", {})
    downstream_to_clear: Set[str] = {task_id}
    queue: deque = deque([task_id])

    while queue:
        curr = queue.popleft()
        for child in edges.get(curr, []):
            if child not in downstream_to_clear:
                downstream_to_clear.add(child)
                queue.append(child)

    # Reset task instances in DB
    ti_stmt = select(TaskInstanceModel).where(TaskInstanceModel.dag_run_id == run_id).with_for_update()
    ti_res = await db.execute(ti_stmt)
    all_tis = ti_res.scalars().all()

    target_found = False
    for ti in all_tis:
        if ti.task_id in downstream_to_clear:
            if ti.task_id == task_id:
                target_found = True
            ti.status = TaskStatus.BLOCKED
            ti.error_message = None
            ti.started_at = None
            ti.finished_at = None
            ti.output_payload = None

    if not target_found:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=f"Task '{task_id}' not found in DAG run.")

    # Reset DAG run to RUNNING
    dag_run.status = DAGRunStatus.RUNNING
    dag_run.error_message = None
    dag_run.finished_at = None

    await db.flush()
    await db.refresh(dag_run)

    try:
        await broadcaster.publish_run_state(
            run_id=str(dag_run.id),
            status=DAGRunStatus.RUNNING.value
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
    stmt = select(DAGRunModel).where(DAGRunModel.id == run_id)
    res = await db.execute(stmt)
    dag_run = res.scalar_one_or_none()

    if not dag_run:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=f"DAG run with id '{run_id}' not found.")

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
    stmt = select(DAGRunModel).where(DAGRunModel.id == run_id).with_for_update()
    res = await db.execute(stmt)
    dag_run = res.scalar_one_or_none()

    if not dag_run:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=f"DAG run with id '{run_id}' not found.")

    if dag_run.status in (DAGRunStatus.COMPLETED, DAGRunStatus.FAILED, DAGRunStatus.CANCELLED):
        return dag_run

    now = datetime.now(timezone.utc)
    dag_run.status = DAGRunStatus.CANCELLED
    dag_run.finished_at = now
    dag_run.error_message = "Workflow was manually cancelled."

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
    stmt = select(TaskInstanceModel).where(TaskInstanceModel.dag_run_id == run_id).order_by(TaskInstanceModel.created_at.asc())
    res = await db.execute(stmt)
    tasks = res.scalars().all()
    return tasks
