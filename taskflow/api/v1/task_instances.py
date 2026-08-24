"""Task instance endpoints for log retrieval and inspection."""

from typing import List, Optional
from uuid import UUID
from fastapi import APIRouter, Depends, HTTPException, Query, status
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from taskflow.api.dependencies import get_db
from taskflow.core.schemas import TaskExecutionLogResponse, TaskInstanceResponse
from taskflow.database.models import TaskExecutionLogModel, TaskInstanceModel

router = APIRouter(prefix="/task-instances", tags=["Task Instances"])


@router.get(
    "/{task_instance_id}",
    response_model=TaskInstanceResponse,
    summary="Get Task Instance detail"
)
async def get_task_instance(
    task_instance_id: UUID,
    db: AsyncSession = Depends(get_db)
):
    """
    Retrieves details and execution status of a single task instance.
    """
    stmt = select(TaskInstanceModel).where(TaskInstanceModel.id == task_instance_id)
    res = await db.execute(stmt)
    ti = res.scalar_one_or_none()

    if not ti:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Task instance with id '{task_instance_id}' not found."
        )

    return ti


@router.get(
    "/{task_instance_id}/logs",
    response_model=List[TaskExecutionLogResponse],
    summary="Get historical execution logs for a Task Instance"
)
async def get_task_instance_logs(
    task_instance_id: UUID,
    attempt: Optional[int] = Query(None, description="Filter logs by attempt try number"),
    skip: int = Query(0, ge=0),
    limit: int = Query(200, ge=1, le=1000),
    db: AsyncSession = Depends(get_db)
):
    """
    Fetches paginated historical execution logs for a task instance.
    """
    query = (
        select(TaskExecutionLogModel)
        .where(TaskExecutionLogModel.task_instance_id == task_instance_id)
        .order_by(TaskExecutionLogModel.recorded_at.asc(), TaskExecutionLogModel.id.asc())
    )

    if attempt is not None:
        query = query.where(TaskExecutionLogModel.attempt == attempt)

    query = query.offset(skip).limit(limit)
    res = await db.execute(query)
    logs = res.scalars().all()
    return logs
