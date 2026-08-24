"""Dead Letter Queue (DLQ) inspection, replay, and purge endpoints."""

import json
from uuid import UUID
from typing import Any, Dict, List, Optional
from fastapi import APIRouter, Depends, HTTPException, status
from pydantic import BaseModel
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from taskflow.api.dependencies import get_db
from taskflow.broker.redis_client import get_redis_client
from taskflow.broker.stream_producer import TaskStreamProducer
from taskflow.config import get_settings
from taskflow.core.state_machine import TaskStatus
from taskflow.database.models import TaskInstanceModel

router = APIRouter(prefix="/dlq", tags=["Dead Letter Queue"])
settings = get_settings()
producer = TaskStreamProducer()


class DLQMessageResponse(BaseModel):
    message_id: str
    task_instance_id: str
    dag_run_id: str
    dag_id: str
    task_id: str
    operator_type: str
    try_number: int
    error_message: Optional[str] = None
    input_payload: Optional[Dict[str, Any]] = None


@router.get(
    "",
    response_model=List[DLQMessageResponse],
    summary="List dead-lettered task execution messages"
)
async def list_dlq_messages(count: int = 100):
    """
    Retrieves entries currently residing in the Redis Dead Letter Queue stream.
    """
    redis = get_redis_client()
    stream_key = settings.REDIS_STREAM_DLQ_KEY

    try:
        entries = await redis.xrange(stream_key, count=count)
    except Exception:
        return []

    results = []
    for msg_id, fields in entries:
        msg_str = msg_id.decode("utf-8") if isinstance(msg_id, bytes) else str(msg_id)
        
        # Decode fields
        decoded_fields = {}
        for k, v in fields.items():
            key_str = k.decode("utf-8") if isinstance(k, bytes) else str(k)
            val_str = v.decode("utf-8") if isinstance(v, bytes) else str(v)
            try:
                decoded_fields[key_str] = json.loads(val_str)
            except Exception:
                decoded_fields[key_str] = val_str

        results.append(
            DLQMessageResponse(
                message_id=msg_str,
                task_instance_id=decoded_fields.get("task_instance_id", ""),
                dag_run_id=decoded_fields.get("dag_run_id", ""),
                dag_id=decoded_fields.get("dag_id", ""),
                task_id=decoded_fields.get("task_id", ""),
                operator_type=decoded_fields.get("operator_type", "PythonOperator"),
                try_number=int(decoded_fields.get("try_number", 1)),
                error_message=decoded_fields.get("error_message"),
                input_payload=decoded_fields.get("input_payload")
            )
        )

    return results


@router.post(
    "/{message_id}/replay",
    summary="Replay a dead-lettered message back into the active task stream"
)
async def replay_dlq_message(
    message_id: str,
    db: AsyncSession = Depends(get_db)
):
    """
    Pulls a failed task from DLQ, resets its status in PostgreSQL, re-publishes to active task stream,
    and removes it from DLQ.
    """
    redis = get_redis_client()
    stream_key = settings.REDIS_STREAM_DLQ_KEY

    # 1. Fetch the message from DLQ
    entries = await redis.xrange(stream_key, min=message_id, max=message_id, count=1)
    if not entries:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"DLQ message '{message_id}' not found."
        )

    msg_id, fields = entries[0]
    decoded_fields = {}
    for k, v in fields.items():
        key_str = k.decode("utf-8") if isinstance(k, bytes) else str(k)
        val_str = v.decode("utf-8") if isinstance(v, bytes) else str(v)
        try:
            decoded_fields[key_str] = json.loads(val_str)
        except Exception:
            decoded_fields[key_str] = val_str

    task_instance_id = decoded_fields.get("task_instance_id")
    if not task_instance_id:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="Invalid DLQ payload.")

    # 2. Reset status in PostgreSQL
    ti_uuid = UUID(task_instance_id)
    stmt = select(TaskInstanceModel).where(TaskInstanceModel.id == ti_uuid).with_for_update()
    res = await db.execute(stmt)
    task_instance = res.scalar_one_or_none()

    if task_instance:
        task_instance.status = TaskStatus.QUEUED
        task_instance.error_message = None
        task_instance.finished_at = None
        await db.commit()

    # 3. Publish to active tasks stream
    await producer.publish_task(
        task_instance_id=task_instance_id,
        dag_run_id=decoded_fields.get("dag_run_id", ""),
        dag_id=decoded_fields.get("dag_id", ""),
        task_id=decoded_fields.get("task_id", ""),
        operator_type=decoded_fields.get("operator_type", "PythonOperator"),
        try_number=0,
        max_retries=task_instance.max_retries if task_instance else 3,
        timeout_seconds=task_instance.timeout_seconds if task_instance else 300,
        input_payload=decoded_fields.get("input_payload")
    )

    # 4. Remove from DLQ stream
    await redis.xdel(stream_key, message_id)

    return {
        "status": "replayed",
        "message_id": message_id,
        "task_instance_id": task_instance_id
    }


@router.delete(
    "/{message_id}",
    summary="Purge a message from Dead Letter Queue"
)
async def delete_dlq_message(message_id: str):
    """
    Permanently deletes a message entry from the DLQ stream.
    """
    redis = get_redis_client()
    stream_key = settings.REDIS_STREAM_DLQ_KEY

    deleted_count = await redis.xdel(stream_key, message_id)
    if deleted_count == 0:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"DLQ message '{message_id}' not found."
        )

    return {"status": "deleted", "message_id": message_id}
