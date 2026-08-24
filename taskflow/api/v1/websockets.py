"""WebSocket endpoints for real-time DAG run status and live task log streaming."""

import asyncio
import json
from uuid import UUID
from fastapi import APIRouter, WebSocket, WebSocketDisconnect
from sqlalchemy import select

from taskflow.broker.redis_client import get_redis_client
from taskflow.database.connection import AsyncSessionLocal
from taskflow.database.models import DAGRunModel, TaskExecutionLogModel, TaskInstanceModel

ws_router = APIRouter(prefix="/ws/v1", tags=["WebSockets"])


@ws_router.websocket("/dag-runs/{run_id}/live-status")
async def ws_dag_run_live_status(websocket: WebSocket, run_id: str):
    """
    WebSocket endpoint streaming real-time task state transitions and workflow completion events.
    Yields initial graph state snapshot, then listens to Redis Pub/Sub channel 'taskflow:events:run:<run_id>'.
    """
    await websocket.accept()
    redis = get_redis_client()
    pubsub = redis.pubsub()
    channel_name = f"taskflow:events:run:{run_id}"

    try:
        # 1. Send initial state snapshot from database
        try:
            run_uuid = UUID(run_id)
            async with AsyncSessionLocal() as session:
                run_stmt = select(DAGRunModel).where(DAGRunModel.id == run_uuid)
                run_res = await session.execute(run_stmt)
                dag_run = run_res.scalar_one_or_none()

                if dag_run:
                    task_stmt = select(TaskInstanceModel).where(TaskInstanceModel.dag_run_id == run_uuid)
                    task_res = await session.execute(task_stmt)
                    tasks = task_res.scalars().all()

                    snapshot = {
                        "type": "INITIAL_SNAPSHOT",
                        "run_id": str(dag_run.id),
                        "dag_id": dag_run.dag_id,
                        "status": dag_run.status.value,
                        "tasks": [
                            {
                                "task_id": t.task_id,
                                "task_instance_id": str(t.id),
                                "status": t.status.value,
                                "try_number": t.try_number,
                                "started_at": t.started_at.isoformat() if t.started_at else None,
                                "finished_at": t.finished_at.isoformat() if t.finished_at else None,
                                "error_message": t.error_message
                            }
                            for t in tasks
                        ]
                    }
                    await websocket.send_text(json.dumps(snapshot))
        except Exception:
            pass

        # 2. Subscribe to Redis Pub/Sub channel
        await pubsub.subscribe(channel_name)

        # 3. Stream incoming events
        while True:
            message = await pubsub.get_message(ignore_subscribe_messages=True, timeout=1.0)
            if message and message.get("type") == "message":
                data = message.get("data")
                if isinstance(data, (bytes, bytearray)):
                    data = data.decode("utf-8")
                await websocket.send_text(data)
            await asyncio.sleep(0.05)

    except WebSocketDisconnect:
        pass
    except Exception:
        pass
    finally:
        try:
            await pubsub.unsubscribe(channel_name)
            await pubsub.close()
        except Exception:
            pass


@ws_router.websocket("/task-instances/{task_instance_id}/live-logs")
async def ws_task_instance_live_logs(websocket: WebSocket, task_instance_id: str):
    """
    WebSocket endpoint streaming live execution standard output and error lines.
    First pushes historical database logs, then streams incoming live log events.
    """
    await websocket.accept()
    redis = get_redis_client()
    pubsub = redis.pubsub()
    channel_name = f"taskflow:events:task:{task_instance_id}:logs"

    try:
        # 1. Send historical logs from database
        try:
            ti_uuid = UUID(task_instance_id)
            async with AsyncSessionLocal() as session:
                log_stmt = (
                    select(TaskExecutionLogModel)
                    .where(TaskExecutionLogModel.task_instance_id == ti_uuid)
                    .order_by(TaskExecutionLogModel.recorded_at.asc(), TaskExecutionLogModel.id.asc())
                )
                log_res = await session.execute(log_stmt)
                logs = log_res.scalars().all()

                if logs:
                    historical = {
                        "type": "HISTORICAL_LOGS",
                        "task_instance_id": task_instance_id,
                        "logs": [
                            {
                                "attempt": l.attempt,
                                "level": l.log_level,
                                "message": l.message,
                                "timestamp": l.recorded_at.isoformat()
                            }
                            for l in logs
                        ]
                    }
                    await websocket.send_text(json.dumps(historical))
        except Exception:
            pass

        # 2. Subscribe to live log channel
        await pubsub.subscribe(channel_name)

        # 3. Stream incoming log lines
        while True:
            message = await pubsub.get_message(ignore_subscribe_messages=True, timeout=1.0)
            if message and message.get("type") == "message":
                data = message.get("data")
                if isinstance(data, (bytes, bytearray)):
                    data = data.decode("utf-8")
                await websocket.send_text(data)
            await asyncio.sleep(0.05)

    except WebSocketDisconnect:
        pass
    except Exception:
        pass
    finally:
        try:
            await pubsub.unsubscribe(channel_name)
            await pubsub.close()
        except Exception:
            pass
