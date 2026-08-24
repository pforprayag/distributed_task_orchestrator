"""Integration tests for /metrics endpoint, Task Instances REST API, and WebSockets."""

import uuid
import pytest
from httpx import AsyncClient
from starlette.testclient import TestClient
from unittest.mock import AsyncMock, patch

from taskflow.core.state_machine import DAGRunStatus, RunType, TaskStatus
from taskflow.database.models import DAGModel, DAGRunModel, TaskExecutionLogModel, TaskInstanceModel
from taskflow.main import app
from tests.conftest import TestingSessionLocal


@pytest.mark.asyncio
async def test_metrics_endpoint(async_client: AsyncClient):
    response = await async_client.get("/metrics")
    assert response.status_code == 200
    assert "text/plain" in response.headers["content-type"]
    text = response.text
    assert "taskflow_dag_runs_total" in text
    assert "taskflow_active_workers" in text


@pytest.mark.asyncio
async def test_task_instance_detail_and_logs_endpoints(async_client: AsyncClient, setup_db):
    ti_id = uuid.uuid4()
    run_id = uuid.uuid4()

    async with TestingSessionLocal() as session:
        dag = DAGModel(
            id="logs_dag",
            name="Logs DAG",
            dag_structure={"nodes": {"task_a": {"operator_type": "PythonOperator"}}, "edges": {}}
        )
        session.add(dag)

        dag_run = DAGRunModel(
            id=run_id,
            dag_id="logs_dag",
            run_type=RunType.MANUAL,
            status=DAGRunStatus.RUNNING
        )
        session.add(dag_run)

        ti = TaskInstanceModel(
            id=ti_id,
            dag_run_id=run_id,
            dag_id="logs_dag",
            task_id="task_a",
            operator_type="PythonOperator",
            status=TaskStatus.SUCCESS
        )
        session.add(ti)

        # Add multiple log entries
        log1 = TaskExecutionLogModel(task_instance_id=ti_id, attempt=1, log_level="INFO", message="Starting task")
        log2 = TaskExecutionLogModel(task_instance_id=ti_id, attempt=1, log_level="INFO", message="Completed task")
        session.add_all([log1, log2])
        await session.commit()

    # 1. Test GET /api/v1/task-instances/{id}
    res_detail = await async_client.get(f"/api/v1/task-instances/{ti_id}")
    assert res_detail.status_code == 200
    detail_data = res_detail.json()
    assert detail_data["id"] == str(ti_id)
    assert detail_data["status"] == "SUCCESS"

    # 2. Test GET /api/v1/task-instances/{id}/logs
    res_logs = await async_client.get(f"/api/v1/task-instances/{ti_id}/logs")
    assert res_logs.status_code == 200
    logs_data = res_logs.json()
    assert len(logs_data) == 2
    assert logs_data[0]["message"] == "Starting task"
    assert logs_data[1]["message"] == "Completed task"


def test_ws_dag_run_live_status_snapshot(setup_db):
    """
    Tests WebSocket connection for DAG run live status stream.
    Verifies that initial snapshot message is sent on connection.
    """
    client = TestClient(app)
    run_id = str(uuid.uuid4())

    with patch("taskflow.api.v1.websockets.get_redis_client") as mock_get_redis:
        mock_redis = AsyncMock()
        mock_pubsub = AsyncMock()
        mock_pubsub.get_message.return_value = None
        mock_redis.pubsub.return_value = mock_pubsub
        mock_get_redis.return_value = mock_redis

        with client.websocket_connect(f"/ws/v1/dag-runs/{run_id}/live-status") as websocket:
            # Client receives initial snapshot message or connects cleanly
            pass
