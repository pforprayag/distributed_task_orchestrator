"""Integration tests for DLQ management, Worker Fleet telemetry, and Cluster Diagnostics."""

import json
import uuid
import pytest
from httpx import AsyncClient
from unittest.mock import AsyncMock, patch

from taskflow.core.state_machine import DAGRunStatus, RunType, TaskStatus
from taskflow.database.models import DAGModel, DAGRunModel, TaskInstanceModel
from tests.conftest import TestingSessionLocal


@pytest.mark.asyncio
async def test_dlq_list_replay_and_delete(async_client: AsyncClient, setup_db):
    ti_id = uuid.uuid4()
    run_id = uuid.uuid4()
    msg_id = "9000-0"

    # Setup DB
    async with TestingSessionLocal() as session:
        dag = DAGModel(
            id="dlq_test_dag",
            name="DLQ DAG",
            dag_structure={"nodes": {"fail_task": {"operator_type": "PythonOperator"}}, "edges": {}}
        )
        session.add(dag)

        dag_run = DAGRunModel(
            id=run_id,
            dag_id="dlq_test_dag",
            run_type=RunType.MANUAL,
            status=DAGRunStatus.RUNNING
        )
        session.add(dag_run)

        ti = TaskInstanceModel(
            id=ti_id,
            dag_run_id=run_id,
            dag_id="dlq_test_dag",
            task_id="fail_task",
            operator_type="PythonOperator",
            status=TaskStatus.FAILED,
            error_message="Fatal crash"
        )
        session.add(ti)
        await session.commit()

    dlq_entry_raw = (
        msg_id.encode("utf-8"),
        {
            b"task_instance_id": str(ti_id).encode("utf-8"),
            b"dag_run_id": str(run_id).encode("utf-8"),
            b"dag_id": b"dlq_test_dag",
            b"task_id": b"fail_task",
            b"operator_type": b"PythonOperator",
            b"try_number": b"3",
            b"error_message": b"Fatal crash",
            b"input_payload": json.dumps({"param": "val"}).encode("utf-8")
        }
    )

    with patch("taskflow.api.v1.dlq.get_redis_client") as mock_get_redis:
        mock_redis = AsyncMock()
        mock_redis.xrange.return_value = [dlq_entry_raw]
        mock_redis.xdel.return_value = 1
        mock_get_redis.return_value = mock_redis

        # 1. GET /api/v1/dlq
        list_res = await async_client.get("/api/v1/dlq")
        assert list_res.status_code == 200
        dlq_list = list_res.json()
        assert len(dlq_list) == 1
        assert dlq_list[0]["task_instance_id"] == str(ti_id)
        assert dlq_list[0]["error_message"] == "Fatal crash"

        # 2. POST /api/v1/dlq/{id}/replay
        with patch("taskflow.api.v1.dlq.producer.publish_task") as mock_publish:
            replay_res = await async_client.post(f"/api/v1/dlq/{msg_id}/replay")
            assert replay_res.status_code == 200
            assert replay_res.json()["status"] == "replayed"
            mock_publish.assert_called_once()
            mock_redis.xdel.assert_called_once()

        # 3. DELETE /api/v1/dlq/{id}
        del_res = await async_client.delete(f"/api/v1/dlq/{msg_id}")
        assert del_res.status_code == 200
        assert del_res.json()["status"] == "deleted"


@pytest.mark.asyncio
async def test_worker_fleet_telemetry(async_client: AsyncClient):
    with patch("taskflow.api.v1.workers.get_redis_client") as mock_get_redis:
        mock_redis = AsyncMock()

        async def fake_scan_iter(match=None):
            yield b"taskflow:worker:worker-node-1:heartbeat"

        mock_redis.scan_iter = fake_scan_iter
        mock_redis.get.return_value = json.dumps({
            "worker_id": "worker-node-1",
            "hostname": "worker-host.local",
            "concurrency": 8,
            "queues": ["default"],
            "timestamp": "2026-08-24T10:00:00Z"
        })
        mock_redis.ttl.return_value = 8
        mock_get_redis.return_value = mock_redis

        res = await async_client.get("/api/v1/workers")
        assert res.status_code == 200
        workers = res.json()
        assert len(workers) == 1
        assert workers[0]["worker_id"] == "worker-node-1"
        assert workers[0]["concurrency"] == 8
        assert workers[0]["is_alive"] is True


@pytest.mark.asyncio
async def test_system_diagnostics(async_client: AsyncClient, setup_db):
    with patch("taskflow.api.v1.diagnostics.get_redis_client") as mock_get_redis:
        mock_redis = AsyncMock()
        mock_redis.ping.return_value = True
        mock_redis.xlen.return_value = 5

        async def fake_scan_iter(match=None):
            yield b"taskflow:worker:w1:heartbeat"

        mock_redis.scan_iter = fake_scan_iter
        mock_redis.get.return_value = b"leader-token-123"
        mock_get_redis.return_value = mock_redis

        res = await async_client.get("/api/v1/system/diagnostics")
        assert res.status_code == 200
        diag = res.json()
        assert diag["status"] == "healthy"
        assert diag["components"]["database"]["status"] == "connected"
        assert diag["components"]["redis"]["status"] == "connected"
        assert diag["components"]["cluster"]["active_workers_count"] == 1
        assert diag["components"]["cluster"]["scheduler_leader_active"] is True
