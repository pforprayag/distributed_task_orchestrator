"""Unit tests for OrphanRecoveryMonitor dead worker reclamation."""

import uuid
import pytest
from unittest.mock import AsyncMock
from sqlalchemy import select

from taskflow.core.state_machine import DAGRunStatus, RunType, TaskStatus
from taskflow.database.models import DAGModel, DAGRunModel, TaskInstanceModel
from taskflow.scheduler.heartbeat_monitor import OrphanRecoveryMonitor
from tests.conftest import TestingSessionLocal


@pytest.mark.asyncio
async def test_orphan_recovery_dead_worker(setup_db):
    ti_id = uuid.uuid4()
    run_id = uuid.uuid4()

    async with TestingSessionLocal() as session:
        dag = DAGModel(
            id="orphan_dag",
            name="Orphan Test",
            dag_structure={"nodes": {"task_1": {"operator_type": "PythonOperator"}}, "edges": {}}
        )
        session.add(dag)

        dag_run = DAGRunModel(
            id=run_id,
            dag_id="orphan_dag",
            run_type=RunType.MANUAL,
            status=DAGRunStatus.RUNNING
        )
        session.add(dag_run)

        ti = TaskInstanceModel(
            id=ti_id,
            dag_run_id=run_id,
            dag_id="orphan_dag",
            task_id="task_1",
            operator_type="PythonOperator",
            status=TaskStatus.RUNNING,
            try_number=1,
            max_retries=3,
            worker_id="worker-dead-99"
        )
        session.add(ti)
        await session.commit()

    mock_redis = AsyncMock()
    # Heartbeat key does not exist (returns 0)
    mock_redis.exists.return_value = 0

    mock_consumer = AsyncMock()
    mock_consumer.get_pending_messages.return_value = [
        {
            "message_id": "9999-0",
            "consumer": "worker-dead-99",
            "idle_time": 45000  # 45 seconds idle (> 30s)
        }
    ]
    # Claimed returns the task payload
    mock_consumer.claim_message.return_value = [
        (
            "9999-0",
            {"task_instance_id": str(ti_id)}
        )
    ]

    monitor = OrphanRecoveryMonitor(
        consumer=mock_consumer,
        producer=AsyncMock(),
        broadcaster=AsyncMock(),
        redis_client=mock_redis,
        session_factory=TestingSessionLocal
    )

    reclaimed = await monitor.sweep_orphaned_tasks(min_idle_seconds=30.0)
    assert reclaimed == 1

    # Verify task transitioned to RETRYING in DB
    async with TestingSessionLocal() as session:
        updated_ti = (await session.execute(select(TaskInstanceModel).where(TaskInstanceModel.id == ti_id))).scalar_one()
        assert updated_ti.status == TaskStatus.RETRYING
        assert "Assigned worker crashed" in updated_ti.error_message

    # Verify ACK and delete were called
    mock_consumer.ack_task.assert_called_once_with("9999-0")
    mock_consumer.delete_task.assert_called_once_with("9999-0")
