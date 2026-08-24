"""End-to-end integration test simulating worker crash, heartbeat expiration, and failover recovery."""

import uuid
import pytest
from unittest.mock import AsyncMock
from sqlalchemy import select

from taskflow.core.state_machine import DAGRunStatus, RunType, TaskStatus
from taskflow.database.models import DAGModel, DAGRunModel, TaskInstanceModel
from taskflow.scheduler.heartbeat_monitor import OrphanRecoveryMonitor
from taskflow.worker.runner import WorkerRunner
from tests.conftest import TestingSessionLocal


@pytest.mark.asyncio
async def test_worker_crash_and_failover_recovery(setup_db):
    """
    Scenario:
    1. Task is being processed by Worker-A (status = RUNNING, worker_id = 'worker-A', try_number = 1).
    2. Worker-A crashes (heartbeat key in Redis expires).
    3. Scheduler's OrphanRecoveryMonitor scans pending tasks, detects Worker-A is dead, and reclaims message via XCLAIM.
    4. Task is transitioned to RETRYING in PostgreSQL.
    5. Worker-B picks up task, executes it to SUCCESS, and acknowledges the message.
    """
    dag_id = "failover_pipeline"
    run_id = uuid.uuid4()
    ti_id = uuid.uuid4()
    msg_id = "5000-0"

    # Step 1: Initial state in DB
    async with TestingSessionLocal() as session:
        dag = DAGModel(
            id=dag_id,
            name="Failover Pipeline",
            dag_structure={"nodes": {"resilient_task": {"operator_type": "PythonOperator"}}, "edges": {}}
        )
        session.add(dag)

        dag_run = DAGRunModel(
            id=run_id,
            dag_id=dag_id,
            run_type=RunType.MANUAL,
            status=DAGRunStatus.RUNNING
        )
        session.add(dag_run)

        # Task was started by Worker-A
        task_instance = TaskInstanceModel(
            id=ti_id,
            dag_run_id=run_id,
            dag_id=dag_id,
            task_id="resilient_task",
            operator_type="PythonOperator",
            status=TaskStatus.RUNNING,
            try_number=1,
            max_retries=3,
            worker_id="worker-A",
            input_payload={"script": "output['recovered'] = True"}
        )
        session.add(task_instance)
        await session.commit()

    # Step 2: Simulate Worker-A crash & OrphanRecoveryMonitor sweep
    mock_redis = AsyncMock()
    # Heartbeat for worker-A is dead (returns 0)
    mock_redis.exists.return_value = 0

    mock_monitor_consumer = AsyncMock()
    mock_monitor_consumer.get_pending_messages.return_value = [
        {
            "message_id": msg_id,
            "consumer": "worker-A",
            "idle_time": 35000  # 35s (> 30s)
        }
    ]
    mock_monitor_consumer.claim_message.return_value = [
        (
            msg_id,
            {"task_instance_id": str(ti_id)}
        )
    ]

    monitor = OrphanRecoveryMonitor(
        consumer=mock_monitor_consumer,
        producer=AsyncMock(),
        broadcaster=AsyncMock(),
        redis_client=mock_redis,
        session_factory=TestingSessionLocal
    )

    reclaimed = await monitor.sweep_orphaned_tasks(min_idle_seconds=30.0)
    assert reclaimed == 1

    # Verify DB state was moved to RETRYING
    async with TestingSessionLocal() as session:
        reclaimed_ti = (await session.execute(select(TaskInstanceModel).where(TaskInstanceModel.id == ti_id))).scalar_one()
        assert reclaimed_ti.status == TaskStatus.RETRYING
        assert "Assigned worker crashed" in reclaimed_ti.error_message

    # Step 3: Worker-B picks up and executes the task
    worker_b = WorkerRunner(worker_id="worker-B", session_factory=TestingSessionLocal)
    worker_b.consumer = AsyncMock()
    worker_b.producer = AsyncMock()
    worker_b.broadcaster = AsyncMock()

    task_data = {
        "task_instance_id": str(ti_id),
        "dag_run_id": str(run_id),
        "dag_id": dag_id,
        "task_id": "resilient_task",
        "operator_type": "PythonOperator",
        "try_number": 1,
        "max_retries": 3,
        "timeout_seconds": 60,
        "input_payload": {"script": "output['recovered'] = True"}
    }

    await worker_b.process_task("new-msg-5001", task_data)

    # Step 4: Verify task finished successfully on Worker-B
    async with TestingSessionLocal() as session:
        final_ti = (await session.execute(select(TaskInstanceModel).where(TaskInstanceModel.id == ti_id))).scalar_one()
        assert final_ti.status == TaskStatus.SUCCESS
        assert final_ti.worker_id == "worker-B"
        assert final_ti.try_number == 2
        assert final_ti.output_payload == {"recovered": True}

    worker_b.consumer.ack_task.assert_called_once_with("new-msg-5001")
