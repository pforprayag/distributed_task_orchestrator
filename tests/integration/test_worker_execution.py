"""Integration test for Worker task execution lifecycle and database persistence."""

import uuid
import pytest
from unittest.mock import AsyncMock
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from taskflow.broker.redis_pubsub import EventBroadcaster
from taskflow.core.state_machine import DAGRunStatus, RunType, TaskStatus
from taskflow.database.models import DAGModel, DAGRunModel, TaskExecutionLogModel, TaskInstanceModel
from taskflow.worker.executor import TaskExecutor
from taskflow.worker.runner import WorkerRunner


@pytest.mark.asyncio
async def test_task_executor_success_and_log_persistence(setup_db):
    """
    Verifies that TaskExecutor executes operator, returns output, and persists logs in PostgreSQL/SQLite.
    """
    from tests.conftest import TestingSessionLocal
    mock_broadcaster = AsyncMock(spec=EventBroadcaster)
    executor = TaskExecutor(broadcaster=mock_broadcaster, session_factory=TestingSessionLocal)

    ti_id = str(uuid.uuid4())
    run_id = str(uuid.uuid4())

    output = await executor.execute_task(
        task_instance_id=ti_id,
        dag_run_id=run_id,
        dag_id="test_dag",
        task_id="extract",
        operator_type="PythonOperator",
        try_number=1,
        timeout_seconds=30,
        input_payload={"script": "print('Task running'); output['count'] = 100"}
    )

    assert output["count"] == 100
    assert "_duration_ms" in output
    assert mock_broadcaster.publish_log_line.called


@pytest.mark.asyncio
async def test_worker_runner_process_task_success(setup_db):
    """
    Tests the full WorkerRunner.process_task state machine flow on a database task instance.
    """
    from tests.conftest import TestingSessionLocal

    # 1. Create DAG, DAG Run, and TaskInstance in DB
    dag_id = "pipeline_test"
    run_id = uuid.uuid4()
    task_id = "compute_metrics"
    ti_id = uuid.uuid4()

    async with TestingSessionLocal() as session:
        dag = DAGModel(
            id=dag_id,
            name="Test Pipeline",
            dag_structure={"nodes": {task_id: {"operator_type": "PythonOperator"}}, "edges": {}}
        )
        session.add(dag)

        dag_run = DAGRunModel(
            id=run_id,
            dag_id=dag_id,
            run_type=RunType.MANUAL,
            status=DAGRunStatus.RUNNING
        )
        session.add(dag_run)

        task_instance = TaskInstanceModel(
            id=ti_id,
            dag_run_id=run_id,
            dag_id=dag_id,
            task_id=task_id,
            operator_type="PythonOperator",
            status=TaskStatus.BLOCKED,
            input_payload={"script": "print('Computing metrics'); output['metric'] = 99.5"}
        )
        session.add(task_instance)
        await session.commit()

    # 2. Instantiate WorkerRunner with mocked Redis and TestingSessionLocal
    runner = WorkerRunner(
        worker_id="worker-test-runner",
        session_factory=TestingSessionLocal
    )
    runner.consumer = AsyncMock()
    runner.producer = AsyncMock()
    runner.broadcaster = AsyncMock()

    # 3. Process task
    task_data = {
        "task_instance_id": str(ti_id),
        "dag_run_id": str(run_id),
        "dag_id": dag_id,
        "task_id": task_id,
        "operator_type": "PythonOperator",
        "try_number": 0,
        "max_retries": 3,
        "timeout_seconds": 60,
        "input_payload": {"script": "print('Computing metrics'); output['metric'] = 99.5"}
    }

    await runner.process_task("msg-101", task_data)

    # 4. Verify DB state was updated to SUCCESS
    async with TestingSessionLocal() as session:
        stmt = select(TaskInstanceModel).where(TaskInstanceModel.id == ti_id)
        res = await session.execute(stmt)
        updated_ti = res.scalar_one()

        assert updated_ti.status == TaskStatus.SUCCESS
        assert updated_ti.output_payload == {"metric": 99.5}
        assert updated_ti.try_number == 1
        assert updated_ti.worker_id == "worker-test-runner"
        assert updated_ti.started_at is not None
        assert updated_ti.finished_at is not None

        # Check logs
        log_stmt = select(TaskExecutionLogModel).where(TaskExecutionLogModel.task_instance_id == ti_id)
        log_res = await session.execute(log_stmt)
        logs = log_res.scalars().all()
        assert len(logs) > 0

    # 5. Verify ACK and DEL were called
    runner.consumer.ack_task.assert_called_once_with("msg-101")
    runner.consumer.delete_task.assert_called_once_with("msg-101")
