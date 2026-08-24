"""End-to-end integration test for SchedulerEngine reconciliation loop."""

import uuid
import pytest
from unittest.mock import AsyncMock
from sqlalchemy import select

from taskflow.core.state_machine import DAGRunStatus, RunType, TaskStatus
from taskflow.database.models import DAGModel, DAGRunModel, TaskInstanceModel
from taskflow.scheduler.engine import SchedulerEngine
from tests.conftest import TestingSessionLocal


@pytest.mark.asyncio
async def test_scheduler_end_to_end_workflow(setup_db):
    """
    Simulates end-to-end workflow execution orchestrated by SchedulerEngine.
    """
    dag_id = "e2e_pipeline"
    run_id = uuid.uuid4()

    # 1. Create DAG in DB
    async with TestingSessionLocal() as session:
        dag = DAGModel(
            id=dag_id,
            name="E2E Pipeline",
            dag_structure={
                "nodes": {
                    "step_1": {"operator_type": "PythonOperator", "input_payload": {"script": "print('1')"}},
                    "step_2": {"operator_type": "BashOperator", "input_payload": {"command": "echo '2'"}}
                },
                "edges": {
                    "step_1": ["step_2"]
                }
            }
        )
        session.add(dag)

        # Trigger DAG run as PENDING (without pre-creating task instances)
        dag_run = DAGRunModel(
            id=run_id,
            dag_id=dag_id,
            run_type=RunType.MANUAL,
            status=DAGRunStatus.PENDING
        )
        session.add(dag_run)
        await session.commit()

    # 2. Instantiate SchedulerEngine with mocked Redis & leader acquisition
    scheduler = SchedulerEngine(session_factory=TestingSessionLocal)
    scheduler.leader_election = AsyncMock()
    scheduler.leader_election.try_acquire.return_value = True
    scheduler.dependency_resolver.producer = AsyncMock()
    scheduler.dependency_resolver.broadcaster = AsyncMock()

    # 3. First Tick: Scheduler initializes PENDING run -> creates TaskInstances -> enqueues step_1
    await scheduler.tick()

    async with TestingSessionLocal() as session:
        run_obj = (await session.execute(select(DAGRunModel).where(DAGRunModel.id == run_id))).scalar_one()
        assert run_obj.status == DAGRunStatus.RUNNING

        # Verify task instances were auto-created
        tis = (await session.execute(select(TaskInstanceModel).where(TaskInstanceModel.dag_run_id == run_id))).scalars().all()
        assert len(tis) == 2

        ti_map = {t.task_id: t for t in tis}
        assert ti_map["step_1"].status == TaskStatus.QUEUED
        assert ti_map["step_2"].status == TaskStatus.BLOCKED

        # Simulate worker finishing step_1
        ti_map["step_1"].status = TaskStatus.SUCCESS
        await session.commit()

    # 4. Second Tick: step_1 is SUCCESS -> Scheduler enqueues step_2
    await scheduler.tick()

    async with TestingSessionLocal() as session:
        ti_step2 = (await session.execute(
            select(TaskInstanceModel).where(
                TaskInstanceModel.dag_run_id == run_id,
                TaskInstanceModel.task_id == "step_2"
            )
        )).scalar_one()
        assert ti_step2.status == TaskStatus.QUEUED

        # Simulate worker finishing step_2
        ti_step2.status = TaskStatus.SUCCESS
        await session.commit()

    # 5. Third Tick: all tasks SUCCESS -> Scheduler marks DAG Run COMPLETED
    await scheduler.tick()

    async with TestingSessionLocal() as session:
        final_run = (await session.execute(select(DAGRunModel).where(DAGRunModel.id == run_id))).scalar_one()
        assert final_run.status == DAGRunStatus.COMPLETED
        assert final_run.finished_at is not None
