"""Unit tests for DependencyResolver graph evaluation and dispatching."""

import uuid
import pytest
from unittest.mock import AsyncMock
from sqlalchemy import select

from taskflow.broker.redis_pubsub import EventBroadcaster
from taskflow.broker.stream_producer import TaskStreamProducer
from taskflow.core.state_machine import DAGRunStatus, RunType, TaskStatus
from taskflow.database.models import DAGModel, DAGRunModel, TaskInstanceModel
from taskflow.scheduler.dependency_resolver import DependencyResolver
from tests.conftest import TestingSessionLocal


@pytest.mark.asyncio
async def test_dependency_resolver_diamond_flow(setup_db):
    """
    Tests diamond workflow:
      Start -> (B1, B2) -> Join
    Phase 1: Start is enqueued (QUEUED).
    Phase 2: Start completes (SUCCESS) -> B1 and B2 are enqueued in parallel.
    Phase 3: B1 completes, B2 still running -> Join remains BLOCKED.
    Phase 4: B2 completes -> Join is enqueued.
    Phase 5: Join completes -> DAG run becomes COMPLETED.
    """
    dag_id = "diamond_dag"
    run_id = uuid.uuid4()
    t_start, t_b1, t_b2, t_join = uuid.uuid4(), uuid.uuid4(), uuid.uuid4(), uuid.uuid4()

    async with TestingSessionLocal() as session:
        dag = DAGModel(
            id=dag_id,
            name="Diamond DAG",
            dag_structure={
                "nodes": {
                    "start": {"operator_type": "PythonOperator"},
                    "b1": {"operator_type": "PythonOperator"},
                    "b2": {"operator_type": "BashOperator"},
                    "join": {"operator_type": "HttpOperator"}
                },
                "edges": {
                    "start": ["b1", "b2"],
                    "b1": ["join"],
                    "b2": ["join"]
                }
            }
        )
        session.add(dag)

        dag_run = DAGRunModel(
            id=run_id,
            dag_id=dag_id,
            run_type=RunType.MANUAL,
            status=DAGRunStatus.PENDING
        )
        session.add(dag_run)

        # Create all 4 task instances as BLOCKED
        for ti_id, task_name in [(t_start, "start"), (t_b1, "b1"), (t_b2, "b2"), (t_join, "join")]:
            ti = TaskInstanceModel(
                id=ti_id,
                dag_run_id=run_id,
                dag_id=dag_id,
                task_id=task_name,
                operator_type="PythonOperator",
                status=TaskStatus.BLOCKED
            )
            session.add(ti)
        await session.commit()

    mock_producer = AsyncMock(spec=TaskStreamProducer)
    mock_broadcaster = AsyncMock(spec=EventBroadcaster)

    resolver = DependencyResolver(
        producer=mock_producer,
        broadcaster=mock_broadcaster,
        session_factory=TestingSessionLocal
    )

    # --- Phase 1: Initial resolution ---
    status = await resolver.resolve_dag_run(run_id)
    assert status == DAGRunStatus.RUNNING
    assert mock_producer.publish_task.call_count == 1  # Only "start" is enqueued

    async with TestingSessionLocal() as session:
        t_start_obj = (await session.execute(select(TaskInstanceModel).where(TaskInstanceModel.id == t_start))).scalar_one()
        assert t_start_obj.status == TaskStatus.QUEUED

        # Simulate worker completing "start"
        t_start_obj.status = TaskStatus.SUCCESS
        await session.commit()

    # --- Phase 2: Start succeeded -> B1 and B2 should be enqueued ---
    mock_producer.publish_task.reset_mock()
    status = await resolver.resolve_dag_run(run_id)
    assert status == DAGRunStatus.RUNNING
    assert mock_producer.publish_task.call_count == 2  # B1 and B2

    async with TestingSessionLocal() as session:
        b1_obj = (await session.execute(select(TaskInstanceModel).where(TaskInstanceModel.id == t_b1))).scalar_one()
        b2_obj = (await session.execute(select(TaskInstanceModel).where(TaskInstanceModel.id == t_b2))).scalar_one()
        join_obj = (await session.execute(select(TaskInstanceModel).where(TaskInstanceModel.id == t_join))).scalar_one()

        assert b1_obj.status == TaskStatus.QUEUED
        assert b2_obj.status == TaskStatus.QUEUED
        assert join_obj.status == TaskStatus.BLOCKED  # Not ready yet

        # Simulate B1 finishing
        b1_obj.status = TaskStatus.SUCCESS
        await session.commit()

    # --- Phase 3: B1 finished, B2 still QUEUED -> Join must remain BLOCKED ---
    mock_producer.publish_task.reset_mock()
    status = await resolver.resolve_dag_run(run_id)
    assert mock_producer.publish_task.call_count == 0

    async with TestingSessionLocal() as session:
        # Simulate B2 finishing
        b2_obj = (await session.execute(select(TaskInstanceModel).where(TaskInstanceModel.id == t_b2))).scalar_one()
        b2_obj.status = TaskStatus.SUCCESS
        await session.commit()

    # --- Phase 4: Both B1 and B2 finished -> Join is enqueued ---
    mock_producer.publish_task.reset_mock()
    status = await resolver.resolve_dag_run(run_id)
    assert mock_producer.publish_task.call_count == 1

    async with TestingSessionLocal() as session:
        join_obj = (await session.execute(select(TaskInstanceModel).where(TaskInstanceModel.id == t_join))).scalar_one()
        assert join_obj.status == TaskStatus.QUEUED

        # Simulate Join finishing
        join_obj.status = TaskStatus.SUCCESS
        await session.commit()

    # --- Phase 5: All tasks finished -> DAG Run COMPLETED ---
    status = await resolver.resolve_dag_run(run_id)
    assert status == DAGRunStatus.COMPLETED

    async with TestingSessionLocal() as session:
        run_obj = (await session.execute(select(DAGRunModel).where(DAGRunModel.id == run_id))).scalar_one()
        assert run_obj.status == DAGRunStatus.COMPLETED
        assert run_obj.finished_at is not None


@pytest.mark.asyncio
async def test_dependency_resolver_failure_cascade(setup_db):
    """
    Tests failure cascade:
      Extract -> Transform -> Load
    Extract FAILS -> Transform marked UPSTREAM_FAILED -> Load marked UPSTREAM_FAILED -> DAG Run FAILED.
    """
    dag_id = "failing_dag"
    run_id = uuid.uuid4()
    t_extract, t_transform, t_load = uuid.uuid4(), uuid.uuid4(), uuid.uuid4()

    async with TestingSessionLocal() as session:
        dag = DAGModel(
            id=dag_id,
            name="Failing DAG",
            dag_structure={
                "nodes": {
                    "extract": {"operator_type": "PythonOperator"},
                    "transform": {"operator_type": "PythonOperator"},
                    "load": {"operator_type": "PythonOperator"}
                },
                "edges": {
                    "extract": ["transform"],
                    "transform": ["load"]
                }
            }
        )
        session.add(dag)

        dag_run = DAGRunModel(
            id=run_id,
            dag_id=dag_id,
            run_type=RunType.MANUAL,
            status=DAGRunStatus.RUNNING
        )
        session.add(dag_run)

        # Extract is FAILED
        ti_ext = TaskInstanceModel(
            id=t_extract,
            dag_run_id=run_id,
            dag_id=dag_id,
            task_id="extract",
            operator_type="PythonOperator",
            status=TaskStatus.FAILED
        )
        session.add(ti_ext)

        # Transform and Load are BLOCKED
        for ti_id, task_name in [(t_transform, "transform"), (t_load, "load")]:
            ti = TaskInstanceModel(
                id=ti_id,
                dag_run_id=run_id,
                dag_id=dag_id,
                task_id=task_name,
                operator_type="PythonOperator",
                status=TaskStatus.BLOCKED
            )
            session.add(ti)
        await session.commit()

    resolver = DependencyResolver(
        producer=AsyncMock(),
        broadcaster=AsyncMock(),
        session_factory=TestingSessionLocal
    )

    # First resolution: transform should become UPSTREAM_FAILED
    await resolver.resolve_dag_run(run_id)
    # Second resolution: load should become UPSTREAM_FAILED, and run becomes FAILED
    status = await resolver.resolve_dag_run(run_id)

    assert status == DAGRunStatus.FAILED

    async with TestingSessionLocal() as session:
        run_obj = (await session.execute(select(DAGRunModel).where(DAGRunModel.id == run_id))).scalar_one()
        assert run_obj.status == DAGRunStatus.FAILED
        assert run_obj.error_message is not None

        trans_obj = (await session.execute(select(TaskInstanceModel).where(TaskInstanceModel.id == t_transform))).scalar_one()
        load_obj = (await session.execute(select(TaskInstanceModel).where(TaskInstanceModel.id == t_load))).scalar_one()
        assert trans_obj.status == TaskStatus.UPSTREAM_FAILED
        assert load_obj.status == TaskStatus.UPSTREAM_FAILED
