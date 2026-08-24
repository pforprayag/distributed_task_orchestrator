"""Unit tests for Cron expression parsing and CronScheduler."""

from datetime import datetime, timezone
import pytest
from unittest.mock import AsyncMock
from sqlalchemy import select

from taskflow.core.state_machine import DAGRunStatus, RunType
from taskflow.database.models import DAGModel, DAGRunModel, TaskInstanceModel
from taskflow.scheduler.cron_scheduler import CronScheduler, is_cron_due
from tests.conftest import TestingSessionLocal


def test_is_cron_due_matching():
    # 2026-08-24 10:30 UTC
    dt = datetime(2026, 8, 24, 10, 30, tzinfo=timezone.utc)

    # Matches every minute
    assert is_cron_due("* * * * *", dt) is True

    # Matches every 15 minutes (30 is divisible by 15)
    assert is_cron_due("*/15 * * * *", dt) is True

    # Matches exact minute 30 and hour 10
    assert is_cron_due("30 10 * * *", dt) is True

    # Does NOT match hour 11
    assert is_cron_due("30 11 * * *", dt) is False

    # Does NOT match minute 15
    assert is_cron_due("15 * * * *", dt) is False


@pytest.mark.asyncio
async def test_cron_scheduler_trigger_dags(setup_db):
    dt = datetime(2026, 8, 24, 2, 0, tzinfo=timezone.utc)

    async with TestingSessionLocal() as session:
        # Scheduled DAG (daily at 2 AM)
        dag_scheduled = DAGModel(
            id="cron_daily_dag",
            name="Daily Cron DAG",
            schedule_interval="0 2 * * *",
            is_paused=False,
            dag_structure={"nodes": {"task_1": {"operator_type": "PythonOperator"}}, "edges": {}}
        )
        # Paused scheduled DAG (should be skipped)
        dag_paused = DAGModel(
            id="cron_paused_dag",
            name="Paused Cron DAG",
            schedule_interval="0 2 * * *",
            is_paused=True,
            dag_structure={"nodes": {"task_1": {"operator_type": "PythonOperator"}}, "edges": {}}
        )
        session.add_all([dag_scheduled, dag_paused])
        await session.commit()

    mock_redis = AsyncMock()
    mock_redis.set.return_value = True  # Claimed lock successfully

    scheduler = CronScheduler(
        redis_client=mock_redis,
        broadcaster=AsyncMock(),
        session_factory=TestingSessionLocal
    )

    triggered = await scheduler.evaluate_scheduled_dags(now_dt=dt)
    assert triggered == 1

    # Verify that scheduled run was created in DB
    async with TestingSessionLocal() as session:
        stmt = select(DAGRunModel).where(DAGRunModel.dag_id == "cron_daily_dag")
        res = await session.execute(stmt)
        run_obj = res.scalar_one()

        assert run_obj.run_type == RunType.SCHEDULED
        assert run_obj.status == DAGRunStatus.PENDING

        # Check task instances were created
        ti_stmt = select(TaskInstanceModel).where(TaskInstanceModel.dag_run_id == run_obj.id)
        ti_res = await session.execute(ti_stmt)
        tis = ti_res.scalars().all()
        assert len(tis) == 1
