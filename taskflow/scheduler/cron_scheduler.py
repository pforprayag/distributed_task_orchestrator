"""Automated Cron workflow scheduler evaluating cron expressions and triggering scheduled DAG runs."""

import re
import uuid
from datetime import datetime, timezone
from typing import List, Optional, Set
import redis.asyncio as aioredis
from sqlalchemy import select

from taskflow.broker.redis_client import get_redis_client
from taskflow.broker.redis_pubsub import EventBroadcaster
from taskflow.core.state_machine import DAGRunStatus, RunType, TaskStatus
from taskflow.database.connection import AsyncSessionLocal
from taskflow.database.models import DAGModel, DAGRunModel, TaskInstanceModel


def match_cron_field(val: int, expr: str, min_val: int, max_val: int) -> bool:
    """
    Evaluates whether an integer value matches a single cron field expression.
    Supports: '*', '*/N', 'N,M', 'N-M', 'N'.
    """
    expr = expr.strip()
    if expr == "*":
        return True

    # Step: */N
    if expr.startswith("*/"):
        try:
            step = int(expr[2:])
            return (val - min_val) % step == 0
        except ValueError:
            return False

    # List: N,M
    if "," in expr:
        for sub in expr.split(","):
            if match_cron_field(val, sub, min_val, max_val):
                return True
        return False

    # Range: N-M
    if "-" in expr:
        parts = expr.split("-")
        if len(parts) == 2:
            try:
                start, end = int(parts[0]), int(parts[1])
                return start <= val <= end
            except ValueError:
                return False

    # Exact value: N
    try:
        return int(expr) == val
    except ValueError:
        return False


def is_cron_due(cron_expr: str, dt: Optional[datetime] = None) -> bool:
    """
    Evaluates if a 5-part cron expression (min, hour, day, month, dow) is due at datetime `dt`.
    """
    if not cron_expr or not isinstance(cron_expr, str):
        return False

    parts = cron_expr.strip().split()
    if len(parts) != 5:
        return False

    now = dt or datetime.now(timezone.utc)
    minute_expr, hour_expr, day_expr, month_expr, dow_expr = parts

    # Minute (0-59)
    if not match_cron_field(now.minute, minute_expr, 0, 59):
        return False

    # Hour (0-23)
    if not match_cron_field(now.hour, hour_expr, 0, 23):
        return False

    # Day of Month (1-31)
    if not match_cron_field(now.day, day_expr, 1, 31):
        return False

    # Month (1-12)
    if not match_cron_field(now.month, month_expr, 1, 12):
        return False

    # Day of Week (0-6, Python Monday=0, Cron Sunday=0 / Monday=1 or Sunday=0)
    # Convert weekday(): Python Monday is 0, Sunday is 6. Standard cron Sunday is 0, Monday is 1.
    cron_dow = (now.weekday() + 1) % 7
    if not match_cron_field(cron_dow, dow_expr, 0, 6):
        return False

    return True


class CronScheduler:
    """Periodically evaluates cron schedules and generates SCHEDULED DAG runs."""

    def __init__(
        self,
        redis_client: Optional[aioredis.Redis] = None,
        broadcaster: Optional[EventBroadcaster] = None,
        session_factory=None
    ):
        self.redis = redis_client or get_redis_client()
        self.broadcaster = broadcaster or EventBroadcaster()
        self.session_factory = session_factory or AsyncSessionLocal

    async def evaluate_scheduled_dags(self, now_dt: Optional[datetime] = None) -> int:
        """
        Evaluates all active scheduled DAGs and triggers runs if cron is due.
        Returns the count of newly triggered runs.
        """
        now = now_dt or datetime.now(timezone.utc)
        minute_key_suffix = now.strftime("%Y%m%d%H%M")
        triggered_count = 0

        async with self.session_factory() as session:
            stmt = select(DAGModel).where(
                DAGModel.schedule_interval.isnot(None),
                DAGModel.is_paused == False
            )
            res = await session.execute(stmt)
            dags = res.scalars().all()

            for dag in dags:
                if not dag.schedule_interval:
                    continue

                if is_cron_due(dag.schedule_interval, now):
                    # Prevent multiple triggers in the same minute using Redis lease
                    dedup_key = f"taskflow:cron:{dag.id}:{minute_key_suffix}"
                    claimed = await self.redis.set(dedup_key, "1", nx=True, ex=120)

                    if claimed:
                        # Trigger new DAG run
                        run_id = uuid.uuid4()
                        dag_run = DAGRunModel(
                            id=run_id,
                            dag_id=dag.id,
                            run_type=RunType.SCHEDULED,
                            status=DAGRunStatus.PENDING,
                            execution_date=now,
                            parameters={"schedule": dag.schedule_interval}
                        )
                        session.add(dag_run)

                        # Create task instances
                        nodes = dag.dag_structure.get("nodes", {})
                        for task_id, node_def in nodes.items():
                            ti = TaskInstanceModel(
                                dag_run_id=run_id,
                                dag_id=dag.id,
                                task_id=task_id,
                                operator_type=node_def.get("operator_type", "PythonOperator"),
                                status=TaskStatus.BLOCKED,
                                max_retries=node_def.get("max_retries", 3),
                                retry_delay_seconds=node_def.get("retry_delay_seconds", 30),
                                timeout_seconds=node_def.get("timeout_seconds", 300),
                                input_payload=node_def.get("input_payload") or node_def
                            )
                            session.add(ti)

                        triggered_count += 1

            if triggered_count > 0:
                await session.commit()

        return triggered_count
