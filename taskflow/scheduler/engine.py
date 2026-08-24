"""Main Scheduler Engine running reconciliation event loop and leader election."""

import asyncio
import signal
import time
from datetime import datetime, timezone
from typing import List, Optional
from uuid import UUID
from sqlalchemy import select

from taskflow.broker.redis_client import get_redis_client
from taskflow.config import get_settings
from taskflow.core.state_machine import DAGRunStatus, TaskStatus
from taskflow.database.connection import AsyncSessionLocal
from taskflow.database.models import DAGModel, DAGRunModel, TaskInstanceModel
from taskflow.scheduler.cron_scheduler import CronScheduler
from taskflow.scheduler.dependency_resolver import DependencyResolver
from taskflow.scheduler.heartbeat_monitor import OrphanRecoveryMonitor
from taskflow.scheduler.leader_election import LeaderElection

settings = get_settings()


class SchedulerEngine:
    """Central orchestrator managing workflow state reconciliation, task dispatch, and recovery."""

    def __init__(
        self,
        loop_interval: Optional[float] = None,
        orphan_interval: Optional[float] = None,
        session_factory=None
    ):
        self.loop_interval = loop_interval or settings.SCHEDULER_LOOP_INTERVAL_SECONDS
        self.orphan_interval = orphan_interval or settings.SCHEDULER_ORPHAN_SWEEPER_INTERVAL_SECONDS
        self.session_factory = session_factory or AsyncSessionLocal

        self.leader_election = LeaderElection()
        self.dependency_resolver = DependencyResolver(session_factory=self.session_factory)
        self.orphan_monitor = OrphanRecoveryMonitor(session_factory=self.session_factory)
        self.cron_scheduler = CronScheduler(session_factory=self.session_factory)

        self._running = False
        self._last_orphan_sweep = 0.0

    async def _initialize_pending_runs(self):
        """Finds PENDING DAG runs, verifies their task instances exist, and initiates execution."""
        async with self.session_factory() as session:
            stmt = select(DAGRunModel).where(DAGRunModel.status == DAGRunStatus.PENDING).with_for_update()
            res = await session.execute(stmt)
            pending_runs = res.scalars().all()

            for run in pending_runs:
                # Fetch DAG definition
                dag_stmt = select(DAGModel).where(DAGModel.id == run.dag_id)
                dag_res = await session.execute(dag_stmt)
                dag_obj = dag_res.scalar_one_or_none()

                if not dag_obj or dag_obj.is_paused:
                    continue

                # Check if task instances exist already; if not, create them
                ti_stmt = select(TaskInstanceModel).where(TaskInstanceModel.dag_run_id == run.id)
                ti_res = await session.execute(ti_stmt)
                existing_tis = ti_res.scalars().all()

                if not existing_tis:
                    nodes = dag_obj.dag_structure.get("nodes", {})
                    for task_id, node_def in nodes.items():
                        ti = TaskInstanceModel(
                            dag_run_id=run.id,
                            dag_id=run.dag_id,
                            task_id=task_id,
                            operator_type=node_def.get("operator_type", "PythonOperator"),
                            status=TaskStatus.BLOCKED,
                            max_retries=node_def.get("max_retries", 3),
                            retry_delay_seconds=node_def.get("retry_delay_seconds", 30),
                            timeout_seconds=node_def.get("timeout_seconds", 300),
                            input_payload=node_def.get("input_payload") or node_def
                        )
                        session.add(ti)

                run.status = DAGRunStatus.RUNNING
                run.started_at = datetime.now(timezone.utc)
                await session.flush()

            await session.commit()

    async def _evaluate_active_runs(self):
        """Resolves task dependencies across all actively RUNNING DAG instances."""
        async with self.session_factory() as session:
            stmt = select(DAGRunModel.id).where(DAGRunModel.status == DAGRunStatus.RUNNING)
            res = await session.execute(stmt)
            active_run_ids = res.scalars().all()

        for run_id in active_run_ids:
            await self.dependency_resolver.resolve_dag_run(run_id)

    async def tick(self):
        """Executes a single scheduler reconciliation tick."""
        is_leader = await self.leader_election.try_acquire()
        if not is_leader:
            return

        # 1. Trigger due Cron scheduled DAGs
        try:
            await self.cron_scheduler.evaluate_scheduled_dags()
        except Exception as e:
            print(f"[SchedulerEngine] Error evaluating cron schedules: {e}")

        # 2. Initialize PENDING runs
        await self._initialize_pending_runs()

        # 3. Reconcile RUNNING workflows
        await self._evaluate_active_runs()

        # 4. Sweep dead worker orphans periodically
        now = time.time()
        if now - self._last_orphan_sweep >= self.orphan_interval:
            await self.orphan_monitor.sweep_orphaned_tasks()
            self._last_orphan_sweep = now

    async def start(self):
        """Main event loop for Scheduler."""
        self._running = True
        print("Starting TaskFlow Distributed Scheduler Engine...")

        try:
            while self._running:
                try:
                    await self.tick()
                except Exception as e:
                    print(f"[SchedulerEngine] Unexpected tick error: {e}")
                await asyncio.sleep(self.loop_interval)
        except asyncio.CancelledError:
            pass
        finally:
            await self.stop()

    async def stop(self):
        """Graceful shutdown releasing leader lock."""
        if not self._running:
            return
        self._running = False
        print("Stopping Scheduler Engine and releasing leadership...")
        await self.leader_election.release()
        print("Scheduler Engine stopped.")


def main():
    """Scheduler CLI entrypoint."""
    scheduler = SchedulerEngine()
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)

    def handle_signal():
        loop.create_task(scheduler.stop())

    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, handle_signal)
        except NotImplementedError:
            pass

    try:
        loop.run_until_complete(scheduler.start())
    except KeyboardInterrupt:
        pass
    finally:
        loop.close()


if __name__ == "__main__":
    main()
