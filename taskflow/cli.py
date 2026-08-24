"""TaskFlow unified Command Line Interface (CLI)."""

import argparse
import asyncio
import json
import sys
from datetime import date
from typing import Any, Dict

from taskflow.database.connection import AsyncSessionLocal
from taskflow.database.models import DAGModel, DAGRunModel
from taskflow.scheduler.engine import SchedulerEngine
from taskflow.worker.runner import WorkerRunner
from sqlalchemy import select


def print_banner():
    print(r"""
  _____           _    ______ _                 
 |_   _|         | |  |  ____| |                
   | | __ _  ___ | | _| |__  | | _____      __  
   | |/ _` |/ __|| |/ /  __| | |/ _ \ \ /\ / /  
   | | (_| |\__ \|   <| |    | | (_) \ V  V /   
   \_/\__,_||___/|_|\_\_|    |_|\___/ \_/\_/    
    Distributed Task Orchestrator & Engine
    """)


async def list_dags_cmd():
    async with AsyncSessionLocal() as session:
        stmt = select(DAGModel).order_by(DAGModel.created_at.desc())
        res = await session.execute(stmt)
        dags = res.scalars().all()

        if not dags:
            print("No DAGs found in database.")
            return

        print(f"{'DAG ID':<25} {'NAME':<30} {'SCHEDULE':<15} {'PAUSED':<8}")
        print("-" * 80)
        for dag in dags:
            sched = dag.schedule_interval or "None"
            paused = "Yes" if dag.is_paused else "No"
            print(f"{dag.id:<25} {dag.name:<30} {sched:<15} {paused:<8}")


async def trigger_dag_cmd(dag_id: str, params_str: str):
    import uuid
    from taskflow.core.state_machine import DAGRunStatus, RunType, TaskStatus
    from taskflow.database.models import TaskInstanceModel

    params = {}
    if params_str:
        try:
            params = json.loads(params_str)
        except Exception:
            print(f"Error: Invalid JSON parameter string '{params_str}'")
            return

    async with AsyncSessionLocal() as session:
        stmt = select(DAGModel).where(DAGModel.id == dag_id)
        res = await session.execute(stmt)
        dag_obj = res.scalar_one_or_none()

        if not dag_obj:
            print(f"Error: DAG '{dag_id}' not found.")
            return

        run_id = uuid.uuid4()
        dag_run = DAGRunModel(
            id=run_id,
            dag_id=dag_id,
            run_type=RunType.MANUAL,
            status=DAGRunStatus.PENDING,
            parameters=params
        )
        session.add(dag_run)

        nodes = dag_obj.dag_structure.get("nodes", {})
        for task_id, node_def in nodes.items():
            ti = TaskInstanceModel(
                dag_run_id=run_id,
                dag_id=dag_id,
                task_id=task_id,
                operator_type=node_def.get("operator_type", "PythonOperator"),
                status=TaskStatus.BLOCKED,
                input_payload=node_def.get("input_payload") or node_def
            )
            session.add(ti)

        await session.commit()
        print(f"Successfully triggered DAG Run:")
        print(f"  DAG ID:   {dag_id}")
        print(f"  Run ID:   {run_id}")
        print(f"  Status:   PENDING")


def run_scheduler_cmd(args):
    print("Launching TaskFlow Scheduler Engine...")
    scheduler = SchedulerEngine(loop_interval=args.interval)
    asyncio.run(scheduler.start())


def run_worker_cmd(args):
    print(f"Launching TaskFlow Worker '{args.worker_id or 'auto'}' (concurrency: {args.concurrency})...")
    worker = WorkerRunner(worker_id=args.worker_id, concurrency=args.concurrency)
    asyncio.run(worker.start())


def main():
    parser = argparse.ArgumentParser(
        prog="taskflow",
        description="TaskFlow Distributed Orchestration CLI"
    )
    subparsers = parser.add_subparsers(dest="command", help="Available subcommands")

    # dags subcommand
    dags_parser = subparsers.add_parser("dags", help="DAG management")
    dags_sub = dags_parser.add_subparsers(dest="dags_action")
    dags_sub.add_parser("list", help="List registered DAGs")

    # trigger subcommand
    trigger_parser = subparsers.add_parser("trigger", help="Trigger a DAG run")
    trigger_parser.add_argument("dag_id", help="DAG identifier to trigger")
    trigger_parser.add_argument("--params", default="{}", help="JSON parameters payload")

    # scheduler subcommand
    sched_parser = subparsers.add_parser("scheduler", help="Run the scheduler engine")
    sched_parser.add_argument("--interval", type=float, default=1.0, help="Loop interval in seconds")

    # worker subcommand
    worker_parser = subparsers.add_parser("worker", help="Run a worker instance")
    worker_parser.add_argument("--worker-id", default=None, help="Custom worker ID")
    worker_parser.add_argument("--concurrency", type=int, default=10, help="Task execution concurrency")

    # version subcommand
    subparsers.add_parser("version", help="Print TaskFlow version")

    args = parser.parse_args()

    if not args.command:
        print_banner()
        parser.print_help()
        sys.exit(0)

    if args.command == "version":
        print("TaskFlow version 0.1.0")
    elif args.command == "dags" and args.dags_action == "list":
        asyncio.run(list_dags_cmd())
    elif args.command == "trigger":
        asyncio.run(trigger_dag_cmd(args.dag_id, args.params))
    elif args.command == "scheduler":
        run_scheduler_cmd(args)
    elif args.command == "worker":
        run_worker_cmd(args)
    else:
        parser.print_help()


if __name__ == "__main__":
    main()
