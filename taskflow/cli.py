"""TaskFlow unified Command Line Interface (CLI)."""

import argparse
import asyncio
import json
import logging
import os
import sys
from datetime import date
from typing import Any, Dict
import yaml

from sqlalchemy import select
from taskflow.core.dag_parser import parse_yaml_dag
from taskflow.database.connection import AsyncSessionLocal
from taskflow.database.models import DAGModel, DAGRunModel
from taskflow.scheduler.engine import SchedulerEngine
from taskflow.worker.runner import WorkerRunner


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
            print("\nTip: Register a DAG from YAML using: taskflow dags register --file <path_to_yaml>")
            print("     Or load sample pipelines using:  taskflow seed")
            return

        print(f"\n{'DAG ID':<25} {'NAME':<30} {'SCHEDULE':<15} {'PAUSED':<8}")
        print("=" * 80)
        for dag in dags:
            sched = dag.schedule_interval or "None"
            paused = "Yes" if dag.is_paused else "No"
            print(f"{dag.id:<25} {dag.name:<30} {sched:<15} {paused:<8}")
        print()


async def register_dag_cmd(file_path: str):
    if not os.path.exists(file_path):
        print(f"Error: File '{file_path}' does not exist.")
        return

    with open(file_path, "r", encoding="utf-8") as f:
        content = f.read()

    try:
        parsed = parse_yaml_dag(content)
    except Exception as e:
        print(f"Validation Error: {e}")
        return

    async with AsyncSessionLocal() as session:
        stmt = select(DAGModel).where(DAGModel.id == parsed.id)
        res = await session.execute(stmt)
        dag_obj = res.scalar_one_or_none()

        if dag_obj:
            dag_obj.name = parsed.name
            dag_obj.description = parsed.description
            dag_obj.schedule_interval = parsed.schedule_interval
            dag_obj.concurrency_limit = parsed.concurrency_limit
            dag_obj.dag_structure = parsed.dag_structure.model_dump()
            print(f"Updated existing DAG: {parsed.id}")
        else:
            dag_obj = DAGModel(
                id=parsed.id,
                name=parsed.name,
                description=parsed.description,
                schedule_interval=parsed.schedule_interval,
                concurrency_limit=parsed.concurrency_limit,
                dag_structure=parsed.dag_structure.model_dump()
            )
            session.add(dag_obj)
            print(f"Successfully registered new DAG: {parsed.id}")

        await session.commit()


async def seed_sample_dags_cmd():
    sample_dag = {
        "id": "sample_etl_pipeline",
        "name": "Sample ETL Data Pipeline",
        "description": "Extract, Transform, and Load sample batch workflow",
        "schedule_interval": "*/15 * * * *",
        "dag_structure": {
            "nodes": {
                "extract": {
                    "operator_type": "PythonOperator",
                    "script": "output['raw_count'] = 1000; output['source'] = 'postgres_db'"
                },
                "transform": {
                    "operator_type": "PythonOperator",
                    "script": "output['clean_count'] = context['input_payload'].get('_upstream_outputs', {}).get('extract', {}).get('raw_count', 0) - 5"
                },
                "load": {
                    "operator_type": "BashOperator",
                    "command": "echo 'Data pipeline complete! Clean records loaded.'"
                }
            },
            "edges": {
                "extract": ["transform"],
                "transform": ["load"]
            }
        }
    }

    async with AsyncSessionLocal() as session:
        stmt = select(DAGModel).where(DAGModel.id == sample_dag["id"])
        res = await session.execute(stmt)
        if not res.scalar_one_or_none():
            dag_obj = DAGModel(
                id=sample_dag["id"],
                name=sample_dag["name"],
                description=sample_dag["description"],
                schedule_interval=sample_dag["schedule_interval"],
                dag_structure=sample_dag["dag_structure"]
            )
            session.add(dag_obj)
            await session.commit()
            print(f"Seeded sample DAG: '{sample_dag['id']}'")
        else:
            print(f"Sample DAG '{sample_dag['id']}' already exists.")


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
        print(f"\nSuccessfully triggered DAG Run:")
        print(f"  DAG ID:   {dag_id}")
        print(f"  Run ID:   {run_id}")
        print(f"  Status:   PENDING\n")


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
    parser.add_argument("--verbose", "-v", action="store_true", help="Enable verbose SQL logging")
    subparsers = parser.add_subparsers(dest="command", help="Available subcommands")

    # dags subcommand
    dags_parser = subparsers.add_parser("dags", help="DAG management")
    dags_sub = dags_parser.add_subparsers(dest="dags_action")
    dags_sub.add_parser("list", help="List registered DAGs")
    
    reg_parser = dags_sub.add_parser("register", help="Register or update a DAG from YAML file")
    reg_parser.add_argument("--file", "-f", required=True, help="Path to DAG YAML definition file")

    # seed subcommand
    subparsers.add_parser("seed", help="Seed database with sample workflows")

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

    # Configure SQLAlchemy logger and engine echo
    if not args.verbose:
        from taskflow.database.connection import engine
        engine.sync_engine.echo = False
        logging.getLogger("sqlalchemy.engine").setLevel(logging.WARNING)
        logging.getLogger("sqlalchemy.engine.Engine").setLevel(logging.WARNING)
        logging.getLogger("sqlalchemy.pool").setLevel(logging.WARNING)

    if not args.command:
        print_banner()
        parser.print_help()
        sys.exit(0)

    if args.command == "version":
        print("TaskFlow version 0.1.0")
    elif args.command == "seed":
        asyncio.run(seed_sample_dags_cmd())
    elif args.command == "dags":
        if args.dags_action == "list":
            asyncio.run(list_dags_cmd())
        elif args.dags_action == "register":
            asyncio.run(register_dag_cmd(args.file))
        else:
            dags_parser.print_help()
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
