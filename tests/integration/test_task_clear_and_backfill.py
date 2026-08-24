"""Integration tests for backfill date range generation and task subtree clearing."""

import uuid
import pytest
from httpx import AsyncClient
from sqlalchemy import select

from taskflow.core.state_machine import DAGRunStatus, RunType, TaskStatus
from taskflow.database.models import DAGModel, DAGRunModel, TaskInstanceModel
from tests.conftest import TestingSessionLocal


@pytest.mark.asyncio
async def test_backfill_dag_runs_api(async_client: AsyncClient, setup_db):
    # 1. Create DAG
    dag_payload = {
        "id": "backfill_pipeline",
        "name": "Backfill Pipeline",
        "dag_structure": {
            "nodes": {
                "step_1": {"operator_type": "PythonOperator"},
                "step_2": {"operator_type": "BashOperator"}
            },
            "edges": {"step_1": ["step_2"]}
        }
    }
    await async_client.post("/api/v1/dags", json=dag_payload)

    # 2. Trigger backfill over 3 days (step 1 day -> 3 runs)
    backfill_payload = {
        "start_date": "2026-08-01",
        "end_date": "2026-08-03",
        "step_days": 1,
        "parameters": {"environment": "production"}
    }
    res = await async_client.post("/api/v1/dags/backfill_pipeline/backfill", json=backfill_payload)
    assert res.status_code == 201
    runs = res.json()
    assert len(runs) == 3

    for run in runs:
        assert run["run_type"] == "BACKFILL"
        assert run["status"] == "PENDING"
        assert run["dag_id"] == "backfill_pipeline"
        assert run["parameters"]["environment"] == "production"


@pytest.mark.asyncio
async def test_clear_task_subtree_resets_downstream_and_dag_run(async_client: AsyncClient, setup_db):
    """
    Pipeline: A -> B -> C
    Execution state:
      A: SUCCESS
      B: FAILED
      C: UPSTREAM_FAILED
      DAG Run: FAILED
    Action: Clear task B.
    Expected outcome:
      A: stays SUCCESS
      B: reset to BLOCKED
      C: reset to BLOCKED
      DAG Run: reset to RUNNING
    """
    dag_id = "re_run_dag"
    run_id = uuid.uuid4()
    t_a, t_b, t_c = uuid.uuid4(), uuid.uuid4(), uuid.uuid4()

    async with TestingSessionLocal() as session:
        dag = DAGModel(
            id=dag_id,
            name="Rerun DAG",
            dag_structure={
                "nodes": {
                    "task_a": {"operator_type": "PythonOperator"},
                    "task_b": {"operator_type": "PythonOperator"},
                    "task_c": {"operator_type": "PythonOperator"}
                },
                "edges": {
                    "task_a": ["task_b"],
                    "task_b": ["task_c"]
                }
            }
        )
        session.add(dag)

        dag_run = DAGRunModel(
            id=run_id,
            dag_id=dag_id,
            run_type=RunType.MANUAL,
            status=DAGRunStatus.FAILED,
            error_message="task_b failed"
        )
        session.add(dag_run)

        ti_a = TaskInstanceModel(id=t_a, dag_run_id=run_id, dag_id=dag_id, task_id="task_a", operator_type="PythonOperator", status=TaskStatus.SUCCESS)
        ti_b = TaskInstanceModel(id=t_b, dag_run_id=run_id, dag_id=dag_id, task_id="task_b", operator_type="PythonOperator", status=TaskStatus.FAILED, error_message="NullPointer")
        ti_c = TaskInstanceModel(id=t_c, dag_run_id=run_id, dag_id=dag_id, task_id="task_c", operator_type="PythonOperator", status=TaskStatus.UPSTREAM_FAILED)
        session.add_all([ti_a, ti_b, ti_c])
        await session.commit()

    # Call clear on task_b
    clear_res = await async_client.post(f"/api/v1/dag-runs/{run_id}/tasks/task_b/clear")
    assert clear_res.status_code == 200
    run_data = clear_res.json()
    assert run_data["status"] == "RUNNING"
    assert run_data["error_message"] is None

    # Verify task states in DB
    async with TestingSessionLocal() as session:
        tis = (await session.execute(select(TaskInstanceModel).where(TaskInstanceModel.dag_run_id == run_id))).scalars().all()
        ti_map = {t.task_id: t for t in tis}

        assert ti_map["task_a"].status == TaskStatus.SUCCESS
        assert ti_map["task_b"].status == TaskStatus.BLOCKED
        assert ti_map["task_b"].error_message is None
        assert ti_map["task_c"].status == TaskStatus.BLOCKED
