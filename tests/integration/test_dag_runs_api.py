"""Integration tests for DAG Run triggering, querying, and cancellation endpoints."""

import pytest
from httpx import AsyncClient


@pytest.mark.asyncio
async def test_trigger_query_and_cancel_dag_run(async_client: AsyncClient):
    # 1. Create a DAG first
    dag_payload = {
        "id": "run_test_dag",
        "name": "Run Test DAG",
        "dag_structure": {
            "nodes": {
                "step_a": {"operator_type": "PythonOperator", "script": "print('A')"},
                "step_b": {"operator_type": "BashOperator", "command": "echo B"}
            },
            "edges": {
                "step_a": ["step_b"]
            }
        }
    }
    create_res = await async_client.post("/api/v1/dags", json=dag_payload)
    assert create_res.status_code == 201

    # 2. Trigger DAG Run
    trigger_payload = {
        "run_type": "MANUAL",
        "parameters": {"batch_id": 100}
    }
    trigger_res = await async_client.post("/api/v1/dags/run_test_dag/trigger", json=trigger_payload)
    assert trigger_res.status_code == 201
    run_data = trigger_res.json()
    run_id = run_data["id"]
    assert run_data["dag_id"] == "run_test_dag"
    assert run_data["status"] == "PENDING"
    assert run_data["parameters"] == {"batch_id": 100}

    # 3. Query DAG Run
    get_run_res = await async_client.get(f"/api/v1/dag-runs/{run_id}")
    assert get_run_res.status_code == 200
    assert get_run_res.json()["id"] == run_id

    # 4. List Tasks for this Run
    tasks_res = await async_client.get(f"/api/v1/dag-runs/{run_id}/tasks")
    assert tasks_res.status_code == 200
    tasks_list = tasks_res.json()
    assert len(tasks_list) == 2
    task_ids = {t["task_id"] for t in tasks_list}
    assert task_ids == {"step_a", "step_b"}
    for t in tasks_list:
        assert t["status"] == "BLOCKED"

    # 5. Cancel DAG Run
    cancel_res = await async_client.post(f"/api/v1/dag-runs/{run_id}/cancel")
    assert cancel_res.status_code == 200
    assert cancel_res.json()["status"] == "CANCELLED"

    # 6. Verify Tasks are CANCELLED
    tasks_res_after = await async_client.get(f"/api/v1/dag-runs/{run_id}/tasks")
    for t in tasks_res_after.json():
        assert t["status"] == "CANCELLED"


@pytest.mark.asyncio
async def test_trigger_paused_dag_fails(async_client: AsyncClient):
    dag_payload = {
        "id": "paused_dag",
        "name": "Paused DAG",
        "is_paused": True,
        "dag_structure": {
            "nodes": {"t1": {"operator_type": "PythonOperator", "script": "pass"}},
            "edges": {}
        }
    }
    await async_client.post("/api/v1/dags", json=dag_payload)

    res = await async_client.post("/api/v1/dags/paused_dag/trigger", json={})
    assert res.status_code == 400
    assert "paused" in res.json()["detail"]


@pytest.mark.asyncio
async def test_dag_run_not_found(async_client: AsyncClient):
    res = await async_client.get("/api/v1/dag-runs/00000000-0000-0000-0000-000000000000")
    assert res.status_code == 404
