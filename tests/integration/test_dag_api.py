"""Integration tests for FastAPI DAG endpoints."""

import pytest
from httpx import AsyncClient


@pytest.mark.asyncio
async def test_health_endpoint(async_client: AsyncClient):
    response = await async_client.get("/healthz")
    assert response.status_code == 200
    data = response.json()
    assert data["status"] == "healthy"


@pytest.mark.asyncio
async def test_create_and_get_dag(async_client: AsyncClient):
    payload = {
        "id": "test_pipeline",
        "name": "Test Data Pipeline",
        "description": "Integration test workflow",
        "schedule_interval": "*/10 * * * *",
        "concurrency_limit": 8,
        "is_paused": False,
        "dag_structure": {
            "nodes": {
                "fetch": {
                    "operator_type": "PythonOperator",
                    "script": "print('Fetching data')"
                },
                "process": {
                    "operator_type": "BashOperator",
                    "command": "echo 'Processing data'"
                },
                "store": {
                    "operator_type": "HttpOperator",
                    "url": "https://httpbin.org/post",
                    "method": "POST"
                }
            },
            "edges": {
                "fetch": ["process"],
                "process": ["store"]
            }
        }
    }

    # 1. Create DAG
    response = await async_client.post("/api/v1/dags", json=payload)
    assert response.status_code == 201
    data = response.json()
    assert data["id"] == "test_pipeline"
    assert data["topological_order"] == ["fetch", "process", "store"]
    assert data["execution_tiers"] == [["fetch"], ["process"], ["store"]]

    # 2. Get DAG by ID
    get_res = await async_client.get("/api/v1/dags/test_pipeline")
    assert get_res.status_code == 200
    get_data = get_res.json()
    assert get_data["name"] == "Test Data Pipeline"
    assert get_data["topological_order"] == ["fetch", "process", "store"]

    # 3. List DAGs
    list_res = await async_client.get("/api/v1/dags")
    assert list_res.status_code == 200
    dags_list = list_res.json()
    assert len(dags_list) == 1
    assert dags_list[0]["id"] == "test_pipeline"

    # 4. Toggle pause
    pause_res = await async_client.patch("/api/v1/dags/test_pipeline/pause?is_paused=true")
    assert pause_res.status_code == 200
    assert pause_res.json()["is_paused"] is True

    # 5. Delete DAG
    del_res = await async_client.delete("/api/v1/dags/test_pipeline")
    assert del_res.status_code == 204

    # 6. Verify 404 after deletion
    verify_res = await async_client.get("/api/v1/dags/test_pipeline")
    assert verify_res.status_code == 404


@pytest.mark.asyncio
async def test_create_cyclic_dag_fails(async_client: AsyncClient):
    cyclic_payload = {
        "id": "cyclic_pipeline",
        "name": "Cyclic Pipeline",
        "dag_structure": {
            "nodes": {
                "task_1": {"operator_type": "PythonOperator", "script": "pass"},
                "task_2": {"operator_type": "PythonOperator", "script": "pass"}
            },
            "edges": {
                "task_1": ["task_2"],
                "task_2": ["task_1"]
            }
        }
    }
    response = await async_client.post("/api/v1/dags", json=cyclic_payload)
    assert response.status_code == 422
    data = response.json()
    assert "Cycle detected" in data["detail"] or "CycleDetectedError" in str(data)


@pytest.mark.asyncio
async def test_create_yaml_dag_endpoint(async_client: AsyncClient):
    yaml_data = """
    id: yaml_registered_dag
    name: YAML Registered DAG
    concurrency_limit: 4
    dag_structure:
      nodes:
        n1:
          operator_type: PythonOperator
          script: "pass"
        n2:
          operator_type: PythonOperator
          script: "pass"
      edges:
        n1:
          - n2
    """
    response = await async_client.post(
        "/api/v1/dags/yaml",
        content=yaml_data,
        headers={"Content-Type": "text/plain"}
    )
    assert response.status_code == 201
    data = response.json()
    assert data["id"] == "yaml_registered_dag"
    assert data["topological_order"] == ["n1", "n2"]


@pytest.mark.asyncio
async def test_update_existing_dag(async_client: AsyncClient):
    payload = {
        "id": "mutable_dag",
        "name": "Original Name",
        "dag_structure": {
            "nodes": {
                "t1": {"operator_type": "PythonOperator", "script": "pass"}
            },
            "edges": {}
        }
    }
    res1 = await async_client.post("/api/v1/dags", json=payload)
    assert res1.status_code == 201
    assert res1.json()["name"] == "Original Name"

    # Update
    payload["name"] = "Updated Name"
    payload["description"] = "New Description"
    res2 = await async_client.post("/api/v1/dags", json=payload)
    assert res2.status_code == 201
    assert res2.json()["name"] == "Updated Name"
    assert res2.json()["description"] == "New Description"


@pytest.mark.asyncio
async def test_dag_not_found_errors(async_client: AsyncClient):
    get_res = await async_client.get("/api/v1/dags/non_existent")
    assert get_res.status_code == 404

    pause_res = await async_client.patch("/api/v1/dags/non_existent/pause?is_paused=true")
    assert pause_res.status_code == 404

    del_res = await async_client.delete("/api/v1/dags/non_existent")
    assert del_res.status_code == 404


@pytest.mark.asyncio
async def test_invalid_yaml_syntax_fails(async_client: AsyncClient):
    invalid_yaml = "id: [unclosed list"
    res = await async_client.post(
        "/api/v1/dags/yaml",
        content=invalid_yaml,
        headers={"Content-Type": "text/plain"}
    )
    assert res.status_code == 422


@pytest.mark.asyncio
async def test_root_endpoint(async_client: AsyncClient):
    res = await async_client.get("/")
    assert res.status_code == 200
    data = res.json()
    assert data["name"] == "TaskFlow"
    assert "version" in data
