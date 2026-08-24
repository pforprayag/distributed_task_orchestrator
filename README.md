# TaskFlow: Distributed Task Orchestrator & Workflow Scheduling Engine

TaskFlow is a distributed, fault-tolerant workflow orchestrator and task scheduling engine built with **Python 3.11+**, **FastAPI**, **PostgreSQL**, and **Redis Streams**.

---

## Features (Phase 1)
* **Topological Dependency Execution Engine:** Kahn's algorithm for $O(V + E)$ cycle detection, validation, topological sort, and execution tier grouping.
* **Declarative Schemas & Data Layer:** Async SQLAlchemy 2.0 ORM models (`dags`, `dag_runs`, `task_instances`, `task_execution_logs`) with UUID keys and state enums.
* **Alembic Database Migrations:** Async migration environment for automated database versioning.
* **FastAPI DAG REST Endpoints:** Endpoints to register, validate, query, list, pause, and delete workflows via JSON or YAML payloads.
* **Dual Execution Modes:** Ready for local development (`fastapi dev` / `uvicorn`) and multi-container Docker Compose.

---

## Quickstart

### 1. Local Development (Standard FastAPI)

#### Step 1: Create and activate virtual environment
```bash
python3 -m venv .venv
source .venv/bin/activate
pip install --upgrade pip
pip install -r requirements.txt
```

#### Step 2: Configure environment variables
```bash
cp .env.example .env
```

#### Step 3: Run database migrations (Ensure PostgreSQL is running)
```bash
alembic upgrade head
```

#### Step 4: Start FastAPI Development Server
```bash
uvicorn taskflow.main:app --reload --host 0.0.0.0 --port 8000
```
* Interactive API Documentation (Swagger): `http://localhost:8000/docs`
* ReDoc API Explorer: `http://localhost:8000/redoc`
* Health Check: `http://localhost:8000/healthz`

---

### 2. Docker Containerized Mode

To start the entire cluster (PostgreSQL, Redis, API Gateway, Scheduler, and Workers):

```bash
docker compose up --build -d
```

Check status and logs:
```bash
docker compose ps
docker compose logs -f api
```

---

## Running Tests

Run the complete unit and integration test suite:
```bash
pytest tests/ -v
```

---

## API Endpoints (Phase 1)

| Method | Route | Description |
| :--- | :--- | :--- |
| `POST` | `/api/v1/dags` | Register or update a DAG definition (JSON) with Kahn's cycle check |
| `POST` | `/api/v1/dags/yaml` | Register or update a DAG from raw YAML |
| `GET` | `/api/v1/dags` | List all registered DAGs (paginated, filterable by `is_paused`) |
| `GET` | `/api/v1/dags/{dag_id}` | Retrieve DAG details, structure, topological order, and tiers |
| `PATCH` | `/api/v1/dags/{dag_id}/pause` | Toggle DAG pause state |
| `DELETE` | `/api/v1/dags/{dag_id}` | Delete a DAG and cascade its runs |
| `GET` | `/healthz` | Health check endpoint |
