# TaskFlow: Distributed Task Orchestrator & Workflow Scheduling Engine

[![CI/CD Pipeline](https://github.com/pforprayag/distributed_task_orchestrator/actions/workflows/ci-cd.yml/badge.svg)](https://github.com/pforprayag/distributed_task_orchestrator/actions/workflows/ci-cd.yml)
[![Python Version](https://img.shields.io/badge/python-3.11%20%7C%203.12%20%7C%203.13-blue.svg)](https://www.python.org/downloads/)
[![FastAPI](https://img.shields.io/badge/FastAPI-0.115+-009688.svg)](https://fastapi.tiangolo.com)
[![License](https://img.shields.io/badge/license-MIT-green.svg)](LICENSE)

**TaskFlow** is an enterprise-grade, fault-tolerant distributed workflow orchestration and task execution engine designed for high throughput, resilient state reconciliation, dynamic dependency resolution, and real-time observability.

---

## 🌟 Core Architecture & Key Features

* **Directed Acyclic Graph (DAG) Engine:** Fast validation using Kahn's algorithm ($O(V + E)$) for cycle detection, dangling reference checking, topological sorting, and parallel execution tier grouping.
* **Asynchronous Data Layer:** Fully asynchronous PostgreSQL persistence with SQLAlchemy 2.0 and Alembic schema migrations.
* **Distributed Redis Streams Broker:** Low-latency task dispatching with Consumer Groups, atomic acknowledgments (`XACK`), message deletion (`XDEL`), and Dead Letter Queue (`DLQ`) dead-lettering.
* **Redlock Distributed Scheduler Engine:** Single-leader election using Redis distributed locks with automated lease renewal, topological upstream dependency evaluation, and exponential backoff retry scheduling.
* **Fault-Tolerant Worker Pool & Auto-Recovery:** Heartbeat leases with TTL detection; automated orphan task sweeping and reclamation (`XCLAIM`) from crashed worker nodes.
* **Dynamic Operator Plugin System:** Extensible operators (`PythonOperator`, `BashOperator`, `HttpOperator`, `SqlOperator`, `EmailOperator`, `SlackWebhookOperator`) with hot-reloadable `PluginRegistry`.
* **Inter-Task Data Flow (XCom):** Seamless parameter passing and dynamic template rendering (`{{ upstream.<task_id>.<key> }}`) between upstream parents and downstream children.
* **Real-Time Observability & Telemetry:**
  * **WebSockets:** Live DAG execution graph state streaming and real-time stdout/stderr task log streaming.
  * **Prometheus Metrics (`/metrics`):** Counter, latency histogram, stream backlog size, and active worker gauges.
  * **Structured JSON Logging:** Contextual trace IDs, `dag_id`, `run_id`, and `task_id` log correlation.
* **Enterprise Operations & Developer Tooling:**
  * **Cron Scheduling:** Automated workflow runs based on 5-part cron syntax (e.g. `*/15 * * * *`).
  * **Token Bucket Rate Limiting:** Sliding-window Redis rate limiter middleware.
  * **Subtree Re-Runs & Backfill:** Clear failed task subtrees and trigger batch historical date backfill runs.
  * **Unified TaskFlow CLI:** Developer command-line interface (`taskflow`).

---

## 📋 System Prerequisites

Ensure you have the following installed on your machine:
* **Python:** `3.11+` (Compatible with Python 3.11, 3.12, 3.13)
* **PostgreSQL:** `14+`
* **Redis:** `7.0+`
* **Docker & Docker Compose:** *(Optional, for containerized execution)*

---

## 🚀 Setup & Installation (From Scratch)

### 1. Clone the Repository
```bash
git clone https://github.com/pforprayag/distributed_task_orchestrator.git
cd distributed_task_orchestrator
```

### 2. Set Up Virtual Environment & Install Dependencies

```bash
# Create virtual environment
python3 -m venv .venv

# Activate virtual environment
# On macOS / Linux:
source .venv/bin/activate
# On Windows (PowerShell):
# .venv\Scripts\Activate.ps1

# Upgrade pip and install all dependencies
pip install --upgrade pip
pip install -r requirements.txt
```

### 3. Configure Environment Variables (`.env`)

Create your `.env` configuration file from the template:
```bash
cp .env.example .env
```

Verify your database and Redis connection parameters in `.env`:
```ini
APP_NAME=TaskFlow
APP_ENV=development
DEBUG=True
API_V1_PREFIX=/api/v1
HOST=0.0.0.0
PORT=8000

# PostgreSQL Database
POSTGRES_USER=postgres
POSTGRES_PASSWORD=postgres
POSTGRES_SERVER=localhost
POSTGRES_PORT=5432
POSTGRES_DB=taskflow_db
DATABASE_URL=postgresql+asyncpg://postgres:postgres@localhost:5432/taskflow_db

# DB Connection Pool
DB_POOL_SIZE=20
DB_MAX_OVERFLOW=10
DB_POOL_TIMEOUT=30

# Redis Broker & Streams
REDIS_URL=redis://localhost:6379/0
REDIS_TASK_STREAM=taskflow:stream:tasks
REDIS_WORKER_GROUP=taskflow_worker_group
REDIS_DEAD_LETTER_STREAM=taskflow:stream:dlq

# Scheduler Settings
SCHEDULER_LOOP_INTERVAL_SECONDS=1.0
SCHEDULER_ORPHAN_SWEEPER_INTERVAL_SECONDS=15.0
SCHEDULER_HEARTBEAT_TIMEOUT_SECONDS=10.0
SCHEDULER_LEADER_LOCK_TTL_SECONDS=10.0

# Worker Settings
WORKER_CONCURRENCY=4
WORKER_HEARTBEAT_INTERVAL_SECONDS=3.0
WORKER_DEFAULT_TIMEOUT_SECONDS=300
WORKER_MAX_RETRIES=3
WORKER_RETRY_DELAY_SECONDS=30
```

### 4. Run Database Migrations

Apply database schema migrations to create all tables (`dags`, `dag_runs`, `task_instances`, `task_execution_logs`):
```bash
# Ensure your PostgreSQL service is running
alembic upgrade head
```

---

## 🏃 Running TaskFlow Locally

To run the complete distributed orchestrator system on your machine, open separate terminal tabs:

### Terminal 1: Start FastAPI API Gateway
```bash
source .venv/bin/activate
fastapi dev taskflow/main.py
```
* **Swagger API UI:** `http://localhost:8000/docs`
* **ReDoc Explorer:** `http://localhost:8000/redoc`
* **Prometheus Metrics:** `http://localhost:8000/metrics`
* **Health Liveness Probe:** `http://localhost:8000/healthz`

### Terminal 2: Start Distributed Scheduler Engine
```bash
source .venv/bin/activate
python -m taskflow.cli scheduler
```

### Terminal 3: Start Worker Node(s)
```bash
source .venv/bin/activate
# Launch worker with 4 concurrent task execution slots
python -m taskflow.cli worker --concurrency 4
```

*(You can launch multiple worker instances simultaneously in separate terminals; tasks will be distributed across the pool automatically via Redis consumer groups).*

---

## 🐳 Running with Docker Compose

To start the entire cluster in isolated containers (PostgreSQL, Redis, 1 API container, 1 Scheduler container, and 2 Worker containers):

```bash
docker compose up --build -d
```

### Manage Docker Containers:
```bash
# Check container status
docker compose ps

# Tail logs of specific services
docker compose logs -f api
docker compose logs -f scheduler
docker compose logs -f worker-1

# Stop and remove containers
docker compose down
```

---

## 💻 TaskFlow CLI Command Reference

TaskFlow includes a command-line interface for workflow and cluster operations:

```bash
# Activate virtual environment
source .venv/bin/activate

# 1. Check TaskFlow Version
python -m taskflow.cli version

# 2. List all registered DAGs in database
python -m taskflow.cli dags list

# 3. Register a DAG from a YAML file
python -m taskflow.cli dags register --file examples/sample_pipeline.yaml

# 4. Seed the database with sample workflow pipelines
python -m taskflow.cli seed

# 5. Trigger a workflow execution run
python -m taskflow.cli trigger sample_etl_pipeline

# 6. Trigger a workflow run with custom JSON runtime parameters
python -m taskflow.cli trigger sample_etl_pipeline --params '{"batch_size": 5000, "env": "prod"}'

# 7. Start the Scheduler Engine
python -m taskflow.cli scheduler --interval 1.0

# 8. Start a Worker Node
python -m taskflow.cli worker --worker-id worker-node-1 --concurrency 8
```

---

## 📡 Complete REST, WebSocket & Prometheus API Reference

| Protocol | Method | Route | Description |
| :--- | :--- | :--- | :--- |
| **HTTP** | `POST` | `/api/v1/dags` | Register or update DAG definition (JSON) |
| **HTTP** | `POST` | `/api/v1/dags/yaml` | Register or update DAG definition from raw YAML |
| **HTTP** | `GET` | `/api/v1/dags` | List registered DAGs (paginated, filter by `is_paused`) |
| **HTTP** | `GET` | `/api/v1/dags/{dag_id}` | Retrieve DAG details, structure, topological order, and tiers |
| **HTTP** | `PATCH` | `/api/v1/dags/{dag_id}/pause` | Toggle DAG pause status (`true`/`false`) |
| **HTTP** | `DELETE` | `/api/v1/dags/{dag_id}` | Delete a DAG definition and cascade its execution runs |
| **HTTP** | `POST` | `/api/v1/dags/{dag_id}/trigger` | Trigger a new execution run with runtime parameters |
| **HTTP** | `POST` | `/api/v1/dags/{dag_id}/backfill` | Trigger historical date range backfill execution runs |
| **HTTP** | `GET` | `/api/v1/dag-runs/{run_id}` | Retrieve workflow run status, timestamps, and error messages |
| **HTTP** | `POST` | `/api/v1/dag-runs/{run_id}/cancel` | Abort a running workflow and cancel pending tasks |
| **HTTP** | `POST` | `/api/v1/dag-runs/{run_id}/tasks/{task_id}/clear` | Reset failed task & its downstream subtree back to `BLOCKED` to re-run |
| **HTTP** | `GET` | `/api/v1/dag-runs/{run_id}/tasks` | List all task instances and statuses for a run |
| **HTTP** | `GET` | `/api/v1/task-instances/{id}` | Retrieve task instance metadata |
| **HTTP** | `GET` | `/api/v1/task-instances/{id}/logs` | Fetch paginated historical execution logs with attempt filter |
| **HTTP** | `GET` | `/api/v1/dlq` | List dead-lettered messages in Dead Letter Queue stream |
| **HTTP** | `POST` | `/api/v1/dlq/{message_id}/replay` | Replay dead-lettered message back into active task stream |
| **HTTP** | `DELETE` | `/api/v1/dlq/{message_id}` | Purge message from Dead Letter Queue |
| **HTTP** | `GET` | `/api/v1/workers` | List all active worker nodes & heartbeat leases |
| **HTTP** | `GET` | `/api/v1/system/diagnostics` | Complete cluster health diagnostics & latency probes |
| **HTTP** | `GET` | `/api/v1/plugins` | List registered operator plugins and schema definitions |
| **HTTP** | `POST` | `/api/v1/plugins/reload` | Hot-reload operator plugins from disk |
| **WS** | `WS` | `/ws/v1/dag-runs/{run_id}/live-status` | WebSocket live workflow graph state transitions stream |
| **WS** | `WS` | `/ws/v1/task-instances/{id}/live-logs` | WebSocket real-time stdout/stderr log output stream |
| **HTTP** | `GET` | `/metrics` | Prometheus metrics scrape endpoint |
| **HTTP** | `GET` | `/healthz` | Health and liveness probe |

---

## 🧪 Running Automated Tests

TaskFlow includes a test suite covering graph parsing, Redis Streams, Redlock leader election, state reconciliation, crash recovery, WebSockets, rate limiting, and custom operator plugins.

```bash
# Activate virtual environment
source .venv/bin/activate

# Run all tests
pytest tests/ -v

# Run tests with detailed code coverage report
pytest --cov=taskflow --cov-report=term-missing tests/ -v
```

---

## 📂 Project Directory Structure

```
distributed_task_orchestrator/
├── .github/workflows/
│   └── ci-cd.yml             # GitHub Actions CI/CD Pipeline
├── docker/
│   ├── Dockerfile.api        # API Gateway Docker image
│   ├── Dockerfile.scheduler  # Scheduler Engine Docker image
│   └── Dockerfile.worker     # Worker Node Docker image
├── docker-compose.yml        # Multi-container cluster orchestration
├── examples/
│   └── sample_pipeline.yaml  # Example ETL pipeline definition
├── taskflow/
│   ├── config.py             # Pydantic Settings configuration
│   ├── main.py               # FastAPI application entrypoint & Prometheus route
│   ├── cli.py                # Unified TaskFlow command-line interface
│   ├── api/                  # REST & WebSocket Endpoints
│   │   ├── dependencies.py   # DB & Redis dependency injection
│   │   └── v1/
│   │       ├── dags.py           # DAG CRUD APIs
│   │       ├── dag_runs.py       # DAG Run, Backfill, and Clear APIs
│   │       ├── task_instances.py # Task instance log APIs
│   │       ├── dlq.py            # Dead Letter Queue APIs
│   │       ├── workers.py        # Worker fleet telemetry
│   │       ├── diagnostics.py    # Cluster health probes
│   │       ├── plugins.py        # Plugin management APIs
│   │       ├── websockets.py     # Live state & log streaming WebSockets
│   │       └── router.py         # Central v1 router
│   ├── broker/               # Redis Streams Broker Subsystem
│   │   ├── redis_client.py   # Connection pool
│   │   ├── stream_producer.py# Task publishing & DLQ
│   │   ├── stream_consumer.py# Consumer group reader & XCLAIM
│   │   └── redis_pubsub.py   # Real-time Pub/Sub broadcaster
│   ├── core/                 # Core Graph & State Engine
│   │   ├── dag_parser.py     # Kahn's algorithm & YAML parser
│   │   ├── state_machine.py  # State definitions & transition matrix
│   │   ├── rate_limiter.py   # Redis sliding-window token bucket limiter
│   │   ├── xcom.py           # Inter-task XCom data passing & templates
│   │   ├── hooks.py          # Lifecycle callback hooks
│   │   └── schemas.py        # Pydantic schemas
│   ├── database/             # PostgreSQL Async Persistence
│   │   ├── connection.py     # Async engine & sessionmaker
│   │   ├── models.py         # SQLAlchemy 2.0 ORM models
│   │   └── migrations/       # Alembic migration scripts
│   ├── observability/        # Telemetry & Instrumentation
│   │   ├── logging.py        # Structured JSON logger with trace correlation
│   │   └── metrics.py        # Prometheus metric collectors
│   ├── plugins/              # Dynamic Plugin Architecture
│   │   ├── registry.py       # PluginRegistry singleton
│   │   ├── sql_operator.py   # SqlOperator
│   │   ├── email_operator.py # EmailOperator
│   │   └── slack_operator.py # SlackWebhookOperator
│   ├── scheduler/            # Distributed Scheduler Subsystem
│   │   ├── engine.py         # Main 1.0s scheduler loop
│   │   ├── leader_election.py# Redlock leader election
│   │   ├── dependency_resolver.py # Dependency graph resolver
│   │   ├── heartbeat_monitor.py   # Dead worker orphan sweeper
│   │   └── cron_scheduler.py # Pure-Python cron scheduler
│   └── worker/               # Distributed Execution Worker Subsystem
│       ├── runner.py         # Consumer loop with concurrency semaphore
│       ├── executor.py       # Operator executor & duration tracking
│       ├── heartbeat.py      # Heartbeat lease emitter
│       └── operators/        # PythonOperator, BashOperator, HttpOperator
├── tests/                    # Complete Test Suite
│   ├── conftest.py           # Shared async fixtures
│   ├── unit/                 # Unit tests (Kahn's algo, Redlock, rate limiter, XCom, etc.)
│   └── integration/          # Integration tests (scheduler, crash recovery, WebSockets, DLQ)
├── pyproject.toml            # Project packaging & dependencies
├── requirements.txt          # Python pip dependencies
└── README.md                 # Complete documentation
```

---

## 📄 License

This project is licensed under the [MIT License](LICENSE).
