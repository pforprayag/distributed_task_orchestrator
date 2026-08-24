# Distributed Task Orchestrator & Workflow Scheduling Engine (TaskFlow)
## Project Specification, Technical Requirements & Implementation Guide

---

## 1. Project Executive Summary

### 1.1 Overview
**TaskFlow** is a distributed, fault-tolerant task orchestration and workflow scheduling backend engine built with **Python 3.11+**, **FastAPI**, **PostgreSQL**, and **Redis Streams**. It allows developers to define complex multi-step workflows as Directed Acyclic Graphs (DAGs), submit them via REST API or YAML, and execute them across a distributed cluster of worker nodes with guaranteed ordering, concurrency throttling, automatic failure recovery, and real-time observability.

### 1.2 Key Engineering Value Propositions
* **Topological Dependency Execution:** Automatically resolves task dependency trees (Kahn's Algorithm) and executes independent branches concurrently.
* **Resilient Distributed State Machine:** Tracks task execution lifecycle (`PENDING` -> `QUEUED` -> `RUNNING` -> `SUCCESS` / `FAILED` / `RETRYING`).
* **Ordered & Guaranteed Message Delivery:** Utilizes **Redis Streams** with Consumer Groups, ACKs, and Dead Letter Queues (DLQ) to ensure zero message loss.
* **Worker Fault Tolerance & Heartbeats:** Ephemeral worker registration with Redis leases; scheduler detects node crashes and transparently reclaims and re-enqueues orphaned tasks.
* **Production-Grade Observability:** Structured JSON logging with trace IDs, Prometheus metrics exporter, and real-time execution log streaming over WebSockets.

---

## 2. System Architecture & High-Level Design

```
+-----------------------------------------------------------------------------------+
|                                  CLIENT / API                                     |
|  - REST Clients (Submit DAG, Trigger Run, Query Status)                           |
|  - Web UI / WebSocket Subscribers (Real-Time Run Updates & Task Logs)             |
+------------------------------------------+----------------------------------------+
                                           | HTTP / WS
                                           v
+-----------------------------------------------------------------------------------+
|                        FASTAPI INGESTION & API GATEWAY                            |
|  - Pydantic Schema Validation (YAML/JSON DAG parser)                              |
|  - Kahn's Algorithm / Cycle Detection & Topological Sorter                       |
|  - Rate Limiting Middleware (Redis Token Bucket)                                  |
|  - Auth & API Key Verification                                                    |
+---------------------+---------------------------------------+---------------------+
                      | Read / Write State                    | Publish Tasks
                      v                                       v
+--------------------------------------+    +---------------------------------------+
|        POSTGRESQL (AsyncPG)          |    |             REDIS BROKER              |
|  - `dags` (DAG definitions)          |    |  - Redis Streams: `task_stream`       |
|  - `dag_runs` (Execution instances)  |    |  - Consumer Groups: `worker_group`    |
|  - `task_instances` (Node states)    |    |  - Worker Heartbeat Registry (TTL)    |
|  - `task_logs` (Execution output)    |    |  - Distributed Locks (Redlock)        |
+---------------------+----------------+    +-------------------+-------------------+
                      ^                                         ^
                      | Poll Ready Tasks                        | Consume / ACK / Heartbeat
+---------------------+----------------+    +-------------------+-------------------+
|       DISTRIBUTED SCHEDULER          |    |          DISTRIBUTED WORKERS          |
|  - Leader Election (Redis Redlock)   |    |  - Worker Node 1 (asyncio / Process)  |
|  - State Reconciliation Loop         |    |  - Worker Node 2 (asyncio / Process)  |
|  - Dependency Resolver Engine        |    |  - Worker Node N (Auto-scalable)      |
|  - Orphaned Task Recovery Monitor    |    |  - Sandboxed Runner (Subprocess/Docker)|
+--------------------------------------+    +---------------------------------------+
```

---

## 3. Data Models & PostgreSQL Database Schema

### 3.1 PostgreSQL DDL Schema

```sql
-- Enable UUID generation
CREATE EXTENSION IF NOT EXISTS "uuid-ossp";

-- Enum Types
CREATE TYPE dag_run_status AS ENUM ('PENDING', 'RUNNING', 'COMPLETED', 'FAILED', 'CANCELLED');
CREATE TYPE task_status AS ENUM ('PENDING', 'BLOCKED', 'QUEUED', 'RUNNING', 'SUCCESS', 'FAILED', 'RETRYING', 'UPSTREAM_FAILED');

-- 1. DAG Metadata Table
CREATE TABLE dags (
    id VARCHAR(100) PRIMARY KEY,
    name VARCHAR(255) NOT NULL,
    description TEXT,
    schedule_interval VARCHAR(50), -- Cron syntax or NULL for manual trigger
    is_paused BOOLEAN DEFAULT FALSE,
    concurrency_limit INT DEFAULT 16,
    dag_structure JSONB NOT NULL,   -- Complete JSON schema representing nodes and edges
    created_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP
);

-- 2. DAG Execution Runs
CREATE TABLE dag_runs (
    id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    dag_id VARCHAR(100) NOT NULL REFERENCES dags(id) ON DELETE CASCADE,
    run_type VARCHAR(50) DEFAULT 'MANUAL', -- 'MANUAL', 'SCHEDULED', 'BACKFILL'
    status dag_run_status DEFAULT 'PENDING',
    execution_date TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    started_at TIMESTAMPTZ,
    finished_at TIMESTAMPTZ,
    parameters JSONB DEFAULT '{}'::jsonb,
    error_message TEXT,
    created_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP
);
CREATE INDEX idx_dag_runs_dag_id_status ON dag_runs(dag_id, status);

-- 3. Task Instances
CREATE TABLE task_instances (
    id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    dag_run_id UUID NOT NULL REFERENCES dag_runs(id) ON DELETE CASCADE,
    dag_id VARCHAR(100) NOT NULL,
    task_id VARCHAR(100) NOT NULL,
    operator_type VARCHAR(50) NOT NULL, -- 'PythonOperator', 'BashOperator', 'HttpOperator'
    status task_status DEFAULT 'BLOCKED',
    try_number INT DEFAULT 0,
    max_retries INT DEFAULT 3,
    retry_delay_seconds INT DEFAULT 30,
    timeout_seconds INT DEFAULT 300,
    worker_id VARCHAR(100),
    started_at TIMESTAMPTZ,
    finished_at TIMESTAMPTZ,
    execution_duration_ms INT,
    input_payload JSONB DEFAULT '{}'::jsonb,
    output_payload JSONB DEFAULT '{}'::jsonb,
    error_message TEXT,
    created_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP,
    CONSTRAINT uq_dag_run_task UNIQUE (dag_run_id, task_id)
);
CREATE INDEX idx_task_instances_status ON task_instances(status);
CREATE INDEX idx_task_instances_run_status ON task_instances(dag_run_id, status);

-- 4. Task Execution Logs
CREATE TABLE task_execution_logs (
    id BIGSERIAL PRIMARY KEY,
    task_instance_id UUID NOT NULL REFERENCES task_instances(id) ON DELETE CASCADE,
    attempt INT NOT NULL,
    log_level VARCHAR(20) DEFAULT 'INFO',
    message TEXT NOT NULL,
    recorded_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP
);
CREATE INDEX idx_logs_task_instance ON task_execution_logs(task_instance_id);
```

---

## 4. Core Algorithms & Engine Logic

### 4.1 DAG Validation & Cycle Detection (Kahn's Algorithm)

Before saving or running a DAG, the engine must validate that the dependency graph is a valid Directed Acyclic Graph (DAG) with no cyclic deadlocks.

```python
from typing import Dict, List, Set
from collections import defaultdict, deque

class DAGValidationError(Exception):
    pass

def validate_and_topological_sort(nodes: List[str], edges: Dict[str, List[str]]) -> List[str]:
    """
    Validates DAG acyclicity and computes topological ordering using Kahn's Algorithm.
    :param nodes: List of task IDs (e.g., ['extract', 'transform_a', 'transform_b', 'load'])
    :param edges: Dict mapping upstream task -> list of downstream tasks
    :return: Topologically sorted list of task IDs
    :raises DAGValidationError: If a cycle or dangling reference is detected
    """
    in_degree: Dict[str, int] = {node: 0 for node in nodes}
    adjacency_list: Dict[str, List[str]] = defaultdict(list)

    # Validate edge references and calculate in-degrees
    for parent, children in edges.items():
        if parent not in in_degree:
            raise DAGValidationError(f"Edge references unknown upstream task: {parent}")
        for child in children:
            if child not in in_degree:
                raise DAGValidationError(f"Edge references unknown downstream task: {child}")
            adjacency_list[parent].append(child)
            in_degree[child] += 1

    queue = deque([node for node, degree in in_degree.items() if degree == 0])
    topological_order: List[str] = []

    while queue:
        curr = queue.popleft()
        topological_order.append(curr)

        for neighbor in adjacency_list[curr]:
            in_degree[neighbor] -= 1
            if in_degree[neighbor] == 0:
                queue.append(neighbor)

    if len(topological_order) != len(nodes):
        unresolved = [node for node, degree in in_degree.items() if degree > 0]
        raise DAGValidationError(f"Cycle detected in DAG definition. Problematic nodes: {unresolved}")

    return topological_order
```

### 4.2 Scheduler Dependency Resolution Loop
The Scheduler executes an event loop every 1.0 second:
1. **Fetch Active Runs:** Query `dag_runs` with `status IN ('PENDING', 'RUNNING')`.
2. **Evaluate Blocked Tasks:** For each `BLOCKED` task instance in a run:
   - Check status of all parent dependencies in `dag_structure`.
   - If **all** parents == `SUCCESS` -> transition task to `PENDING` -> publish to Redis Stream -> transition to `QUEUED`.
   - If **any** parent == `FAILED` or `UPSTREAM_FAILED` -> transition task to `UPSTREAM_FAILED`.
3. **Evaluate DAG Run Completion:**
   - If all leaf tasks are `SUCCESS` -> set `dag_runs.status = 'COMPLETED'`.
   - If any critical path failed and no retries left -> set `dag_runs.status = 'FAILED'`.

### 4.3 Redis Streams Worker Queue & Heartbeat Model

#### Redis Stream Dispatching
* **Stream Name:** `taskflow:stream:tasks`
* **Consumer Group:** `taskflow_worker_group`
* **Worker Fetch Command:** `XREADGROUP GROUP taskflow_worker_group <worker_id> BLOCK 2000 COUNT 1 STREAMS taskflow:stream:tasks >`
* **Worker Completion:** On successful finish:
  1. Update PostgreSQL `task_instances` status to `SUCCESS` and save output payload.
  2. Acknowledge message: `XACK taskflow:stream:tasks taskflow_worker_group <message_id>`.
  3. Delete from stream: `XDEL taskflow:stream:tasks <message_id>`.

#### Worker Heartbeats & Crash Recovery
* Workers register in Redis: `SET taskflow:worker:<worker_id>:heartbeat "alive" EX 10` every 4 seconds.
* The Scheduler runs an orphaned task sweeper:
  * Uses `XPENDING taskflow:stream:tasks taskflow_worker_group` to find messages pending > 30 seconds.
  * Checks if assigned `worker_id` heartbeat key has expired in Redis.
  * If expired, calls `XCLAIM` to reclaim the message, increments `try_number`, or sets state to `RETRYING` / `FAILED`.

---

## 5. API Specification (FastAPI Endpoints)

| Method | Route | Description |
| :--- | :--- | :--- |
| `POST` | `/api/v1/dags` | Register or update a DAG definition (JSON or YAML upload). |
| `GET` | `/api/v1/dags` | List all registered DAGs with their current status and schedules. |
| `GET` | `/api/v1/dags/{dag_id}` | Retrieve DAG details, structure, and execution history. |
| `POST` | `/api/v1/dags/{dag_id}/trigger` | Trigger a new execution run with optional JSON payload parameters. |
| `GET` | `/api/v1/dag-runs/{run_id}` | Get status, start/finish times, and task progress of a DAG run. |
| `POST` | `/api/v1/dag-runs/{run_id}/cancel` | Abort a running workflow and signal workers to cancel active tasks. |
| `GET` | `/api/v1/task-instances/{task_instance_id}/logs` | Fetch paginated historical execution logs for a task run. |
| `WS` | `/ws/v1/dag-runs/{run_id}/live-status` | WebSocket endpoint broadcasting real-time task state transitions. |
| `WS` | `/ws/v1/task-instances/{task_instance_id}/live-logs` | WebSocket endpoint streaming standard output & error logs live. |
| `GET` | `/metrics` | Prometheus metrics endpoint for scraper ingestion. |
| `GET` | `/healthz` | Kubernetes/Docker health & liveness probe. |

---

## 6. Project Structure & Directory Layout

```
taskflow-engine/
├── .github/
│   └── workflows/
│       └── ci-cd.yml
├── docker/
│   ├── Dockerfile.api
│   ├── Dockerfile.scheduler
│   ├── Dockerfile.worker
│   └── docker-compose.yml
├── docs/
│   ├── architecture.png
│   └── api_spec.md
├── taskflow/
│   ├── __init__.py
│   ├── config.py                     # Pydantic Settings (ENV variables)
│   ├── api/
│   │   ├── __init__.py
│   │   ├── dependencies.py           # DB session & Redis connection providers
│   │   ├── v1/
│   │   │   ├── router.py
│   │   │   ├── dags.py
│   │   │   ├── dag_runs.py
│   │   │   ├── task_instances.py
│   │   │   └── websockets.py
│   ├── core/
│   │   ├── __init__.py
│   │   ├── dag_parser.py             # Kahn's Algorithm & JSON/YAML parser
│   │   ├── state_machine.py          # State transitions & validation rules
│   │   ├── rate_limiter.py           # Redis token bucket rate limiting
│   │   └── exceptions.py
│   ├── database/
│   │   ├── __init__.py
│   │   ├── connection.py             # Async SQLAlchemy Engine & SessionMaker
│   │   ├── models.py                 # SQLAlchemy ORM models
│   │   └── migrations/               # Alembic migrations directory
│   ├── broker/
│   │   ├── __init__.py
│   │   ├── redis_client.py           # Redis connection pool
│   │   ├── stream_producer.py        # Stream publishing helper
│   │   └── stream_consumer.py        # Stream consumer group reader
│   ├── scheduler/
│   │   ├── __init__.py
│   │   ├── engine.py                 # Main scheduler event loop
│   │   ├── dependency_resolver.py   # Evaluates upstream dependencies
│   │   ├── heartbeat_monitor.py      # Dead worker & orphan task detector
│   │   └── leader_election.py        # Redlock distributed leader election
│   ├── worker/
│   │   ├── __init__.py
│   │   ├── runner.py                 # Worker loop polling Redis Streams
│   │   ├── executor.py               # Subprocess / Asyncio task execution
│   │   ├── heartbeat.py              # Background worker heartbeat emitter
│   │   └── operators/
│   │       ├── base.py
│   │       ├── python_operator.py
│   │       ├── bash_operator.py
│   │       └── http_operator.py
│   └── observability/
│       ├── __init__.py
│       ├── logging.py                # Structured JSON logging formatter
│       └── metrics.py                # Prometheus metric counters & gauges
├── tests/
│   ├── unit/
│   │   ├── test_dag_parser.py
│   │   ├── test_state_machine.py
│   │   └── test_rate_limiter.py
│   └── integration/
│       ├── test_api_endpoints.py
│       ├── test_scheduler_loop.py
│       └── test_worker_execution.py
├── .env.example
├── README.md
├── pyproject.toml
└── requirements.txt
```

---

## 7. Step-by-Step Implementation Roadmap

### Phase 1: Core Engine & Data Layer (Days 1–3)
- [x] Configure async SQLAlchemy with PostgreSQL and Alembic migrations.
- [x] Build Pydantic v2 schemas for DAG and Task configurations.
- [x] Implement Kahn's Algorithm for cycle validation and topological ordering with 100% unit test coverage.
- [x] Write the CRUD endpoints in FastAPI for creating, validating, and reading DAG definitions.

### Phase 2: Broker & Worker Execution System (Days 4–7)
- [x] Set up Redis Streams client with consumer group creation logic.
- [x] Implement `PythonOperator`, `BashOperator`, and `HttpOperator` execution classes.
- [x] Build the Worker process: continuously consume tasks via `XREADGROUP`, run in sandboxed subprocess/thread, capture stdout/stderr, and acknowledge with `XACK`.
- [x] Add worker heartbeat background thread emitting TTL-based Redis keys.

### Phase 3: Scheduler & State Machine (Days 8–11)
- [x] Implement the Scheduler background loop querying PostgreSQL for ready DAG runs.
- [x] Implement dependency resolution: transition `BLOCKED` tasks to `PENDING` -> publish to Redis -> transition to `QUEUED`.
- [x] Implement exponential backoff retry mechanism on task failures.
- [x] Implement orphan task recovery: sweep Redis `XPENDING` and claim tasks from dead workers.

### Phase 4: Observability, Real-Time Streaming & Packaging (Days 12–14)
- [x] Add WebSocket endpoints for live execution graphs and task log streaming.
- [x] Add Prometheus counters (`taskflow_tasks_total`, `taskflow_task_duration_seconds`).
- [x] Create multi-stage `Dockerfile` and `docker-compose.yml` spinning up PostgreSQL, Redis, 1 API container, 1 Scheduler container, and 3 Worker containers.
- [x] Write thorough integration tests simulating worker crashes and network retries.

---

## 8. Resume Bullet Points & Interview Speaking Guide

### Resume Bullets
* **Distributed Workflow Scheduling Engine (FastAPI, Redis Streams, PostgreSQL, Docker)**
  * Engineered a distributed task orchestration engine executing multi-step DAG workflows with dynamic topological sorting (Kahn's Algorithm) and concurrency throttling.
  * Implemented guaranteed task delivery using Redis Streams consumer groups, dead-letter queues, and automated orphan task reclamation on worker node failures.
  * Built an asynchronous state machine in FastAPI and PostgreSQL with row-level locking, handling distributed worker heartbeats, task retries with exponential backoff, and live WebSocket log streaming.
  * Containerized the platform into microservices (API, Scheduler, Worker pool) with Prometheus metrics tracking task latency and execution throughput (TPS).

### Key Interview Questions to Prepare For
1. **"How do you handle cyclic dependencies in workflow submission?"**
   * *Answer:* We parse the edge list into an in-degree map and adjacency list, then apply Kahn's Algorithm (Topological Sort). If the number of processed nodes is less than the total declared nodes, a cycle exists, and the API rejects the request with HTTP 422 before persisting.
2. **"What happens if a worker node crashes while executing a task?"**
   * *Answer:* Workers maintain a 10-second TTL heartbeat in Redis. The scheduler periodically inspects Redis `XPENDING` messages. If a task has been pending beyond its timeout and its assigned worker's heartbeat key has expired, the scheduler claims the message (`XCLAIM`), increments `try_number`, updates database state to `RETRYING`, and re-routes it to an active worker.
3. **"Why use Redis Streams over standard Celery/RabbitMQ for this project?"**
   * *Answer:* Redis Streams natively provides stream persistence, consumer groups, explicit acknowledgment tracking (`XACK`), pending entries lists (`XPENDING`), and message ownership claiming (`XCLAIM`) in a single lightweight infrastructure dependency, allowing custom control over our state machine.

