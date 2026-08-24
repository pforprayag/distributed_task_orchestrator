"""Prometheus metrics exporter and collector instruments for TaskFlow."""

from typing import Optional
from prometheus_client import (
    CONTENT_TYPE_LATEST,
    Counter,
    Gauge,
    Histogram,
    generate_latest
)

# 1. Workflow Run Counter
DAG_RUNS_TOTAL = Counter(
    "taskflow_dag_runs_total",
    "Total number of DAG execution runs",
    ["dag_id", "status"]
)

# 2. Task Instance Execution Counter
TASKS_TOTAL = Counter(
    "taskflow_tasks_total",
    "Total number of task instance executions",
    ["dag_id", "operator", "status"]
)

# 3. Task Execution Latency Histogram
TASK_DURATION_SECONDS = Histogram(
    "taskflow_task_duration_seconds",
    "Task execution duration latency in seconds",
    ["dag_id", "operator"],
    buckets=(0.1, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0, 120.0, 300.0)
)

# 4. Active Workers Gauge
ACTIVE_WORKERS = Gauge(
    "taskflow_active_workers",
    "Number of healthy active worker nodes currently registered"
)

# 5. Redis Stream Backlog Size Gauge
STREAM_BACKLOG_SIZE = Gauge(
    "taskflow_stream_backlog_size",
    "Number of pending tasks waiting in Redis Stream"
)


def record_dag_run_metric(dag_id: str, status: str):
    """Increments the DAG run completion/status counter."""
    DAG_RUNS_TOTAL.labels(dag_id=dag_id, status=status).inc()


def record_task_metric(dag_id: str, operator: str, status: str, duration_seconds: Optional[float] = None):
    """Records task execution completion counter and latency histogram."""
    TASKS_TOTAL.labels(dag_id=dag_id, operator=operator, status=status).inc()
    if duration_seconds is not None:
        TASK_DURATION_SECONDS.labels(dag_id=dag_id, operator=operator).observe(duration_seconds)


def set_active_workers_count(count: int):
    """Updates the active workers gauge."""
    ACTIVE_WORKERS.set(count)


def set_stream_backlog_size(size: int):
    """Updates the Redis stream pending size gauge."""
    STREAM_BACKLOG_SIZE.set(size)


def generate_metrics_response() -> bytes:
    """Generates Prometheus format metric payload."""
    return generate_latest()
