"""Unit tests for Observability (Structured JSON Logging & Prometheus Metrics)."""

import json
import logging
import pytest
from taskflow.observability.logging import (
    JSONFormatter,
    dag_id_ctx,
    run_id_ctx,
    setup_logging,
    task_id_ctx,
    trace_id_ctx
)
from taskflow.observability.metrics import (
    generate_metrics_response,
    record_dag_run_metric,
    record_task_metric,
    set_active_workers_count,
    set_stream_backlog_size
)


def test_json_formatter_standard_record():
    formatter = JSONFormatter()
    record = logging.LogRecord(
        name="test_logger",
        level=logging.INFO,
        pathname="test.py",
        lineno=42,
        msg="Sample log message",
        args=(),
        exc_info=None
    )
    formatted = formatter.format(record)
    data = json.loads(formatted)

    assert data["level"] == "INFO"
    assert data["message"] == "Sample log message"
    assert data["logger"] == "test_logger"
    assert "timestamp" in data


def test_json_formatter_with_context_vars():
    formatter = JSONFormatter()
    
    t_token = trace_id_ctx.set("trace-1234")
    d_token = dag_id_ctx.set("dag-alpha")
    r_token = run_id_ctx.set("run-5678")
    k_token = task_id_ctx.set("task-compute")

    try:
        record = logging.LogRecord(
            name="test_logger",
            level=logging.ERROR,
            pathname="test.py",
            lineno=100,
            msg="Error with trace correlation",
            args=(),
            exc_info=None
        )
        data = json.loads(formatter.format(record))

        assert data["trace_id"] == "trace-1234"
        assert data["dag_id"] == "dag-alpha"
        assert data["run_id"] == "run-5678"
        assert data["task_id"] == "task-compute"
    finally:
        trace_id_ctx.reset(t_token)
        dag_id_ctx.reset(d_token)
        run_id_ctx.reset(r_token)
        task_id_ctx.reset(k_token)


def test_prometheus_metrics_generation():
    record_dag_run_metric(dag_id="test_dag", status="COMPLETED")
    record_task_metric(dag_id="test_dag", operator="PythonOperator", status="SUCCESS", duration_seconds=1.25)
    set_active_workers_count(4)
    set_stream_backlog_size(10)

    output = generate_metrics_response().decode("utf-8")
    assert "taskflow_dag_runs_total" in output
    assert "taskflow_tasks_total" in output
    assert "taskflow_task_duration_seconds" in output
    assert "taskflow_active_workers" in output
    assert "taskflow_stream_backlog_size" in output


def test_setup_logging():
    setup_logging(log_level="DEBUG")
    logger = logging.getLogger()
    assert logger.level == logging.DEBUG
    assert len(logger.handlers) > 0
