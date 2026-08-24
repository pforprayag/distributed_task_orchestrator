"""Structured JSON logging with correlation IDs (trace_id, dag_id, run_id, task_id)."""

import contextvars
import json
import logging
import sys
from datetime import datetime, timezone
from typing import Any, Dict, Optional

# Context variables for distributed tracing correlation
trace_id_ctx: contextvars.ContextVar[Optional[str]] = contextvars.ContextVar("trace_id", default=None)
dag_id_ctx: contextvars.ContextVar[Optional[str]] = contextvars.ContextVar("dag_id", default=None)
run_id_ctx: contextvars.ContextVar[Optional[str]] = contextvars.ContextVar("run_id", default=None)
task_id_ctx: contextvars.ContextVar[Optional[str]] = contextvars.ContextVar("task_id", default=None)


class JSONFormatter(logging.Formatter):
    """Formats log records as structured JSON strings."""

    def format(self, record: logging.LogRecord) -> str:
        log_data: Dict[str, Any] = {
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
            "module": record.module,
            "line": record.lineno
        }

        # Inject tracing correlation if present
        trace_id = trace_id_ctx.get()
        if trace_id:
            log_data["trace_id"] = trace_id

        dag_id = dag_id_ctx.get()
        if dag_id:
            log_data["dag_id"] = dag_id

        run_id = run_id_ctx.get()
        if run_id:
            log_data["run_id"] = run_id

        task_id = task_id_ctx.get()
        if task_id:
            log_data["task_id"] = task_id

        if record.exc_info:
            log_data["exception"] = self.formatException(record.exc_info)

        return json.dumps(log_data)


def setup_logging(log_level: str = "INFO"):
    """Configures root logger with structured JSON formatting."""
    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(JSONFormatter())

    root_logger = logging.getLogger()
    root_logger.setLevel(log_level.upper())
    # Replace existing handlers
    root_logger.handlers = [handler]
