"""State machine definitions, enums, and transition validation rules."""

from enum import Enum
from typing import Dict, Set
from taskflow.core.exceptions import InvalidStateTransitionError


class DAGRunStatus(str, Enum):
    PENDING = "PENDING"
    RUNNING = "RUNNING"
    COMPLETED = "COMPLETED"
    FAILED = "FAILED"
    CANCELLED = "CANCELLED"


class TaskStatus(str, Enum):
    BLOCKED = "BLOCKED"
    PENDING = "PENDING"
    QUEUED = "QUEUED"
    RUNNING = "RUNNING"
    SUCCESS = "SUCCESS"
    FAILED = "FAILED"
    RETRYING = "RETRYING"
    UPSTREAM_FAILED = "UPSTREAM_FAILED"
    CANCELLED = "CANCELLED"


class RunType(str, Enum):
    MANUAL = "MANUAL"
    SCHEDULED = "SCHEDULED"
    BACKFILL = "BACKFILL"


class OperatorType(str, Enum):
    PYTHON = "PythonOperator"
    BASH = "BashOperator"
    HTTP = "HttpOperator"


# Valid State Transitions for Task Instances
VALID_TASK_TRANSITIONS: Dict[TaskStatus, Set[TaskStatus]] = {
    TaskStatus.BLOCKED: {
        TaskStatus.PENDING,
        TaskStatus.UPSTREAM_FAILED,
        TaskStatus.CANCELLED,
    },
    TaskStatus.PENDING: {
        TaskStatus.QUEUED,
        TaskStatus.CANCELLED,
    },
    TaskStatus.QUEUED: {
        TaskStatus.RUNNING,
        TaskStatus.CANCELLED,
    },
    TaskStatus.RUNNING: {
        TaskStatus.SUCCESS,
        TaskStatus.FAILED,
        TaskStatus.RETRYING,
        TaskStatus.CANCELLED,
    },
    TaskStatus.RETRYING: {
        TaskStatus.QUEUED,
        TaskStatus.RUNNING,
        TaskStatus.FAILED,
        TaskStatus.CANCELLED,
    },
    TaskStatus.SUCCESS: set(),  # Terminal state
    TaskStatus.FAILED: set(),   # Terminal state
    TaskStatus.UPSTREAM_FAILED: set(),  # Terminal state
    TaskStatus.CANCELLED: set(), # Terminal state
}

# Valid State Transitions for DAG Runs
VALID_DAG_RUN_TRANSITIONS: Dict[DAGRunStatus, Set[DAGRunStatus]] = {
    DAGRunStatus.PENDING: {
        DAGRunStatus.RUNNING,
        DAGRunStatus.CANCELLED,
    },
    DAGRunStatus.RUNNING: {
        DAGRunStatus.COMPLETED,
        DAGRunStatus.FAILED,
        DAGRunStatus.CANCELLED,
    },
    DAGRunStatus.COMPLETED: set(),  # Terminal
    DAGRunStatus.FAILED: set(),     # Terminal
    DAGRunStatus.CANCELLED: set(),  # Terminal
}


def validate_task_transition(current_status: TaskStatus, new_status: TaskStatus) -> bool:
    """
    Validates if transitioning from current_status to new_status is permitted.
    Raises InvalidStateTransitionError if illegal.
    """
    if current_status == new_status:
        return True
    
    allowed = VALID_TASK_TRANSITIONS.get(current_status, set())
    if new_status not in allowed:
        raise InvalidStateTransitionError(
            f"Illegal task transition from {current_status.value} to {new_status.value}. "
            f"Allowed transitions: {[s.value for s in allowed]}"
        )
    return True


def validate_dag_run_transition(current_status: DAGRunStatus, new_status: DAGRunStatus) -> bool:
    """
    Validates if transitioning a DAG run from current_status to new_status is permitted.
    Raises InvalidStateTransitionError if illegal.
    """
    if current_status == new_status:
        return True
        
    allowed = VALID_DAG_RUN_TRANSITIONS.get(current_status, set())
    if new_status not in allowed:
        raise InvalidStateTransitionError(
            f"Illegal DAG run transition from {current_status.value} to {new_status.value}. "
            f"Allowed transitions: {[s.value for s in allowed]}"
        )
    return True
