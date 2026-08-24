"""Unit tests for State Machine transition validation."""

import pytest
from taskflow.core.exceptions import InvalidStateTransitionError
from taskflow.core.state_machine import (
    DAGRunStatus,
    TaskStatus,
    validate_dag_run_transition,
    validate_task_transition
)


def test_valid_task_transitions():
    assert validate_task_transition(TaskStatus.BLOCKED, TaskStatus.PENDING) is True
    assert validate_task_transition(TaskStatus.PENDING, TaskStatus.QUEUED) is True
    assert validate_task_transition(TaskStatus.QUEUED, TaskStatus.RUNNING) is True
    assert validate_task_transition(TaskStatus.RUNNING, TaskStatus.SUCCESS) is True
    assert validate_task_transition(TaskStatus.RUNNING, TaskStatus.FAILED) is True
    assert validate_task_transition(TaskStatus.RUNNING, TaskStatus.RETRYING) is True
    assert validate_task_transition(TaskStatus.RETRYING, TaskStatus.QUEUED) is True
    assert validate_task_transition(TaskStatus.BLOCKED, TaskStatus.UPSTREAM_FAILED) is True
    assert validate_task_transition(TaskStatus.RUNNING, TaskStatus.RUNNING) is True  # Idempotent


def test_invalid_task_transitions_raise():
    # Cannot jump directly from BLOCKED to SUCCESS or RUNNING
    with pytest.raises(InvalidStateTransitionError):
        validate_task_transition(TaskStatus.BLOCKED, TaskStatus.SUCCESS)

    with pytest.raises(InvalidStateTransitionError):
        validate_task_transition(TaskStatus.BLOCKED, TaskStatus.RUNNING)

    # Terminal state SUCCESS cannot transition to anything
    with pytest.raises(InvalidStateTransitionError):
        validate_task_transition(TaskStatus.SUCCESS, TaskStatus.RUNNING)

    # Terminal state FAILED cannot transition without retry reset
    with pytest.raises(InvalidStateTransitionError):
        validate_task_transition(TaskStatus.FAILED, TaskStatus.RUNNING)


def test_valid_dag_run_transitions():
    assert validate_dag_run_transition(DAGRunStatus.PENDING, DAGRunStatus.RUNNING) is True
    assert validate_dag_run_transition(DAGRunStatus.RUNNING, DAGRunStatus.COMPLETED) is True
    assert validate_dag_run_transition(DAGRunStatus.RUNNING, DAGRunStatus.FAILED) is True
    assert validate_dag_run_transition(DAGRunStatus.RUNNING, DAGRunStatus.CANCELLED) is True


def test_invalid_dag_run_transitions_raise():
    with pytest.raises(InvalidStateTransitionError):
        validate_dag_run_transition(DAGRunStatus.PENDING, DAGRunStatus.COMPLETED)

    with pytest.raises(InvalidStateTransitionError):
        validate_dag_run_transition(DAGRunStatus.COMPLETED, DAGRunStatus.RUNNING)
