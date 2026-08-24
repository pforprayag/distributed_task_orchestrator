"""Custom domain exceptions for TaskFlow engine."""


class TaskFlowError(Exception):
    """Base exception for all TaskFlow domain errors."""
    pass


class DAGValidationError(TaskFlowError):
    """Raised when a DAG definition is syntactically or structurally invalid."""
    pass


class CycleDetectedError(DAGValidationError):
    """Raised when a cyclic dependency loop is detected in the DAG."""
    pass


class DanglingReferenceError(DAGValidationError):
    """Raised when an edge refers to a node that does not exist in the DAG."""
    pass


class InvalidStateTransitionError(TaskFlowError):
    """Raised when attempting an illegal state machine transition."""
    pass


class TaskNotFoundError(TaskFlowError):
    """Raised when a requested task instance is not found."""
    pass


class DAGNotFoundError(TaskFlowError):
    """Raised when a requested DAG is not found."""
    pass


class OperatorExecutionError(TaskFlowError):
    """Raised when an operator fails to execute."""
    pass


class LockAcquisitionError(TaskFlowError):
    """Raised when failing to acquire a distributed lock."""
    pass
