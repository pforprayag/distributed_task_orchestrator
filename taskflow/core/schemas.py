"""Pydantic v2 schemas for DAGs, Tasks, and API payloads."""

from datetime import datetime
from typing import Any, Dict, List, Optional, Union
from uuid import UUID
from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator
from taskflow.core.state_machine import DAGRunStatus, OperatorType, RunType, TaskStatus


# ---------------------------------------------------------
# Operator & Task Node Schemas
# ---------------------------------------------------------

class TaskNodeSchema(BaseModel):
    task_id: Optional[str] = None
    operator_type: OperatorType = Field(..., description="Type of operator to execute")
    max_retries: int = Field(default=3, ge=0, le=10, description="Max retries on failure")
    retry_delay_seconds: int = Field(default=30, ge=0, le=3600, description="Delay between retries in seconds")
    timeout_seconds: int = Field(default=300, ge=1, le=86400, description="Task execution timeout in seconds")
    input_payload: Dict[str, Any] = Field(default_factory=dict, description="Operator specific configuration/payload")
    
    # Specific fields for ease of definition
    script: Optional[str] = Field(default=None, description="Inline Python script or callable for PythonOperator")
    command: Optional[str] = Field(default=None, description="Shell command for BashOperator")
    url: Optional[str] = Field(default=None, description="HTTP target URL for HttpOperator")
    method: Optional[str] = Field(default="GET", description="HTTP method for HttpOperator")
    headers: Optional[Dict[str, str]] = Field(default_factory=dict, description="HTTP headers for HttpOperator")

    @model_validator(mode="after")
    def validate_operator_fields(self) -> "TaskNodeSchema":
        if self.operator_type == OperatorType.PYTHON:
            if not self.script and "script" not in self.input_payload and "code" not in self.input_payload:
                # Script can also be provided in input_payload
                pass
        elif self.operator_type == OperatorType.BASH:
            if not self.command and "command" not in self.input_payload:
                pass
        elif self.operator_type == OperatorType.HTTP:
            if not self.url and "url" not in self.input_payload:
                pass
        return self


class DAGStructureSchema(BaseModel):
    """Schema representing graph nodes and dependency edges."""
    nodes: Dict[str, TaskNodeSchema] = Field(
        ..., 
        description="Map of task_id to TaskNodeSchema definition"
    )
    edges: Dict[str, List[str]] = Field(
        default_factory=dict, 
        description="Adjacency map: upstream_task_id -> list of downstream_task_ids"
    )

    @field_validator("nodes")
    @classmethod
    def validate_nodes_not_empty(cls, v: Dict[str, TaskNodeSchema]) -> Dict[str, TaskNodeSchema]:
        if not v:
            raise ValueError("A DAG must contain at least one task node.")
        for task_id, node in v.items():
            if not node.task_id:
                node.task_id = task_id
        return v


# ---------------------------------------------------------
# DAG CRUD Schemas
# ---------------------------------------------------------

class DAGCreateRequest(BaseModel):
    id: str = Field(..., min_length=1, max_length=100, pattern=r"^[a-zA-Z0-9_\-]+$", description="Unique DAG identifier")
    name: str = Field(..., min_length=1, max_length=255, description="Human readable DAG name")
    description: Optional[str] = Field(default=None, description="Description of the workflow")
    schedule_interval: Optional[str] = Field(default=None, description="Cron expression or NULL for manual trigger")
    concurrency_limit: int = Field(default=16, ge=1, le=128, description="Maximum concurrent tasks for this DAG")
    is_paused: bool = Field(default=False, description="Whether scheduled triggers are paused")
    dag_structure: DAGStructureSchema = Field(..., description="Graph definition containing nodes and edges")


class DAGUpdateRequest(BaseModel):
    name: Optional[str] = Field(default=None, min_length=1, max_length=255)
    description: Optional[str] = None
    schedule_interval: Optional[str] = None
    concurrency_limit: Optional[int] = Field(default=None, ge=1, le=128)
    is_paused: Optional[bool] = None
    dag_structure: Optional[DAGStructureSchema] = None


class DAGResponse(BaseModel):
    id: str
    name: str
    description: Optional[str] = None
    schedule_interval: Optional[str] = None
    is_paused: bool
    concurrency_limit: int
    created_at: datetime
    updated_at: datetime

    model_config = ConfigDict(from_attributes=True)


class DAGDetailResponse(DAGResponse):
    dag_structure: Dict[str, Any]
    topological_order: Optional[List[str]] = None
    execution_tiers: Optional[List[List[str]]] = None


# ---------------------------------------------------------
# DAG Run & Task Instance Schemas
# ---------------------------------------------------------

class DAGRunTriggerRequest(BaseModel):
    run_type: RunType = Field(default=RunType.MANUAL)
    parameters: Dict[str, Any] = Field(default_factory=dict, description="Runtime execution parameters")


class DAGRunResponse(BaseModel):
    id: UUID
    dag_id: str
    run_type: RunType
    status: DAGRunStatus
    execution_date: datetime
    started_at: Optional[datetime] = None
    finished_at: Optional[datetime] = None
    parameters: Dict[str, Any]
    error_message: Optional[str] = None
    created_at: datetime

    model_config = ConfigDict(from_attributes=True)


class TaskInstanceResponse(BaseModel):
    id: UUID
    dag_run_id: UUID
    dag_id: str
    task_id: str
    operator_type: OperatorType
    status: TaskStatus
    try_number: int
    max_retries: int
    retry_delay_seconds: int
    timeout_seconds: int
    worker_id: Optional[str] = None
    started_at: Optional[datetime] = None
    finished_at: Optional[datetime] = None
    execution_duration_ms: Optional[int] = None
    input_payload: Dict[str, Any]
    output_payload: Dict[str, Any]
    error_message: Optional[str] = None
    created_at: datetime

    model_config = ConfigDict(from_attributes=True)


class TaskExecutionLogResponse(BaseModel):
    id: int
    task_instance_id: UUID
    attempt: int
    log_level: str
    message: str
    recorded_at: datetime

    model_config = ConfigDict(from_attributes=True)
