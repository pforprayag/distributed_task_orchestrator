"""SQLAlchemy ORM models for TaskFlow persistence layer."""

import uuid
from datetime import datetime
from sqlalchemy import (
    BigInteger,
    Boolean,
    Column,
    DateTime,
    Enum as SQLEnum,
    ForeignKey,
    Index,
    Integer,
    String,
    Text,
    UniqueConstraint
)
from sqlalchemy.dialects.postgresql import JSONB, UUID as PG_UUID
from sqlalchemy.orm import relationship
from sqlalchemy.sql import func
from sqlalchemy.types import JSON, TypeDecorator, CHAR

from taskflow.core.state_machine import DAGRunStatus, OperatorType, RunType, TaskStatus
from taskflow.database.connection import Base


# Cross-compatible UUID type helper for PostgreSQL and SQLite test environments
class GUID(TypeDecorator):
    """Platform-independent GUID type.
    Uses PostgreSQL's UUID type, otherwise uses CHAR(36), storing as stringified hex values.
    """
    impl = CHAR
    cache_ok = True

    def load_dialect_impl(self, dialect):
        if dialect.name == "postgresql":
            return dialect.type_descriptor(PG_UUID(as_uuid=True))
        else:
            return dialect.type_descriptor(CHAR(36))

    def process_bind_param(self, value, dialect):
        if value is None:
            return value
        elif dialect.name == "postgresql":
            return value
        else:
            if isinstance(value, uuid.UUID):
                return str(value)
            return str(uuid.UUID(str(value)))

    def process_result_value(self, value, dialect):
        if value is None:
            return value
        if isinstance(value, uuid.UUID):
            return value
        return uuid.UUID(value)


# Cross-compatible JSON type
JSONType = JSON().with_variant(JSONB, "postgresql")


class DAGModel(Base):
    """1. DAG Metadata Table"""
    __tablename__ = "dags"

    id = Column(String(100), primary_key=True)
    name = Column(String(255), nullable=False)
    description = Column(Text, nullable=True)
    schedule_interval = Column(String(50), nullable=True)  # Cron syntax or NULL
    is_paused = Column(Boolean, default=False, nullable=False)
    concurrency_limit = Column(Integer, default=16, nullable=False)
    dag_structure = Column(JSONType, nullable=False)  # Complete JSON representing nodes and edges
    created_at = Column(DateTime(timezone=True), server_default=func.now(), nullable=False)
    updated_at = Column(DateTime(timezone=True), server_default=func.now(), onupdate=func.now(), nullable=False)

    # Relationships
    runs = relationship("DAGRunModel", back_populates="dag", cascade="all, delete-orphan")

    def __repr__(self) -> str:
        return f"<DAG(id='{self.id}', name='{self.name}', is_paused={self.is_paused})>"


class DAGRunModel(Base):
    """2. DAG Execution Runs"""
    __tablename__ = "dag_runs"

    id = Column(GUID(), primary_key=True, default=uuid.uuid4)
    dag_id = Column(String(100), ForeignKey("dags.id", ondelete="CASCADE"), nullable=False)
    run_type = Column(SQLEnum(RunType, name="run_type"), default=RunType.MANUAL, nullable=False)
    status = Column(SQLEnum(DAGRunStatus, name="dag_run_status"), default=DAGRunStatus.PENDING, nullable=False)
    execution_date = Column(DateTime(timezone=True), server_default=func.now(), nullable=False)
    started_at = Column(DateTime(timezone=True), nullable=True)
    finished_at = Column(DateTime(timezone=True), nullable=True)
    parameters = Column(JSONType, default=dict, nullable=False)
    error_message = Column(Text, nullable=True)
    created_at = Column(DateTime(timezone=True), server_default=func.now(), nullable=False)

    # Relationships
    dag = relationship("DAGModel", back_populates="runs")
    tasks = relationship("TaskInstanceModel", back_populates="dag_run", cascade="all, delete-orphan")

    __table_args__ = (
        Index("idx_dag_runs_dag_id_status", "dag_id", "status"),
    )

    def __repr__(self) -> str:
        return f"<DAGRun(id='{self.id}', dag_id='{self.dag_id}', status='{self.status}')>"


class TaskInstanceModel(Base):
    """3. Task Instances"""
    __tablename__ = "task_instances"

    id = Column(GUID(), primary_key=True, default=uuid.uuid4)
    dag_run_id = Column(GUID(), ForeignKey("dag_runs.id", ondelete="CASCADE"), nullable=False)
    dag_id = Column(String(100), nullable=False)
    task_id = Column(String(100), nullable=False)
    operator_type = Column(String(50), nullable=False)
    status = Column(SQLEnum(TaskStatus, name="task_status"), default=TaskStatus.BLOCKED, nullable=False)
    try_number = Column(Integer, default=0, nullable=False)
    max_retries = Column(Integer, default=3, nullable=False)
    retry_delay_seconds = Column(Integer, default=30, nullable=False)
    timeout_seconds = Column(Integer, default=300, nullable=False)
    worker_id = Column(String(100), nullable=True)
    started_at = Column(DateTime(timezone=True), nullable=True)
    finished_at = Column(DateTime(timezone=True), nullable=True)
    execution_duration_ms = Column(Integer, nullable=True)
    input_payload = Column(JSONType, default=dict, nullable=False)
    output_payload = Column(JSONType, default=dict, nullable=False)
    error_message = Column(Text, nullable=True)
    created_at = Column(DateTime(timezone=True), server_default=func.now(), nullable=False)

    # Relationships
    dag_run = relationship("DAGRunModel", back_populates="tasks")
    logs = relationship("TaskExecutionLogModel", back_populates="task_instance", cascade="all, delete-orphan")

    __table_args__ = (
        UniqueConstraint("dag_run_id", "task_id", name="uq_dag_run_task"),
        Index("idx_task_instances_status", "status"),
        Index("idx_task_instances_run_status", "dag_run_id", "status"),
    )

    def __repr__(self) -> str:
        return f"<TaskInstance(id='{self.id}', task_id='{self.task_id}', status='{self.status}')>"


class TaskExecutionLogModel(Base):
    """4. Task Execution Logs"""
    __tablename__ = "task_execution_logs"

    id = Column(BigInteger().with_variant(Integer, "sqlite"), primary_key=True, autoincrement=True)
    task_instance_id = Column(GUID(), ForeignKey("task_instances.id", ondelete="CASCADE"), nullable=False)
    attempt = Column(Integer, nullable=False)
    log_level = Column(String(20), default="INFO", nullable=False)
    message = Column(Text, nullable=False)
    recorded_at = Column(DateTime(timezone=True), server_default=func.now(), nullable=False)

    # Relationships
    task_instance = relationship("TaskInstanceModel", back_populates="logs")

    __table_args__ = (
        Index("idx_logs_task_instance", "task_instance_id"),
    )

    def __repr__(self) -> str:
        return f"<TaskExecutionLog(id={self.id}, task_instance_id='{self.task_instance_id}', level='{self.log_level}')>"
