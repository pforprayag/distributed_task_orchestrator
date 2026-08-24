"""Initial schema setup

Revision ID: 001_initial_schema
Revises: 
Create Date: 2026-08-24 11:00:00.000000

"""
from typing import Sequence, Union
from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

# revision identifiers, used by Alembic.
revision: str = '001_initial_schema'
down_revision: Union[str, None] = None
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    # 1. dags
    op.create_table(
        'dags',
        sa.Column('id', sa.String(length=100), nullable=False),
        sa.Column('name', sa.String(length=255), nullable=False),
        sa.Column('description', sa.Text(), nullable=True),
        sa.Column('schedule_interval', sa.String(length=50), nullable=True),
        sa.Column('is_paused', sa.Boolean(), server_default='false', nullable=False),
        sa.Column('concurrency_limit', sa.Integer(), server_default='16', nullable=False),
        sa.Column('dag_structure', postgresql.JSONB(astext_type=sa.Text()), nullable=False),
        sa.Column('created_at', sa.DateTime(timezone=True), server_default=sa.text('now()'), nullable=False),
        sa.Column('updated_at', sa.DateTime(timezone=True), server_default=sa.text('now()'), nullable=False),
        sa.PrimaryKeyConstraint('id')
    )

    # 2. dag_runs
    op.create_table(
        'dag_runs',
        sa.Column('id', sa.UUID(), server_default=sa.text('gen_random_uuid()'), nullable=False),
        sa.Column('dag_id', sa.String(length=100), nullable=False),
        sa.Column('run_type', sa.Enum('MANUAL', 'SCHEDULED', 'BACKFILL', name='run_type'), nullable=False),
        sa.Column('status', sa.Enum('PENDING', 'RUNNING', 'COMPLETED', 'FAILED', 'CANCELLED', name='dag_run_status'), nullable=False),
        sa.Column('execution_date', sa.DateTime(timezone=True), server_default=sa.text('now()'), nullable=False),
        sa.Column('started_at', sa.DateTime(timezone=True), nullable=True),
        sa.Column('finished_at', sa.DateTime(timezone=True), nullable=True),
        sa.Column('parameters', postgresql.JSONB(astext_type=sa.Text()), server_default='{}', nullable=False),
        sa.Column('error_message', sa.Text(), nullable=True),
        sa.Column('created_at', sa.DateTime(timezone=True), server_default=sa.text('now()'), nullable=False),
        sa.ForeignKeyConstraint(['dag_id'], ['dags.id'], ondelete='CASCADE'),
        sa.PrimaryKeyConstraint('id')
    )
    op.create_index('idx_dag_runs_dag_id_status', 'dag_runs', ['dag_id', 'status'], unique=False)

    # 3. task_instances
    op.create_table(
        'task_instances',
        sa.Column('id', sa.UUID(), server_default=sa.text('gen_random_uuid()'), nullable=False),
        sa.Column('dag_run_id', sa.UUID(), nullable=False),
        sa.Column('dag_id', sa.String(length=100), nullable=False),
        sa.Column('task_id', sa.String(length=100), nullable=False),
        sa.Column('operator_type', sa.String(length=50), nullable=False),
        sa.Column('status', sa.Enum('BLOCKED', 'PENDING', 'QUEUED', 'RUNNING', 'SUCCESS', 'FAILED', 'RETRYING', 'UPSTREAM_FAILED', 'CANCELLED', name='task_status'), nullable=False),
        sa.Column('try_number', sa.Integer(), server_default='0', nullable=False),
        sa.Column('max_retries', sa.Integer(), server_default='3', nullable=False),
        sa.Column('retry_delay_seconds', sa.Integer(), server_default='30', nullable=False),
        sa.Column('timeout_seconds', sa.Integer(), server_default='300', nullable=False),
        sa.Column('worker_id', sa.String(length=100), nullable=True),
        sa.Column('started_at', sa.DateTime(timezone=True), nullable=True),
        sa.Column('finished_at', sa.DateTime(timezone=True), nullable=True),
        sa.Column('execution_duration_ms', sa.Integer(), nullable=True),
        sa.Column('input_payload', postgresql.JSONB(astext_type=sa.Text()), server_default='{}', nullable=False),
        sa.Column('output_payload', postgresql.JSONB(astext_type=sa.Text()), server_default='{}', nullable=False),
        sa.Column('error_message', sa.Text(), nullable=True),
        sa.Column('created_at', sa.DateTime(timezone=True), server_default=sa.text('now()'), nullable=False),
        sa.ForeignKeyConstraint(['dag_run_id'], ['dag_runs.id'], ondelete='CASCADE'),
        sa.PrimaryKeyConstraint('id'),
        sa.UniqueConstraint('dag_run_id', 'task_id', name='uq_dag_run_task')
    )
    op.create_index('idx_task_instances_status', 'task_instances', ['status'], unique=False)
    op.create_index('idx_task_instances_run_status', 'task_instances', ['dag_run_id', 'status'], unique=False)

    # 4. task_execution_logs
    op.create_table(
        'task_execution_logs',
        sa.Column('id', sa.BigInteger(), autoincrement=True, nullable=False),
        sa.Column('task_instance_id', sa.UUID(), nullable=False),
        sa.Column('attempt', sa.Integer(), nullable=False),
        sa.Column('log_level', sa.String(length=20), server_default='INFO', nullable=False),
        sa.Column('message', sa.Text(), nullable=False),
        sa.Column('recorded_at', sa.DateTime(timezone=True), server_default=sa.text('now()'), nullable=False),
        sa.ForeignKeyConstraint(['task_instance_id'], ['task_instances.id'], ondelete='CASCADE'),
        sa.PrimaryKeyConstraint('id')
    )
    op.create_index('idx_logs_task_instance', 'task_execution_logs', ['task_instance_id'], unique=False)


def downgrade() -> None:
    op.drop_index('idx_logs_task_instance', table_name='task_execution_logs')
    op.drop_table('task_execution_logs')
    op.drop_index('idx_task_instances_run_status', table_name='task_instances')
    op.drop_index('idx_task_instances_status', table_name='task_instances')
    op.drop_table('task_instances')
    op.drop_index('idx_dag_runs_dag_id_status', table_name='dag_runs')
    op.drop_table('dag_runs')
    op.drop_table('dags')
    
    op.execute('DROP TYPE IF EXISTS task_status;')
    op.execute('DROP TYPE IF EXISTS dag_run_status;')
    op.execute('DROP TYPE IF EXISTS run_type;')
