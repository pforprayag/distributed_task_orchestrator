"""API v1 Central Router."""

from fastapi import APIRouter
from taskflow.api.v1.dag_runs import router as dag_runs_router
from taskflow.api.v1.dags import router as dags_router
from taskflow.api.v1.diagnostics import router as diagnostics_router
from taskflow.api.v1.dlq import router as dlq_router
from taskflow.api.v1.health import router as health_router
from taskflow.api.v1.plugins import router as plugins_router
from taskflow.api.v1.task_instances import router as task_instances_router
from taskflow.api.v1.workers import router as workers_router

api_v1_router = APIRouter()

api_v1_router.include_router(health_router)
api_v1_router.include_router(dags_router)
api_v1_router.include_router(dag_runs_router)
api_v1_router.include_router(task_instances_router)
api_v1_router.include_router(dlq_router)
api_v1_router.include_router(workers_router)
api_v1_router.include_router(diagnostics_router)
api_v1_router.include_router(plugins_router)
