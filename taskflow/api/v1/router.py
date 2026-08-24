"""API v1 Central Router."""

from fastapi import APIRouter
from taskflow.api.v1.dags import router as dags_router
from taskflow.api.v1.health import router as health_router

api_v1_router = APIRouter()

api_v1_router.include_router(health_router)
api_v1_router.include_router(dags_router)
