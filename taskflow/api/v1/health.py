"""Health and liveness probes for Kubernetes / Docker."""

from fastapi import APIRouter, Depends, status
from fastapi.responses import JSONResponse
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from taskflow.api.dependencies import get_db

router = APIRouter(tags=["Health"])


@router.get("/healthz", summary="Liveness & Readiness Health Check")
async def health_check(db: AsyncSession = Depends(get_db)):
    """
    Checks PostgreSQL connectivity and returns service status.
    """
    try:
        await db.execute(text("SELECT 1"))
        return {
            "status": "healthy",
            "database": "connected",
            "service": "taskflow-api"
        }
    except Exception as e:
        return JSONResponse(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            content={
                "status": "unhealthy",
                "database": "disconnected",
                "error": str(e)
            }
        )
