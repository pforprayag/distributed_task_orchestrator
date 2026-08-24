"""TaskFlow FastAPI Application Entrypoint."""

from contextlib import asynccontextmanager
from fastapi import FastAPI, Request, Response, status
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse

from taskflow.api.v1.router import api_v1_router
from taskflow.api.v1.websockets import ws_router
from taskflow.config import get_settings
from taskflow.core.exceptions import (
    CycleDetectedError,
    DAGValidationError,
    DanglingReferenceError,
    InvalidStateTransitionError
)
from taskflow.database.connection import Base, engine
import taskflow.database.models  # Ensure models are loaded
from taskflow.observability.logging import setup_logging
from taskflow.observability.metrics import (
    CONTENT_TYPE_LATEST,
    generate_metrics_response
)

settings = get_settings()


@asynccontextmanager
async def lifespan(app: FastAPI):
    """Application startup and shutdown hooks."""
    # Setup structured JSON logging
    setup_logging(log_level="DEBUG" if settings.DEBUG else "INFO")

    # Auto-create tables in development mode if not existing
    try:
        async with engine.begin() as conn:
            await conn.run_sync(Base.metadata.create_all)
    except Exception as e:
        print(f"[Lifespan] DB auto-initialization notice: {e}")

    yield
    # Clean shutdown
    await engine.dispose()


def create_app() -> FastAPI:
    """Factory function for FastAPI application."""
    app = FastAPI(
        title=settings.APP_NAME,
        description="Distributed Task Orchestrator & Workflow Scheduling Engine",
        version="0.1.0",
        lifespan=lifespan,
        docs_url="/docs",
        redoc_url="/redoc",
        openapi_url="/openapi.json"
    )

    # CORS configuration
    app.add_middleware(
        CORSMiddleware,
        allow_origins=["*"],
        allow_credentials=True,
        allow_methods=["*"],
        allow_headers=["*"],
    )

    # Exception Handlers
    @app.exception_handler(CycleDetectedError)
    async def cycle_detected_handler(request: Request, exc: CycleDetectedError):
        return JSONResponse(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            content={"error_type": "CycleDetectedError", "detail": str(exc)}
        )

    @app.exception_handler(DanglingReferenceError)
    async def dangling_reference_handler(request: Request, exc: DanglingReferenceError):
        return JSONResponse(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            content={"error_type": "DanglingReferenceError", "detail": str(exc)}
        )

    @app.exception_handler(DAGValidationError)
    async def dag_validation_handler(request: Request, exc: DAGValidationError):
        return JSONResponse(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            content={"error_type": "DAGValidationError", "detail": str(exc)}
        )

    @app.exception_handler(InvalidStateTransitionError)
    async def invalid_transition_handler(request: Request, exc: InvalidStateTransitionError):
        return JSONResponse(
            status_code=status.HTTP_400_BAD_REQUEST,
            content={"error_type": "InvalidStateTransitionError", "detail": str(exc)}
        )

    # Mount API Routers
    app.include_router(api_v1_router, prefix=settings.API_V1_PREFIX)
    app.include_router(ws_router)

    # Prometheus Metrics Scrape Endpoint
    @app.get("/metrics", tags=["Observability"], summary="Prometheus Metrics Scrape Endpoint")
    async def metrics():
        return Response(
            content=generate_metrics_response(),
            media_type=CONTENT_TYPE_LATEST
        )

    # Root endpoint
    @app.get("/", tags=["General"])
    async def root():
        return {
            "name": settings.APP_NAME,
            "version": "0.1.0",
            "environment": settings.APP_ENV,
            "docs": "/docs",
            "api_v1": settings.API_V1_PREFIX,
            "metrics": "/metrics"
        }

    # Alias /healthz
    @app.get("/healthz", tags=["General"])
    async def health_alias():
        return {"status": "healthy", "service": "taskflow-api"}

    return app


app = create_app()
