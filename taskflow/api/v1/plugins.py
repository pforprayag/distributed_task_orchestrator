"""Plugin inspection and hot-reload API endpoints."""

from typing import Any, Dict, List
from fastapi import APIRouter
from pydantic import BaseModel

from taskflow.plugins.registry import plugin_registry

router = APIRouter(prefix="/plugins", tags=["Plugins"])


class OperatorParameterSchema(BaseModel):
    name: str
    default: Any = None
    required: bool


class OperatorPluginResponse(BaseModel):
    operator_type: str
    module: str
    parameters: List[OperatorParameterSchema]
    doc: str


@router.get(
    "",
    response_model=List[OperatorPluginResponse],
    summary="List all registered operator plugins and schemas"
)
async def list_plugins():
    """
    Returns metadata, parameter signatures, and documentation for all registered operator classes.
    """
    return plugin_registry.list_operators()


@router.post(
    "/reload",
    summary="Hot-reload all operator plugins from disk"
)
async def reload_plugins():
    """
    Refreshes and re-registers all built-in and dynamically discovered operator plugins.
    """
    plugin_registry.register_builtin_operators()
    return {
        "status": "reloaded",
        "operators_count": len(plugin_registry.list_operators())
    }
