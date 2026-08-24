"""DAG management endpoints (Creation, Validation, Listing, Retrieval, Updating)."""

from typing import Any, Dict, List, Optional
from fastapi import APIRouter, Body, Depends, HTTPException, Query, Response, status
from sqlalchemy import delete, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from taskflow.api.dependencies import get_db
from taskflow.core.dag_parser import parse_yaml_dag, validate_dag_structure
from taskflow.core.exceptions import DAGValidationError
from taskflow.core.schemas import (
    DAGCreateRequest,
    DAGDetailResponse,
    DAGResponse,
    DAGUpdateRequest
)
from taskflow.database.models import DAGModel

router = APIRouter(prefix="/dags", tags=["DAGs"])


@router.post(
    "",
    response_model=DAGDetailResponse,
    status_code=status.HTTP_201_CREATED,
    summary="Register or Update a DAG Definition"
)
async def create_or_update_dag(
    payload: Dict[str, Any] = Body(
        ...,
        openapi_examples={
            "default": {
                "summary": "ETL Sample Pipeline",
                "value": {
                    "id": "etl_sample_pipeline",
                    "name": "ETL Sample Pipeline",
                    "description": "Daily data extraction and transformation pipeline",
                    "schedule_interval": "0 2 * * *",
                    "concurrency_limit": 16,
                    "is_paused": False,
                    "dag_structure": {
                        "nodes": {
                            "extract": {
                                "operator_type": "PythonOperator",
                                "script": "print('Extracting data...')"
                            },
                            "transform_a": {
                                "operator_type": "PythonOperator",
                                "script": "print('Transforming branch A...')"
                            },
                            "transform_b": {
                                "operator_type": "BashOperator",
                                "command": "echo 'Transforming branch B...'"
                            },
                            "load": {
                                "operator_type": "HttpOperator",
                                "url": "https://httpbin.org/post",
                                "method": "POST"
                            }
                        },
                        "edges": {
                            "extract": ["transform_a", "transform_b"],
                            "transform_a": ["load"],
                            "transform_b": ["load"]
                        }
                    }
                }
            }
        }
    ),
    db: AsyncSession = Depends(get_db)
):
    """
    Registers a new DAG or updates an existing one.
    Strictly validates graph acyclicity and node consistency using Kahn's algorithm.
    """
    # 1. Parse and validate schema
    try:
        dag_request = DAGCreateRequest.model_validate(payload)
    except Exception as e:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail=f"Schema validation error: {str(e)}"
        )

    # 2. Kahn's Algorithm validation & Topological sorting
    nodes = list(dag_request.dag_structure.nodes.keys())
    edges = dag_request.dag_structure.edges
    try:
        topological_order, execution_tiers = validate_dag_structure(nodes, edges)
    except DAGValidationError as e:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail=f"DAG validation failed: {str(e)}"
        )

    # 3. Check for existing DAG
    stmt = select(DAGModel).where(DAGModel.id == dag_request.id)
    result = await db.execute(stmt)
    existing_dag = result.scalar_one_or_none()

    dag_structure_dict = dag_request.dag_structure.model_dump()

    if existing_dag:
        existing_dag.name = dag_request.name
        existing_dag.description = dag_request.description
        existing_dag.schedule_interval = dag_request.schedule_interval
        existing_dag.concurrency_limit = dag_request.concurrency_limit
        existing_dag.is_paused = dag_request.is_paused
        existing_dag.dag_structure = dag_structure_dict
        await db.flush()
        dag_obj = existing_dag
    else:
        dag_obj = DAGModel(
            id=dag_request.id,
            name=dag_request.name,
            description=dag_request.description,
            schedule_interval=dag_request.schedule_interval,
            concurrency_limit=dag_request.concurrency_limit,
            is_paused=dag_request.is_paused,
            dag_structure=dag_structure_dict
        )
        db.add(dag_obj)
        await db.flush()

    await db.refresh(dag_obj)

    return DAGDetailResponse(
        id=dag_obj.id,
        name=dag_obj.name,
        description=dag_obj.description,
        schedule_interval=dag_obj.schedule_interval,
        is_paused=dag_obj.is_paused,
        concurrency_limit=dag_obj.concurrency_limit,
        created_at=dag_obj.created_at,
        updated_at=dag_obj.updated_at,
        dag_structure=dag_obj.dag_structure,
        topological_order=topological_order,
        execution_tiers=execution_tiers
    )


@router.post(
    "/yaml",
    response_model=DAGDetailResponse,
    status_code=status.HTTP_201_CREATED,
    summary="Register or Update a DAG via raw YAML"
)
async def create_or_update_dag_yaml(
    yaml_content: str = Body(..., media_type="text/plain"),
    db: AsyncSession = Depends(get_db)
):
    """
    Parses and registers a DAG definition from raw YAML content.
    """
    try:
        dag_request = parse_yaml_dag(yaml_content)
    except DAGValidationError as e:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail=f"YAML DAG validation failed: {str(e)}"
        )

    # Reuse JSON creation logic
    return await create_or_update_dag(payload=dag_request.model_dump(), db=db)


@router.get(
    "",
    response_model=List[DAGResponse],
    summary="List all registered DAGs"
)
async def list_dags(
    skip: int = Query(0, ge=0),
    limit: int = Query(50, ge=1, le=100),
    is_paused: Optional[bool] = Query(None),
    db: AsyncSession = Depends(get_db)
):
    """
    Retrieves paginated list of all registered DAGs.
    """
    query = select(DAGModel).order_by(DAGModel.created_at.desc()).offset(skip).limit(limit)
    if is_paused is not None:
        query = query.where(DAGModel.is_paused == is_paused)

    result = await db.execute(query)
    dags = result.scalars().all()
    return dags


@router.get(
    "/{dag_id}",
    response_model=DAGDetailResponse,
    summary="Retrieve DAG by ID with full structure & topological order"
)
async def get_dag(
    dag_id: str,
    db: AsyncSession = Depends(get_db)
):
    """
    Fetches full metadata, structure, topological ordering, and execution tiers for a specific DAG.
    """
    stmt = select(DAGModel).where(DAGModel.id == dag_id)
    result = await db.execute(stmt)
    dag_obj = result.scalar_one_or_none()

    if not dag_obj:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"DAG with id '{dag_id}' not found."
        )

    # Compute topological sorting and tiers dynamically
    nodes = list(dag_obj.dag_structure.get("nodes", {}).keys())
    edges = dag_obj.dag_structure.get("edges", {})
    topological_order, execution_tiers = validate_dag_structure(nodes, edges)

    return DAGDetailResponse(
        id=dag_obj.id,
        name=dag_obj.name,
        description=dag_obj.description,
        schedule_interval=dag_obj.schedule_interval,
        is_paused=dag_obj.is_paused,
        concurrency_limit=dag_obj.concurrency_limit,
        created_at=dag_obj.created_at,
        updated_at=dag_obj.updated_at,
        dag_structure=dag_obj.dag_structure,
        topological_order=topological_order,
        execution_tiers=execution_tiers
    )


@router.patch(
    "/{dag_id}/pause",
    response_model=DAGResponse,
    summary="Toggle DAG pause state"
)
async def toggle_dag_pause(
    dag_id: str,
    is_paused: bool = Query(..., description="Target pause status"),
    db: AsyncSession = Depends(get_db)
):
    """
    Pauses or unpauses a DAG schedule.
    """
    stmt = select(DAGModel).where(DAGModel.id == dag_id)
    result = await db.execute(stmt)
    dag_obj = result.scalar_one_or_none()

    if not dag_obj:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"DAG with id '{dag_id}' not found."
        )

    dag_obj.is_paused = is_paused
    await db.flush()
    await db.refresh(dag_obj)
    return dag_obj


@router.delete(
    "/{dag_id}",
    status_code=status.HTTP_204_NO_CONTENT,
    summary="Delete a DAG definition and cascade associated runs"
)
async def delete_dag(
    dag_id: str,
    db: AsyncSession = Depends(get_db)
):
    """
    Deletes a DAG definition.
    """
    stmt = select(DAGModel).where(DAGModel.id == dag_id)
    result = await db.execute(stmt)
    dag_obj = result.scalar_one_or_none()

    if not dag_obj:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"DAG with id '{dag_id}' not found."
        )

    await db.delete(dag_obj)
    return Response(status_code=status.HTTP_204_NO_CONTENT)
