"""Kahn's Algorithm implementation, DAG validation, and YAML/JSON parser."""

from collections import defaultdict, deque
from typing import Any, Dict, List, Set, Tuple
import yaml

from taskflow.core.exceptions import (
    DAGValidationError,
    CycleDetectedError,
    DanglingReferenceError
)
from taskflow.core.schemas import DAGCreateRequest, DAGStructureSchema, TaskNodeSchema


def validate_dag_structure(
    nodes: List[str], 
    edges: Dict[str, List[str]]
) -> Tuple[List[str], List[List[str]]]:
    """
    Validates DAG acyclicity and computes topological ordering and execution tiers using Kahn's Algorithm.
    
    :param nodes: List of declared task IDs
    :param edges: Dict mapping upstream task -> list of downstream tasks
    :return: Tuple of (topological_order, execution_tiers)
    :raises DanglingReferenceError: If an edge references an undeclared task
    :raises CycleDetectedError: If a cycle / circular dependency is detected
    """
    if not nodes:
        raise DAGValidationError("DAG must have at least one node.")

    node_set = set(nodes)
    in_degree: Dict[str, int] = {node: 0 for node in nodes}
    adjacency_list: Dict[str, List[str]] = defaultdict(list)
    reverse_adjacency: Dict[str, List[str]] = defaultdict(list)

    # 1. Validate edge references & compute in-degrees
    for parent, children in edges.items():
        if parent not in node_set:
            raise DanglingReferenceError(
                f"Edge references unknown upstream task: '{parent}'. Declared nodes: {sorted(list(node_set))}"
            )
        for child in children:
            if child not in node_set:
                raise DanglingReferenceError(
                    f"Edge references unknown downstream task: '{child}'. Declared nodes: {sorted(list(node_set))}"
                )
            if parent == child:
                raise CycleDetectedError(f"Self-referencing cycle detected on task '{parent}'.")
            
            adjacency_list[parent].append(child)
            reverse_adjacency[child].append(parent)
            in_degree[child] += 1

    # 2. Kahn's Algorithm with Tier Calculation
    # Level tracking for parallel execution tiers
    current_tier = [node for node, degree in in_degree.items() if degree == 0]
    if not current_tier:
        raise CycleDetectedError("No root nodes found (all nodes have incoming dependencies). Cycle detected.")

    queue = deque(current_tier)
    topological_order: List[str] = []
    in_degree_copy = in_degree.copy()
    
    execution_tiers: List[List[str]] = []
    active_tier = current_tier.copy()
    
    while active_tier:
        execution_tiers.append(sorted(active_tier))
        next_tier: List[str] = []
        for curr in active_tier:
            topological_order.append(curr)
            for neighbor in adjacency_list[curr]:
                in_degree_copy[neighbor] -= 1
                if in_degree_copy[neighbor] == 0:
                    next_tier.append(neighbor)
        active_tier = next_tier

    # 3. Detect Cycles
    if len(topological_order) != len(nodes):
        unresolved = [node for node, degree in in_degree_copy.items() if degree > 0]
        raise CycleDetectedError(
            f"Cycle detected in DAG definition. Unresolved cyclic tasks: {sorted(unresolved)}"
        )

    return topological_order, execution_tiers


def get_upstream_dependencies(edges: Dict[str, List[str]]) -> Dict[str, Set[str]]:
    """
    Inverts the edge mapping (parent -> [children]) to (child -> {parents}).
    Useful for scheduler to check if all parents of a task have succeeded.
    """
    upstream_map: Dict[str, Set[str]] = defaultdict(set)
    for parent, children in edges.items():
        for child in children:
            upstream_map[child].add(parent)
    return upstream_map


def parse_yaml_dag(yaml_str: str) -> DAGCreateRequest:
    """
    Parses a YAML string into a validated DAGCreateRequest schema.
    """
    try:
        data = yaml.safe_load(yaml_str)
    except Exception as e:
        raise DAGValidationError(f"Invalid YAML syntax: {str(e)}") from e

    if not isinstance(data, dict):
        raise DAGValidationError("YAML document must be a dictionary at root level.")

    try:
        dag_request = DAGCreateRequest.model_validate(data)
    except Exception as e:
        raise DAGValidationError(f"Schema validation failed: {str(e)}") from e

    # Validate graph structure acyclicity
    nodes = list(dag_request.dag_structure.nodes.keys())
    edges = dag_request.dag_structure.edges
    validate_dag_structure(nodes, edges)

    return dag_request
