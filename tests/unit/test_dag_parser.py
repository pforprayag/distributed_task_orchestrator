"""Unit tests for Kahn's Algorithm, Cycle Detection, and DAG Parser."""

import pytest
from taskflow.core.dag_parser import (
    get_upstream_dependencies,
    parse_yaml_dag,
    validate_dag_structure
)
from taskflow.core.exceptions import (
    CycleDetectedError,
    DAGValidationError,
    DanglingReferenceError
)


def test_linear_dag_topological_sort():
    nodes = ["extract", "transform", "load"]
    edges = {
        "extract": ["transform"],
        "transform": ["load"]
    }
    order, tiers = validate_dag_structure(nodes, edges)
    assert order == ["extract", "transform", "load"]
    assert tiers == [["extract"], ["transform"], ["load"]]


def test_diamond_dag_topological_sort():
    nodes = ["start", "branch_a", "branch_b", "join"]
    edges = {
        "start": ["branch_a", "branch_b"],
        "branch_a": ["join"],
        "branch_b": ["join"]
    }
    order, tiers = validate_dag_structure(nodes, edges)
    
    assert order[0] == "start"
    assert set(order[1:3]) == {"branch_a", "branch_b"}
    assert order[3] == "join"
    
    assert tiers == [
        ["start"],
        ["branch_a", "branch_b"],
        ["join"]
    ]


def test_disconnected_parallel_components():
    nodes = ["task_1", "task_2", "task_3"]
    edges = {}
    order, tiers = validate_dag_structure(nodes, edges)
    
    assert set(order) == {"task_1", "task_2", "task_3"}
    assert tiers == [["task_1", "task_2", "task_3"]]


def test_self_referencing_cycle_raises():
    nodes = ["task_a"]
    edges = {"task_a": ["task_a"]}
    with pytest.raises(CycleDetectedError) as exc_info:
        validate_dag_structure(nodes, edges)
    assert "Self-referencing cycle detected" in str(exc_info.value)


def test_direct_circular_dependency_raises():
    nodes = ["node_a", "node_b"]
    edges = {
        "node_a": ["node_b"],
        "node_b": ["node_a"]
    }
    with pytest.raises(CycleDetectedError) as exc_info:
        validate_dag_structure(nodes, edges)
    assert "Cycle detected" in str(exc_info.value)


def test_complex_multi_node_cycle_raises():
    nodes = ["A", "B", "C", "D", "E"]
    edges = {
        "A": ["B"],
        "B": ["C"],
        "C": ["D"],
        "D": ["B"],  # Cycle in B -> C -> D -> B
        "D": ["E"]
    }
    # To fix key overwrite in dict literal:
    edges = {
        "A": ["B"],
        "B": ["C"],
        "C": ["D"],
        "D": ["B", "E"]
    }
    with pytest.raises(CycleDetectedError) as exc_info:
        validate_dag_structure(nodes, edges)
    assert "Cycle detected" in str(exc_info.value)


def test_dangling_upstream_reference_raises():
    nodes = ["task_b", "task_c"]
    edges = {"task_unknown": ["task_b"]}
    with pytest.raises(DanglingReferenceError) as exc_info:
        validate_dag_structure(nodes, edges)
    assert "unknown upstream task" in str(exc_info.value)


def test_dangling_downstream_reference_raises():
    nodes = ["task_a"]
    edges = {"task_a": ["task_unknown"]}
    with pytest.raises(DanglingReferenceError) as exc_info:
        validate_dag_structure(nodes, edges)
    assert "unknown downstream task" in str(exc_info.value)


def test_empty_nodes_raises():
    with pytest.raises(DAGValidationError):
        validate_dag_structure([], {})


def test_upstream_dependencies_inversion():
    edges = {
        "extract": ["transform_1", "transform_2"],
        "transform_1": ["load"],
        "transform_2": ["load"]
    }
    upstream_map = get_upstream_dependencies(edges)
    assert upstream_map["transform_1"] == {"extract"}
    assert upstream_map["transform_2"] == {"extract"}
    assert upstream_map["load"] == {"transform_1", "transform_2"}
    assert upstream_map["extract"] == set()


def test_yaml_dag_parsing():
    yaml_content = """
    id: yaml_etl_pipeline
    name: YAML ETL Pipeline
    description: Pipeline loaded from YAML
    schedule_interval: "0 0 * * *"
    concurrency_limit: 8
    is_paused: false
    dag_structure:
      nodes:
        step_1:
          operator_type: PythonOperator
          script: "print('Step 1')"
        step_2:
          operator_type: BashOperator
          command: "echo 'Step 2'"
      edges:
        step_1:
          - step_2
    """
    dag = parse_yaml_dag(yaml_content)
    assert dag.id == "yaml_etl_pipeline"
    assert dag.name == "YAML ETL Pipeline"
    assert len(dag.dag_structure.nodes) == 2
    assert dag.dag_structure.edges == {"step_1": ["step_2"]}
