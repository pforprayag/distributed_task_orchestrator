"""Unit tests for XCom inter-task data passing and template rendering."""

import uuid
from taskflow.core.xcom import (
    render_template_payload,
    render_template_value,
    resolve_upstream_outputs
)
from taskflow.database.models import TaskInstanceModel


def test_resolve_upstream_outputs():
    t1 = TaskInstanceModel(
        id=uuid.uuid4(),
        task_id="extract_users",
        output_payload={"file_path": "/tmp/users.parquet", "rows": 1500}
    )
    t2 = TaskInstanceModel(
        id=uuid.uuid4(),
        task_id="extract_orders",
        output_payload={"file_path": "/tmp/orders.parquet", "rows": 5000}
    )
    t3 = TaskInstanceModel(
        id=uuid.uuid4(),
        task_id="no_output_task",
        output_payload=None
    )

    outputs = resolve_upstream_outputs([t1, t2, t3])
    assert "extract_users" in outputs
    assert outputs["extract_users"]["file_path"] == "/tmp/users.parquet"
    assert outputs["extract_orders"]["rows"] == 5000
    assert "no_output_task" not in outputs


def test_render_template_value_single_and_nested():
    upstream = {
        "fetch_api": {"token": "secret-xyz-123", "limit": 100},
        "preprocess": {"clean_path": "/tmp/clean.csv"}
    }

    # 1. Exact match preserving integer type
    int_val = render_template_value("{{ upstream.fetch_api.limit }}", upstream)
    assert int_val == 100

    # 2. String substitution
    str_val = render_template_value("Bearer {{ upstream.fetch_api.token }}", upstream)
    assert str_val == "Bearer secret-xyz-123"

    # 3. Nested dictionary
    payload = {
        "headers": {"Authorization": "Bearer {{ upstream.fetch_api.token }}"},
        "file": "{{ upstream.preprocess.clean_path }}",
        "batch_size": "{{ upstream.fetch_api.limit }}"
    }
    rendered = render_template_payload(payload, upstream)
    assert rendered["headers"]["Authorization"] == "Bearer secret-xyz-123"
    assert rendered["file"] == "/tmp/clean.csv"
    assert rendered["batch_size"] == 100
    assert "_upstream_outputs" in rendered
