"""Unit tests for Custom Operators, Plugin Registry, and Lifecycle Hooks."""

import pytest
from unittest.mock import AsyncMock, patch
from taskflow.core.hooks import execute_lifecycle_hook
from taskflow.plugins.email_operator import EmailOperator
from taskflow.plugins.registry import PluginRegistry
from taskflow.plugins.slack_operator import SlackWebhookOperator
from taskflow.plugins.sql_operator import SqlOperator
from taskflow.worker.operators.base import BaseOperator


@pytest.mark.asyncio
async def test_email_operator():
    op = EmailOperator(
        task_id="alert_email",
        to="devops@example.com",
        subject="Pipeline Complete",
        html_content="<p>Job finished successfully.</p>"
    )
    result = await op.run({})
    assert result["status"] == "sent"
    assert result["to"] == "devops@example.com"
    assert result["subject"] == "Pipeline Complete"


@pytest.mark.asyncio
async def test_slack_webhook_operator():
    with patch("httpx.AsyncClient.post") as mock_post:
        mock_response = AsyncMock()
        mock_response.status_code = 200
        mock_response.text = "ok"
        mock_post.return_value = mock_response

        op = SlackWebhookOperator(
            task_id="slack_alert",
            webhook_url="https://hooks.slack.com/services/T00/B00/X00",
            text="ETL Job Completed!"
        )
        result = await op.run({})
        assert result["success"] is True
        assert result["status_code"] == 200


@pytest.mark.asyncio
async def test_sql_operator(setup_db):
    op = SqlOperator(
        task_id="count_dags",
        sql="SELECT 1 AS num",
        fetch="one"
    )
    result = await op.run({})
    assert "result" in result
    assert result["result"]["num"] == 1


def test_plugin_registry():
    registry = PluginRegistry()
    operators = registry.list_operators()
    op_types = [o["operator_type"] for o in operators]

    assert "PythonOperator" in op_types
    assert "SqlOperator" in op_types
    assert "EmailOperator" in op_types
    assert "SlackWebhookOperator" in op_types

    # Test custom operator registration
    class CustomTransformer(BaseOperator):
        async def execute(self, context):
            return {"transformed": True}

    registry.register_operator("CustomTransformer", CustomTransformer)
    assert registry.get_operator("CustomTransformer") == CustomTransformer


@pytest.mark.asyncio
async def test_lifecycle_hooks():
    # 1. Script hook
    script_config = {
        "type": "script",
        "script": "result['status'] = 'notified_' + context['task_id']"
    }
    res_script = await execute_lifecycle_hook("on_failure", script_config, {"task_id": "clean_task"})
    assert res_script == {"status": "notified_clean_task"}

    # 2. Webhook hook
    with patch("httpx.AsyncClient.post") as mock_post:
        mock_res = AsyncMock()
        mock_res.status_code = 200
        mock_res.is_success = True
        mock_post.return_value = mock_res

        webhook_config = {
            "type": "webhook",
            "url": "https://alerts.internal/webhook",
            "message": "Task crashed!"
        }
        res_webhook = await execute_lifecycle_hook("on_failure", webhook_config, {"task_id": "crash_task"})
        assert res_webhook["success"] is True
