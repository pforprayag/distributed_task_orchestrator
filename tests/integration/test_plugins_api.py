"""Integration tests for Plugins inspection and hot-reload API."""

import pytest
from httpx import AsyncClient


@pytest.mark.asyncio
async def test_plugins_list_and_reload(async_client: AsyncClient):
    # 1. GET /api/v1/plugins
    res = await async_client.get("/api/v1/plugins")
    assert res.status_code == 200
    plugins = res.json()
    assert len(plugins) >= 6

    plugin_names = {p["operator_type"] for p in plugins}
    assert "PythonOperator" in plugin_names
    assert "SqlOperator" in plugin_names
    assert "EmailOperator" in plugin_names
    assert "SlackWebhookOperator" in plugin_names

    # 2. POST /api/v1/plugins/reload
    reload_res = await async_client.post("/api/v1/plugins/reload")
    assert reload_res.status_code == 200
    assert reload_res.json()["status"] == "reloaded"
