"""Unit tests for TaskFlow operators (PythonOperator, BashOperator, HttpOperator)."""

import asyncio
import pytest
from unittest.mock import AsyncMock, patch
from taskflow.core.exceptions import OperatorExecutionError
from taskflow.worker.operators.bash_operator import BashOperator
from taskflow.worker.operators.http_operator import HttpOperator
from taskflow.worker.operators.python_operator import PythonOperator


# ---------------------------------------------------------
# PythonOperator Tests
# ---------------------------------------------------------

@pytest.mark.asyncio
async def test_python_operator_inline_script():
    logs = []
    async def log_cb(level, msg):
        logs.append((level, msg))

    script = """
print("Hello from python script")
output['processed_items'] = 42
result = "done"
"""
    operator = PythonOperator(
        task_id="python_test_1",
        script=script,
        log_callback=log_cb
    )
    result = await operator.run()
    assert result == {"processed_items": 42}
    assert any("Hello from python script" in msg for level, msg in logs)


@pytest.mark.asyncio
async def test_python_operator_callable():
    def my_func(x, y):
        return {"sum": x + y}

    operator = PythonOperator(
        task_id="python_test_2",
        python_callable=my_func,
        op_kwargs={"x": 10, "y": 32}
    )
    result = await operator.run()
    assert result == {"sum": 42}


@pytest.mark.asyncio
async def test_python_operator_error_raises():
    script = "raise ValueError('Something broke inside script')"
    operator = PythonOperator(
        task_id="python_test_fail",
        script=script
    )
    with pytest.raises(OperatorExecutionError) as exc_info:
        await operator.run()
    assert "Something broke inside script" in str(exc_info.value)


@pytest.mark.asyncio
async def test_python_operator_timeout_raises():
    async def slow_async_func():
        await asyncio.sleep(2)

    operator = PythonOperator(
        task_id="python_test_timeout",
        python_callable=slow_async_func,
        timeout_seconds=1
    )
    with pytest.raises(OperatorExecutionError) as exc_info:
        await operator.run()
    assert "timed out" in str(exc_info.value)


# ---------------------------------------------------------
# BashOperator Tests
# ---------------------------------------------------------

@pytest.mark.asyncio
async def test_bash_operator_success():
    logs = []
    async def log_cb(level, msg):
        logs.append((level, msg))

    operator = BashOperator(
        task_id="bash_test_1",
        command="echo 'Line 1'; echo 'Line 2'",
        log_callback=log_cb
    )
    result = await operator.run()
    assert result["exit_code"] == 0
    assert "Line 1" in result["stdout"]
    assert "Line 2" in result["stdout"]
    assert any("Line 1" in msg for level, msg in logs)


@pytest.mark.asyncio
async def test_bash_operator_failure_raises():
    operator = BashOperator(
        task_id="bash_test_fail",
        command="exit 42"
    )
    with pytest.raises(OperatorExecutionError) as exc_info:
        await operator.run()
    assert "exit code 42" in str(exc_info.value)


@pytest.mark.asyncio
async def test_bash_operator_timeout_raises():
    operator = BashOperator(
        task_id="bash_test_timeout",
        command="sleep 5",
        timeout_seconds=1
    )
    with pytest.raises(OperatorExecutionError) as exc_info:
        await operator.run()
    assert "timed out" in str(exc_info.value)


# ---------------------------------------------------------
# HttpOperator Tests
# ---------------------------------------------------------

@pytest.mark.asyncio
async def test_http_operator_mock_success():
    operator = HttpOperator(
        task_id="http_test_1",
        url="https://api.example.com/data",
        method="GET"
    )

    mock_response = AsyncMock()
    mock_response.status_code = 200
    mock_response.json = lambda: {"status": "ok", "items": [1, 2, 3]}
    mock_response.headers = {"content-type": "application/json"}

    with patch("httpx.AsyncClient.request", return_value=mock_response):
        result = await operator.run()
        assert result["status_code"] == 200
        assert result["response"] == {"status": "ok", "items": [1, 2, 3]}


@pytest.mark.asyncio
async def test_http_operator_unexpected_status_raises():
    operator = HttpOperator(
        task_id="http_test_fail",
        url="https://api.example.com/data",
        expected_status_codes=[200]
    )

    mock_response = AsyncMock()
    mock_response.status_code = 500
    mock_response.text = "Internal Server Error"
    mock_response.json.side_effect = Exception("Not JSON")

    with patch("httpx.AsyncClient.request", return_value=mock_response):
        with pytest.raises(OperatorExecutionError) as exc_info:
            await operator.run()
        assert "HTTP response status 500" in str(exc_info.value)
