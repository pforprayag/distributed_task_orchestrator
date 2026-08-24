"""HttpOperator for executing asynchronous HTTP requests."""

from typing import Any, Dict, List, Optional, Union
import httpx
from taskflow.core.exceptions import OperatorExecutionError
from taskflow.worker.operators.base import BaseOperator, LogCallbackType


class HttpOperator(BaseOperator):
    """Executes asynchronous HTTP requests and validates responses."""

    def __init__(
        self,
        task_id: str,
        url: Optional[str] = None,
        method: str = "GET",
        headers: Optional[Dict[str, str]] = None,
        json_data: Optional[Any] = None,
        params: Optional[Dict[str, Any]] = None,
        expected_status_codes: Optional[List[int]] = None,
        timeout_seconds: int = 300,
        input_payload: Optional[Dict[str, Any]] = None,
        log_callback: Optional[LogCallbackType] = None,
        **kwargs
    ):
        super().__init__(
            task_id=task_id,
            timeout_seconds=timeout_seconds,
            input_payload=input_payload,
            log_callback=log_callback,
            **kwargs
        )
        self.url = url or self.input_payload.get("url")
        self.method = (method or self.input_payload.get("method", "GET")).upper()
        self.headers = headers or self.input_payload.get("headers", {})
        self.json_data = json_data or self.input_payload.get("json") or self.input_payload.get("data")
        self.params = params or self.input_payload.get("params", {})
        self.expected_status_codes = expected_status_codes or self.input_payload.get(
            "expected_status_codes",
            [200, 201, 202, 204]
        )

        if not self.url:
            raise OperatorExecutionError("HttpOperator requires a non-empty 'url'.")

    async def execute(self, context: Dict[str, Any]) -> Dict[str, Any]:
        """
        Executes HTTP call via httpx.
        """
        await self.log(f"Executing {self.method} request to {self.url}")

        async with httpx.AsyncClient(timeout=float(self.timeout_seconds)) as client:
            try:
                response = await client.request(
                    method=self.method,
                    url=self.url,
                    headers=self.headers,
                    params=self.params,
                    json=self.json_data if isinstance(self.json_data, (dict, list)) else None,
                    content=self.json_data if isinstance(self.json_data, (str, bytes)) else None
                )
            except Exception as e:
                err_msg = f"HTTP request to {self.url} failed: {str(e)}"
                await self.log(err_msg, level="ERROR")
                raise OperatorExecutionError(err_msg) from e

            await self.log(f"Received HTTP status code {response.status_code}")

            if response.status_code not in self.expected_status_codes:
                err_msg = (
                    f"HTTP response status {response.status_code} not in expected "
                    f"status codes {self.expected_status_codes}. Body: {response.text[:200]}"
                )
                await self.log(err_msg, level="ERROR")
                raise OperatorExecutionError(err_msg)

            # Parse response payload
            try:
                response_json = response.json()
            except Exception:
                response_json = None

            return {
                "status_code": response.status_code,
                "response": response_json or response.text,
                "headers": dict(response.headers)
            }
