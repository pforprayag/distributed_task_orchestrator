"""Slack/Webhook notification operator plugin."""

from typing import Any, Dict, Optional
import httpx
from taskflow.worker.operators.base import BaseOperator


class SlackWebhookOperator(BaseOperator):
    """Posts webhook notification messages to Slack, Discord, or Microsoft Teams."""

    def __init__(
        self,
        task_id: str,
        webhook_url: str,
        text: Optional[str] = None,
        blocks: Optional[Any] = None,
        headers: Optional[Dict[str, str]] = None,
        **kwargs
    ):
        super().__init__(task_id, **kwargs)
        self.webhook_url = webhook_url
        self.text = text
        self.blocks = blocks
        self.headers = headers or {"Content-Type": "application/json"}

    async def execute(self, context: Dict[str, Any]) -> Dict[str, Any]:
        payload: Dict[str, Any] = {}
        if self.text:
            payload["text"] = self.text
        if self.blocks:
            payload["blocks"] = self.blocks

        async with httpx.AsyncClient(timeout=10.0) as client:
            try:
                response = await client.post(self.webhook_url, json=payload, headers=self.headers)
                return {
                    "status_code": response.status_code,
                    "response_text": response.text[:200],
                    "success": 200 <= response.status_code < 300
                }
            except Exception as e:
                # For webhook notifications, capture error in output
                return {
                    "status_code": 0,
                    "error": str(e),
                    "success": False
                }
