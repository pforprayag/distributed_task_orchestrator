"""Email alert and notification operator plugin."""

from typing import Any, Dict, List, Optional
from taskflow.worker.operators.base import BaseOperator


class EmailOperator(BaseOperator):
    """Sends email notifications upon workflow execution events."""

    def __init__(
        self,
        task_id: str,
        to: str,
        subject: str,
        html_content: Optional[str] = None,
        text_content: Optional[str] = None,
        **kwargs
    ):
        super().__init__(task_id, **kwargs)
        self.to = to
        self.subject = subject
        self.html_content = html_content
        self.text_content = text_content

    async def execute(self, context: Dict[str, Any]) -> Dict[str, Any]:
        # Simulated async SMTP dispatch
        recipient = self.to
        subj = self.subject
        body = self.html_content or self.text_content or "No content"

        # Log simulated dispatch
        print(f"[EmailOperator] Dispatched email to {recipient} | Subject: {subj}")

        return {
            "status": "sent",
            "to": recipient,
            "subject": subj,
            "body_length": len(body)
        }
