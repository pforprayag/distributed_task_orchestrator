"""Lifecycle callback hooks engine executing actions on task success, retry, or failure."""

import asyncio
from typing import Any, Dict, Optional
import httpx


async def execute_lifecycle_hook(
    hook_name: str,
    callback_config: Optional[Dict[str, Any]],
    context: Dict[str, Any]
) -> Optional[Dict[str, Any]]:
    """
    Executes a lifecycle hook (e.g. webhook alert, script, or custom notification).
    :param hook_name: 'on_failure_callback', 'on_success_callback', or 'on_retry_callback'
    :param callback_config: Dict specifying hook type and arguments (e.g. {"webhook_url": "...", "text": "..."})
    :param context: Execution context containing task_id, run_id, error_message, etc.
    """
    if not callback_config or not isinstance(callback_config, dict):
        return None

    hook_type = callback_config.get("type", "webhook")

    if hook_type == "webhook":
        url = callback_config.get("url") or callback_config.get("webhook_url")
        if not url:
            return None

        payload = {
            "event": hook_name,
            "task_id": context.get("task_id"),
            "dag_id": context.get("dag_id"),
            "run_id": context.get("dag_run_id"),
            "try_number": context.get("try_number"),
            "error_message": context.get("error_message"),
            "custom_message": callback_config.get("message")
        }

        try:
            async with httpx.AsyncClient(timeout=5.0) as client:
                res = await client.post(url, json=payload)
                return {"status_code": res.status_code, "success": res.is_success}
        except Exception as e:
            return {"error": str(e), "success": False}

    elif hook_type == "script":
        script_code = callback_config.get("script")
        if script_code:
            loc = {"context": context, "result": {}}
            try:
                exec(script_code, {}, loc)
                return loc.get("result")
            except Exception as e:
                return {"error": str(e)}

    return None
