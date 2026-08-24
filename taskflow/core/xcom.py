"""Inter-task data passing (XCom) and dynamic template payload resolution."""

import re
from typing import Any, Dict, List, Optional
from taskflow.database.models import TaskInstanceModel

TEMPLATE_PATTERN = re.compile(r"\{\{\s*upstream\.([a-zA-Z0-9_\-]+)\.([a-zA-Z0-9_\-]+)\s*\}\}")


def resolve_upstream_outputs(upstream_tasks: List[TaskInstanceModel]) -> Dict[str, Dict[str, Any]]:
    """
    Extracts output payloads from parent tasks mapped by task_id.
    Example return: {"extract": {"file_path": "/tmp/data.csv", "count": 100}}
    """
    outputs: Dict[str, Dict[str, Any]] = {}
    for task in upstream_tasks:
        if task.output_payload and isinstance(task.output_payload, dict):
            outputs[task.task_id] = task.output_payload
    return outputs


def render_template_value(val: Any, upstream_outputs: Dict[str, Dict[str, Any]]) -> Any:
    """
    Recursively evaluates and replaces {{ upstream.task_id.key }} template placeholders.
    """
    if isinstance(val, str):
        matches = TEMPLATE_PATTERN.findall(val)
        if not matches:
            return val

        # Exact match single substitution (preserves native type if entire string is template)
        single_full_match = re.fullmatch(r"\{\{\s*upstream\.([a-zA-Z0-9_\-]+)\.([a-zA-Z0-9_\-]+)\s*\}\}", val)
        if single_full_match:
            parent_task, key = single_full_match.groups()
            return upstream_outputs.get(parent_task, {}).get(key, val)

        # Substring replacement within string
        result_str = val
        for parent_task, key in matches:
            replacement = str(upstream_outputs.get(parent_task, {}).get(key, ""))
            pattern_str = r"\{\{\s*upstream\." + re.escape(parent_task) + r"\." + re.escape(key) + r"\s*\}\}"
            result_str = re.sub(pattern_str, replacement, result_str)
        return result_str

    elif isinstance(val, dict):
        return {k: render_template_value(v, upstream_outputs) for k, v in val.items()}

    elif isinstance(val, list):
        return [render_template_value(item, upstream_outputs) for item in val]

    return val


def render_template_payload(
    input_payload: Dict[str, Any],
    upstream_outputs: Dict[str, Dict[str, Any]]
) -> Dict[str, Any]:
    """
    Renders input payload and attaches upstream_outputs into the payload.
    """
    rendered = render_template_value(input_payload or {}, upstream_outputs)
    if not isinstance(rendered, dict):
        rendered = {"data": rendered}
    rendered["_upstream_outputs"] = upstream_outputs
    return rendered
