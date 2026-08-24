"""Base Operator abstract class."""

import asyncio
from abc import ABC, abstractmethod
from typing import Any, Callable, Coroutine, Dict, Optional
from taskflow.core.exceptions import OperatorExecutionError

LogCallbackType = Callable[[str, str], Coroutine[Any, Any, None]]


class BaseOperator(ABC):
    """Abstract base class for all TaskFlow operators."""

    def __init__(
        self,
        task_id: str,
        timeout_seconds: int = 300,
        input_payload: Optional[Dict[str, Any]] = None,
        log_callback: Optional[LogCallbackType] = None,
        **kwargs
    ):
        self.task_id = task_id
        self.timeout_seconds = timeout_seconds
        self.input_payload = input_payload or {}
        self.log_callback = log_callback
        self.extra_kwargs = kwargs

    async def log(self, message: str, level: str = "INFO"):
        """Emits an execution log line."""
        if self.log_callback:
            try:
                await self.log_callback(level, message)
            except Exception:
                pass

    @abstractmethod
    async def execute(self, context: Dict[str, Any]) -> Dict[str, Any]:
        """
        Operator specific execution logic. Must be overridden by subclasses.
        Returns a dictionary representing the output payload.
        """
        raise NotImplementedError("Subclasses must implement execute()")

    async def run(self, context: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
        """
        Executes the operator with timeout enforcement.
        """
        ctx = context or {}
        await self.log(f"Starting execution of task '{self.task_id}' (Timeout: {self.timeout_seconds}s)")
        try:
            output = await asyncio.wait_for(
                self.execute(ctx),
                timeout=float(self.timeout_seconds)
            )
            await self.log(f"Task '{self.task_id}' finished successfully.")
            return output if isinstance(output, dict) else {"result": output}
        except asyncio.TimeoutError:
            err_msg = f"Task '{self.task_id}' timed out after {self.timeout_seconds} seconds."
            await self.log(err_msg, level="ERROR")
            raise OperatorExecutionError(err_msg)
        except Exception as e:
            err_msg = f"Task '{self.task_id}' failed with error: {str(e)}"
            await self.log(err_msg, level="ERROR")
            raise OperatorExecutionError(err_msg) from e
