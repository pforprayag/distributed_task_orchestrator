"""PythonOperator for executing Python scripts and functions."""

import asyncio
import io
import sys
import traceback
from typing import Any, Callable, Dict, Optional
from taskflow.core.exceptions import OperatorExecutionError
from taskflow.worker.operators.base import BaseOperator, LogCallbackType


class PythonOperator(BaseOperator):
    """Executes Python code or functions and captures output."""

    def __init__(
        self,
        task_id: str,
        script: Optional[str] = None,
        python_callable: Optional[Callable[..., Any]] = None,
        op_kwargs: Optional[Dict[str, Any]] = None,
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
        self.script = script or self.input_payload.get("script") or self.input_payload.get("code")
        self.python_callable = python_callable
        self.op_kwargs = op_kwargs or self.input_payload.get("op_kwargs", {})

        if not self.script and not self.python_callable:
            raise OperatorExecutionError("PythonOperator requires either 'script' or 'python_callable'.")

    async def execute(self, context: Dict[str, Any]) -> Dict[str, Any]:
        """
        Executes python callable or evaluates script in safe execution context.
        """
        # Merge context and input parameters
        exec_scope: Dict[str, Any] = {
            "context": context,
            "params": self.input_payload,
            "kwargs": self.op_kwargs,
            "result": None,
            "output": {}
        }

        if self.python_callable:
            await self.log("Calling python callable...")
            if asyncio.iscoroutinefunction(self.python_callable):
                res = await self.python_callable(**self.op_kwargs)
            elif callable(self.python_callable):
                res = await asyncio.to_thread(self.python_callable, **self.op_kwargs)
            else:
                raise OperatorExecutionError("python_callable must be callable.")
            return res if isinstance(res, dict) else {"result": res}

        if self.script:
            await self.log("Executing inline Python script...")
            
            def run_script():
                stdout_buffer = io.StringIO()
                old_stdout = sys.stdout
                try:
                    sys.stdout = stdout_buffer
                    exec(self.script, globals(), exec_scope)
                finally:
                    sys.stdout = old_stdout
                return stdout_buffer.getvalue()

            try:
                output_str = await asyncio.to_thread(run_script)
            except Exception as e:
                tb = traceback.format_exc()
                await self.log(f"Script execution error: {tb}", level="ERROR")
                raise OperatorExecutionError(f"Python script execution failed: {str(e)}") from e

            if output_str:
                for line in output_str.strip().split("\n"):
                    if line:
                        await self.log(line)

            # Collect results from script scope
            result = exec_scope.get("result")
            output_dict = exec_scope.get("output", {})

            if isinstance(output_dict, dict) and output_dict:
                return output_dict
            elif result is not None:
                return {"result": result}
            else:
                return {"status": "success", "stdout": output_str.strip()}

        return {"status": "success"}
