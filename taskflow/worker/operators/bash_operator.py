"""BashOperator for executing shell commands in isolated subprocesses."""

import asyncio
from typing import Any, Dict, Optional
from taskflow.core.exceptions import OperatorExecutionError
from taskflow.worker.operators.base import BaseOperator, LogCallbackType


class BashOperator(BaseOperator):
    """Executes shell commands in a subprocess with line-by-line log streaming."""

    def __init__(
        self,
        task_id: str,
        command: Optional[str] = None,
        env: Optional[Dict[str, str]] = None,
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
        self.command = command or self.input_payload.get("command")
        self.env = env or self.input_payload.get("env")

        if not self.command:
            raise OperatorExecutionError("BashOperator requires a non-empty 'command'.")

    async def execute(self, context: Dict[str, Any]) -> Dict[str, Any]:
        """
        Spawns async subprocess and streams output.
        """
        await self.log(f"Spawning shell subprocess: {self.command}")

        process = await asyncio.create_subprocess_shell(
            self.command,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            env=self.env
        )

        stdout_lines = []
        stderr_lines = []

        async def read_stream(stream, is_stderr: bool = False):
            while True:
                line = await stream.readline()
                if not line:
                    break
                decoded = line.decode("utf-8", errors="replace").rstrip("\r\n")
                if is_stderr:
                    stderr_lines.append(decoded)
                    await self.log(decoded, level="WARN")
                else:
                    stdout_lines.append(decoded)
                    await self.log(decoded, level="INFO")

        # Read both stdout and stderr concurrently
        await asyncio.gather(
            read_stream(process.stdout, is_stderr=False),
            read_stream(process.stderr, is_stderr=True)
        )

        exit_code = await process.wait()

        if exit_code != 0:
            err_msg = f"Command failed with exit code {exit_code}. Stderr: {' '.join(stderr_lines)}"
            await self.log(err_msg, level="ERROR")
            raise OperatorExecutionError(err_msg)

        return {
            "exit_code": exit_code,
            "stdout": "\n".join(stdout_lines),
            "stderr": "\n".join(stderr_lines)
        }
