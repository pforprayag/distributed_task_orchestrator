"""Dynamic Plugin Registry discovering and loading custom operator classes."""

import inspect
from typing import Any, Dict, List, Optional, Type
from taskflow.plugins.email_operator import EmailOperator
from taskflow.plugins.slack_operator import SlackWebhookOperator
from taskflow.plugins.sql_operator import SqlOperator
from taskflow.worker.operators.base import BaseOperator
from taskflow.worker.operators.bash_operator import BashOperator
from taskflow.worker.operators.http_operator import HttpOperator
from taskflow.worker.operators.python_operator import PythonOperator


class PluginRegistry:
    """Registry maintaining available operator classes and schemas."""

    def __init__(self):
        self._operators: Dict[str, Type[BaseOperator]] = {}
        self.register_builtin_operators()

    def register_builtin_operators(self):
        """Registers default built-in core and plugin operators."""
        self._operators["PythonOperator"] = PythonOperator
        self._operators["BashOperator"] = BashOperator
        self._operators["HttpOperator"] = HttpOperator
        self._operators["SqlOperator"] = SqlOperator
        self._operators["EmailOperator"] = EmailOperator
        self._operators["SlackWebhookOperator"] = SlackWebhookOperator

    def register_operator(self, name: str, operator_cls: Type[BaseOperator]):
        """Registers a custom operator class."""
        if not issubclass(operator_cls, BaseOperator):
            raise TypeError(f"Operator '{name}' must inherit from BaseOperator.")
        self._operators[name] = operator_cls

    def get_operator(self, name: str) -> Optional[Type[BaseOperator]]:
        """Retrieves an operator class by name."""
        return self._operators.get(name)

    def list_operators(self) -> List[Dict[str, Any]]:
        """Lists all registered operators and their constructor parameter signatures."""
        info = []
        for name, cls in self._operators.items():
            sig = inspect.signature(cls.__init__)
            params = [
                {
                    "name": p.name,
                    "default": str(p.default) if p.default != inspect.Parameter.empty else None,
                    "required": p.default == inspect.Parameter.empty
                }
                for p in sig.parameters.values()
                if p.name not in ("self", "args", "kwargs")
            ]
            info.append({
                "operator_type": name,
                "module": cls.__module__,
                "parameters": params,
                "doc": (cls.__doc__ or "").strip()
            })
        return info


# Global singleton instance
plugin_registry = PluginRegistry()
