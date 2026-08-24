"""Plugins package for TaskFlow."""

from taskflow.plugins.email_operator import EmailOperator
from taskflow.plugins.registry import PluginRegistry, plugin_registry
from taskflow.plugins.slack_operator import SlackWebhookOperator
from taskflow.plugins.sql_operator import SqlOperator

__all__ = [
    "SqlOperator",
    "EmailOperator",
    "SlackWebhookOperator",
    "PluginRegistry",
    "plugin_registry",
]
