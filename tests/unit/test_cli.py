"""Unit tests for TaskFlow CLI."""

from unittest.mock import patch
import pytest
from taskflow.cli import main


def test_cli_version(capsys):
    with patch("sys.argv", ["taskflow", "version"]):
        main()
        captured = capsys.readouterr()
        assert "TaskFlow version 0.1.0" in captured.out


def test_cli_no_args_shows_banner(capsys):
    with patch("sys.argv", ["taskflow"]), pytest.raises(SystemExit):
        main()
        captured = capsys.readouterr()
        assert "Distributed Task Orchestrator" in captured.out
