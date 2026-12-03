"""Every log event name comes from ``queueforge.events`` (CLAUDE.md, docs/04 section 4.9)."""

from __future__ import annotations

import ast
import re
from pathlib import Path

import queueforge
from queueforge import events

PACKAGE = Path(queueforge.__file__).parent
LOG_METHODS = {"debug", "info", "warning", "error", "exception", "critical"}
LOGGER_NAMES = {"log", "logger", "bound", "_log"}  # `log.info`, `self._log.warning`, ...


def _is_logger(node: ast.expr) -> bool:
    if isinstance(node, ast.Name):
        return node.id in LOGGER_NAMES
    return isinstance(node, ast.Attribute) and node.attr in LOGGER_NAMES


def test_no_log_call_spells_its_event_name_as_a_literal() -> None:
    offenders = []
    for path in sorted(PACKAGE.rglob("*.py")):
        for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
            if (
                isinstance(node, ast.Call)
                and isinstance(node.func, ast.Attribute)
                and node.func.attr in LOG_METHODS
                and _is_logger(node.func.value)
                and node.args
                and isinstance(node.args[0], ast.Constant)
                and isinstance(node.args[0].value, str)
            ):
                offenders.append(f"{path.relative_to(PACKAGE.parent)}:{node.lineno}")
    assert offenders == []


def test_event_names_are_unique_and_namespaced() -> None:
    names = [value for key, value in vars(events).items() if key.isupper()]
    assert len(names) == len(set(names))
    assert [name for name in names if not re.fullmatch(r"[a-z]+\.[a-z_]+", name)] == []
