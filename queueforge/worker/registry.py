"""Handler registry: ``@job_handler("send_email")`` binds a job type to a function.

A handler takes ``(payload, ctx)`` and returns a JSON-serialisable result (at most
64 KiB) or None. It must be idempotent on ``ctx.job_id``: delivery is
at-least-once (docs/04 section 4.2). Raise ``NonRetryableError`` when the input
itself is bad; any other exception counts as retryable.
"""

from __future__ import annotations

import importlib
from collections.abc import Callable, Sequence
from typing import Any

from queueforge.domain.errors import UnknownJobTypeError
from queueforge.worker.context import JobContext

Handler = Callable[[dict[str, Any], JobContext], Any]


class HandlerRegistry:
    def __init__(self) -> None:
        self._handlers: dict[str, Handler] = {}

    def register(self, job_type: str, handler: Handler, *, replace: bool = False) -> None:
        if job_type in self._handlers and not replace:
            raise ValueError(f"a handler for {job_type!r} is already registered")
        self._handlers[job_type] = handler

    def handler(self, job_type: str) -> Callable[[Handler], Handler]:
        def decorate(fn: Handler) -> Handler:
            self.register(job_type, fn)
            return fn

        return decorate

    def get(self, job_type: str) -> Handler:
        try:
            return self._handlers[job_type]
        except KeyError:
            raise UnknownJobTypeError(job_type) from None

    def names(self) -> list[str]:
        return sorted(self._handlers)

    def __contains__(self, job_type: object) -> bool:
        return job_type in self._handlers


default_registry = HandlerRegistry()


def job_handler(job_type: str) -> Callable[[Handler], Handler]:
    """Register the decorated function in the default registry."""
    return default_registry.handler(job_type)


def load_handler_modules(modules: Sequence[str]) -> None:
    """Import each module so its ``@job_handler`` decorators run."""
    for module in modules:
        importlib.import_module(module)
