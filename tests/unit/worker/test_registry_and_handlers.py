from __future__ import annotations

import threading
import uuid
from typing import Any

import pytest

from queueforge.domain.errors import NonRetryableError, RetryableError, UnknownJobTypeError
from queueforge.worker import builtin_handlers
from queueforge.worker.context import JobContext
from queueforge.worker.registry import HandlerRegistry, default_registry, load_handler_modules


def ctx(attempt: int = 1, lease_lost: threading.Event | None = None) -> JobContext:
    return JobContext(
        job_id=uuid.uuid4(),
        job_type="t",
        queue="default",
        attempt=attempt,
        max_attempts=5,
        worker_id="w",
        lease_lost=lease_lost or threading.Event(),
        log=None,
    )


def test_registry_registers_looks_up_and_refuses_duplicates() -> None:
    registry = HandlerRegistry()

    @registry.handler("a")
    def a(payload: dict[str, Any], c: JobContext) -> int:
        return 1

    assert registry.get("a") is a
    assert "a" in registry
    assert registry.names() == ["a"]
    with pytest.raises(ValueError, match="already registered"):
        registry.register("a", a)
    registry.register("a", a, replace=True)


def test_unknown_job_type_is_a_non_retryable_error() -> None:
    with pytest.raises(UnknownJobTypeError) as info:
        HandlerRegistry().get("nope")
    assert isinstance(info.value, NonRetryableError)
    assert info.value.job_type == "nope"


def test_builtin_handlers_are_in_the_default_registry() -> None:
    load_handler_modules(["queueforge.worker.builtin_handlers"])
    assert {"echo", "sleep", "fail", "flaky"} <= set(default_registry.names())


def test_load_handler_modules_reports_missing_modules() -> None:
    with pytest.raises(ModuleNotFoundError):
        load_handler_modules(["queueforge.no_such_module"])


def test_echo_returns_its_payload() -> None:
    assert builtin_handlers.echo({"a": [1]}, ctx()) == {"a": [1]}


def test_sleep_sleeps_and_stops_early_when_the_lease_is_lost() -> None:
    assert builtin_handlers.sleep({"seconds": 0}, ctx()) == {
        "slept_seconds": 0.0,
        "interrupted": False,
    }
    lost = threading.Event()
    lost.set()
    assert builtin_handlers.sleep({"seconds": 60}, ctx(lease_lost=lost))["interrupted"] is True


@pytest.mark.parametrize(
    "payload", [{"seconds": -1}, {"seconds": 301}, {"seconds": "5"}, {"seconds": True}]
)
def test_sleep_rejects_bad_input_as_non_retryable(payload: dict[str, Any]) -> None:
    with pytest.raises(NonRetryableError):
        builtin_handlers.sleep(payload, ctx())


def test_fail_raises_the_requested_kind() -> None:
    with pytest.raises(RetryableError, match="requested failure"):
        builtin_handlers.fail({}, ctx())
    with pytest.raises(NonRetryableError, match="bad"):
        builtin_handlers.fail({"retryable": False, "message": "bad"}, ctx())


def test_flaky_fails_the_planned_number_of_times() -> None:
    with pytest.raises(RetryableError, match="planned failure 2 of 2"):
        builtin_handlers.flaky({"fail_times": 2}, ctx(attempt=2))
    assert builtin_handlers.flaky({"fail_times": 2}, ctx(attempt=3)) == {"succeeded_on_attempt": 3}
