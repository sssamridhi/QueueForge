from __future__ import annotations

import io
import json
import logging

import structlog

from queueforge.logging import configure_logging


def _lines(buffer: io.StringIO) -> list[dict[str, object]]:
    return [json.loads(line) for line in buffer.getvalue().splitlines() if line.strip()]


def test_json_event_carries_standard_fields_and_bound_context() -> None:
    buffer = io.StringIO()
    configure_logging("INFO", "json", stream=buffer)
    structlog.contextvars.bind_contextvars(job_id="job-1", worker_id="w-1")

    structlog.get_logger("queueforge.worker").info("job.claimed", attempt=2)

    (record,) = _lines(buffer)
    assert record["event"] == "job.claimed"
    assert record["level"] == "info"
    assert record["logger"] == "queueforge.worker"
    assert record["attempt"] == 2
    assert record["job_id"] == "job-1"
    assert record["worker_id"] == "w-1"
    assert isinstance(record["timestamp"], str)
    assert record["timestamp"].endswith("Z")


def test_stdlib_loggers_are_rendered_through_the_same_json_pipeline() -> None:
    buffer = io.StringIO()
    configure_logging("INFO", "json", stream=buffer)
    structlog.contextvars.bind_contextvars(job_id="job-2")

    logging.getLogger("uvicorn.error").warning("worker %s exited", 7)

    (record,) = _lines(buffer)
    assert record["event"] == "worker 7 exited"
    assert record["level"] == "warning"
    assert record["logger"] == "uvicorn.error"
    assert record["job_id"] == "job-2"


def test_events_below_the_configured_level_are_dropped() -> None:
    buffer = io.StringIO()
    configure_logging("WARNING", "json", stream=buffer)

    structlog.get_logger("t").info("job.claimed")
    logging.getLogger("sqlalchemy").info("SELECT 1")
    structlog.get_logger("t").warning("job.lease_lost")

    events = [record["event"] for record in _lines(buffer)]
    assert events == ["job.lease_lost"]


def test_exceptions_are_rendered_into_the_json_record() -> None:
    buffer = io.StringIO()
    configure_logging("INFO", "json", stream=buffer)
    log = structlog.get_logger("t")

    try:
        raise ZeroDivisionError("boom")
    except ZeroDivisionError:
        log.exception("job.failed")

    (record,) = _lines(buffer)
    assert record["event"] == "job.failed"
    assert record["level"] == "error"
    assert "ZeroDivisionError: boom" in str(record["exception"])


def test_console_format_is_human_readable() -> None:
    buffer = io.StringIO()
    configure_logging("INFO", "console", stream=buffer)

    structlog.get_logger("t").info("job.succeeded", job_id="job-3")

    output = buffer.getvalue()
    assert "job.succeeded" in output
    assert "job_id" in output
    assert not output.lstrip().startswith("{")


def test_reconfiguring_replaces_only_our_handler() -> None:
    root = logging.getLogger()
    foreign = logging.NullHandler()
    root.addHandler(foreign)
    try:
        configure_logging("INFO", "json", stream=io.StringIO())
        configure_logging("INFO", "json", stream=io.StringIO())

        ours = [h for h in root.handlers if getattr(h, "_queueforge_handler", False)]
        assert len(ours) == 1
        assert foreign in root.handlers
    finally:
        root.removeHandler(foreign)
