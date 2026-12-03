# ADR 0008: Synchronous SQLAlchemy and redis-py, with threads

Status: accepted (M0)

## Context

Handlers are arbitrary user code, usually blocking. The API, worker and scheduler
share persistence and queue code.

## Decision

Synchronous SQLAlchemy 2.0 with psycopg 3, and synchronous redis-py, everywhere.
FastAPI endpoints are plain `def`, run in its thread pool. The worker's heartbeat
and lease keeper are threads with their own sessions.

## Consequences

- One engine type and one style of test. No `run_in_executor` around handlers.
- The API serves one request per thread and its CPU work holds the GIL, so one
  API process uses at most one core. Scale it with processes (uvicorn's
  `WEB_CONCURRENCY`, 2 in Compose) or replicas, not threads (docs/06 M5).

Source: [docs/01](../01-architecture.md) section 1.5.
