# ADR 0010: Liveness files as health checks for workers and schedulers

Status: accepted (M5)

## Context

Compose (and any orchestrator) needs to know a worker or scheduler is alive.
Neither serves HTTP, and adding a server to each just for a probe adds a port,
a thread and a failure mode.

## Decision

With `LIVENESS_FILE` set (the image sets `/tmp/queueforge.alive`), the worker's
heartbeat thread touches the file after every beat and the scheduler after every
tick, whether or not the database answered. `python -m queueforge.healthcheck
FILE MAX_AGE` fails when the file is older than `MAX_AGE` seconds. It imports
nothing else from the project.

## Consequences

- The check means "the loop is turning", not "the dependencies are up". A
  Postgres outage does not mark every worker unhealthy at once, so an
  orchestrator that restarts unhealthy containers does not churn the fleet while
  the database is the problem. `/health` on the API reports dependencies.
- A worker that cannot register at startup never writes the file, and turns
  unhealthy after the start period.
- The check compares a file's mtime with the same container's clock, so ADR 0005
  is not at stake.

Source: [docs/06](../06-implementation-notes.md) M5.
