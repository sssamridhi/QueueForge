# QueueForge — working agreement

Read `docs/01`–`docs/05` before changing anything. They are the design of record;
update them in the same change when behaviour diverges.

## Process
- Implement **one milestone at a time** from `docs/05-milestones.md`. Do not start
  the next milestone in the same change. Every milestone ships with its tests
  green (unit and integration).
- Before implementing any distributed behaviour (anything touching Redis, the
  claim protocol, leases, sweeps, shutdown), write out the race conditions and
  failure modes it introduces, referencing the R-numbers and crash-matrix rows in
  `docs/04-failure-and-retry-semantics.md`. Each named race gets a test.
- Every `UPDATE jobs SET status = ...` must carry the expected current status
  (and owner/attempt where applicable) in its `WHERE` clause. No exceptions.
- Publish to Redis first, then commit the `QUEUED` status. Ack only after the
  outcome commits.
- All time comparisons happen in SQL with `now()`; never compare an application
  clock to a stored timestamp.

## Layering (enforced by import-linter)
`domain` imports nothing from the project. `persistence`, `queue` → `domain`.
`services` → `persistence`, `queue`, `domain`. `api`, `worker`, `scheduler` →
everything below them. `cli` (the `queueforge` command) → everything below it
except `api`. Siblings in a layer never import each other. Only `cli` imports
`worker` or `scheduler`; nothing imports `api` or `cli`.

## Tests
- Integration tests use the `<db>_test` database and Redis DB 15, created on
  demand; they never touch development data. Anything under `tests/integration`
  is marked `integration` automatically.
- Log event names live in `queueforge/events.py`; tests assert on them.
- Record each milestone's race analysis and findings in
  `docs/06-implementation-notes.md` before implementing it.

## Environment
- Local Python is 3.10; write 3.10-compatible code (no `StrEnum`, no bare `Self`).
- Windows host with Docker Desktop. Integration tests need
  `docker compose up -d postgres redis`.
- Sync SQLAlchemy 2.0 + psycopg 3 and sync redis-py everywhere. FastAPI endpoints
  are plain `def`.
