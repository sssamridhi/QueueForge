"""Application services: use cases that coordinate persistence and the queue.

Sits between the entrypoints (api, worker, scheduler) and the adapters
(persistence, queue). The API and the scheduler both need "publish, then mark
QUEUED"; the import contract forbids them sharing code directly, so it lives here.
"""
