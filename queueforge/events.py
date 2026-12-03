"""Structured log event names (docs/04 section 4.9).

Plain string constants rather than an Enum so they render identically in every
log format and Python version. Tests assert on these names.
"""

from __future__ import annotations

API_STARTED = "api.started"
API_STOPPED = "api.stopped"
API_DATABASE_UNAVAILABLE = "api.database_unavailable"

JOB_SUBMITTED = "job.submitted"
JOB_IDEMPOTENT_REPLAY = "job.idempotent_replay"
JOB_IDEMPOTENCY_KEY_REUSED = "job.idempotency_key_reused"
JOB_ENQUEUED = "job.enqueued"
JOB_ENQUEUE_DEFERRED = "job.enqueue_deferred"
JOB_MISSING = "job.missing"
JOB_OUTCOME_ABANDONED = "job.outcome_abandoned"
JOB_CLAIMED = "job.claimed"
JOB_SUCCEEDED = "job.succeeded"
JOB_FAILED = "job.failed"
JOB_RETRY_SCHEDULED = "job.retry_scheduled"
JOB_DEAD_LETTERED = "job.dead_lettered"
JOB_LEASE_LOST = "job.lease_lost"
JOB_LEASE_EXPIRED = "job.lease_expired"
JOB_DUPLICATE_DELIVERY = "job.duplicate_delivery"
JOB_STALE_DELIVERY = "job.stale_delivery"
JOB_CLAIM_ABANDONED = "job.claim_abandoned"

WORKER_STARTED = "worker.started"
WORKER_HEARTBEAT = "worker.heartbeat"
WORKER_DRAINING = "worker.draining"
WORKER_STOPPED = "worker.stopped"
WORKER_REVIVED = "worker.revived"
WORKER_MARKED_DEAD = "worker.marked_dead"
WORKER_CONSUMER_KEPT = "worker.consumer_kept"
WORKER_CONSUMER_REMOVE_FAILED = "worker.consumer_remove_failed"
WORKER_DEREGISTER_FAILED = "worker.deregister_failed"
WORKER_DRAIN_MARK_FAILED = "worker.drain_mark_failed"
WORKER_HARD_EXIT = "worker.hard_exit"
WORKER_ROW_MISSING = "worker.row_missing"
WORKER_START_RETRY = "worker.start_retry"
WORKER_STOP_REQUESTED = "worker.stop_requested"

SCHEDULER_STARTED = "scheduler.started"
SCHEDULER_STOPPED = "scheduler.stopped"
SCHEDULER_TICK = "scheduler.tick"
SCHEDULER_SWEPT = "scheduler.swept"
SCHEDULER_SWEEP_DEFERRED = "scheduler.sweep_deferred"
SCHEDULER_RECLAIMED = "scheduler.reclaimed"
SCHEDULER_STOP_REQUESTED = "scheduler.stop_requested"

REDIS_RECONNECT = "redis.reconnect"
QUEUE_ACK_FAILED = "queue.ack_failed"
QUEUE_GROUPS_RECREATED = "queue.groups_recreated"
QUEUE_MALFORMED_MESSAGE = "queue.malformed_message"
QUEUE_PENDING_TRIMMED = "queue.pending_trimmed"
CONSUMER_PRUNED = "queue.consumer_pruned"
DB_RETRY = "db.retry"

MIGRATIONS_APPLIED = "db.migrations_applied"

PURGE_BATCH = "purge.batch"
PURGE_COMPLETED = "purge.completed"
