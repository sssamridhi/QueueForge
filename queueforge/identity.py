"""Process identities for workers and schedulers.

``{hostname}-{pid}-{8 hex}``: the random suffix keeps a restarted process with
the same PID from colliding with its previous incarnation (R12). At most 128
characters, the width of ``workers.id``.
"""

from __future__ import annotations

import os
import secrets
import socket


def make_process_id(hostname: str | None = None, pid: int | None = None) -> str:
    host = (hostname or socket.gethostname())[:100]
    return f"{host}-{pid if pid is not None else os.getpid()}-{secrets.token_hex(4)}"
