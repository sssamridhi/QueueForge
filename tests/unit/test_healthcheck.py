"""The liveness file behind the worker and scheduler health checks (docs/06 M5)."""

from __future__ import annotations

import os
import time
from pathlib import Path

import pytest

from queueforge import healthcheck


def test_touch_creates_the_file_and_refreshes_it(tmp_path: Path) -> None:
    alive = tmp_path / "alive"
    healthcheck.touch(str(alive))
    assert alive.exists()
    os.utime(alive, (time.time() - 100, time.time() - 100))

    healthcheck.touch(str(alive))

    age = healthcheck.age_seconds(str(alive))
    assert age is not None
    assert age < 5


def test_touch_without_a_path_does_nothing() -> None:
    healthcheck.touch(None)
    healthcheck.touch("")


def test_touch_never_raises(tmp_path: Path) -> None:
    # Unwritable: shows up as a failing check, never as a crashed worker.
    healthcheck.touch(str(tmp_path / "no-such-dir" / "alive"))


def test_a_fresh_file_is_healthy(tmp_path: Path) -> None:
    alive = tmp_path / "alive"
    healthcheck.touch(str(alive))
    assert healthcheck.main([str(alive), "30"]) == 0


def test_a_stale_file_is_unhealthy(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    alive = tmp_path / "alive"
    healthcheck.touch(str(alive))
    os.utime(alive, (time.time() - 120, time.time() - 120))

    assert healthcheck.main([str(alive), "30"]) == 1
    assert "last touched 120s ago, limit 30s" in capsys.readouterr().err


def test_a_missing_file_is_unhealthy(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    assert healthcheck.main([str(tmp_path / "never"), "30"]) == 1
    assert "not written yet" in capsys.readouterr().err


@pytest.mark.parametrize("argv", [[], ["file"], ["file", "soon"], ["file", "30", "extra"]])
def test_usage_errors_exit_2(argv: list[str]) -> None:
    assert healthcheck.main(argv) == 2
