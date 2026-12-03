"""The `queueforge` command: dispatch, and purge's argument checks (docs/06 M5)."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import timedelta

import pytest

from queueforge import __version__, cli
from queueforge.domain.job import JobStatus
from queueforge.services.maintenance import MIN_RETENTION, PurgeRequest, parse_age


def test_no_arguments_prints_the_commands(capsys: pytest.CaptureFixture[str]) -> None:
    assert cli.main([]) == 0
    out = capsys.readouterr().out
    for name in ("worker", "scheduler", "migrate", "purge"):
        assert f"  {name}" in out


def test_version(capsys: pytest.CaptureFixture[str]) -> None:
    assert cli.main(["--version"]) == 0
    assert capsys.readouterr().out == f"queueforge {__version__}\n"


def test_an_unknown_command_exits_2(capsys: pytest.CaptureFixture[str]) -> None:
    assert cli.main(["frobnicate"]) == 2
    assert "unknown command 'frobnicate'" in capsys.readouterr().err


def test_a_command_gets_the_rest_of_the_arguments(monkeypatch: pytest.MonkeyPatch) -> None:
    received: list[Sequence[str]] = []

    def fake(argv: Sequence[str]) -> int:
        received.append(list(argv))
        return 7

    monkeypatch.setitem(cli.COMMANDS, "worker", ("fake", fake))
    assert cli.main(["worker", "--queues", "a,b"]) == 7
    assert received == [["--queues", "a,b"]]


@pytest.mark.parametrize(
    ("argv", "message"),
    [
        ([], "--older-than"),
        (["--older-than", "59m"], "at least 1h"),
        (["--older-than", "soon"], "not an age"),
        (["--older-than", "2d", "--batch-size", "0"], "batch size"),
    ],
)
def test_purge_rejects_bad_arguments_before_touching_the_database(
    argv: list[str], message: str, capsys: pytest.CaptureFixture[str]
) -> None:
    with pytest.raises(SystemExit) as exit_info:
        cli.main(["purge", *argv])
    assert exit_info.value.code == 2
    assert message in capsys.readouterr().err


@pytest.mark.parametrize(
    ("text", "seconds"),
    [
        ("30d", 30 * 86400),
        ("12h", 12 * 3600),
        ("90m", 5400),
        ("3600s", 3600),
        ("7200", 7200),
        ("1.5h", 5400),
        (" 2D ", 2 * 86400),
    ],
)
def test_ages(text: str, seconds: float) -> None:
    assert parse_age(text) == timedelta(seconds=seconds)


@pytest.mark.parametrize("text", ["", "d", "-1d", "1w", "tomorrow"])
def test_bad_ages(text: str) -> None:
    with pytest.raises(ValueError, match="not an age"):
        parse_age(text)


def test_the_retention_floor_is_enforced_by_the_service_not_just_the_cli() -> None:
    with pytest.raises(ValueError, match="at least 1h"):
        PurgeRequest(older_than=MIN_RETENTION - timedelta(seconds=1))
    PurgeRequest(older_than=MIN_RETENTION)


def test_dead_lettered_jobs_are_kept_unless_asked_for() -> None:
    kept = PurgeRequest(older_than=timedelta(days=30))
    assert JobStatus.DEAD_LETTERED not in kept.statuses
    assert set(kept.statuses) == {JobStatus.SUCCEEDED, JobStatus.FAILED}
    everything = PurgeRequest(older_than=timedelta(days=30), include_dead_letters=True)
    assert JobStatus.DEAD_LETTERED in everything.statuses
