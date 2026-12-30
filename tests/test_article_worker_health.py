from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
import logging
import sys
from unittest.mock import MagicMock, Mock

from psycopg.errors import QueryCanceled, UniqueViolation
import pytest

from src.pipeline import article_enrichment as worker


END = datetime(2026, 12, 30, tzinfo=timezone.utc)
PRIVATE = "https://example.invalid/item?token=secret_marker"


@pytest.fixture(autouse=True)
def enable_worker_log(monkeypatch):
    # Alembic's fileConfig disables pre-existing loggers in integration runs.
    monkeypatch.setattr(worker.logger, "disabled", False)


@pytest.fixture
def connection(monkeypatch, caplog):
    caplog.set_level(logging.INFO, logger=worker.__name__)
    db = MagicMock()
    db.__enter__.return_value = db
    monkeypatch.setattr(worker, "get_connection", lambda: db)
    monkeypatch.setattr(worker.requests, "Session", MagicMock())
    return db


def result(**row):
    cursor = Mock()
    cursor.fetchone.return_value = row
    return cursor


@pytest.mark.parametrize("phase", ["selection", "slot_lookup", "slot_write", "prune"])
def test_cancellation_identifies_phase_and_preserves_prior_commits(connection, caplog, phase):
    previous = END - timedelta(minutes=15)
    canceled = QueryCanceled(PRIVATE)
    window = Mock()
    window.fetchall.return_value = [{"slot": stamp, "status": None} for stamp in (previous, END)]
    empty = Mock()
    empty.fetchall.return_value = []
    connection.execute.side_effect = [
        result(acquired=True),
        canceled if phase == "selection" else window,
        empty,
        canceled if phase == "slot_lookup" else empty,
        canceled,  # Prune cutoff query
    ]
    cursor = connection.cursor.return_value.__enter__.return_value
    cursor.execute.return_value = result(titled_urls=0, titled_records=0, attempts=1)
    commits = []

    @contextmanager
    def transaction():
        yield
        if phase == "slot_write" and commits:
            raise canceled  # The second slot fails on commit.
        commits.append(True)

    connection.transaction.side_effect = transaction
    with pytest.raises(QueryCanceled) as error:
        worker.sync_titles(end=END, lookback_hours=6, max_slots=2)
    assert error.value is canceled
    expected = {"selection": 0, "slot_lookup": 1, "slot_write": 1, "prune": 2}[phase]
    assert len(commits) == expected
    assert caplog.text.count("status=completed") == expected
    warnings = [r.getMessage() for r in caplog.records if r.levelno == logging.WARNING]
    assert len(warnings) == 1
    assert f"phase={phase} " in warnings[0]
    assert "elapsed_s=" in warnings[0] and "error_type=QueryCanceled canceled=True" in warnings[0]
    if phase.startswith("slot_"):
        assert END.isoformat() in warnings[0]
    assert "example.invalid" not in caplog.text and "secret_marker" not in caplog.text


def test_prune_limits_old_slots_and_keeps_retained_urls(connection):
    cutoff = END - timedelta(days=17)
    candidates = Mock()
    candidates.fetchall.return_value = [
        {"url_key": "retained", "url": "https://example.invalid/retained"},
        {"url_key": "collision", "url": "https://example.invalid/expired-collision"},
        {"url_key": "expired", "url": "https://example.invalid/expired"},
    ]
    matches = Mock()
    matches.fetchall.return_value = [
        {"url_key": "retained", "url": "https://example.invalid/retained", "slot": END},
        {"url_key": "collision", "url": "https://example.invalid/other-url", "slot": END},
    ]
    connection.execute.side_effect = [
        result(cutoff=cutoff), candidates, Mock(), matches, Mock(), Mock(rowcount=2), Mock(rowcount=1000),
    ]
    cursor = connection.cursor.return_value.__enter__.return_value
    cursor.rowcount = 1
    assert worker.prune_titles(connection) == (2, 1, 1000)
    assert cursor.executemany.call_args.args[1] == [(END, "retained", END)]
    seq_off, lookup_call, seq_reset, title_delete, slot_delete = connection.execute.call_args_list[-5:]
    assert seq_off.args[0] == "SET LOCAL enable_seqscan = off"
    assert seq_reset.args[0] == "RESET enable_seqscan"
    assert "md5(btrim(r.raw_payload->>'SOURCEURL')) = ANY(%s)" in " ".join(lookup_call.args[0].split())
    assert lookup_call.args[1] == (["retained", "collision", "expired"],)
    assert title_delete.args[1] == (["collision", "expired"],)
    sql, params = slot_delete.args
    assert "WHERE export_slot < %s ORDER BY export_slot LIMIT 1000" in " ".join(sql.split())
    assert params == (cutoff,)


@pytest.mark.parametrize("cancel_delete", [False, True])
def test_cleanup_reports_success_only_after_final_delete(connection, monkeypatch, caplog, cancel_delete):
    empty = Mock()
    empty.fetchall.return_value = []
    connection.execute.side_effect = [
        result(acquired=True), empty, result(cutoff=END - timedelta(days=17)),
        empty, QueryCanceled(PRIVATE) if cancel_delete else Mock(rowcount=3),
    ]
    monkeypatch.setattr(worker, "monotonic", Mock(side_effect=[1, 1.25, 2, 10]))
    if cancel_delete:
        with pytest.raises(QueryCanceled):
            worker.sync_titles(end=END, lookback_hours=6, max_slots=2)
        assert "article_cleanup" not in caplog.text
        assert "canceled=True" in caplog.text
        assert "secret_marker" not in caplog.text
    else:
        assert worker.sync_titles(end=END, lookback_hours=6, max_slots=2) == []
        assert "removed_slots=3" in caplog.text
    assert "phase=selection slot=- elapsed_s=0.250" in caplog.text
    assert "phase=prune slot=- elapsed_s=8.000" in caplog.text


def test_watch_waits_remaining_interval_after_cancellation(monkeypatch, caplog):
    monkeypatch.setattr(sys, "argv", ["worker", "--watch"])
    monkeypatch.setattr(worker, "sync_titles", Mock(side_effect=QueryCanceled(PRIVATE)))
    monkeypatch.setattr(worker, "monotonic", Mock(side_effect=[0, 7, 8]))
    sleep = Mock(side_effect=KeyboardInterrupt)
    monkeypatch.setattr(worker, "sleep", sleep)
    with pytest.raises(KeyboardInterrupt):
        worker.main()
    sleep.assert_called_once_with(900 - 8)
    assert "elapsed_s=7.000 canceled=True" in caplog.text
    assert "secret_marker" not in caplog.text


def test_one_shot_reports_other_errors_without_server_details(monkeypatch, caplog):
    monkeypatch.setattr(sys, "argv", ["worker"])
    monkeypatch.setattr(worker, "sync_titles", Mock(side_effect=UniqueViolation(PRIVATE)))
    with pytest.raises(SystemExit) as error:
        worker.main()
    assert error.value.code == 1 and error.value.__suppress_context__
    assert "error_type=UniqueViolation" in caplog.text and "canceled=False" in caplog.text
    assert "example.invalid" not in caplog.text and "secret_marker" not in caplog.text
