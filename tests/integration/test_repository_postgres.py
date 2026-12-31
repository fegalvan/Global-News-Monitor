from __future__ import annotations

from contextlib import nullcontext
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from uuid import uuid4
from zipfile import BadZipFile
import os

import psycopg
import pytest
from requests import ConnectionError, HTTPError, Response
from alembic import command
from alembic.config import Config
from alembic.script import ScriptDirectory
from fastapi.testclient import TestClient

from src.api.main import app
try:
    from dotenv import load_dotenv
except ImportError:  # pragma: no cover - optional dependency
    load_dotenv = None

from src.ingestion.repository import (
    claim_checkpoint,
    fetch_latest_successful_ingestion,
    insert_dropped_events,
    insert_data_quality_audit,
    insert_checkpoint,
    insert_ingestion_run,
    insert_raw_and_normalized_batch,
    mark_checkpoint_completed,
    release_ingestion_lock,
    try_acquire_ingestion_lock,
    update_ingestion_run,
)
from src.ingestion.validation import validate_and_clean_event
from src.ingestion.source_context import restore_source_context
from src.pipeline import ingest_service, scheduled_ingest


@pytest.fixture(scope="session")
def pg_connection():
    root = Path(__file__).resolve().parents[2]
    if load_dotenv is not None:
        load_dotenv(root / ".env")

    database_url = os.getenv("TEST_DATABASE_URL")
    if not database_url:
        pytest.skip("Set TEST_DATABASE_URL to a dedicated Postgres integration database.")

    config = Config(str(root / "alembic.ini"))
    config.attributes["database_url"] = database_url
    command.upgrade(config, "head")

    with psycopg.connect(database_url, row_factory=psycopg.rows.dict_row, autocommit=True) as connection:
        yield connection


@pytest.fixture(autouse=True)
def clean_tables(pg_connection):
    with pg_connection.transaction(force_rollback=True):
        with pg_connection.cursor() as cursor:
            cursor.execute(
                "TRUNCATE TABLE dropped_events, data_quality_audit, normalized_events, raw_events, "
                "gdelt_export_checkpoints, ingestion_runs, event_hourly_counts, event_history_coverage, "
                "scheduler_health, event_world_cells, article_metadata, article_enrichment_slots RESTART IDENTITY CASCADE"
            )
        yield


def test_migrations_reach_head(pg_connection):
    with pg_connection.cursor() as cursor:
        cursor.execute("SELECT version_num FROM alembic_version")
        assert cursor.fetchone()["version_num"] == ScriptDirectory.from_config(Config("alembic.ini")).get_current_head()
        cursor.execute(
            """
            SELECT character_maximum_length
            FROM information_schema.columns
            WHERE table_schema = current_schema()
              AND table_name = 'alembic_version'
              AND column_name = 'version_num'
            """
        )
        length = cursor.fetchone()["character_maximum_length"]
        assert length is None or length >= len("0005_country_mapping_and_quality_audit")


def test_latest_successful_ingestion_ignores_skipped_exports(pg_connection):
    assert fetch_latest_successful_ingestion(pg_connection) is None

    successful_run_id = uuid4()
    skipped_run_id = uuid4()
    for run_id, exports_completed in ((successful_run_id, 1), (skipped_run_id, 0)):
        insert_ingestion_run(pg_connection, run_id=run_id, trigger_mode="manual", status="started")
        update_ingestion_run(
            pg_connection,
            run_id=run_id,
            status="completed",
            exports_seen=1,
            exports_completed=exports_completed,
            finished=True,
        )

    pg_connection.execute(
        "UPDATE ingestion_runs SET finished_at = NOW() - INTERVAL '1 hour' WHERE id = %s",
        (successful_run_id,),
    )

    assert fetch_latest_successful_ingestion(pg_connection)["id"] == successful_run_id


def _build_event(run_id, dedupe_key: str) -> dict:
    return {
        "source": "gdelt_events_v2",
        "export_time_utc": datetime(2026, 3, 15, 0, 15, tzinfo=timezone.utc),
        "export_url": "https://data.gdeltproject.org/gdeltv2/20260315001500.export.CSV.zip",
        "ingestion_run_id": run_id,
        "dedupe_key": dedupe_key,
        "global_event_id": 100,
        "sql_date": datetime(2026, 3, 15, tzinfo=timezone.utc).date(),
        "event_time_utc": datetime(2026, 3, 15, 0, 0, tzinfo=timezone.utc),
        "actor1_name": "POLICE",
        "actor2_name": "PROTESTERS",
        "event_code": "190",
        "action_geo_full_name": "Washington, DC",
        "action_geo_country_code": "USA",
        "country_name": "United States",
        "action_geo_lat": Decimal("38.9072"),
        "action_geo_long": Decimal("-77.0369"),
        "avg_tone": Decimal("-2.5"),
        "goldstein_score": Decimal("-5.0"),
        "primary_category": "conflict",
        "secondary_category": None,
        "category_confidence": Decimal("0.82"),
        "category_reason": "root_event_code:19",
        "raw_payload": {"EventCode": "190"},
    }


@pytest.fixture
def dashboard_client(pg_connection, monkeypatch):
    for module in ("src.api.dashboard", "src.api.main", "src.main"):
        monkeypatch.setattr(f"{module}.get_connection", lambda: nullcontext(pg_connection))
    with TestClient(app) as client:
        yield client


@pytest.fixture
def dashboard_window(pg_connection):
    start = datetime(2026, 3, 15, tzinfo=timezone.utc)
    end = start + timedelta(hours=2)
    run_id = uuid4()
    insert_ingestion_run(pg_connection, run_id=run_id, trigger_mode="manual", status="started")
    common = _build_event(run_id, "unused")
    rows = [
        dict(common, dedupe_key="before", event_time_utc=start - timedelta(microseconds=1)),
        dict(common, dedupe_key="start", event_time_utc=start),
        dict(common, dedupe_key="tie-one", event_time_utc=start, action_geo_long=None),
        dict(common, dedupe_key="tie-two", event_time_utc=start),
        dict(common, dedupe_key="other-category", primary_category="politics", event_time_utc=start),
        dict(common, dedupe_key="other-country", action_geo_country_code="CA", country_name="Canada",
             action_geo_lat=90, action_geo_long=180, event_time_utc=start + timedelta(hours=1),
             raw_payload={"EventCode": "190", "ActionGeo_CountryCode": "CA", "Actor1CountryCode": "GBR",
                          "ActionGeo_Type": "4", "SOURCEURL": "https://Report.Example:443/article"}),
        dict(common, dedupe_key="end", event_time_utc=end),
    ]
    insert_raw_and_normalized_batch(pg_connection, rows)
    # Use a non-UTC session to exercise UTC output and bucket semantics.
    pg_connection.execute("SET LOCAL TIME ZONE 'America/New_York'")
    return {"start": start.isoformat(), "end": end.isoformat()}


def test_dashboard_events_filter_and_paginate(dashboard_client, dashboard_window):
    filters = dict(dashboard_window, country="usa", category="conflict", limit=2)
    first = dashboard_client.get("/events", params=filters)
    assert first.status_code == 200, first.text
    first = first.json()
    assert first["filters"]["country"] == "USA"
    assert len(first["rows"]) == 2
    assert first["rows"][0]["event_label"] == "Use conventional military force"
    assert first["rows"][0]["event_code"] == "190"
    assert first["rows"][0]["original_event_code"] == "190"
    assert first["rows"][0]["location_name"] == "Washington, DC"
    assert first["rows"][0]["actor1_name"] == "POLICE"
    assert first["rows"][0]["goldstein_score"] == -5
    assert first["rows"][0]["category_confidence"] == 0.82
    assert first["rows"][1]["latitude"] is None and first["rows"][1]["longitude"] is None
    assert first["rows"][0]["event_time_utc"] == dashboard_window["start"]

    second = dashboard_client.get("/events", params={**filters, **first["next_cursor"]}).json()
    assert len(second["rows"]) == 1 and second["next_cursor"] is None
    ids = [row["event_id"] for row in first["rows"] + second["rows"]]
    assert ids == sorted(set(ids), reverse=True)

    empty = dashboard_client.get("/events", params={**filters, "country": "GB"}).json()
    assert empty["rows"] == [] and empty["next_cursor"] is None


@pytest.mark.parametrize(
    "path, params",
    [
        ("/events", {"limit": 0}),
        ("/events", {"limit": 201}),
        ("/events", {"before_id": 1}),
        ("/events", {"country": "United States"}),
        ("/events", {"category": "other"}),
        ("/events", {"start": "2026-03-15T00:00:00"}),
        ("/events", {"start": "1773532800"}),
        ("/analytics", {"start": "2026-03-15"}),
        ("/analytics", {"start": "2026-04-15T00:00:00Z"}),
        ("/analytics", {"start": "2026-02-01T00:00:00Z"}),
        ("/analytics", {"bucket": "week"}),
    ],
)
def test_dashboard_rejects_invalid_queries(path, params):
    with TestClient(app) as client:
        response = client.get(
            path, params={"start": "2026-03-15T00:00:00Z", "end": "2026-03-15T02:00:00Z", **params},
        )
    assert response.status_code == 422, response.text


def test_dashboard_analytics_and_filtered_indicators(dashboard_client, dashboard_window):
    response = dashboard_client.get("/analytics", params=dashboard_window)
    assert response.status_code == 200, response.text
    body = response.json()
    assert body["summary"] == {"total_events": 5, "geolocated_events": 4, "countries_with_events": 2}
    assert [row["count"] for row in body["series"]] == [4, 1]
    assert body["series"][0]["bucket_start"] == dashboard_window["start"]
    assert [row["count"] for row in body["country_counts"]] == [4, 1]
    assert body["category_counts"] == [
        {"primary_category": "conflict", "count": 4}, {"primary_category": "politics", "count": 1},
    ]
    assert body["map"]["cells"] == [
        {"latitude": 39, "longitude": -77, "count": 3},
        {"latitude": 89, "longitude": 179, "count": 1},
    ]

    filtered = dict(dashboard_window, country="USA", category="conflict")
    daily = dashboard_client.get("/analytics", params={**filtered, "bucket": "day"}).json()
    assert daily["summary"]["total_events"] == 3
    assert daily["series"] == [{"bucket_start": dashboard_window["start"], "count": 3}]
    assert daily["map"]["cells"][0]["count"] == 2
    assert dashboard_client.get("/spikes", params=filtered).json()["rows"] == []
    tension = dashboard_client.get("/tension", params=filtered).json()
    assert tension["rows"][0]["event_count"] == 3
    assert tension["rows"][0]["avg_tone"] == -5
    empty = dashboard_client.get("/analytics", params={**filtered, "country": "GB"}).json()
    assert empty["summary"]["total_events"] == 0
    assert empty["series"] == empty["country_counts"] == empty["category_counts"] == empty["map"]["cells"] == []


def test_dashboard_excludes_invalid_source_coordinates(dashboard_client, pg_connection, dashboard_window):
    run_id = pg_connection.execute("SELECT id FROM ingestion_runs").fetchone()["id"]
    event = _build_event(run_id, "invalid-geo")
    event.update(primary_category="crisis", action_geo_long=Decimal("181"))
    cleaned, flags, drop = validate_and_clean_event(event, event["export_time_utc"])
    assert not drop
    cleaned["validation_flags"] = flags
    insert_raw_and_normalized_batch(pg_connection, [cleaned])

    params = dict(dashboard_window, category="crisis")
    event_row, = dashboard_client.get("/events", params=params).json()["rows"]
    assert event_row["latitude"] is None and event_row["longitude"] is None
    assert "invalid_geo_range" in event_row["validation_flags"]
    analytics = dashboard_client.get("/analytics", params=params).json()
    assert analytics["summary"]["total_events"] == 1
    assert analytics["summary"]["geolocated_events"] == 0
    assert analytics["map"]["cells"] == []


def test_dashboard_filtered_spikes_keep_existing_baseline_math(dashboard_client, pg_connection, dashboard_window):
    start = datetime.fromisoformat(dashboard_window["start"])
    run_id = pg_connection.execute("SELECT id FROM ingestion_runs").fetchone()["id"]
    common = _build_event(run_id, "unused")
    rows = [
        dict(common, dedupe_key=f"spike-{days_before}-{index}", primary_category="economics",
             event_time_utc=start - timedelta(days=days_before))
        for days_before, count in ((0, 10), (1, 3), (2, 1))
        for index in range(count)
    ]
    insert_raw_and_normalized_batch(pg_connection, rows)
    params = dict(dashboard_window, country="USA", category="economics")
    response = dashboard_client.get("/spikes", params=params)
    assert response.status_code == 200, response.text
    assert response.json()["rows"] == [{
        "category": "economics", "country_name": "United States", "recent_count": 10,
        "baseline_avg": 2, "z_score": 8, "lift_ratio": 5,
    }]


def test_dashboard_freshness_distinguishes_source_and_completion(dashboard_client, pg_connection, dashboard_window):
    empty = dashboard_client.get("/freshness").json()
    assert empty["status"] == "no_successful_ingest"
    assert empty["latest_export_time_utc"] is None
    assert empty["latest_ingestion_completed_at_utc"] is None
    assert dashboard_client.get("/health/ready").status_code == 503

    source_time = datetime.now(timezone.utc) - timedelta(hours=2)
    insert_checkpoint(
        pg_connection, source="gdelt_events_v2", export_time_utc=source_time,
        export_url="https://example.invalid/export", export_filename="export",
    )
    mark_checkpoint_completed(
        pg_connection, source="gdelt_events_v2", export_time_utc=source_time,
        row_count_raw=6, row_count_inserted=6, row_count_duplicates=0,
    )
    run_id = pg_connection.execute("SELECT id FROM ingestion_runs").fetchone()["id"]
    update_ingestion_run(pg_connection, run_id=run_id, status="completed", exports_completed=1, finished=True)
    body = dashboard_client.get("/freshness").json()
    assert body["status"] == "source_stale"
    assert datetime.fromisoformat(body["latest_export_time_utc"]) == source_time
    assert body["latest_export_completed_at_utc"] == body["latest_ingestion_completed_at_utc"]
    assert body["latest_event_time_utc"] == dashboard_window["end"]
    assert body["latest_event_occurrence_date"] == "2026-03-15"
    assert dashboard_client.get("/freshness", params={"max_age_minutes": 180}).json()["status"] == "healthy"
    assert dashboard_client.get("/health/ready").status_code == 200
    pg_connection.execute("UPDATE ingestion_runs SET finished_at = NOW() - INTERVAL '2 hours'")
    assert dashboard_client.get("/freshness").json()["status"] == "ingestion_stale"
    assert dashboard_client.get("/health/ready").status_code == 503


def test_dashboard_coverage_distinguishes_completed_failed_and_expired(dashboard_client, pg_connection):
    start = datetime(2026, 3, 15, tzinfo=timezone.utc)
    for offset, status in ((0, "completed"), (15, "failed"), (30, "expired"), (60, "completed")):
        slot = start + timedelta(minutes=offset)
        insert_checkpoint(
            pg_connection, source="gdelt_events_v2", export_time_utc=slot,
            export_url="https://example.invalid/export", export_filename="export", status=status,
        )
    response = dashboard_client.get("/analytics", params={
        "start": start.isoformat(), "end": (start + timedelta(hours=1)).isoformat(),
        "country": "CA",
    })
    assert response.status_code == 200, response.text
    assert response.json()["coverage"] == [{
        "bucket_start": start.isoformat(), "expected_exports": 4, "completed_exports": 1, "expired_exports": 1,
    }]


def test_scheduled_sync_prioritizes_freshness_and_retries_partial_exports(pg_connection, monkeypatch):
    now = datetime.now(timezone.utc)
    latest = now.replace(minute=now.minute // 15 * 15, second=0, microsecond=0)
    oldest = latest - timedelta(hours=1)
    calls = []
    first_attempt = True

    def url(slot):
        return f"{scheduled_ingest.ARCHIVE}{slot:%Y%m%d%H%M%S}.export.CSV.zip"

    def rows(export_url, **_):
        nonlocal first_attempt
        slot = ingest_service.parse_export_metadata(export_url)["export_time_utc"]
        calls.append(slot)
        if slot == oldest and first_attempt:
            response = Response()
            response.status_code = 404
            raise HTTPError(response=response)
        yield {"GLOBALEVENTID": str(int(slot.timestamp())), "EventCode": "190"}
        if slot == latest and first_attempt:
            first_attempt = False
            raise ConnectionError("interrupted after the first committed chunk")

    monkeypatch.setenv("GDELT_LOOKBACK_HOURS", "1")
    monkeypatch.setenv("GDELT_MAX_EXPORTS_PER_RUN", "2")
    monkeypatch.setenv("GDELT_RETENTION_DAYS", "0")
    monkeypatch.setattr(scheduled_ingest, "get_connection", lambda: nullcontext(pg_connection))
    monkeypatch.setattr(scheduled_ingest, "get_latest_export_metadata", lambda: {
        "export_time_utc": latest, "export_url": url(latest),
    })
    monkeypatch.setattr(ingest_service, "BATCH_SIZE", 1)
    monkeypatch.setattr(ingest_service, "iter_export_rows", rows)

    with pytest.raises(ConnectionError):
        scheduled_ingest.sync_recent_exports()
    assert calls == [oldest, latest]

    scheduled_ingest.sync_recent_exports()
    assert calls[-2:] == [oldest + timedelta(minutes=15), oldest + timedelta(minutes=30)]
    pg_connection.execute("""
        UPDATE gdelt_export_checkpoints
        SET processing_started_at = NOW() - INTERVAL '1 hour' WHERE status = 'failed'
    """)
    scheduled_ingest.sync_recent_exports()
    assert calls[-2:] == [oldest, latest]
    scheduled_ingest.sync_recent_exports()
    assert calls[-1] == latest - timedelta(minutes=15)
    scheduled_ingest.sync_recent_exports()
    assert len(calls) == 7

    checkpoints = pg_connection.execute("""
        SELECT status, attempt_count, row_count_duplicates FROM gdelt_export_checkpoints
        ORDER BY export_time_utc
    """).fetchall()
    assert [row["status"] for row in checkpoints] == ["completed"] * 5
    assert checkpoints[-1]["attempt_count"] == 2 and checkpoints[-1]["row_count_duplicates"] == 1
    for table in ("raw_events", "normalized_events"):
        assert pg_connection.execute(
            psycopg.sql.SQL("SELECT count(*) AS count FROM {}").format(psycopg.sql.Identifier(table))
        ).fetchone()["count"] == 5


def test_scheduled_sync_skips_when_another_session_holds_lock(pg_connection, monkeypatch):
    monkeypatch.setattr(scheduled_ingest, "get_connection", lambda: nullcontext(pg_connection))
    with psycopg.connect(os.environ["TEST_DATABASE_URL"], row_factory=psycopg.rows.dict_row) as other:
        assert try_acquire_ingestion_lock(other)
        monkeypatch.setattr(scheduled_ingest, "get_latest_export_metadata", lambda: pytest.fail("lock was bypassed"))
        scheduled_ingest.sync_recent_exports()


def test_fully_unparseable_export_is_failed_and_never_counted_as_coverage(pg_connection, monkeypatch):
    def unreadable_rows(_url, *, on_parse_error):
        on_parse_error("parse_error", {"row_number": 1, "row_length": 1})
        return iter(())

    monkeypatch.setattr(ingest_service, "iter_export_rows", unreadable_rows)
    url = f"{scheduled_ingest.ARCHIVE}20260315000000.export.CSV.zip"
    with pytest.raises(BadZipFile, match="only unparseable"):
        ingest_service.ingest_export(url, connection=pg_connection)
    assert pg_connection.execute("SELECT status FROM gdelt_export_checkpoints").fetchone()["status"] == "failed"
    assert pg_connection.execute("SELECT count(*) AS count FROM dropped_events").fetchone()["count"] == 1


def test_retention_expires_coverage_and_prunes_detail_in_bounded_batches(pg_connection):
    run_id = uuid4()
    insert_ingestion_run(pg_connection, run_id=run_id, trigger_mode="manual", status="started")
    recent = datetime.now(timezone.utc)
    old = recent - timedelta(days=20)
    rows = [dict(_build_event(run_id, key), export_time_utc=slot)
            for key, slot in (("old-one", old), ("old-two", old), ("recent", recent))]
    insert_raw_and_normalized_batch(pg_connection, rows)
    for slot in (old, recent):
        insert_checkpoint(pg_connection, "gdelt_events_v2", slot, "https://example.invalid/export", "export", "completed")
    assert scheduled_ingest.prune_history(pg_connection, 17, limit=1) == 1
    assert scheduled_ingest.prune_history(pg_connection, 17, limit=1) == 1
    assert scheduled_ingest.prune_history(pg_connection, 17, limit=1) == 0
    assert pg_connection.execute("SELECT count(*) AS count FROM normalized_events").fetchone()["count"] == 1
    assert pg_connection.execute("SELECT dedupe_key FROM raw_events").fetchone()["dedupe_key"] == "recent"
    states = pg_connection.execute("SELECT status FROM gdelt_export_checkpoints ORDER BY export_time_utc").fetchall()
    assert states == [{"status": "expired"}, {"status": "completed"}]
    counts = pg_connection.execute("SELECT live_count, historical_count FROM event_hourly_counts").fetchone()
    assert counts == {"live_count": 1, "historical_count": 3}



def test_ingestion_run_and_checkpoint_creation(pg_connection):
    run_id = uuid4()
    export_time = datetime(2026, 3, 15, 0, 15, tzinfo=timezone.utc)
    insert_ingestion_run(pg_connection, run_id=run_id, trigger_mode="manual", status="started")
    checkpoint = insert_checkpoint(
        pg_connection,
        source="gdelt_events_v2",
        export_time_utc=export_time,
        export_url="https://data.gdeltproject.org/gdeltv2/20260315001500.export.CSV.zip",
        export_filename="20260315001500.export.CSV.zip",
    )
    claimed = claim_checkpoint(pg_connection, source="gdelt_events_v2", export_time_utc=export_time)

    assert checkpoint["status"] == "pending"
    assert claimed is not None
    assert claimed["status"] == "processing"


def test_checkpoint_idempotency(pg_connection):
    export_time = datetime(2026, 3, 15, 0, 15, tzinfo=timezone.utc)
    first = insert_checkpoint(
        pg_connection,
        source="gdelt_events_v2",
        export_time_utc=export_time,
        export_url="https://data.gdeltproject.org/gdeltv2/20260315001500.export.CSV.zip",
        export_filename="20260315001500.export.CSV.zip",
    )
    second = insert_checkpoint(
        pg_connection,
        source="gdelt_events_v2",
        export_time_utc=export_time,
        export_url="https://data.gdeltproject.org/gdeltv2/20260315001500.export.CSV.zip",
        export_filename="20260315001500.export.CSV.zip",
    )

    assert first["id"] == second["id"]


def test_batch_insert_raw_and_normalized_with_dedupe(pg_connection):
    run_id = uuid4()
    insert_ingestion_run(pg_connection, run_id=run_id, trigger_mode="manual", status="started")
    events = [
        _build_event(run_id, "dedupe-one"),
        _build_event(run_id, "dedupe-two"),
        _build_event(run_id, "dedupe-two"),
        _build_event(run_id, "dedupe-three"),
    ]

    with pg_connection.transaction():
        inserted_raw, inserted_normalized = insert_raw_and_normalized_batch(
            pg_connection,
            events=events,
            batch_size=2,
        )

    with pg_connection.cursor() as cursor:
        cursor.execute("SELECT COUNT(*) AS c FROM raw_events")
        raw_count = cursor.fetchone()["c"]
        cursor.execute("SELECT COUNT(*) AS c FROM normalized_events")
        normalized_count = cursor.fetchone()["c"]

    assert inserted_raw == 3
    assert inserted_normalized == 3
    assert raw_count == 3
    assert normalized_count == 3


def test_checkpoint_completion_updates_run(pg_connection):
    run_id = uuid4()
    export_time = datetime(2026, 3, 15, 0, 15, tzinfo=timezone.utc)
    insert_ingestion_run(pg_connection, run_id=run_id, trigger_mode="manual", status="started")
    insert_checkpoint(
        pg_connection,
        source="gdelt_events_v2",
        export_time_utc=export_time,
        export_url="https://data.gdeltproject.org/gdeltv2/20260315001500.export.CSV.zip",
        export_filename="20260315001500.export.CSV.zip",
    )

    with pg_connection.transaction():
        mark_checkpoint_completed(
            pg_connection,
            source="gdelt_events_v2",
            export_time_utc=export_time,
            row_count_raw=10,
            row_count_inserted=9,
            row_count_duplicates=1,
        )
        update_ingestion_run(
            pg_connection,
            run_id=run_id,
            status="completed",
            exports_seen=1,
            exports_completed=1,
            events_inserted=9,
            events_duplicated=1,
            finished=True,
        )

    with pg_connection.cursor() as cursor:
        cursor.execute("SELECT status, events_inserted, events_duplicated FROM ingestion_runs WHERE id = %s", (run_id,))
        run_row = cursor.fetchone()

    assert run_row["status"] == "completed"
    assert run_row["events_inserted"] == 9
    assert run_row["events_duplicated"] == 1


def test_insert_data_quality_audit_creates_row(pg_connection):
    with pg_connection.transaction():
        insert_data_quality_audit(
            pg_connection,
            total_events=25,
            missing_actor_pct=4.0,
            missing_geo_pct=8.0,
            unknown_country_pct=12.0,
        )

    with pg_connection.cursor() as cursor:
        cursor.execute(
            """
            SELECT total_events, missing_actor_pct, missing_geo_pct, unknown_country_pct
            FROM data_quality_audit
            ORDER BY id DESC
            LIMIT 1
            """
        )
        audit_row = cursor.fetchone()

    assert audit_row["total_events"] == 25
    assert float(audit_row["missing_actor_pct"]) == 4.0
    assert float(audit_row["missing_geo_pct"]) == 8.0
    assert float(audit_row["unknown_country_pct"]) == 12.0


def test_insert_dropped_events_creates_audit_rows(pg_connection):
    run_id = uuid4()
    insert_ingestion_run(pg_connection, run_id=run_id, trigger_mode="manual", status="started")

    with pg_connection.transaction():
        inserted = insert_dropped_events(
            pg_connection,
            rows=[
                {
                    "ingestion_run_id": run_id,
                    "source": "gdelt_events_v2",
                    "export_time_utc": datetime(2026, 3, 15, 0, 15, tzinfo=timezone.utc),
                    "export_url": "https://data.gdeltproject.org/gdeltv2/20260315001500.export.CSV.zip",
                    "dedupe_key": "dedupe-drop",
                    "drop_reason": "validation_drop",
                    "error_detail": "time_future_outlier",
                    "quality_flags": ["time_future_outlier"],
                    "raw_payload": {"EventCode": "190"},
                }
            ],
        )

    with pg_connection.cursor() as cursor:
        cursor.execute("SELECT drop_reason, dedupe_key FROM dropped_events ORDER BY id DESC LIMIT 1")
        dropped_row = cursor.fetchone()

    assert inserted == 1
    assert dropped_row["drop_reason"] == "validation_drop"
    assert dropped_row["dedupe_key"] == "dedupe-drop"


def test_advisory_lock_prevents_parallel_ingest(pg_connection):
    with psycopg.connect(os.environ["TEST_DATABASE_URL"], row_factory=psycopg.rows.dict_row) as second_connection:
        assert try_acquire_ingestion_lock(pg_connection) is True
        assert try_acquire_ingestion_lock(second_connection) is False
        assert release_ingestion_lock(pg_connection) is True
        assert try_acquire_ingestion_lock(second_connection) is True
        assert release_ingestion_lock(second_connection) is True


def test_hourly_counts_match_raw_at_unaligned_edges(dashboard_client, pg_connection, dashboard_window):
    params = {**dashboard_window, "start": "2026-03-15T00:00:00.000001Z",
              "end": "2026-03-15T01:30:00Z", "include_map": "false"}
    payload = dashboard_client.get("/analytics", params=params).json()
    events = dashboard_client.get("/events", params=params).json()["rows"]
    assert payload["summary"]["total_events"] == len(events)
    assert payload["map"] is None
    params["start"] = "2026-03-15T00:10:00Z"
    params["end"] = "2026-03-15T00:40:00Z"
    assert dashboard_client.get("/analytics", params=params).json()["summary"]["total_events"] == len(
        dashboard_client.get("/events", params=params).json()["rows"],
    )


def test_rollup_tracks_duplicates_updates_and_transaction_rollback(pg_connection):
    run_id = uuid4()
    insert_ingestion_run(pg_connection, run_id=run_id, trigger_mode="manual", status="started")
    event = _build_event(run_id, "rollup")
    assert insert_raw_and_normalized_batch(pg_connection, [event, event]) == (1, 1)
    assert insert_raw_and_normalized_batch(pg_connection, [event]) == (0, 0)
    with pg_connection.transaction(force_rollback=True):
        insert_raw_and_normalized_batch(pg_connection, [dict(event, dedupe_key="aborted")])
    pg_connection.execute("UPDATE normalized_events SET country_code='CA', country_name='Canada'")
    counts = pg_connection.execute(
        "SELECT country_code, live_count, historical_count FROM event_hourly_counts ORDER BY country_code",
    ).fetchall()
    assert counts == [
        {"country_code": "CA", "live_count": 1, "historical_count": 1},
        {"country_code": "USA", "live_count": 0, "historical_count": 0},
    ]


def test_history_counts_complete_zero_and_keeps_completed_coverage(dashboard_client, pg_connection):
    end = datetime(2026, 3, 15, tzinfo=timezone.utc)
    pg_connection.execute("""
        INSERT INTO gdelt_export_checkpoints (source, export_time_utc, export_url, export_filename, status)
        SELECT 'gdelt_events_v2', stamp, 'example', 'example', 'completed'
        FROM generate_series(%s::timestamptz - interval '48 hours',
            %s::timestamptz - interval '15 minutes', interval '15 minutes') stamp
    """, (end, end))
    pg_connection.execute("UPDATE gdelt_export_checkpoints SET status='expired'")
    body = dashboard_client.get("/history", params={"end": end.isoformat(), "country": "US"}).json()
    assert body["comparison_24h"]["absolute_change"] == 0
    assert body["comparison_24h"]["percent_change"] is None
    assert body["comparison_7d"]["absolute_change"] is None
    assert body["anomaly"]["status"] == "insufficient_history"
    assert body["daily"][-1]["count"] == 0
    assert body["daily"][-3]["count"] is None


def test_map_and_profile_endpoints_are_bounded(dashboard_client, dashboard_window):
    globe = dashboard_client.get("/map", params=dashboard_window).json()
    assert globe["cell_degrees"] == 2
    assert globe["viewport_events"] == 4
    assert sum(cell["count"] for cell in globe["cells"]) == 4
    assert globe["omitted_events"] == 0
    split = dashboard_client.get("/map", params={**dashboard_window, "west": 170, "east": -170}).json()
    assert split["viewport_events"] == 1
    assert split["cell_degrees"] < 2
    assert dashboard_client.get("/map", params={"south": 60, "north": 40}).status_code == 422
    profile = dashboard_client.get("/country-profile", params={**dashboard_window, "country": "CA"})
    assert profile.status_code == 200, profile.text
    assert profile.json()["country_name"] == "Canada"
    assert profile.json()["sources"] == [{"label": "report.example", "count": 1}]
    locations = dashboard_client.get("/country-profile", params={**dashboard_window, "country": "CA", "include_sources": False})
    assert locations.json() == {**profile.json(), "sources": []}
    events = dashboard_client.get("/events", params={**dashboard_window, "country": "CA"}).json()["rows"]
    assert events[0]["geographic_precision"] == "locality"
    assert events[0]["actor1_country_name"] == "United Kingdom"
    assert dashboard_client.get("/country-profile", params=dashboard_window).status_code == 422
    catalog = dashboard_client.get("/countries").json()["rows"]
    assert {"country_code": "GB", "country_name": "Gabon"} in catalog


def test_country_profile_projection_preserves_filters_and_tracks_changes(dashboard_client, dashboard_window, pg_connection):
    filters = {**dashboard_window, "country": "CA", "category": "conflict"}

    def profile(**options):
        response = dashboard_client.get("/country-profile", params={**filters, **options})
        assert response.status_code == 200, response.text
        return response.json()

    initial = profile()
    assert initial["locations"] == [{"label": "Washington, DC", "count": 1}]
    assert initial["sources"] == [{"label": "report.example", "count": 1}]
    assert profile(include_sources=False)["sources"] == []
    raw_id = pg_connection.execute("SELECT id FROM raw_events WHERE dedupe_key='other-country'").fetchone()["id"]

    with pg_connection.transaction(force_rollback=True):
        pg_connection.execute(
            "UPDATE raw_events SET action_geo_full_name='', raw_payload=jsonb_build_object('SOURCEURL', %s::text) WHERE id=%s",
            ("https://Revised.Example:8443/record", raw_id),
        )
        assert profile()["locations"] == []
        assert profile()["sources"] == [{"label": "revised.example", "count": 1}]
        pg_connection.execute("UPDATE normalized_events SET primary_category='politics' WHERE raw_event_id=%s", (raw_id,))
        assert profile()["sources"] == []
        assert profile(category="politics")["sources"] == [{"label": "revised.example", "count": 1}]
        pg_connection.execute("UPDATE normalized_events SET event_time_utc=%s WHERE raw_event_id=%s", (dashboard_window["end"], raw_id))
        assert profile(category="politics")["sources"] == []

    assert profile() == initial
    pg_connection.execute("DELETE FROM normalized_events WHERE raw_event_id=%s", (raw_id,))
    assert profile()["sources"] == []
    assert pg_connection.execute(
        "SELECT 1 FROM event_country_profile WHERE raw_event_id=%s", (raw_id,),
    ).fetchone() is None


def test_world_map_does_not_truncate_occupied_two_degree_cells(dashboard_client, pg_connection):
    run_id = uuid4()
    insert_ingestion_run(pg_connection, run_id=run_id, trigger_mode="manual", status="started")
    common = _build_event(run_id, "unused")
    events = [
        dict(common, dedupe_key=f"map-{index}", action_geo_lat=-85 + 2 * (index // 180),
             action_geo_long=-179 + 2 * (index % 180))
        for index in range(701)
    ]
    insert_raw_and_normalized_batch(pg_connection, events)
    window = {"start": common["event_time_utc"].isoformat(),
              "end": (common["event_time_utc"] + timedelta(hours=1)).isoformat()}
    result = dashboard_client.get("/map", params=window).json()
    assert result["cell_degrees"] == 2
    assert result["viewport_events"] == len(result["cells"]) == len(events)


def test_world_cells_match_points_across_edges_updates_and_deletes(pg_connection):
    from src.ingestion.dashboard_queries import (
        EventFilters, fetch_legacy_map, fetch_legacy_map_from_points, fetch_viewport, fetch_viewport_from_points,
    )

    run_id = uuid4()
    insert_ingestion_run(pg_connection, run_id=run_id, trigger_mode="manual", status="started")
    base = _build_event(run_id, "unused")
    hour = base["event_time_utc"].replace(minute=0, second=0, microsecond=0)
    filters = EventFilters(hour - timedelta(minutes=10), hour + timedelta(hours=1, minutes=10), None, None)
    bounds = (-90, -180, 90, 180)
    insert_raw_and_normalized_batch(pg_connection, [
        dict(base, dedupe_key=f"world-{index}", event_time_utc=hour + timedelta(minutes=minutes),
             action_geo_lat=lat, action_geo_long=lon)
        for index, (minutes, lat, lon) in enumerate([
            (-5, -90, -180), (0, 90, 180), (10, 0, 0), (15, 1, 1), (69, 2, -2), (70, 4, 5),
        ])
    ])

    def compare():
        assert fetch_legacy_map(pg_connection, filters) == fetch_legacy_map_from_points(pg_connection, filters)
        expected = fetch_viewport_from_points(pg_connection, filters, bounds, 2)
        actual = fetch_viewport(pg_connection, filters, bounds, 2)
        assert actual == expected
        return sum(row["count"] for row in actual)

    assert compare() == 5
    pg_connection.execute("UPDATE normalized_events SET latitude=12, longitude=22 WHERE latitude=90")
    assert compare() == 5
    with pg_connection.transaction(force_rollback=True):
        pg_connection.execute("DELETE FROM normalized_events WHERE latitude=12")
        assert compare() == 4
    assert compare() == 5
    pg_connection.execute("DELETE FROM normalized_events WHERE latitude=12")
    assert compare() == 4
    assert pg_connection.execute("SELECT count(*) AS n FROM event_world_cells WHERE event_count <= 0").fetchone()["n"] == 0


def test_health_monitor_counts_missing_and_reports_scheduler(dashboard_client, pg_connection, monkeypatch):
    from src.api import main as api
    monkeypatch.setattr(api, "get_connection", lambda: nullcontext(pg_connection))
    response = dashboard_client.get("/health/monitor")
    assert response.status_code == 200, response.text
    assert response.json()["status"] == "degraded"
    assert "scheduler_stale" in response.json()["issues"]
    assert response.json()["coverage"]["missing"] == 96
    assert len(response.json()["coverage"]["latest_gaps"]) == 8
    assert response.headers["server-timing"].startswith("app;dur=")


def test_news_coverage_groups_exact_urls_and_checks_scope(dashboard_client, pg_connection, dashboard_window, monkeypatch):
    start = datetime.fromisoformat(dashboard_window["start"])
    end = datetime.fromisoformat(dashboard_window["end"])
    run_id = uuid4()
    insert_ingestion_run(pg_connection, run_id=run_id, trigger_mode="manual", status="started")
    source = "https://Example.com/story"
    rows = [
        (source, "044", "diplomacy", end - timedelta(minutes=10)),
        (source, "190", "conflict", end - timedelta(minutes=20)),
        (source + "?edition=2", "190", "conflict", end - timedelta(minutes=30)),
        ("https://elsewhere.example/other", "190", "conflict", end - timedelta(minutes=40)),
        ("https://example.com@elsewhere.example/unsafe", "190", "conflict", start),
        ("https://example.com\\elsewhere.example/unsafe", "190", "conflict", start),
        (source, "190", "conflict", end),
    ]
    common = _build_event(run_id, "unused")
    insert_raw_and_normalized_batch(pg_connection, [
        dict(common, dedupe_key=f"coverage-{index}", event_time_utc=stamp, event_code=code,
             primary_category=category, raw_payload={"EventCode": code, "SOURCEURL": url})
        for index, (url, code, category, stamp) in enumerate(rows)
    ])
    filters = {**dashboard_window, "country": "USA"}
    response = dashboard_client.get("/coverage", params=filters)
    assert response.status_code == 200, response.text
    body = response.json()
    assert (body["inspected_records"], body["linked_records"], body["unique_urls"], body["truncated"]) == (10, 4, 3, False)
    assert body["records_per_url"] == 4 / 3 and body["distinct_hosts"] == 2
    assert body["domains"][0] == {"domain": "example.com", "articles": 2, "records": 3}
    first = body["articles"][0]
    assert (first["url"], first["record_count"], first["category"]) == (source, 2, "diplomacy")
    assert (first["event_code"], first["event_label"]) == ("044", "Meet at a third location")
    assert first["title"] is None

    pg_connection.execute("""
        INSERT INTO article_metadata (url_key, url, title, language, metadata_slot, event_export)
        VALUES (md5(%s), %s, 'Café construction starts', 'fra', %s, %s)
    """, (source, source, start, start))
    found = dashboard_client.get("/coverage", params={**filters, "q": "café construction"}).json()
    assert found["unique_urls"] == 3 and found["search_matches"] == 1
    assert found["distinct_hosts"] == 2 and found["records_per_url"] == 4 / 3
    assert found["articles"][0]["gkg_slot"] is None
    pg_connection.execute("UPDATE article_metadata SET gkg_slot = metadata_slot, gkg_tone = 0, gkg_theme_mask = 4")
    tagged = dashboard_client.get("/briefing", params=filters).json()["articles"][0]
    assert tagged["gkg_tone"] == 0 and tagged["gkg_themes"] == ["Elections"]
    assert datetime.fromisoformat(tagged["gkg_slot"]) == start and "gkg_theme_mask" not in tagged
    pg_connection.execute("UPDATE article_metadata SET metadata_slot = metadata_slot + interval '15 minutes'")
    rolled_back = dashboard_client.get("/coverage", params=filters).json()["articles"][0]
    assert all(rolled_back[key] is None for key in ("gkg_slot", "gkg_tone", "gkg_themes"))
    assert [(a["url"], a["title"], a["title_source"]) for a in found["articles"]] == [
        (source, "Café construction starts", "gdelt_gkg")
    ]
    assert dashboard_client.get("/coverage", params={**filters, "q": "no such term"}).json()["articles"] == []
    assert dashboard_client.get("/coverage", params={**filters, "q": "x" * 81}).status_code == 422

    filtered = dashboard_client.get("/coverage", params={**filters, "domain": "EXAMPLE.COM", "category": "conflict"}).json()
    assert filtered["unique_urls"] == 3
    assert [article["url"] for article in filtered["articles"]] == [source, source + "?edition=2"]
    assert dashboard_client.get("/coverage", params={**filters, "domain": "example.com/path"}).status_code == 422
    assert dashboard_client.get("/coverage", params={**filters, "country": "GB"}).json()["articles"] == []

    monkeypatch.setattr("src.ingestion.coverage_queries.RECORD_LIMIT", 2)
    bounded = dashboard_client.get("/coverage", params=filters).json()
    assert (bounded["inspected_records"], bounded["unique_urls"], bounded["truncated"]) == (2, 1, True)


def test_enrichment_retries_without_changing_event_checkpoint(pg_connection, monkeypatch):
    from src.pipeline import article_enrichment as enrichment

    run_id = uuid4()
    insert_ingestion_run(pg_connection, run_id=run_id, trigger_mode="manual", status="started")
    url = "https://example.com/primary"
    event = dict(_build_event(run_id, "enrich"), raw_payload={"SOURCEURL": url})
    slot = event["export_time_utc"]
    later = slot + timedelta(minutes=15)
    for stamp in (slot, later):
        insert_checkpoint(pg_connection, "gdelt_events_v2", stamp, "fixture", "fixture", "completed")
    insert_raw_and_normalized_batch(pg_connection, [event])

    def unavailable(*args):
        response = Response()
        response.status_code = 404
        raise HTTPError(response=response)

    monkeypatch.setattr(enrichment, "download_bounded", unavailable)
    assert enrichment.enrich_slot(pg_connection, None, slot) == ("unavailable", 0)
    assert pg_connection.execute("SELECT status FROM article_enrichment_slots").fetchone()["status"] == "unavailable"
    assert pg_connection.execute("SELECT DISTINCT status FROM gdelt_export_checkpoints").fetchall() == [
        {"status": "completed"},
    ]

    title = "Newer headline"
    monkeypatch.setattr(enrichment, "download_bounded", lambda *args: None)
    tone = -2.5
    monkeypatch.setattr(enrichment, "read_matching_titles", lambda spool, urls: {
        url: enrichment.TitleMatch(title, None, urls[url], tone, 3),
    })
    assert enrichment.enrich_slot(pg_connection, None, later) == ("completed", 1)
    title = "Older headline"
    tone = 3.5
    assert enrichment.enrich_slot(pg_connection, None, slot) == ("completed", 1)
    assert enrichment.enrich_slot(pg_connection, None, slot) == ("completed", 1)
    assert pg_connection.execute("SELECT title, metadata_slot FROM article_metadata").fetchall() == [
        {"title": "Newer headline", "metadata_slot": later},
    ]
    assert pg_connection.execute("SELECT gkg_slot, gkg_tone, gkg_theme_mask FROM article_metadata").fetchall() == [
        {"gkg_slot": later, "gkg_tone": -2.5, "gkg_theme_mask": 3},
    ]
    assert pg_connection.execute("SELECT raw_payload FROM raw_events").fetchall() == [{"raw_payload": event["raw_payload"]}]


def test_title_queue_reserves_recent_slot_and_retries_low_coverage_once(pg_connection):
    from src.pipeline.article_enrichment import select_title_slots

    end = datetime(2026, 3, 15, 5, tzinfo=timezone.utc)
    slots = [end - timedelta(minutes=15 * i) for i in reversed(range(8))]
    for stamp in [end - timedelta(hours=7), *slots]:
        insert_checkpoint(pg_connection, "gdelt_events_v2", stamp, "fixture", "fixture", "completed")
    pg_connection.execute("""
        INSERT INTO article_enrichment_slots (export_slot,tried_at,status,matched_urls,attempts,slot_urls,titled_urls)
        VALUES (%s,now()-interval '2 hours','unavailable',0,1,100,0),
               (%s,now()-interval '5 minutes','failed',0,1,100,0),
               (%s,now()-interval '2 hours','completed',15,1,100,15),
               (%s,now()-interval '2 hours','completed',15,2,100,15)
    """, tuple(slots[:4]))
    assert select_title_slots(pg_connection, end, 6, 4) == [slots[i] for i in (0, 2, 4, 7)]
    assert select_title_slots(pg_connection, end, 6, 1) == [slots[0]]


def test_article_cleanup_keeps_old_title_when_url_has_a_retained_record(pg_connection):
    from src.pipeline.article_enrichment import prune_titles

    end = datetime(2026, 3, 15, tzinfo=timezone.utc)
    past = end - timedelta(days=18)
    repeat = "https://example.com/repeat"
    gone = "https://example.com/gone"
    for url in (repeat, gone):
        pg_connection.execute("""
            INSERT INTO article_metadata (url_key,url,title,metadata_slot,event_export)
            VALUES (md5(%s),%s,'Title',%s,%s)
        """, (url, url, past, past))
    insert_checkpoint(pg_connection, "gdelt_events_v2", end, "fixture", "fixture", "completed")
    run = uuid4()
    insert_ingestion_run(pg_connection, run_id=run, trigger_mode="manual", status="started")
    event = dict(_build_event(run, "repeat-title"), export_time_utc=end, raw_payload={"SOURCEURL": repeat})
    insert_raw_and_normalized_batch(pg_connection, [event])
    assert prune_titles(pg_connection) == (1, 1, 0)
    assert pg_connection.execute("SELECT url,event_export FROM article_metadata").fetchall() == [
        {"url": repeat, "event_export": end},
    ]


def test_history_category_changes_match_raw_counts_for_complete_adjacent_windows(dashboard_client, pg_connection):
    end = datetime(2026, 3, 15, tzinfo=timezone.utc)
    split = end - timedelta(days=1)
    previous = split - timedelta(days=1)
    pg_connection.execute("""
        INSERT INTO event_history_coverage (export_time_utc)
        SELECT stamp FROM generate_series(%s::timestamptz, %s::timestamptz, interval '15 minutes') stamp
    """, (previous, end - timedelta(minutes=15)))
    run_id = uuid4()
    insert_ingestion_run(pg_connection, run_id=run_id, trigger_mode="manual", status="started")
    common = _build_event(run_id, "unused")
    insert_raw_and_normalized_batch(pg_connection, [
        dict(common, dedupe_key=f"shifts-{index}", primary_category=category, event_time_utc=stamp)
        for index, (category, stamp) in enumerate([
            ("conflict", previous), ("conflict", split), ("diplomacy", split), ("politics", end),
        ])
    ])
    body = dashboard_client.get("/history", params={"end": end.isoformat(), "country": "USA"}).json()
    shifts = body["comparison_24h"]["category_changes"]
    counts = pg_connection.execute("""
        SELECT primary_category AS category, count(*) FILTER (WHERE event_time_utc >= %s) AS current,
               count(*) FILTER (WHERE event_time_utc < %s) AS previous
        FROM normalized_events WHERE event_time_utc >= %s AND event_time_utc < %s AND country_code = 'USA'
        GROUP BY primary_category
    """, (split, split, previous, end)).fetchall()
    assert shifts == [dict(row, change=row["current"] - row["previous"])
                      for row in sorted(counts, key=lambda row: -abs(row["current"] - row["previous"]))]
    assert body["comparison_7d"]["category_changes"] == []
    pg_connection.execute("DELETE FROM event_history_coverage WHERE export_time_utc = %s", (split,))
    incomplete = dashboard_client.get("/history", params={"end": end.isoformat()}).json()
    assert incomplete["comparison_24h"]["category_changes"] == []
    assert "country_shares" not in incomplete["comparison_24h"]


def test_history_country_shares_match_filtered_records_and_track_retention(dashboard_client, pg_connection):
    end = datetime(2026, 3, 15, tzinfo=timezone.utc)
    split = end - timedelta(days=1)
    start = end - timedelta(days=2)
    pg_connection.execute("""
        INSERT INTO event_history_coverage
        SELECT stamp FROM generate_series(%s::timestamptz - interval '336 hours',
            %s::timestamptz - interval '15 minutes', interval '15 minutes') stamp
    """, (end, end))
    run_id = uuid4()
    insert_ingestion_run(pg_connection, run_id=run_id, trigger_mode="manual", status="started")
    common = _build_event(run_id, "unused")
    insert_raw_and_normalized_batch(pg_connection, [
        dict(common, dedupe_key=f"share-{group}-{n}", action_geo_country_code=code, country_name=name,
             primary_category=category, event_time_utc=stamp)
        for group, (stamp, code, name, category, size) in enumerate([
            (start, "CA", "Canada", "conflict", 20), (start, "US", "United States", "conflict", 20),
            (split, "CA", "Canada", "conflict", 30), (split, None, "Unknown", "conflict", 50),
            (split, "CA", "Canada", "politics", 10), (end, "CA", "Canada", "conflict", 10),
        ]) for n in range(size)
    ])
    params = {"end": (end + timedelta(minutes=29)).isoformat(), "category": "conflict", "country": "CA"}
    body = dashboard_client.get("/history", params=params).json()
    comparison = body["comparison_24h"]
    assert (comparison["current"]["observed"], comparison["previous"]["observed"]) == (30, 20)
    shares = comparison["country_shares"]
    assert (shares["current_total"], shares["previous_total"]) == (80, 40)
    assert shares["rows"] == [dict(country_code="CA", country_name="Canada", previous=20, current=30,
                                   current_retained=30, previous_retained=20, change_points=-12.5)]
    assert body["comparison_7d"]["country_shares"]["rows"] == []
    pg_connection.execute("SET LOCAL gnm.retention_cleanup = 'on'")
    pg_connection.execute("DELETE FROM normalized_events WHERE event_time_utc < %s", (split,))
    archived = dashboard_client.get("/history", params=params).json()["comparison_24h"]
    assert archived["previous"]["retained"] == 0 and archived["previous"]["observed"] == 20
    assert archived["country_shares"]["rows"][0] == {**shares["rows"][0], "previous_retained": 0}


def test_weekly_country_shares_require_two_complete_weeks(dashboard_client, pg_connection):
    end = datetime(2026, 3, 15, tzinfo=timezone.utc)
    start, split = end - timedelta(days=14), end - timedelta(days=7)
    pg_connection.execute("""
        INSERT INTO event_history_coverage
        SELECT stamp FROM generate_series(%s::timestamptz,
            %s::timestamptz - interval '15 minutes', interval '15 minutes') stamp
    """, (start, end))
    pg_connection.execute("""
        INSERT INTO event_hourly_counts VALUES
            (%s, 'US', 'United States', 'politics', 0, 0, 80),
            (%s, 'CA', 'Canada', 'politics', 0, 0, 20),
            (%s, 'US', 'United States', 'politics', 25, 0, 90),
            (%s, 'CA', 'Canada', 'politics', 30, 0, 60)
    """, (start, start, split, split))
    params = {"end": end.isoformat()}
    week = dashboard_client.get("/history", params=params).json()["comparison_7d"]
    assert week["current"]["completed"] == week["previous"]["completed"] == 672
    assert week["current"]["retained"] == 55
    assert [(r["country_code"], r["change_points"]) for r in week["country_shares"]["rows"]] == [
        ("CA", 20), ("US", -20),
    ]
    pg_connection.execute("DELETE FROM event_history_coverage WHERE export_time_utc = %s", (start,))
    body = dashboard_client.get("/history", params=params).json()
    assert "country_shares" not in body["comparison_7d"]
    assert body["comparison_24h"]["absolute_change"] == 0


def test_legacy_momentum_uses_hourly_rates_on_both_sides(pg_connection):
    from src.main import MOMENTUM_SQL

    now = pg_connection.execute("SELECT now() AS stamp").fetchone()["stamp"].astimezone(timezone.utc)
    run_id = uuid4()
    insert_ingestion_run(pg_connection, run_id=run_id, trigger_mode="manual", status="started")
    common = _build_event(run_id, "unused")
    insert_raw_and_normalized_batch(pg_connection, [
        dict(common, dedupe_key=f"momentum-{offset}", event_time_utc=now - timedelta(hours=offset, minutes=30))
        for offset in range(24)
    ])
    result, = pg_connection.execute(MOMENTUM_SQL).fetchall()
    assert (result["c_3h"], result["c_24h_hourly_avg"], result["momentum_ratio"]) == (3, 1, 1)


def test_context_backfill_matches_archived_identity_and_keeps_raw_unchanged(dashboard_client, pg_connection):
    run_id = uuid4()
    insert_ingestion_run(pg_connection, run_id=run_id, trigger_mode="manual", status="started")
    event = _build_event(run_id, "verify-source-context")
    payload = {"GLOBALEVENTID": "100", "SQLDATE": "20260315", "DATEADDED": "20260315000000",
               "EventCode": "190", "ActionGeo_CountryCode": "USA", "SOURCEURL": "https://example.org/page"}
    insert_raw_and_normalized_batch(pg_connection, [dict(event, raw_payload=payload)])
    slot = event["export_time_utc"]
    pg_connection.execute("""
        INSERT INTO gdelt_export_checkpoints (export_time_utc, export_url, export_filename, status)
        VALUES (%s, 'fixture', 'fixture', 'completed')
    """, (slot,))
    archive = dict(payload, ActionGeo_Type="0", Actor1CountryCode="GBR", Actor2CountryCode="")
    rejected = restore_source_context(pg_connection, slot, [dict(archive, SOURCEURL="https://example.org/other")], apply=True)
    assert rejected["identity_mismatch"] == 1 and rejected["written"] == 0
    ambiguous = restore_source_context(pg_connection, slot, [archive, dict(archive, ActionGeo_Type="1")], apply=True)
    assert ambiguous["missing_or_ambiguous_id"] == 1 and ambiguous["written"] == 0
    assert restore_source_context(pg_connection, slot, [archive])["matched"] == 1
    assert pg_connection.execute("SELECT count(*) AS n FROM gdelt_event_context").fetchone()["n"] == 0
    applied = restore_source_context(pg_connection, slot, [archive], apply=True)
    assert (applied["written"], applied["cleared_coordinates"]) == (1, 1)
    assert restore_source_context(pg_connection, slot, [archive], apply=True)["written"] == 0
    assert pg_connection.execute("SELECT raw_payload FROM raw_events").fetchone()["raw_payload"] == payload
    assert pg_connection.execute("SELECT live_count, historical_count, live_geolocated FROM event_hourly_counts").fetchone() == {
        "live_count": 1, "historical_count": 1, "live_geolocated": 0,
    }
    window = {"start": event["event_time_utc"].isoformat(), "end": (slot + timedelta(hours=1)).isoformat()}
    row, = dashboard_client.get("/events", params=window).json()["rows"]
    assert row["geographic_precision"] == "none" and row["latitude"] is None
    assert row["actor1_country_name"] == "United Kingdom" and row["actor2_country_name"] is None


def test_varied_coverage_orders_hosts_without_changing_counts(dashboard_client, pg_connection, dashboard_window):
    run_id = uuid4()
    insert_ingestion_run(pg_connection, run_id=run_id, trigger_mode="manual", status="started")
    common = _build_event(run_id, "unused")
    rows = [dict(common, dedupe_key=f"variety-{index}",
                 raw_payload={"EventCode": "190", "ActionGeo_Type": "3", "SOURCEURL": url})
            for index, url in enumerate(["https://another.example/story", "https://www.example.com/first",
                                        "https://example.com/second", "https://example.com/third"])]
    insert_raw_and_normalized_batch(pg_connection, rows)
    filters = {**dashboard_window, "country": "USA"}
    older = dashboard_client.get("/coverage", params=filters).json()
    varied = dashboard_client.get("/coverage", params={**filters, "order": "varied"}).json()
    assert older["articles"][3]["domain"] == "another.example"
    assert varied["articles"][2]["domain"] == "another.example"
    assert varied["articles"][0]["geographic_precision"] == "locality"
    assert varied["articles"][0]["actor1_name"] == "POLICE"
    assert varied["unique_urls"] == older["unique_urls"] == 4
    assert varied["linked_records"] == older["linked_records"] == 4


def test_coverage_pages_keep_sample_counts_and_cap_browsing(dashboard_client, pg_connection, dashboard_window):
    run = uuid4()
    insert_ingestion_run(pg_connection, run_id=run, trigger_mode="manual", status="started")
    base = _build_event(run, "unused")
    urls = [f"https://example.com/story/{i}" for i in range(75)]
    insert_raw_and_normalized_batch(pg_connection, [
        dict(base, dedupe_key=f"page-{i}", raw_payload={"SOURCEURL": url})
        for i, url in enumerate(urls)
    ])
    timestamp = base["event_time_utc"]
    pg_connection.execute("""
        INSERT INTO article_metadata (url_key,url,title,metadata_slot,event_export)
        SELECT md5(url),url,'Test headline',%s,%s FROM unnest(%s::text[]) url
    """, (timestamp, timestamp, urls))
    filters = {**dashboard_window, "domain": "example.com", "q": "headline"}
    replies = [dashboard_client.get("/coverage", params={**filters, "page": page}).json()
               for page in range(1, 7)]
    assert all((r["source_urls"], r["titled_urls"], r["search_matches"]) == (75, 75, 75) for r in replies)
    assert [r["has_more"] for r in replies] == [True] * 5 + [False]
    assert len({a["url"] for r in replies for a in r["articles"]}) == 72
    assert dashboard_client.get("/coverage", params={**filters, "page": 7}).status_code == 422


def test_briefing_coverage_returns_latest_titled_urls_and_keeps_slice_counts(pg_connection, monkeypatch):
    from src.ingestion.coverage_queries import fetch_source_coverage
    from src.ingestion.dashboard_queries import EventFilters

    run_id = uuid4()
    insert_ingestion_run(pg_connection, run_id=run_id, trigger_mode="manual", status="started")
    base = _build_event(run_id, "unused")
    start = datetime(2026, 3, 15, tzinfo=timezone.utc)
    window = EventFilters(start, start + timedelta(hours=6), None, None)
    brief_urls = [f"https://example.com/brief/{index}" for index in range(241)]
    untitled_urls = [f"https://example.com/untitled/{index}" for index in range(10)]
    rows = [
        dict(base, dedupe_key=f"briefing-{index}", event_time_utc=start + timedelta(seconds=index * 60),
             raw_payload={"EventCode": "190", "SOURCEURL": url})
        for index, url in enumerate(brief_urls)
    ]
    # A second, older, differently categorized record for the newest exact URL.
    rows.append(dict(base, dedupe_key="briefing-politics-record", primary_category="politics", event_code="044",
                     event_time_utc=start + timedelta(seconds=240 * 60 - 30),
                     raw_payload={"EventCode": "044", "SOURCEURL": brief_urls[240]}))
    # Untitled URLs interleave in time, including newer than the oldest titled URL.
    rows.extend(
        dict(base, dedupe_key=f"briefing-untitled-{index}", event_time_utc=start + timedelta(seconds=5 + index * 10),
             raw_payload={"EventCode": "190", "SOURCEURL": url})
        for index, url in enumerate(untitled_urls)
    )
    rows.append(dict(base, dedupe_key="briefing-ca-untitled", action_geo_country_code="CA", country_name="Canada",
                     action_geo_lat=Decimal("45.4215"), action_geo_long=Decimal("-75.6972"),
                     event_time_utc=start + timedelta(seconds=30),
                     raw_payload={"EventCode": "190", "SOURCEURL": "https://ca.example/untitled"}))
    insert_raw_and_normalized_batch(pg_connection, rows)
    pg_connection.execute(
        """
        INSERT INTO article_metadata (url_key, url, title, language, metadata_slot, event_export)
        SELECT md5(url), url, 'Briefing headline', 'eng', %s, %s FROM unnest(%s::text[]) url
        """,
        (start, start, brief_urls),
    )

    summary = fetch_source_coverage(pg_connection, window, None, briefing=True)
    # Whole-slice counts stay untouched: untitled URLs still count there.
    assert (summary["inspected_records"], summary["linked_records"], summary["unique_urls"],
            summary["source_urls"], summary["titled_urls"]) == (253, 253, 252, 252, 241)
    assert (summary["truncated"], summary["search_matches"]) == (False, None)
    assert summary["domains"][0] == {"domain": "example.com", "articles": 251, "records": 252}

    # Articles carry only the newest 240 titled exact URLs, newest first, so the
    # oldest titled URL leaves the page even though untitled URLs are newer.
    expected_urls = [brief_urls[index] for index in range(240, 0, -1)]
    assert [article["url"] for article in summary["articles"]] == expected_urls
    assert all(article["title"] == "Briefing headline" and article["title_source"] == "gdelt_gkg"
               and article["language"] == "eng" for article in summary["articles"])
    assert summary["has_more"] is True
    newest, oldest_shown = summary["articles"][0], summary["articles"][-1]
    assert (newest["url"], newest["record_count"], newest["category"]) == (brief_urls[240], 2, "conflict")
    assert datetime.fromisoformat(newest["latest_record_time"]) == start + timedelta(seconds=240 * 60)
    assert oldest_shown["url"] == brief_urls[1]

    # A non-briefing call keeps the existing page and pool semantics over the same counts.
    paged = fetch_source_coverage(pg_connection, window, None)
    counts = ("inspected_records", "linked_records", "unique_urls", "source_urls", "titled_urls", "truncated")
    assert {key: paged[key] for key in counts} == {key: summary[key] for key in counts}
    assert len(paged["articles"]) == 12 and [a["url"] for a in paged["articles"]] == expected_urls[:12]
    assert paged["has_more"] is True

    # Filters narrow the inspected slice before briefing selection; the duplicate
    # record then stands alone with its own category and timestamp.
    politics = fetch_source_coverage(pg_connection, EventFilters(start, start + timedelta(hours=6), None, "politics"),
                                     None, briefing=True)
    assert (politics["inspected_records"], politics["unique_urls"], politics["titled_urls"]) == (1, 1, 1)
    politics_article, = politics["articles"]
    assert (politics_article["url"], politics_article["record_count"], politics_article["category"]) == (
        brief_urls[240], 1, "politics")
    assert datetime.fromisoformat(politics_article["latest_record_time"]) == start + timedelta(seconds=240 * 60 - 30)
    assert politics["has_more"] is False

    # A country whose only URL has no title yields an empty briefing, not untitled articles.
    untitled_only = fetch_source_coverage(pg_connection, EventFilters(start, start + timedelta(hours=6), "CA", None),
                                          None, briefing=True)
    assert (untitled_only["inspected_records"], untitled_only["unique_urls"],
            untitled_only["titled_urls"]) == (1, 1, 0)
    assert untitled_only["articles"] == [] and untitled_only["has_more"] is False

    # With exactly 240 titled URLs in scope, the full titled set is returned and
    # untitled extras no longer claim more headlines.
    pg_connection.execute("DELETE FROM article_metadata WHERE url = %s", (brief_urls[1],))
    exact = fetch_source_coverage(pg_connection, window, None, briefing=True)
    assert (exact["inspected_records"], exact["unique_urls"], exact["titled_urls"]) == (253, 252, 240)
    assert exact["has_more"] is False
    assert [article["url"] for article in exact["articles"]] == (
        [brief_urls[index] for index in range(240, 1, -1)] + [brief_urls[0]])

    # Briefing still respects the shared record slice, including the truncation flag.
    monkeypatch.setattr("src.ingestion.coverage_queries.RECORD_LIMIT", 20)
    sliced = fetch_source_coverage(pg_connection, window, None, briefing=True)
    assert (sliced["inspected_records"], sliced["truncated"]) == (20, True)
    assert (sliced["unique_urls"], sliced["titled_urls"], sliced["linked_records"]) == (19, 19, 20)
    assert [article["url"] for article in sliced["articles"]] == [
        brief_urls[index] for index in range(240, 221, -1)]
    assert sliced["has_more"] is False


def test_archived_rule_boundary_preserves_world_totals_but_withholds_category_changes(dashboard_client, pg_connection):
    end = datetime(2026, 3, 15, tzinfo=timezone.utc)
    cutoff = end - timedelta(days=1)
    pg_connection.execute("UPDATE event_category_revision SET corrected_from = %s", (cutoff,))
    pg_connection.execute("""
        INSERT INTO event_history_coverage
        SELECT stamp FROM generate_series(%s::timestamptz, %s::timestamptz, interval '15 minutes') AS slots(stamp)
    """, (cutoff - timedelta(days=1), end - timedelta(minutes=15)))
    params = {"end": end.isoformat()}
    overall = dashboard_client.get("/history", params=params).json()
    filtered = dashboard_client.get("/history", params={**params, "category": "cyber"}).json()
    assert overall["comparison_24h"]["absolute_change"] == 0
    assert overall["comparison_24h"]["category_rules_changed"]
    assert "category_changes" not in overall["comparison_24h"]
    assert filtered["comparison_24h"]["absolute_change"] is None
    assert "country_shares" not in filtered["comparison_24h"]
    assert "country_shares" in overall["comparison_24h"]
    assert filtered["daily"][-1]["count"] == 0 and filtered["daily"][-2]["count"] is None


def test_mixed_stored_labels_resolve_by_fips_code_without_rewriting_rows(dashboard_client, pg_connection):
    from src.ingestion.repository import fetch_event_stats, fetch_recent_normalized_events

    start = datetime(2026, 3, 15, 0, 0, tzinfo=timezone.utc)
    end = start + timedelta(hours=3)
    run_id = uuid4()
    insert_ingestion_run(pg_connection, run_id=run_id, trigger_mode="manual", status="started")
    base = _build_event(run_id, "unused")

    # Realistic mixed legacy and canonical labels stored for the same FIPS code.
    specs = [
        ("gv-old", "GV", "Equatorial Guinea", start + timedelta(hours=1), "Conakry", "https://gv-old.example/a"),
        ("gv-new", "GV", "Guinea", start + timedelta(hours=1, minutes=10), "Kankan", "https://gv-new.example/b"),
        ("gv-edge", "GV", "Equatorial Guinea", start + timedelta(minutes=20), "Labe", "https://gv-edge.example/c"),
        ("ek-cur", "EK", "Equatorial Guinea", start + timedelta(hours=1, minutes=5), "Malabo", "https://ek.example/d"),
        ("lo-old", "LO", "Czechoslovakia", start + timedelta(hours=1, minutes=15), "Bratislava", "https://lo-old.example/e"),
        ("lo-new", "LO", "Slovakia", start + timedelta(hours=1, minutes=20), "Kosice", "https://lo-new.example/f"),
        ("ez-cur", "EZ", "Czech Republic", start + timedelta(hours=1, minutes=25), "Prague", "https://ez.example/g"),
    ]
    rows = [
        dict(
            base,
            dedupe_key=key,
            global_event_id=index + 1000,
            action_geo_country_code=code,
            country_name=label,
            action_geo_full_name=city,
            event_time_utc=stamp,
            raw_payload={
                "EventCode": "190",
                "ActionGeo_CountryCode": code,
                "SOURCEURL": url,
            },
        )
        for index, (key, code, label, stamp, city, url) in enumerate(specs)
    ]
    insert_raw_and_normalized_batch(pg_connection, rows)
    pg_connection.execute(
        """
        INSERT INTO article_metadata (url_key, url, title, language, metadata_slot, event_export)
        SELECT md5(url), url, 'Geo headline', 'eng', %s, %s FROM unnest(%s::text[]) url
        """,
        (start, start, [spec[5] for spec in specs]),
    )

    # /countries catalog keeps all four codes distinct with canonical names.
    catalog = {
        row["country_code"]: row["country_name"]
        for row in dashboard_client.get("/countries").json()["rows"]
    }
    assert {code: catalog[code] for code in ("GV", "EK", "LO", "EZ")} == {
        "GV": "Guinea",
        "EK": "Equatorial Guinea",
        "LO": "Slovakia",
        "EZ": "Czech Republic",
    }

    # /analytics consolidates mixed old/new rollup + partial-hour edge rows by code.
    window = {"start": (start + timedelta(minutes=15)).isoformat(), "end": end.isoformat()}
    analytics = dashboard_client.get("/analytics", params=window).json()
    assert analytics["summary"]["total_events"] == 7
    assert analytics["summary"]["countries_with_events"] == 4
    assert analytics["country_counts"] == [
        {"country_code": "GV", "country_name": "Guinea", "count": 3},
        {"country_code": "LO", "country_name": "Slovakia", "count": 2},
        {"country_code": "EK", "country_name": "Equatorial Guinea", "count": 1},
        {"country_code": "EZ", "country_name": "Czech Republic", "count": 1},
    ]
    assert analytics["country_counts_truncated"] is False

    # /events resolves labels by code while preserving raw identifiers and original codes.
    events = dashboard_client.get("/events", params=window).json()["rows"]
    assert {row["global_event_id"]: (row["country_code"], row["country_name"], row["original_country_code"], row["country_status"])
            for row in events} == {
        1000: ("GV", "Guinea", "GV", "mapped"),
        1001: ("GV", "Guinea", "GV", "mapped"),
        1002: ("GV", "Guinea", "GV", "mapped"),
        1003: ("EK", "Equatorial Guinea", "EK", "mapped"),
        1004: ("LO", "Slovakia", "LO", "mapped"),
        1005: ("LO", "Slovakia", "LO", "mapped"),
        1006: ("EZ", "Czech Republic", "EZ", "mapped"),
    }
    assert [row["country_name"] for row in dashboard_client.get("/events", params={**window, "country": "GV"}).json()["rows"]] == ["Guinea"] * 3
    assert [row["country_name"] for row in dashboard_client.get("/events", params={**window, "country": "EK"}).json()["rows"]] == ["Equatorial Guinea"]
    assert [row["country_name"] for row in dashboard_client.get("/events", params={**window, "country": "LO"}).json()["rows"]] == ["Slovakia"] * 2
    assert [row["country_name"] for row in dashboard_client.get("/events", params={**window, "country": "EZ"}).json()["rows"]] == ["Czech Republic"]

    # /country-profile groups by code across mixed labels and never leaks pairs.
    for code, expected_name, expected_locations in [
        ("GV", "Guinea", {"Conakry", "Kankan", "Labe"}),
        ("EK", "Equatorial Guinea", {"Malabo"}),
        ("LO", "Slovakia", {"Bratislava", "Kosice"}),
        ("EZ", "Czech Republic", {"Prague"}),
    ]:
        profile = dashboard_client.get("/country-profile", params={**window, "country": code}).json()
        assert profile["country_code"] == code
        assert profile["country_name"] == expected_name
        assert {item["label"] for item in profile["locations"]} == expected_locations

    # /coverage and /briefing resolve stale labels without adding unexpected country_code keys.
    for path in ("/coverage", "/briefing"):
        articles = dashboard_client.get(path, params=window).json()["articles"]
        by_url = {article["url"]: article for article in articles}
        assert by_url["https://gv-old.example/a"]["country_name"] == "Guinea"
        assert by_url["https://gv-new.example/b"]["country_name"] == "Guinea"
        assert by_url["https://ek.example/d"]["country_name"] == "Equatorial Guinea"
        assert by_url["https://lo-old.example/e"]["country_name"] == "Slovakia"
        assert by_url["https://lo-new.example/f"]["country_name"] == "Slovakia"
        assert by_url["https://ez.example/g"]["country_name"] == "Czech Republic"
        assert all("country_code" not in article for article in articles)

    # /spikes consolidates mixed old/new GV baseline+recent rows and separates EK (same for LO vs EZ).
    spike_rows = []
    for days_before, count in ((0, 10), (1, 2), (2, 2)):
        for index in range(count):
            stamp = start - timedelta(days=days_before) + timedelta(minutes=index)
            gv_label = "Equatorial Guinea" if index % 2 == 0 else "Guinea"
            lo_label = "Czechoslovakia" if index % 2 == 0 else "Slovakia"
            spike_rows.append(dict(base, dedupe_key=f"sp-gv-{days_before}-{index}", primary_category="economics",
                                   action_geo_country_code="GV", country_name=gv_label, event_time_utc=stamp,
                                   raw_payload={"EventCode": "190", "ActionGeo_CountryCode": "GV"}))
            spike_rows.append(dict(base, dedupe_key=f"sp-lo-{days_before}-{index}", primary_category="economics",
                                   action_geo_country_code="LO", country_name=lo_label, event_time_utc=stamp,
                                   raw_payload={"EventCode": "190", "ActionGeo_CountryCode": "LO"}))
    # EK and EZ have 6 recent rows each: if the 5 stale GV/LO rows leaked, they would hit 11 and appear as spikes.
    for days_before, count in ((0, 6), (1, 2), (2, 2)):
        for index in range(count):
            stamp = start - timedelta(days=days_before) + timedelta(minutes=index)
            spike_rows.append(dict(base, dedupe_key=f"sp-ek-{days_before}-{index}", primary_category="economics",
                                   action_geo_country_code="EK", country_name="Equatorial Guinea", event_time_utc=stamp,
                                   raw_payload={"EventCode": "190", "ActionGeo_CountryCode": "EK"}))
            spike_rows.append(dict(base, dedupe_key=f"sp-ez-{days_before}-{index}", primary_category="economics",
                                   action_geo_country_code="EZ", country_name="Czech Republic", event_time_utc=stamp,
                                   raw_payload={"EventCode": "190", "ActionGeo_CountryCode": "EZ"}))
    insert_raw_and_normalized_batch(pg_connection, spike_rows)
    spikes = dashboard_client.get("/spikes", params={"start": start.isoformat(), "end": end.isoformat(), "category": "economics"}).json()["rows"]
    assert {row["country_name"]: (row["recent_count"], row["baseline_avg"]) for row in spikes} == {
        "Guinea": (10, 2),
        "Slovakia": (10, 2),
    }

    # /history country_shares sums mixed old/new rollups by code and preserves totals.
    hist_end = datetime(2026, 3, 15, 2, 0, tzinfo=timezone.utc)
    hist_split = hist_end - timedelta(days=1)
    hist_prev = hist_end - timedelta(days=2)
    pg_connection.execute("""
        INSERT INTO event_history_coverage
        SELECT stamp FROM generate_series(%s::timestamptz, %s::timestamptz - interval '15 minutes', interval '15 minutes') stamp
    """, (hist_prev, hist_end))
    pg_connection.execute("""
        INSERT INTO event_hourly_counts (hour_utc, country_code, country_name, primary_category, live_count, live_geolocated, historical_count)
        VALUES
            (%s, 'GV', 'Equatorial Guinea', 'politics', 10, 0, 10),
            (%s, 'GV', 'Guinea',            'politics', 15, 0, 15),
            (%s, 'EK', 'Equatorial Guinea', 'politics', 20, 0, 20),
            (%s, 'LO', 'Czechoslovakia',    'politics', 12, 0, 12),
            (%s, 'LO', 'Slovakia',          'politics', 13, 0, 13),
            (%s, 'EZ', 'Czech Republic',    'politics', 20, 0, 20),
            (%s, 'GV', 'Equatorial Guinea', 'politics', 20, 0, 20),
            (%s, 'EK', 'Equatorial Guinea', 'politics', 20, 0, 20),
            (%s, 'LO', 'Czechoslovakia',    'politics', 20, 0, 20),
            (%s, 'EZ', 'Czech Republic',    'politics', 20, 0, 20)
    """, (hist_split, hist_split, hist_split, hist_split, hist_split, hist_split, hist_prev, hist_prev, hist_prev, hist_prev))
    shares = dashboard_client.get("/history", params={"end": hist_end.isoformat(), "category": "politics"}).json()["comparison_24h"]["country_shares"]
    assert shares["current_total"] == 90 and shares["previous_total"] == 80
    assert {row["country_code"]: (row["country_name"], row["previous"], row["current"]) for row in shares["rows"]} == {
        "GV": ("Guinea", 20, 25),
        "EK": ("Equatorial Guinea", 20, 20),
        "LO": ("Slovakia", 20, 25),
        "EZ": ("Czech Republic", 20, 20),
    }

    # Stored raw and normalized rows keep their original stale labels untouched.
    stored = pg_connection.execute("""
        SELECT r.dedupe_key, r.action_geo_country_code, n.country_code, n.country_name
        FROM raw_events r JOIN normalized_events n ON n.raw_event_id = r.id
        WHERE r.dedupe_key IN ('gv-old', 'lo-old') ORDER BY r.dedupe_key
    """).fetchall()
    assert stored == [
        {"dedupe_key": "gv-old", "action_geo_country_code": "GV", "country_code": "GV", "country_name": "Equatorial Guinea"},
        {"dedupe_key": "lo-old", "action_geo_country_code": "LO", "country_code": "LO", "country_name": "Czechoslovakia"},
    ]

    # Direct repository helpers resolve labels consistently on live-window rows.
    with pg_connection.transaction(force_rollback=True):
        now = datetime.now(timezone.utc)
        insert_raw_and_normalized_batch(pg_connection, [
            dict(base, dedupe_key="stats-gv-old", action_geo_country_code="GV", country_name="Equatorial Guinea", event_time_utc=now),
            dict(base, dedupe_key="stats-gv-new", action_geo_country_code="GV", country_name="Guinea", event_time_utc=now),
            dict(base, dedupe_key="stats-ek", action_geo_country_code="EK", country_name="Equatorial Guinea", event_time_utc=now),
            dict(base, dedupe_key="stats-lo-old", action_geo_country_code="LO", country_name="Czechoslovakia", event_time_utc=now),
        ])
        recent = fetch_recent_normalized_events(pg_connection, limit=4)
        assert {row["country_code"]: row["country_name"] for row in recent} == {
            "GV": "Guinea",
            "EK": "Equatorial Guinea",
            "LO": "Slovakia",
        }
        stats = fetch_event_stats(pg_connection, hours=1)
        assert stats["top_countries"] == [
            {"country_name": "Guinea", "count": 2},
            {"country_name": "Equatorial Guinea", "count": 1},
            {"country_name": "Slovakia", "count": 1},
        ]
