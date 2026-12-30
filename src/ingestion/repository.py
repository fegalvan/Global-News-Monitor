"""Repository functions for Stage 1 ingestion state and raw event persistence."""

from __future__ import annotations

import json
from collections.abc import Sequence
from dataclasses import replace
from datetime import datetime, timedelta
from typing import Any
from uuid import UUID

import psycopg

from src.ingestion.dashboard_queries import EventFilters
from src.utils.country_mapping import (
    COUNTRY_NAME_BY_CODE,
    UNKNOWN_COUNTRY_NAME,
    resolve_country_name,
)

SPIKES_SQL = """
WITH country_lookup(code, name) AS (
    SELECT * FROM unnest(%s::text[], %s::text[])
),
recent_raw AS (
    SELECT
        primary_category AS category,
        country_code,
        country_name,
        COUNT(*) AS count
    FROM normalized_events
    WHERE {recent}
    GROUP BY 1, 2, 3
),
recent AS (
    SELECT
        r.category,
        COALESCE(cl.name, NULLIF(BTRIM(r.country_name), ''), 'Unknown') AS country_name,
        SUM(r.count) AS recent_count
    FROM recent_raw r
    LEFT JOIN country_lookup cl ON cl.code = UPPER(BTRIM(r.country_code))
    GROUP BY 1, 2
),
baseline_raw AS (
    SELECT
        primary_category AS category,
        country_code,
        country_name,
        date_trunc('day', event_time_utc AT TIME ZONE 'UTC') AS day_bucket,
        COUNT(*) AS count
    FROM normalized_events
    WHERE {baseline}
    GROUP BY 1, 2, 3, 4
),
baseline_daily AS (
    SELECT
        b.category,
        COALESCE(cl.name, NULLIF(BTRIM(b.country_name), ''), 'Unknown') AS country_name,
        b.day_bucket,
        SUM(b.count) AS daily_count
    FROM baseline_raw b
    LEFT JOIN country_lookup cl ON cl.code = UPPER(BTRIM(b.country_code))
    GROUP BY 1, 2, 3
),
baseline_stats AS (
    SELECT
        category,
        country_name,
        AVG(daily_count) AS baseline_avg,
        STDDEV_POP(daily_count) AS baseline_std
    FROM baseline_daily
    GROUP BY 1, 2
)
SELECT
    r.category,
    r.country_name,
    r.recent_count,
    b.baseline_avg,
    ROUND(
        (r.recent_count - b.baseline_avg) / NULLIF(b.baseline_std, 0),
        2
    ) AS z_score,
    ROUND(r.recent_count / NULLIF(b.baseline_avg, 0), 2) AS lift_ratio
FROM recent r
JOIN baseline_stats b
    ON r.category = b.category
   AND r.country_name = b.country_name
WHERE r.recent_count >= 10
ORDER BY z_score DESC NULLS LAST, lift_ratio DESC
LIMIT 50
"""

INGEST_ADVISORY_LOCK_KEY = 7042026

TENSION_SQL = """
SELECT
    COALESCE(actor1_name, 'Unknown') AS actor1,
    COALESCE(actor2_name, 'Unknown') AS actor2,
    primary_category AS category,
    COUNT(*) AS event_count,
    ROUND(AVG(goldstein_score), 2) AS avg_tone,
    MIN(goldstein_score) AS worst_tone
FROM normalized_events
WHERE {recent}
  AND goldstein_score <= -5
GROUP BY 1, 2, 3
HAVING COUNT(*) >= 3
ORDER BY avg_tone ASC, event_count DESC
LIMIT 50
"""


def insert_ingestion_run(
    connection: psycopg.Connection,
    run_id: UUID,
    trigger_mode: str,
    status: str = "started",
) -> None:
    """Create a new ingestion run audit record."""

    with connection.cursor() as cursor:
        cursor.execute(
            """
            INSERT INTO ingestion_runs (
                id,
                status,
                trigger_mode
            )
            VALUES (%s, %s, %s)
            """,
            (run_id, status, trigger_mode),
        )


def update_ingestion_run(
    connection: psycopg.Connection,
    run_id: UUID,
    status: str,
    exports_seen: int | None = None,
    exports_completed: int | None = None,
    events_inserted: int | None = None,
    events_duplicated: int | None = None,
    error_summary: str | None = None,
    finished: bool = False,
) -> None:
    """Update ingestion run counters and final status."""

    with connection.cursor() as cursor:
        cursor.execute(
            """
            UPDATE ingestion_runs
            SET status = %s,
                exports_seen = COALESCE(%s, exports_seen),
                exports_completed = COALESCE(%s, exports_completed),
                events_inserted = COALESCE(%s, events_inserted),
                events_duplicated = COALESCE(%s, events_duplicated),
                error_summary = COALESCE(%s, error_summary),
                finished_at = CASE WHEN %s THEN NOW() ELSE finished_at END
            WHERE id = %s
            """,
            (
                status,
                exports_seen,
                exports_completed,
                events_inserted,
                events_duplicated,
                error_summary,
                finished,
                run_id,
            ),
        )


def insert_checkpoint(
    connection: psycopg.Connection,
    source: str,
    export_time_utc: datetime,
    export_url: str,
    export_filename: str,
    status: str = "pending",
) -> dict[str, Any]:
    """Insert a checkpoint if it does not already exist, then return the row."""

    with connection.cursor() as cursor:
        cursor.execute(
            """
            INSERT INTO gdelt_export_checkpoints (
                source,
                export_time_utc,
                export_url,
                export_filename,
                status
            )
            VALUES (%s, %s, %s, %s, %s)
            ON CONFLICT (source, export_time_utc) DO NOTHING
            """,
            (source, export_time_utc, export_url, export_filename, status),
        )

        cursor.execute(
            """
            SELECT *
            FROM gdelt_export_checkpoints
            WHERE source = %s AND export_time_utc = %s
            ORDER BY
                CASE status
                    WHEN 'completed' THEN 0
                    WHEN 'processing' THEN 1
                    WHEN 'failed' THEN 2
                    ELSE 3
                END,
                completed_at DESC NULLS LAST,
                discovered_at DESC,
                id DESC
            LIMIT 1
            """,
            (source, export_time_utc),
        )
        checkpoint = cursor.fetchone()

    if checkpoint is None:
        raise RuntimeError("Failed to load checkpoint after insert.")

    return checkpoint


def claim_checkpoint(
    connection: psycopg.Connection,
    source: str,
    export_time_utc: datetime,
) -> dict[str, Any] | None:
    """Claim a checkpoint for processing if it is pending or failed."""

    with connection.cursor() as cursor:
        cursor.execute(
            """
            UPDATE gdelt_export_checkpoints
            SET status = 'processing',
                processing_started_at = NOW(),
                attempt_count = attempt_count + 1
            WHERE source = %s
              AND export_time_utc = %s
              AND status IN ('pending', 'failed')
            RETURNING *
            """,
            (source, export_time_utc),
        )
        return cursor.fetchone()


def reset_stale_processing_checkpoints(
    connection: psycopg.Connection,
    source: str,
    stale_after: timedelta,
) -> int:
    """Reset checkpoints stuck in processing beyond the stale threshold."""

    with connection.cursor() as cursor:
        cursor.execute(
            """
            UPDATE gdelt_export_checkpoints
            SET status = 'pending',
                processing_started_at = NULL,
                last_error = COALESCE(
                    last_error,
                    'Reset from processing to pending after stale timeout.'
                )
            WHERE source = %s
              AND status = 'processing'
              AND processing_started_at IS NOT NULL
              AND processing_started_at < NOW() - %s
            """,
            (source, stale_after),
        )
        return cursor.rowcount if cursor.rowcount is not None else 0


def mark_checkpoint_completed(
    connection: psycopg.Connection,
    source: str,
    export_time_utc: datetime,
    row_count_raw: int,
    row_count_inserted: int,
    row_count_duplicates: int,
) -> None:
    """Mark an export checkpoint as fully processed."""

    with connection.cursor() as cursor:
        cursor.execute(
            """
            UPDATE gdelt_export_checkpoints
            SET status = 'completed',
                completed_at = NOW(),
                last_error = NULL,
                row_count_raw = %s,
                row_count_inserted = %s,
                row_count_duplicates = %s
            WHERE source = %s AND export_time_utc = %s
            """,
            (
                row_count_raw,
                row_count_inserted,
                row_count_duplicates,
                source,
                export_time_utc,
            ),
        )


def mark_checkpoint_failed(
    connection: psycopg.Connection,
    source: str,
    export_time_utc: datetime,
    error_message: str,
) -> None:
    """Mark an export checkpoint as failed so it can be retried later."""

    with connection.cursor() as cursor:
        cursor.execute(
            """
            UPDATE gdelt_export_checkpoints
            SET status = 'failed',
                last_error = %s
            WHERE source = %s AND export_time_utc = %s
            """,
            (error_message, source, export_time_utc),
        )


def insert_raw_and_normalized_batch(
    connection: psycopg.Connection,
    events: Sequence[dict[str, Any]],
    batch_size: int = 500,
) -> tuple[int, int]:
    """Insert raw events and normalized rows in bulk batches."""

    if not events:
        return (0, 0)

    inserted_raw_count = 0
    inserted_normalized_count = 0
    batch_size = max(int(batch_size), 1)

    with connection.cursor() as cursor:
        for start in range(0, len(events), batch_size):
            chunk = events[start : start + batch_size]

            raw_placeholders = []
            raw_params: list[Any] = []
            for event in chunk:
                raw_placeholders.append(
                    "(%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s::jsonb, %s::jsonb)"
                )
                raw_params.extend(
                    [
                        event["source"],
                        event["export_time_utc"],
                        event["export_url"],
                        event["ingestion_run_id"],
                        event["dedupe_key"],
                        event.get("global_event_id"),
                        event.get("sql_date"),
                        event.get("event_time_utc"),
                        event.get("actor1_name"),
                        event.get("actor2_name"),
                        event.get("event_code"),
                        event.get("action_geo_full_name"),
                        event.get("action_geo_country_code"),
                        event.get("action_geo_lat"),
                        event.get("action_geo_long"),
                        event.get("avg_tone"),
                        json.dumps(event["raw_payload"]),
                        json.dumps(event.get("validation_flags", [])),
                    ]
                )

            # bulk insert raw rows and return identifiers for only the newly inserted rows
            raw_insert_query = f"""
                INSERT INTO raw_events (
                    source,
                    export_time_utc,
                    export_url,
                    ingestion_run_id,
                    dedupe_key,
                    global_event_id,
                    sql_date,
                    event_time_utc,
                    actor1_name,
                    actor2_name,
                    event_code,
                    action_geo_full_name,
                    action_geo_country_code,
                    action_geo_lat,
                    action_geo_long,
                    avg_tone,
                    raw_payload,
                    validation_flags
                )
                VALUES {", ".join(raw_placeholders)}
                ON CONFLICT (source, dedupe_key) DO NOTHING
                RETURNING id, source, dedupe_key
            """
            cursor.execute(raw_insert_query, raw_params)
            inserted_rows = list(cursor.fetchall())
            inserted_raw_count += len(inserted_rows)

            if not inserted_rows:
                continue

            dedupe_to_raw_id = {
                (row["source"], row["dedupe_key"]): row["id"]
                for row in inserted_rows
            }

            normalized_placeholders = []
            normalized_params: list[Any] = []
            for event in chunk:
                raw_event_id = dedupe_to_raw_id.get((event["source"], event["dedupe_key"]))
                if raw_event_id is None:
                    continue

                normalized_placeholders.append(
                    "(%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)"
                )
                normalized_params.extend(
                    [
                        raw_event_id,
                        event.get("event_time_utc"),
                        event.get("actor1_name"),
                        event.get("actor2_name"),
                        event.get("event_code"),
                        event.get("action_geo_country_code"),
                        event.get("country_name"),
                        event.get("action_geo_lat"),
                        event.get("action_geo_long"),
                        event.get("goldstein_score"),
                        event.get("primary_category"),
                        event.get("secondary_category"),
                        event.get("category_confidence"),
                        event.get("category_reason"),
                        event["source"],
                    ]
                )

            if not normalized_placeholders:
                continue

            normalized_insert_query = f"""
                INSERT INTO normalized_events (
                    raw_event_id,
                    event_time_utc,
                    actor1_name,
                    actor2_name,
                    event_code,
                    country_code,
                    country_name,
                    latitude,
                    longitude,
                    goldstein_score,
                    primary_category,
                    secondary_category,
                    category_confidence,
                    category_reason,
                    source
                )
                VALUES {", ".join(normalized_placeholders)}
                ON CONFLICT (raw_event_id) DO NOTHING
            """
            cursor.execute(normalized_insert_query, normalized_params)
            inserted_normalized_count += cursor.rowcount if cursor.rowcount is not None else 0

    return (inserted_raw_count, inserted_normalized_count)


def insert_dropped_events(
    connection: psycopg.Connection,
    rows: Sequence[dict[str, Any]],
    batch_size: int = 500,
) -> int:
    """Persist dropped/invalid rows for observability and debugging."""

    if not rows:
        return 0

    inserted_count = 0
    safe_batch_size = max(int(batch_size), 1)

    with connection.cursor() as cursor:
        for start in range(0, len(rows), safe_batch_size):
            chunk = rows[start : start + safe_batch_size]
            placeholders = []
            params: list[Any] = []

            for row in chunk:
                placeholders.append(
                    "(%s, %s, %s, %s, %s, %s, %s, %s::jsonb, %s::jsonb)"
                )
                params.extend(
                    [
                        row["ingestion_run_id"],
                        row["source"],
                        row["export_time_utc"],
                        row["export_url"],
                        row.get("dedupe_key"),
                        row["drop_reason"],
                        row.get("error_detail"),
                        json.dumps(row.get("quality_flags", [])),
                        json.dumps(row.get("raw_payload", {})),
                    ]
                )

            query = f"""
                INSERT INTO dropped_events (
                    ingestion_run_id,
                    source,
                    export_time_utc,
                    export_url,
                    dedupe_key,
                    drop_reason,
                    error_detail,
                    quality_flags,
                    raw_payload
                )
                VALUES {", ".join(placeholders)}
            """
            cursor.execute(query, params)
            inserted_count += cursor.rowcount if cursor.rowcount is not None else len(chunk)

    return inserted_count


def try_acquire_ingestion_lock(
    connection: psycopg.Connection,
    lock_key: int = INGEST_ADVISORY_LOCK_KEY,
) -> bool:
    """Acquire a session-level advisory lock for singleton ingestion."""

    with connection.cursor() as cursor:
        cursor.execute("SELECT pg_try_advisory_lock(%s) AS acquired", (lock_key,))
        row = cursor.fetchone() or {}
        return bool(row.get("acquired"))


def release_ingestion_lock(
    connection: psycopg.Connection,
    lock_key: int = INGEST_ADVISORY_LOCK_KEY,
) -> bool:
    """Release the singleton ingestion advisory lock."""

    with connection.cursor() as cursor:
        cursor.execute("SELECT pg_advisory_unlock(%s) AS released", (lock_key,))
        row = cursor.fetchone() or {}
        return bool(row.get("released"))


def fetch_recent_normalized_events(
    connection: psycopg.Connection,
    limit: int = 20,
) -> list[dict[str, Any]]:
    """Fetch the most recent normalized events for CLI inspection."""

    safe_limit = max(int(limit), 1)
    with connection.cursor() as cursor:
        cursor.execute(
            """
            SELECT
                event_time_utc,
                actor1_name,
                actor2_name,
                event_code,
                country_code,
                country_name,
                latitude,
                longitude,
                primary_category,
                secondary_category,
                category_confidence,
                goldstein_score
            FROM normalized_events
            ORDER BY event_time_utc DESC NULLS LAST, event_id DESC
            LIMIT %s
            """,
            (safe_limit,),
        )
        rows = list(cursor.fetchall())
    for row in rows:
        row["country_name"] = resolve_country_name(row["country_code"], row["country_name"])
    return rows


def fetch_recent_ingestion_runs(
    connection: psycopg.Connection,
    limit: int = 10,
) -> list[dict[str, Any]]:
    """Fetch the latest ingestion run records for CLI inspection."""

    safe_limit = max(int(limit), 1)
    with connection.cursor() as cursor:
        cursor.execute(
            """
            SELECT
                id,
                started_at,
                finished_at,
                status,
                trigger_mode,
                exports_seen,
                exports_completed,
                events_inserted,
                events_duplicated,
                error_summary
            FROM ingestion_runs
            ORDER BY started_at DESC
            LIMIT %s
            """,
            (safe_limit,),
        )
        return list(cursor.fetchall())


def fetch_latest_successful_ingestion(
    connection: psycopg.Connection,
) -> dict[str, Any] | None:
    """Fetch the latest completed ingestion run for readiness checks."""

    with connection.cursor() as cursor:
        cursor.execute(
            """
            SELECT
                id,
                started_at,
                finished_at,
                events_inserted,
                events_duplicated
            FROM ingestion_runs
            WHERE status = 'completed'
              AND exports_completed > 0
              AND finished_at IS NOT NULL
            ORDER BY finished_at DESC
            LIMIT 1
            """
        )
        return cursor.fetchone()


def fetch_event_stats(
    connection: psycopg.Connection,
    hours: int = 24,
) -> dict[str, Any]:
    """Fetch aggregate event stats for a recent time window."""

    safe_hours = max(int(hours), 1)
    with connection.cursor() as cursor:
        cursor.execute(
            """
            WITH windowed AS (
                SELECT *
                FROM normalized_events
                WHERE event_time_utc >= NOW() - make_interval(hours => %s)
            ),
            normalized_windowed AS (
                SELECT
                    *,
                    CASE
                        WHEN country_code IS NULL THEN NULL
                        WHEN UPPER(BTRIM(country_code)) IN ('', 'UNKNOWN', 'NULL', 'NONE', 'N/A', 'NA', '-') THEN NULL
                        WHEN UPPER(BTRIM(country_code)) ~ '^[A-Z]{2,3}$' THEN UPPER(BTRIM(country_code))
                        ELSE NULL
                    END AS country_code_norm
                FROM windowed
            )
            SELECT
                COUNT(*) AS total_events,
                SUM(
                    CASE
                        WHEN (COALESCE(TRIM(actor1_name), '') = '')
                         AND (COALESCE(TRIM(actor2_name), '') = '')
                        THEN 1
                        ELSE 0
                    END
                ) AS missing_actor_count,
                SUM(
                    CASE
                        WHEN country_code_norm IS NULL
                         AND latitude IS NULL
                         AND longitude IS NULL
                        THEN 1
                        ELSE 0
                    END
                ) AS missing_geo_count,
                SUM(
                    CASE
                        WHEN category_reason = 'fallback_unknown_event_code'
                        THEN 1
                        ELSE 0
                    END
                ) AS fallback_unknown_category_count
            FROM normalized_windowed
            """,
            (safe_hours,),
        )
        overview = cursor.fetchone() or {}

        cursor.execute(
            """
            SELECT primary_category, COUNT(*) AS count
            FROM normalized_events
            WHERE event_time_utc >= NOW() - make_interval(hours => %s)
            GROUP BY primary_category
            ORDER BY count DESC, primary_category ASC
            """,
            (safe_hours,),
        )
        category_counts = list(cursor.fetchall())

        cursor.execute(
            """
            SELECT
                NULLIF(UPPER(BTRIM(country_code)), '') AS country_code,
                COALESCE(NULLIF(BTRIM(country_name), ''), 'Unknown') AS country_name,
                COUNT(*) AS count
            FROM normalized_events
            WHERE event_time_utc >= NOW() - make_interval(hours => %s)
            GROUP BY 1, 2
            """,
            (safe_hours,),
        )
        counts_by_name: dict[str, int] = {}
        for row in cursor.fetchall():
            name = resolve_country_name(row["country_code"], row["country_name"])
            counts_by_name[name] = counts_by_name.get(name, 0) + int(row["count"])
        top_countries = [
            {"country_name": name, "count": count}
            for name, count in sorted(counts_by_name.items(), key=lambda item: (-item[1], item[0]))[:10]
        ]
        if overview:
            overview["unknown_country_count"] = counts_by_name.get(UNKNOWN_COUNTRY_NAME, 0)

        cursor.execute(
            """
            SELECT event_code, COUNT(*) AS count
            FROM normalized_events
            WHERE event_time_utc >= NOW() - make_interval(hours => %s)
            GROUP BY event_code
            ORDER BY count DESC NULLS LAST, event_code ASC NULLS LAST
            """,
            (safe_hours,),
        )
        event_code_counts = list(cursor.fetchall())

    return {
        "hours": safe_hours,
        "overview": overview,
        "category_counts": category_counts,
        "top_countries": top_countries,
        "event_code_counts": event_code_counts,
    }


def fetch_spike_rows(
    connection: psycopg.Connection,
    hours: int = 24,
    *,
    filters: EventFilters | None = None,
) -> list[dict[str, Any]]:
    """Fetch category-country spike candidates for a recent window."""

    if filters is None:
        safe_hours = max(int(hours), 1)
        recent = "event_time_utc >= NOW() - make_interval(hours => %s)"
        baseline = "event_time_utc >= NOW() - INTERVAL '15 days' AND event_time_utc < NOW() - make_interval(hours => %s)"
        params = (safe_hours, safe_hours)
    else:
        recent, params = filters.where()
        baseline_window = replace(filters, start=filters.end - timedelta(days=15), end=filters.start)
        baseline, baseline_params = baseline_window.where()
        params += baseline_params
    codes, names = zip(*sorted(COUNTRY_NAME_BY_CODE.items())) if COUNTRY_NAME_BY_CODE else ((), ())
    with connection.cursor() as cursor:
        cursor.execute(
            SPIKES_SQL.format(recent=recent, baseline=baseline),
            (list(codes), list(names), *params),
        )
        return list(cursor.fetchall())


def fetch_tension_rows(
    connection: psycopg.Connection,
    hours: int = 48,
    *,
    filters: EventFilters | None = None,
) -> list[dict[str, Any]]:
    """Fetch high-tension actor interactions for a recent window."""

    if filters is None:
        recent = "event_time_utc >= NOW() - make_interval(hours => %s)"
        params = (max(int(hours), 1),)
    else:
        recent, params = filters.where()
    with connection.cursor() as cursor:
        cursor.execute(TENSION_SQL.format(recent=recent), params)
        return list(cursor.fetchall())


def insert_data_quality_audit(
    connection: psycopg.Connection,
    *,
    total_events: int,
    missing_actor_pct: float,
    missing_geo_pct: float,
    unknown_country_pct: float,
) -> None:
    """Persist a lightweight ingestion quality snapshot."""

    with connection.cursor() as cursor:
        cursor.execute(
            """
            INSERT INTO data_quality_audit (
                total_events,
                missing_actor_pct,
                missing_geo_pct,
                unknown_country_pct
            )
            VALUES (%s, %s, %s, %s)
            """,
            (total_events, missing_actor_pct, missing_geo_pct, unknown_country_pct),
        )
