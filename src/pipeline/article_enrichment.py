"""Run a small, independent pass over GDELT GKG page titles."""

import argparse
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from html import unescape
import logging
import re
import tempfile
from time import monotonic, sleep
from typing import NamedTuple
from zipfile import BadZipFile, ZipFile

import requests
from psycopg import Error as DatabaseError

from src.connectors.gdelt.export_client import GCS_GDELT_PREFIX, download_bounded
from src.db import get_connection
from src.domain.gkg_context import document_tone, theme_mask
from src.ingestion.transform import SOURCE

logger = logging.getLogger(__name__)
MAX_ARCHIVE_BYTES = 16 * 1024 * 1024
MAX_CSV_BYTES = 160 * 1024 * 1024
MAX_LINE_BYTES = 1024 * 1024
TITLE = re.compile(r"<PAGE_TITLE>([^<]*)</PAGE_TITLE>")
LANGUAGE = re.compile(r"(?:^|;)srclc:([a-z]{2,3})(?:;|$)")
CONTROLS = re.compile(r"[\x00-\x08\x0b\x0c\x0e-\x1f\x7f-\x9f\u061c\u200e\u200f\u202a-\u202e\u2066-\u2069]")
LOCK_ID = 74130812
POLL_SECONDS = 15 * 60


@contextmanager
def _phase(name: str, slot: datetime | None = None):
    started = monotonic()
    stamp = slot.isoformat() if slot is not None else "-"
    try:
        yield
    except DatabaseError as exc:
        # Server messages and query parameters can contain article URLs.
        logger.warning(
            "article_phase phase=%s slot=%s elapsed_s=%.3f error_type=%s canceled=%s",
            name, stamp, monotonic() - started, type(exc).__name__, exc.sqlstate == "57014",
        )
        raise
    else:
        logger.info("article_phase phase=%s slot=%s elapsed_s=%.3f", name, stamp, monotonic() - started)


class TitleMatch(NamedTuple):
    title: str
    language: str | None
    event_export: datetime
    tone: float | None
    themes: int | None


def read_matching_titles(spool, eligible: dict[str, datetime]) -> dict[str, TitleMatch]:
    matches = {}
    source_rows = 0
    with ZipFile(spool) as archive:
        members = archive.infolist()
        if len(members) != 1 or not members[0].filename.endswith(".gkg.csv") or members[0].file_size > MAX_CSV_BYTES:
            raise BadZipFile("expected one bounded GKG CSV member")
        with archive.open(members[0]) as stream:
            while line := stream.readline(MAX_LINE_BYTES + 1):
                if len(line) > MAX_LINE_BYTES:
                    raise BadZipFile("GKG row exceeds the size limit")
                fields = line.rstrip(b"\r\n").split(b"\t", 26)
                if len(fields) != 27:
                    continue
                source_rows += 1
                url = fields[4].decode("utf-8", errors="replace").strip()
                if url not in eligible or url in matches:
                    continue
                extras = fields[26].decode("utf-8", errors="replace")
                match = TITLE.search(extras)
                title = " ".join(CONTROLS.sub("", unescape(match[1])).split()) if match else ""
                if 0 < len(title) <= 500:
                    language = LANGUAGE.search(fields[25].decode("ascii", errors="replace"))
                    matches[url] = TitleMatch(
                        title, language[1] if language else None, eligible[url],
                        document_tone(fields[15]), theme_mask(fields[8]),
                    )
    if not source_rows:
        raise BadZipFile("GKG archive contained no readable rows")
    return matches


def enrich_slot(connection, session: requests.Session, slot: datetime) -> tuple[str, int]:
    started = monotonic()
    with _phase("slot_lookup", slot):
        urls = connection.execute("""
            SELECT btrim(r.raw_payload->>'SOURCEURL') AS url, max(r.export_time_utc) AS event_export,
                   count(*) FILTER (WHERE r.export_time_utc = %s)::int AS slot_records
            FROM raw_events r JOIN gdelt_export_checkpoints c USING (source, export_time_utc)
            WHERE r.source = %s AND c.status = 'completed'
              AND r.export_time_utc BETWEEN %s - interval '1 hour' AND %s + interval '15 minutes'
              AND length(btrim(r.raw_payload->>'SOURCEURL')) BETWEEN 1 AND 4096
            GROUP BY 1
        """, (slot, SOURCE, slot, slot)).fetchall()
    eligible = {row["url"]: row["event_export"] for row in urls}
    own = {row["url"]: row["slot_records"] for row in urls if row["slot_records"]}
    status = "completed"
    matches = {}
    download_bytes = 0
    download_seconds = parse_seconds = 0.0
    if eligible:
        try:
            path = slot.strftime("%Y%m%d%H%M%S") + ".gkg.csv.zip"
            with tempfile.SpooledTemporaryFile(max_size=2 * 1024 * 1024) as spool:
                phase = monotonic()
                try:
                    download_bounded(session, f"{GCS_GDELT_PREFIX}/gdeltv2/{path}", spool, MAX_ARCHIVE_BYTES)
                finally:
                    download_bytes = spool.tell()
                    download_seconds = monotonic() - phase
                spool.seek(0)
                phase = monotonic()
                try:
                    matches = read_matching_titles(spool, eligible)
                finally:
                    parse_seconds = monotonic() - phase
        except requests.HTTPError as exc:
            status = "unavailable" if exc.response is not None and exc.response.status_code == 404 else "failed"
        except (requests.RequestException, BadZipFile, ValueError, OSError):
            status = "failed"

    write_started = monotonic()
    with _phase("slot_write", slot), connection.transaction(), connection.cursor() as cursor:
        if matches:
            cursor.executemany("""
                INSERT INTO article_metadata AS old (
                    url_key, url, title, language, metadata_slot, event_export,
                    gkg_slot, gkg_tone, gkg_theme_mask
                ) VALUES (md5(%s), %s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (url_key) DO UPDATE SET
                    title = CASE WHEN excluded.metadata_slot > old.metadata_slot THEN excluded.title ELSE old.title END,
                    language = CASE WHEN excluded.metadata_slot > old.metadata_slot THEN excluded.language ELSE old.language END,
                    gkg_slot = CASE WHEN excluded.metadata_slot > old.metadata_slot THEN excluded.gkg_slot ELSE old.gkg_slot END,
                    gkg_tone = CASE WHEN excluded.metadata_slot > old.metadata_slot THEN excluded.gkg_tone ELSE old.gkg_tone END,
                    gkg_theme_mask = CASE WHEN excluded.metadata_slot > old.metadata_slot THEN excluded.gkg_theme_mask ELSE old.gkg_theme_mask END,
                    metadata_slot = greatest(old.metadata_slot, excluded.metadata_slot),
                    event_export = greatest(old.event_export, excluded.event_export)
                WHERE excluded.url = old.url
                  AND (excluded.metadata_slot > old.metadata_slot OR excluded.event_export > old.event_export)
            """, [(url, url, row.title, row.language, slot, row.event_export, slot, row.tone, row.themes)
                  for url, row in sorted(matches.items())])
        cursor.execute("""
            UPDATE article_metadata m SET event_export = %s
            FROM (
                SELECT DISTINCT btrim(raw_payload->>'SOURCEURL') AS url
                FROM raw_events WHERE source = %s AND export_time_utc = %s
            ) links
            WHERE m.url_key = md5(links.url) AND m.url = links.url AND m.event_export < %s
        """, (slot, SOURCE, slot, slot))
        coverage = cursor.execute("""
            SELECT count(*)::int AS titled_urls, coalesce(sum(n), 0)::int AS titled_records
            FROM unnest(%s::text[], %s::int[]) AS included(url, n)
            JOIN article_metadata m ON m.url_key = md5(included.url) AND m.url = included.url
        """, (list(own), list(own.values()))).fetchone()
        attempt = cursor.execute("""
            INSERT INTO article_enrichment_slots (
                export_slot, tried_at, status, matched_urls, slot_urls, slot_records,
                titled_urls, titled_records, download_bytes
            )
            VALUES (%s, now(), %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (export_slot) DO UPDATE SET
                tried_at = excluded.tried_at, status = excluded.status, matched_urls = excluded.matched_urls,
                slot_urls = excluded.slot_urls, slot_records = excluded.slot_records,
                titled_urls = excluded.titled_urls, titled_records = excluded.titled_records,
                download_bytes = excluded.download_bytes, attempts = article_enrichment_slots.attempts + 1
            RETURNING attempts
        """, (slot, status, len(matches), len(own), sum(own.values()),
              coverage["titled_urls"], coverage["titled_records"], download_bytes)).fetchone()["attempts"]
    logger.info(
        "article_enrichment slot=%s status=%s attempt=%d matched_urls=%d titled_urls=%d/%d "
        "titled_records=%d/%d download_bytes=%d download_s=%.2f parse_s=%.2f write_s=%.2f total_s=%.2f",
        slot.isoformat(), status, attempt, len(matches), coverage["titled_urls"], len(own),
        coverage["titled_records"], sum(own.values()), download_bytes, download_seconds,
        parse_seconds, monotonic() - write_started, monotonic() - started,
    )
    return status, len(matches)


def select_title_slots(connection, end: datetime, lookback_hours: int, max_slots: int) -> list[datetime]:
    window = connection.execute("""
        SELECT c.export_time_utc AS slot, a.status, a.tried_at, now() AS checked,
               a.attempts, a.slot_urls, a.titled_urls
        FROM gdelt_export_checkpoints c LEFT JOIN article_enrichment_slots a ON a.export_slot = c.export_time_utc
        WHERE c.source = %s AND c.status = 'completed' AND c.export_time_utc > %s AND c.export_time_utc <= %s
        ORDER BY c.export_time_utc
    """, (SOURCE, end - timedelta(hours=lookback_hours), end)).fetchall()
    ready = []
    pending = []
    counts = {"completed": 0, "failed": 0, "unavailable": 0, "pending": 0}
    for row in window:
        status = row["status"]
        counts[status or "pending"] += 1
        if status is None:
            ready.append(row["slot"])
            pending.append(row["slot"])
            continue
        attempts = row["attempts"]
        if status == "completed":
            if attempts != 1 or not row["slot_urls"] or row["titled_urls"] * 5 >= row["slot_urls"] * 4:
                continue
            delay = timedelta(hours=1)
        else:
            delay = timedelta(minutes=30 * 2 ** min(attempts - 1, 2))
        pending.append(row["slot"])
        if row["checked"] - row["tried_at"] >= delay:
            ready.append(row["slot"])
    logger.info(
        "article_queue window_hours=%d backlog=%d ready=%d oldest_age_s=%d states=%s latest_attempted=%s latest_completed=%s",
        lookback_hours, len(pending), len(ready), int((end - pending[0]).total_seconds()) if pending else 0, counts,
        max((row["slot"] for row in window if row["status"]), default=None),
        max((row["slot"] for row in window if row["status"] == "completed"), default=None),
    )
    # Reserve one place for current coverage and work through the older backlog.
    if max_slots > 1 and len(ready) > max_slots:
        return [*ready[:max_slots - 1], ready[-1]]
    return ready[:max_slots]


def prune_titles(connection) -> tuple[int, int, int]:
    with connection.transaction():
        cutoff = connection.execute("""
            SELECT max(export_time_utc) - interval '17 days' AS cutoff
            FROM gdelt_export_checkpoints WHERE source = %s AND status = 'completed'
        """, (SOURCE,)).fetchone()["cutoff"]
        candidates = connection.execute("""
            SELECT url_key, url FROM article_metadata WHERE event_export < %s
            ORDER BY event_export, url_key LIMIT 1000
        """, (cutoff,)).fetchall()
        expired: list[str] = []
        kept: list[tuple] = []
        if candidates:
            keys = [row["url_key"] for row in candidates]
            # Drive the lookup through idx_raw_source_url_key rather than a
            # LATERAL or Seq Scan (Postgres lacks expression stats on
            # md5(btrim(...)) and estimates all rows match = ANY(1000 keys),
            # hitting statement_timeout on Azure B1ms).
            connection.execute("SET LOCAL enable_seqscan = off")
            matches = connection.execute("""
                SELECT md5(btrim(r.raw_payload->>'SOURCEURL')) AS url_key,
                       btrim(r.raw_payload->>'SOURCEURL') AS url,
                       max(r.export_time_utc) AS slot
                FROM raw_events r
                WHERE (r.raw_payload->>'SOURCEURL') IS NOT NULL
                  AND md5(btrim(r.raw_payload->>'SOURCEURL')) = ANY(%s)
                GROUP BY 1, 2
            """, (keys,)).fetchall()
            connection.execute("RESET enable_seqscan")
            latest_by_pair = {(row["url_key"], row["url"]): row["slot"] for row in matches}
            for row in candidates:
                slot = latest_by_pair.get((row["url_key"], row["url"]))
                if slot is None:
                    expired.append(row["url_key"])
                else:
                    kept.append((slot, row["url_key"], slot))
        updated = 0
        if kept:
            with connection.cursor() as cursor:
                cursor.executemany("UPDATE article_metadata SET event_export = %s WHERE url_key = %s AND event_export < %s", kept)
                updated = cursor.rowcount
        deleted = connection.execute(
            "DELETE FROM article_metadata WHERE url_key = ANY(%s)", (expired,),
        ).rowcount if expired else 0
        # Bound catch-up work after a gap, just as for title candidates above.
        slots = connection.execute("""
            DELETE FROM article_enrichment_slots WHERE export_slot IN (
                SELECT export_slot FROM article_enrichment_slots
                WHERE export_slot < %s ORDER BY export_slot LIMIT 1000
            )
        """, (cutoff,)).rowcount
    return deleted, updated, slots


def sync_titles(*, end: datetime, lookback_hours: int, max_slots: int) -> list[tuple]:
    outcomes = []
    with get_connection() as connection, requests.Session() as session:
        locked = connection.execute("SELECT pg_try_advisory_lock(%s) AS acquired", (LOCK_ID,)).fetchone()
        if not locked["acquired"]:
            logger.info("article_enrichment skipped because another pass is active")
            return outcomes
        with _phase("selection"):
            selected = select_title_slots(connection, end, lookback_hours, max_slots)
        for stamp in selected:
            slot = stamp.astimezone(timezone.utc)
            status, matched = enrich_slot(connection, session, slot)
            outcomes.append((slot, status, matched))
        with _phase("prune"):
            deleted, refreshed, slots = prune_titles(connection)
        logger.info("article_cleanup removed_titles=%d refreshed_titles=%d removed_slots=%d", deleted, refreshed, slots)
    return outcomes


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--end", type=datetime.fromisoformat)
    parser.add_argument("--lookback-hours", type=int, default=6)
    parser.add_argument("--max-slots", type=int, default=4)
    parser.add_argument("--watch", action="store_true")
    args = parser.parse_args()
    if not 1 <= args.lookback_hours <= 168 or not 1 <= args.max_slots <= 12:
        parser.error("use 1–168 lookback hours and 1–12 source slots")
    if args.end is not None and args.end.tzinfo is None:
        parser.error("--end needs a UTC offset")
    if args.watch and args.end:
        parser.error("use --end for one-time passes")
    logging.basicConfig(level=logging.INFO)
    while True:
        started = monotonic()
        now = datetime.now(timezone.utc)
        end = args.end or now - timedelta(minutes=30 if args.watch else 0)
        try:
            sync_titles(end=end, lookback_hours=args.lookback_hours, max_slots=args.max_slots)
        except DatabaseError as exc:
            logger.warning(
                "article_pass_failed error_type=%s elapsed_s=%.3f canceled=%s",
                type(exc).__name__, monotonic() - started, exc.sqlstate == "57014",
            )
            if not args.watch:
                # Exit unsuccessfully without printing the server's error details.
                raise SystemExit(1) from None
        if not args.watch:
            break
        sleep(max(0, POLL_SECONDS - (monotonic() - started)))


if __name__ == "__main__":
    main()
