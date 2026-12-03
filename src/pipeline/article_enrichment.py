"""Run a small, independent pass over GDELT GKG page titles."""

import argparse
from datetime import datetime, timedelta, timezone
from html import unescape
import logging
import re
import tempfile
from zipfile import BadZipFile, ZipFile

import requests

from src.connectors.gdelt.export_client import GCS_GDELT_PREFIX, download_bounded
from src.db import get_connection
from src.ingestion.transform import SOURCE

logger = logging.getLogger(__name__)
MAX_ARCHIVE_BYTES = 16 * 1024 * 1024
MAX_CSV_BYTES = 160 * 1024 * 1024
MAX_LINE_BYTES = 1024 * 1024
TITLE = re.compile(r"<PAGE_TITLE>([^<]*)</PAGE_TITLE>")
LANGUAGE = re.compile(r"(?:^|;)srclc:([a-z]{2,3})(?:;|$)")
CONTROLS = re.compile(r"[\x00-\x08\x0b\x0c\x0e-\x1f\x7f\u202a-\u202e\u2066-\u2069]")
LOCK_ID = 74130812


def read_matching_titles(spool, eligible: dict[str, datetime]) -> dict[str, tuple]:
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
                    matches[url] = (title, language[1] if language else None, eligible[url])
    if not source_rows:
        raise BadZipFile("GKG archive contained no readable rows")
    return matches


def enrich_slot(connection, session: requests.Session, slot: datetime) -> tuple[str, int]:
    urls = connection.execute("""
        SELECT btrim(r.raw_payload->>'SOURCEURL') AS url, max(r.export_time_utc) AS event_export
        FROM raw_events r JOIN gdelt_export_checkpoints c USING (source, export_time_utc)
        WHERE r.source = %s AND c.status = 'completed'
          AND r.export_time_utc BETWEEN %s - interval '1 hour' AND %s
          AND length(btrim(r.raw_payload->>'SOURCEURL')) BETWEEN 1 AND 4096
        GROUP BY 1
    """, (SOURCE, slot, slot)).fetchall()
    eligible = {row["url"]: row["event_export"] for row in urls}
    status = "completed"
    matches = {}
    if eligible:
        try:
            path = slot.strftime("%Y%m%d%H%M%S") + ".gkg.csv.zip"
            with tempfile.SpooledTemporaryFile(max_size=2 * 1024 * 1024) as spool:
                download_bounded(session, f"{GCS_GDELT_PREFIX}/gdeltv2/{path}", spool, MAX_ARCHIVE_BYTES)
                spool.seek(0)
                matches = read_matching_titles(spool, eligible)
        except requests.HTTPError as exc:
            status = "unavailable" if exc.response is not None and exc.response.status_code == 404 else "failed"
        except (requests.RequestException, BadZipFile, ValueError, OSError):
            status = "failed"

    with connection.transaction(), connection.cursor() as cursor:
        if matches:
            cursor.executemany("""
                INSERT INTO article_metadata AS old (url_key, url, title, language, metadata_slot, event_export)
                VALUES (md5(%s), %s, %s, %s, %s, %s)
                ON CONFLICT (url_key) DO UPDATE SET
                    title = CASE WHEN excluded.metadata_slot > old.metadata_slot THEN excluded.title ELSE old.title END,
                    language = CASE WHEN excluded.metadata_slot > old.metadata_slot THEN excluded.language ELSE old.language END,
                    metadata_slot = greatest(old.metadata_slot, excluded.metadata_slot),
                    event_export = greatest(old.event_export, excluded.event_export)
                WHERE excluded.url = old.url
                  AND (excluded.metadata_slot > old.metadata_slot OR excluded.event_export > old.event_export)
            """, [(url, url, title, language, slot, event_export)
                  for url, (title, language, event_export) in sorted(matches.items())])
        cursor.execute("""
            UPDATE article_metadata m SET event_export = %s
            FROM (
                SELECT DISTINCT btrim(raw_payload->>'SOURCEURL') AS url
                FROM raw_events WHERE source = %s AND export_time_utc = %s
            ) links
            WHERE m.url_key = md5(links.url) AND m.url = links.url AND m.event_export < %s
        """, (slot, SOURCE, slot, slot))
        cursor.execute("""
            INSERT INTO article_enrichment_slots (export_slot, tried_at, status, matched_urls)
            VALUES (%s, now(), %s, %s)
            ON CONFLICT (export_slot) DO UPDATE SET
                tried_at = excluded.tried_at, status = excluded.status, matched_urls = excluded.matched_urls
        """, (slot, status, len(matches)))
    return status, len(matches)


def sync_titles(*, end: datetime, lookback_hours: int, max_slots: int) -> list[tuple]:
    outcomes = []
    with get_connection() as connection, requests.Session() as session:
        locked = connection.execute("SELECT pg_try_advisory_lock(%s) AS acquired", (LOCK_ID,)).fetchone()
        if not locked["acquired"]:
            logger.info("article_enrichment skipped because another pass is active")
            return outcomes
        slots = connection.execute("""
            SELECT c.export_time_utc FROM gdelt_export_checkpoints c
            LEFT JOIN article_enrichment_slots a ON a.export_slot = c.export_time_utc
            WHERE c.source = %s AND c.status = 'completed'
              AND c.export_time_utc > %s AND c.export_time_utc <= %s
              AND (a.export_slot IS NULL OR (a.status <> 'completed' AND a.tried_at < now() - interval '30 minutes'))
            ORDER BY c.export_time_utc DESC LIMIT %s
        """, (SOURCE, end - timedelta(hours=lookback_hours), end, max_slots)).fetchall()
        for row in reversed(slots):
            slot = row["export_time_utc"].astimezone(timezone.utc)
            status, matched = enrich_slot(connection, session, slot)
            outcomes.append((slot, status, matched))
            logger.info("article_enrichment slot=%s status=%s matched_urls=%d", slot.isoformat(), status, matched)
        with connection.transaction():
            cutoff = connection.execute("""
                SELECT max(export_time_utc) - interval '17 days' AS cutoff
                FROM gdelt_export_checkpoints WHERE source = %s AND status = 'completed'
            """, (SOURCE,)).fetchone()["cutoff"]
            connection.execute("""
                DELETE FROM article_metadata WHERE url_key IN (
                    SELECT url_key FROM article_metadata WHERE event_export < %s
                    ORDER BY event_export LIMIT 10000
                )
            """, (cutoff,))
            connection.execute("DELETE FROM article_enrichment_slots WHERE export_slot < %s", (cutoff,))
    return outcomes


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--end", type=datetime.fromisoformat)
    parser.add_argument("--lookback-hours", type=int, default=3)
    parser.add_argument("--max-slots", type=int, default=4)
    args = parser.parse_args()
    if not 1 <= args.lookback_hours <= 168 or not 1 <= args.max_slots <= 12:
        parser.error("use 1–168 lookback hours and 1–12 source slots")
    if args.end is not None and args.end.tzinfo is None:
        parser.error("--end needs a UTC offset")
    logging.basicConfig(level=logging.INFO)
    end = args.end or datetime.now(timezone.utc)
    sync_titles(end=end, lookback_hours=args.lookback_hours, max_slots=args.max_slots)


if __name__ == "__main__":
    main()
