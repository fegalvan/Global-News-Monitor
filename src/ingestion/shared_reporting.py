"""Undirected co-location in coverage. The sampling frame is always global."""

from collections import defaultdict
from itertools import combinations

from src.db import fetch_all
from src.ingestion.coverage_queries import SOURCE_HOST
from src.ingestion.dashboard_queries import EventFilters
from src.utils.country_mapping import COUNTRY_NAME_BY_CODE

SAMPLE = 5000
MAX_PLACES = 6


def shared_reporting(connection, filters: EventFilters):
    # Filtering by country before grouping would discard the other endpoints.
    where, args = EventFilters(filters.start, filters.end, None, filters.category).where()
    rows = fetch_all(connection, f"""
        WITH sample AS MATERIALIZED (
            SELECT raw_event_id, country_code, event_time_utc, event_id
            FROM normalized_events WHERE {where}
            ORDER BY event_time_utc DESC, event_id DESC LIMIT %s
        )
        SELECT s.country_code, s.event_time_utc,
            CASE WHEN length(u.url) <= 2048 AND u.url !~ '[[:space:][:cntrl:]]'
                AND strpos(u.url, chr(92)) = 0 THEN u.url END AS url,
            lower(substring(left(u.url, 2048) from %s)) AS host
        FROM sample s LEFT JOIN LATERAL (
            SELECT btrim(raw_payload ->> 'SOURCEURL') AS url
            FROM raw_events WHERE id = s.raw_event_id OFFSET 0
        ) u ON true
        ORDER BY s.event_time_utc DESC, s.event_id DESC
    """, (*args, SAMPLE + 1, SOURCE_HOST))
    return summarize(rows, filters.country)


def summarize(rows, country):
    places = defaultdict(set)
    hosts = {}
    for row in rows[:SAMPLE]:
        url, code, host = row["url"], row["country_code"], row["host"]
        if url and host and len(host) <= 253 and code in COUNTRY_NAME_BY_CODE:
            places[url].add(code)
            hosts[url] = host
    pairs = defaultdict(list)
    broad = 0
    for url, codes in places.items():
        if len(codes) > MAX_PLACES:
            broad += 1
            continue
        for pair in combinations(sorted(codes), 2):
            if not country or country in pair:
                pairs[pair].append(url)

    def rank(pair):
        return -len(pairs[pair]), pair

    return {
        "inspected": min(len(rows), SAMPLE),
        "truncated": len(rows) > SAMPLE,
        "since": rows[min(len(rows), SAMPLE) - 1]["event_time_utc"] if rows else None,
        "broad_urls": broad,
        "pairs": [
            {"codes": pair, "names": [COUNTRY_NAME_BY_CODE[c] for c in pair],
             "urls": len(pairs[pair]), "hosts": len({hosts[url] for url in pairs[pair]}),
             "examples": [{"url": url, "host": hosts[url]} for url in pairs[pair][:3]]}
            for pair in sorted(pairs, key=rank)[:8]
        ],
    }
