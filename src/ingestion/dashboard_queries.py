"""Bounded event and aggregate queries for the dashboard."""

from dataclasses import dataclass
from datetime import datetime, timedelta
from decimal import Decimal

from src.db import fetch_all, fetch_one
from src.ingestion.transform import SOURCE
from src.utils.country_mapping import UNKNOWN_COUNTRY_NAME, resolve_country_name


@dataclass(frozen=True)
class EventFilters:
    start: datetime
    end: datetime
    country: str | None
    category: str | None

    def where(self) -> tuple[str, tuple]:
        conditions = ["event_time_utc >= %s", "event_time_utc < %s"]
        params = [self.start, self.end]
        if self.country is not None:
            conditions.append("country_code = %s")
            params.append(self.country)
        if self.category is not None:
            conditions.append("primary_category = %s")
            params.append(self.category)
        return " AND ".join(conditions), tuple(params)


VALID_COORDINATES = "latitude BETWEEN -90 AND 90 AND longitude BETWEEN -180 AND 180"
MAP_CELL_LIMIT = 500
COUNTRY_LIMIT = 250
GEOGRAPHIC_PRECISION_SQL = """CASE coalesce(btrim(r.raw_payload ->> 'ActionGeo_Type'), c.action_geo_type::text)
    WHEN '0' THEN 'none' WHEN '1' THEN 'country' WHEN '2' THEN 'administrative_area'
    WHEN '3' THEN 'locality' WHEN '4' THEN 'locality' WHEN '5' THEN 'administrative_area'
    ELSE 'unknown' END"""


def fetch_events(connection, filters: EventFilters, *, limit: int, before: tuple | None):
    where, params = filters.where()
    if before is not None:
        where += " AND (event_time_utc, event_id) < (%s, %s)"
        params += before

    rows = fetch_all(
        connection,
        f"""
        WITH page AS (
            SELECT event_id, raw_event_id, event_time_utc, actor1_name, actor2_name,
                   event_code, country_code, country_name, primary_category, secondary_category,
                   category_confidence::double precision AS category_confidence,
                   goldstein_score::double precision AS goldstein_score,
                   CASE WHEN {VALID_COORDINATES} THEN latitude::double precision END AS latitude,
                   CASE WHEN {VALID_COORDINATES} THEN longitude::double precision END AS longitude
            FROM normalized_events
            WHERE {where}
            ORDER BY event_time_utc DESC, event_id DESC
            LIMIT %s
        )
        SELECT page.*, r.action_geo_full_name AS location_name, r.sql_date AS event_date,
               r.global_event_id, r.raw_payload ->> 'EventCode' AS original_event_code,
               r.raw_payload ->> 'SOURCEURL' AS source_url, r.validation_flags,
               r.raw_payload ->> 'ActionGeo_CountryCode' AS original_country_code,
               coalesce(r.raw_payload ->> 'Actor1CountryCode', c.actor1_country_code) AS actor1_country_code,
               coalesce(r.raw_payload ->> 'Actor2CountryCode', c.actor2_country_code) AS actor2_country_code,
               {GEOGRAPHIC_PRECISION_SQL} AS geographic_precision,
               CASE WHEN page.country_name <> 'Unknown' AND page.country_code IS NOT NULL THEN 'mapped'
                   WHEN r.validation_flags ? 'unmapped_country_code' THEN 'unmapped'
                   ELSE 'missing' END AS country_status
        FROM page
        JOIN raw_events r ON r.id = page.raw_event_id
        LEFT JOIN gdelt_event_context c ON c.raw_event_id = r.id
        ORDER BY page.event_time_utc DESC, page.event_id DESC
        """,
        (*params, limit + 1),
    )
    for row in rows:
        code = row["country_code"]
        row["country_name"] = resolve_country_name(code, row["country_name"])
        if code is not None and str(code).strip() != "" and row["country_name"] != UNKNOWN_COUNTRY_NAME:
            row["country_status"] = "mapped"
    return rows


def whole_hours(filters: EventFilters) -> tuple[datetime, datetime]:
    first = filters.start.replace(minute=0, second=0, microsecond=0)
    if first != filters.start:
        first += timedelta(hours=1)
    last = filters.end.replace(minute=0, second=0, microsecond=0)
    return first, last


def fetch_coverage(connection, filters: EventFilters, bucket: str):
    return fetch_all(
        connection,
        """
        SELECT date_trunc(%s, slot AT TIME ZONE 'UTC') AS bucket_start,
               count(*) AS expected_exports,
               count(*) FILTER (WHERE c.status = 'completed') AS completed_exports,
               count(*) FILTER (WHERE c.status = 'expired') AS expired_exports
        FROM generate_series(
            date_bin(INTERVAL '15 minutes', %s::timestamptz, TIMESTAMPTZ '2000-01-01 00:00:00+00'),
            %s::timestamptz, INTERVAL '15 minutes'
        ) AS slots(slot)
        LEFT JOIN gdelt_export_checkpoints c ON c.source = %s AND c.export_time_utc = slot
        WHERE slot >= %s AND slot < %s
        GROUP BY 1 ORDER BY 1
        """,
        (bucket, filters.start, filters.end, SOURCE, filters.start, filters.end),
    )


def fetch_analytics(connection, filters: EventFilters, *, bucket: str, include_map: bool = True):
    first, last = whole_hours(filters)
    aggregate_where = ["hour_utc >= %s", "hour_utc < %s", "live_count > 0"]
    aggregate_params = [first, last]
    if filters.country:
        aggregate_where.append("country_code = %s")
        aggregate_params.append(filters.country)
    if filters.category:
        aggregate_where.append("primary_category = %s")
        aggregate_params.append(filters.category)

    edge_filters = [filters]
    if first <= last:
        edge_filters = [
            EventFilters(start, end, filters.country, filters.category)
            for start, end in ((filters.start, first), (last, filters.end))
            if start < end
        ]
    sources = [f"""
        SELECT hour_utc, nullif(country_code, '') AS country_code, country_name,
               primary_category, live_count AS events, live_geolocated AS geolocated
        FROM event_hourly_counts WHERE {' AND '.join(aggregate_where)}
    """]
    args = list(aggregate_params)
    for edge in edge_filters:
        where, values = edge.where()
        sources.append(f"""
            SELECT date_trunc('hour', event_time_utc, 'UTC'), country_code, country_name, primary_category,
                   count(*), count(*) FILTER (WHERE {VALID_COORDINATES})
            FROM normalized_events WHERE {where}
            GROUP BY 1, 2, 3, 4
        """)
        args.extend(values)

    groups = fetch_all(
        connection,
        f"""
        WITH counts AS ({' UNION ALL '.join(sources)}),
        buckets AS (
            SELECT date_trunc(%s, hour_utc AT TIME ZONE 'UTC') AS bucket_start, *
            FROM counts
        )
        SELECT grouping(bucket_start, country_code, primary_category) AS group_type,
               bucket_start, country_code, min(country_name) AS country_name,
               primary_category, coalesce(sum(events), 0)::bigint AS count,
               coalesce(sum(geolocated), 0)::bigint AS geolocated
        FROM buckets
        GROUP BY GROUPING SETS ((), (bucket_start), (country_code), (primary_category))
        """,
        (*args, bucket),
    )
    series, countries, categories = [], [], []
    total = geolocated = 0
    for row in groups:
        match row["group_type"]:
            case 7:
                total, geolocated = row["count"], row["geolocated"]
            case 3:
                series.append({"bucket_start": row["bucket_start"], "count": row["count"]})
            case 5:
                countries.append({
                    "country_code": row["country_code"],
                    "country_name": resolve_country_name(row["country_code"], row["country_name"]),
                    "count": row["count"],
                })
            case 6:
                categories.append({key: row[key] for key in ("primary_category", "count")})
    countries.sort(key=lambda row: (-row["count"], row["country_code"] or "~"))
    categories.sort(key=lambda row: (-row["count"], row["primary_category"]))
    return {
        "total_events": total,
        "geolocated_events": geolocated,
        "countries_with_events": sum(row["country_code"] is not None for row in countries),
        "series": sorted(series, key=lambda row: row["bucket_start"]),
        "coverage": fetch_coverage(connection, filters, bucket),
        "country_counts": countries[:COUNTRY_LIMIT],
        "category_counts": categories,
        "map_cells": fetch_legacy_map(connection, filters) if include_map else [],
    }


def fetch_legacy_map(connection, filters: EventFilters):
    if not filters.country and not filters.category and whole_hours(filters)[0] < whole_hours(filters)[1]:
        return fetch_world_cells(connection, filters, legacy=True)
    return fetch_legacy_map_from_points(connection, filters)


def fetch_legacy_map_from_points(connection, filters: EventFilters):
    where, params = filters.where()
    return fetch_all(
        connection,
        f"""
        SELECT least(floor(latitude / 2) * 2 + 1, 89)::int AS latitude,
               least(floor(longitude / 2) * 2 + 1, 179)::int AS longitude,
               count(*) AS count
        FROM normalized_events WHERE {where} AND {VALID_COORDINATES}
        GROUP BY 1, 2 ORDER BY count DESC, latitude, longitude LIMIT %s
        """,
        (*params, MAP_CELL_LIMIT),
    )


def fetch_world_cells(connection, filters: EventFilters, *, legacy: bool = False):
    first, last = whole_hours(filters)
    sources = ["""
        SELECT y, x, event_count AS n, latitude_sum AS lat, longitude_sum AS lon
        FROM event_world_cells WHERE hour_utc >= %s AND hour_utc < %s
    """]
    params = [first, last]
    for start, end in ((filters.start, first), (last, filters.end)):
        if start < end:
            sources.append("""
                SELECT least(floor((latitude + 90) / 2), 89)::int,
                       least(floor((longitude + 180) / 2), 179)::int, 1, latitude, longitude
                FROM normalized_events WHERE event_time_utc >= %s AND event_time_utc < %s
                    AND latitude IS NOT NULL AND longitude IS NOT NULL
            """)
            params.extend((start, end))
    if legacy:
        projection = "(y * 2 - 89)::int AS latitude, (x * 2 - 179)::int AS longitude, sum(n)::bigint AS count"
        limit = "LIMIT %s"
        params.append(MAP_CELL_LIMIT)
    else:
        projection = """(sum(lat) / sum(n))::double precision AS latitude,
            (sum(lon) / sum(n))::double precision AS longitude, sum(n)::bigint AS count,
            (y * 2 - 90)::double precision AS grid_south, (x * 2 - 180)::double precision AS grid_west"""
        limit = ""
    return fetch_all(connection, f"""
        WITH cells AS ({' UNION ALL '.join(sources)})
        SELECT {projection} FROM cells GROUP BY y, x
        ORDER BY count DESC, latitude, longitude {limit}
    """, params)


def fetch_freshness(connection):
    return fetch_one(
        connection,
        """
        SELECT
            checkpoint.export_time_utc AS latest_export_time_utc,
            checkpoint.completed_at AS latest_export_completed_at_utc,
            (SELECT max(finished_at) FROM ingestion_runs
             WHERE status = 'completed' AND exports_completed > 0) AS latest_ingestion_completed_at_utc,
            (SELECT max(event_time_utc) FROM normalized_events) AS latest_event_time_utc,
            (SELECT max(sql_date) FROM raw_events) AS latest_event_occurrence_date
        FROM (SELECT 1) AS anchor
        LEFT JOIN LATERAL (
            SELECT export_time_utc, completed_at
            FROM gdelt_export_checkpoints
            WHERE source = %s AND status = 'completed'
            ORDER BY export_time_utc DESC
            LIMIT 1
        ) AS checkpoint ON TRUE
        """,
        (SOURCE,),
    )

def fetch_profile_details(connection, filters: EventFilters, *, include_sources: bool = True):
    where, params = filters.where()
    return fetch_all(
        connection,
        f"""
        WITH details AS (
            SELECT location_name AS location, CASE WHEN %s THEN source_host END AS host
            FROM event_country_profile WHERE {where}
        ),
        grouped AS (
            SELECT grouping(host) AS locations, coalesce(host, location) AS label, count(*) AS count
            FROM details GROUP BY GROUPING SETS ((host), (location))
        )
        SELECT * FROM (
            SELECT *, row_number() OVER (PARTITION BY locations ORDER BY count DESC, label) AS rank
            FROM grouped WHERE label IS NOT NULL
        ) ranked WHERE rank <= 8
        ORDER BY locations, rank
        """,
        (include_sources, *params),
    )


def fetch_viewport(connection, filters: EventFilters, bounds: tuple[float, float, float, float], degrees: float):
    first, last = whole_hours(filters)
    if bounds == (-90, -180, 90, 180) and degrees == 2 and not filters.country and not filters.category and first < last:
        return fetch_world_cells(connection, filters)
    return fetch_viewport_from_points(connection, filters, bounds, degrees)


def fetch_viewport_from_points(connection, filters: EventFilters, bounds: tuple[float, float, float, float], degrees: float):
    south, west, north, east = bounds
    where, params = filters.where()
    # The normalized table constrains coordinate ranges. Full-world requests
    # only need the partial index's non-null predicate.
    conditions = [where, "latitude IS NOT NULL", "longitude IS NOT NULL"]
    if south > -90 or north < 90:
        conditions.append("latitude BETWEEN %s AND %s")
        params += Decimal(str(south)), Decimal(str(north))
    if west > -180 or east < 180:
        conditions.append("(longitude >= %s OR longitude <= %s)" if west > east else "longitude BETWEEN %s AND %s")
        params += Decimal(str(west)), Decimal(str(east))
    return fetch_all(
        connection,
        f"""
        WITH positioned AS (
            SELECT latitude, longitude,
                   least(floor((latitude::double precision + 90) / %s), 180 / %s - 1)::int AS y,
                   least(floor((longitude::double precision + 180) / %s), 360 / %s - 1)::int AS x
            FROM normalized_events
            WHERE {' AND '.join(conditions)}
        )
        SELECT avg(latitude::double precision) AS latitude,
               avg(longitude::double precision) AS longitude, count(*) AS count,
               (y * %s - 90)::double precision AS grid_south,
               (x * %s - 180)::double precision AS grid_west
        FROM positioned GROUP BY x, y
        ORDER BY count DESC, latitude, longitude
        """,
        (degrees, degrees, degrees, degrees, *params, degrees, degrees),
    )
