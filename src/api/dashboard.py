"""Dashboard routes and shared query parameter validation."""

import re
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Annotated, Literal

from fastapi import APIRouter, Depends, HTTPException, Query
from pydantic import AwareDatetime, BeforeValidator

from src.db import get_connection, read_snapshot
from src.ingestion.cell_queries import fetch_cell
from src.ingestion.coverage_queries import MAX_PAGE, fetch_source_coverage
from src.ingestion.dashboard_queries import (
    EventFilters,
    fetch_analytics,
    fetch_events,
    fetch_freshness,
    fetch_profile_details,
    fetch_viewport,
)
from src.ingestion.history_queries import fetch_history
from src.ingestion.shared_reporting import shared_reporting
from src.main import get_event_label
from src.utils.country_mapping import COUNTRY_NAME_BY_CODE, map_actor_country_code

router = APIRouter()
Category = Literal["conflict", "protest", "politics", "diplomacy", "economics", "cyber", "crisis"]
MAX_WINDOW = timedelta(days=30)
EARLIEST_TIMESTAMP = datetime(1970, 1, 1, tzinfo=timezone.utc)


def require_iso_timestamp(value: str) -> str:
    if not isinstance(value, str) or not re.match(r"^\d{4}-\d{2}-\d{2}[Tt]", value):
        raise ValueError("Use an ISO 8601 date and time with a UTC offset.")
    return value


Timestamp = Annotated[AwareDatetime, BeforeValidator(require_iso_timestamp)]


@dataclass(frozen=True)
class FilterParameters:
    start: datetime | None
    end: datetime | None
    country: str | None
    category: Category | None

    def supplied(self) -> bool:
        return any(value is not None for value in (self.start, self.end, self.country, self.category))

    def window(self, hours: int = 24) -> EventFilters:
        end = self.end or datetime.now(timezone.utc)
        start = self.start or end - timedelta(hours=hours)
        if not timedelta(0) < end - start <= MAX_WINDOW:
            raise HTTPException(422, "The start must precede the end by at most 30 days.")
        return EventFilters(start, end, self.country, self.category)


def utc_timestamp(value: datetime | None) -> datetime | None:
    if value is None:
        return None
    try:
        utc = value.astimezone(timezone.utc)
    except (OverflowError, ValueError) as exc:
        raise HTTPException(422, "Timestamp is outside the supported range.") from exc
    if utc < EARLIEST_TIMESTAMP:
        raise HTTPException(422, "Timestamps must be on or after 1970-01-01 UTC.")
    return utc


def filter_parameters(
    start: Timestamp | None = None,
    end: Timestamp | None = None,
    country: Annotated[str | None, Query(pattern=r"^[a-zA-Z]{2,3}$")] = None,
    category: Category | None = None,
) -> FilterParameters:
    return FilterParameters(utc_timestamp(start), utc_timestamp(end), country.upper() if country else None, category)


DashboardFilters = Annotated[FilterParameters, Depends(filter_parameters)]


@router.get("/shared-reporting")
def shared_links(params: DashboardFilters):
    filters = params.window()
    with get_connection() as connection:
        return shared_reporting(connection, filters)


@router.get("/events")
def events(
    params: DashboardFilters,
    limit: Annotated[int, Query(ge=1, le=200)] = 50,
    before_time: Timestamp | None = None,
    before_id: Annotated[int | None, Query(ge=1, le=2**63 - 1)] = None,
):
    filters = params.window()
    if (before_time is None) != (before_id is None):
        raise HTTPException(422, "Pass before_time and before_id together.")

    before = None
    if before_time is not None:
        before_time = utc_timestamp(before_time)
        if not filters.start <= before_time < filters.end:
            raise HTTPException(422, "The pagination timestamp must be within the selected window.")
        before = (before_time, before_id)

    with get_connection() as connection:
        rows = fetch_events(connection, filters, limit=limit, before=before)

    page = rows[:limit]
    for row in page:
        row["event_time_utc"] = row["event_time_utc"].astimezone(timezone.utc)
        row["event_label"] = get_event_label(row["event_code"] or "")
        for actor in ("actor1", "actor2"):
            code = row.get(f"{actor}_country_code")
            row[f"{actor}_country_name"] = map_actor_country_code(code) if code else None
    next_cursor = None
    if len(rows) > limit:
        next_cursor = {"before_time": page[-1]["event_time_utc"], "before_id": page[-1]["event_id"]}
    return {"filters": filters, "limit": limit, "rows": page, "next_cursor": next_cursor}


@router.get("/analytics")
def analytics(params: DashboardFilters, bucket: Literal["hour", "day"] = "hour", include_map: bool = True):
    filters = params.window()
    checked_at = datetime.now(timezone.utc)
    with get_connection() as connection, read_snapshot(connection):
        result = fetch_analytics(connection, filters, bucket=bucket, include_map=include_map)

    series = result.pop("series")
    coverage = result.pop("coverage")
    for row in series + coverage:
        row["bucket_start"] = row["bucket_start"].replace(tzinfo=timezone.utc)
    map_cells = result.pop("map_cells")
    country_counts = result.pop("country_counts")
    category_counts = result.pop("category_counts")
    mapped = sum(cell["count"] for cell in map_cells)
    return {
        "filters": filters,
        "bucket": bucket,
        "checked_at_utc": checked_at,
        "summary": result,
        "series": series,
        "coverage": coverage,
        "country_counts": country_counts,
        "country_counts_truncated": sum(row["count"] for row in country_counts) < result["total_events"],
        "category_counts": category_counts,
        "map": {
            "cell_degrees": 2,
            "cells": map_cells,
            "omitted_events": result["geolocated_events"] - mapped,
        } if include_map else None,
    }


@router.get("/countries")
def countries():
    return {"rows": [
        {"country_code": code, "country_name": name}
        for code, name in sorted(COUNTRY_NAME_BY_CODE.items(), key=lambda item: (item[1], item[0]))
    ]}


@router.get("/country-profile")
def country_profile(params: DashboardFilters, include_sources: bool = True):
    filters = params.window()
    if filters.country not in COUNTRY_NAME_BY_CODE:
        raise HTTPException(422, "Select a mapped GDELT geographic country.")
    with get_connection() as connection:
        rows = fetch_profile_details(connection, filters, include_sources=include_sources)
    return {
        "country_code": filters.country,
        "country_name": COUNTRY_NAME_BY_CODE[filters.country],
        "locations": [{"label": row["label"], "count": row["count"]} for row in rows if row["locations"]],
        "sources": [{"label": row["label"], "count": row["count"]} for row in rows if not row["locations"]],
    }


def comparison_end(selected: datetime, now: datetime) -> datetime:
    """Early export labels must not finish a future UTC hour."""
    return min(selected, now).astimezone(timezone.utc).replace(minute=0, second=0, microsecond=0)


@router.get("/history")
def history(params: DashboardFilters):
    filters = params.window()
    with get_connection() as connection, read_snapshot(connection):
        end = comparison_end(filters.end, datetime.now(timezone.utc))
        return fetch_history(connection, end, filters.country, filters.category)


@router.get("/coverage")
def coverage(
    params: DashboardFilters,
    domain: Annotated[str | None, Query(max_length=253, pattern=r"^[a-zA-Z0-9][a-zA-Z0-9.-]*\.[a-zA-Z][a-zA-Z0-9-]*$")] = None,
    order: Literal["recent", "varied"] = "recent",
    q: Annotated[str | None, Query(max_length=80)] = None,
    page: Annotated[int, Query(ge=1, le=MAX_PAGE)] = 1,
):
    filters = params.window()
    search = q.strip() if q else ""
    if search and (not any(char.isalnum() for char in search) or len(search.split()) > 10):
        raise HTTPException(422, "Enter up to ten headline search terms.")
    with get_connection() as connection:
        options = {"search": search} if search else {}
        if page != 1:
            options["page"] = page
        result = fetch_source_coverage(connection, filters, domain.lower() if domain else None, order=order, **options)
    for article in result["articles"]:
        article["event_label"] = get_event_label(article["event_code"] or "")
    return {"filters": filters, **result}


@router.get("/briefing")
def briefing(params: DashboardFilters, include_geography: bool = False):
    filters = params.window()
    options = {"briefing": True}
    if include_geography:
        options["include_geography"] = True
    with get_connection() as connection:
        result = fetch_source_coverage(connection, filters, None, **options)
    for article in result["articles"]:
        article["event_label"] = get_event_label(article["event_code"] or "")
    return {"filters": filters, **result}


def grid_resolution(south: float, west: float, north: float, east: float) -> float:
    width = east - west if east >= west else 360 + east - west
    for degrees in (0.25, 0.5, 1):
        # Two extra rows and three columns cover edges and a split at ±180°.
        if ((north - south) / degrees + 2) * (width / degrees + 3) <= 6_000:
            return degrees
    # The entire two-degree grid has 90 × 180 slots. SQL returns every
    # occupied slot and the renderer uses one canvas regardless of cell count.
    return 2


@router.get("/map")
def viewport_map(
    params: DashboardFilters,
    south: Annotated[float, Query(ge=-90, le=90)] = -90,
    west: Annotated[float, Query(ge=-180, le=180)] = -180,
    north: Annotated[float, Query(ge=-90, le=90)] = 90,
    east: Annotated[float, Query(ge=-180, le=180)] = 180,
):
    if south >= north or west == east or (west == 180 and east == -180):
        raise HTTPException(422, "Provide a non-empty viewport.")
    filters = params.window()
    bounds = south, west, north, east
    degrees = grid_resolution(*bounds)
    with get_connection() as connection:
        cells = fetch_viewport(connection, filters, bounds, degrees)
    return {
        "cell_degrees": degrees, "cells": cells,
        "viewport_events": sum(cell["count"] for cell in cells),
        "omitted_events": 0,
    }


MAX_CELL_WINDOW_SECONDS = 7 * 24 * 3600


def _quantize_grid(value: float, origin: float, degrees: float) -> float | None:
    steps = (value - origin) / degrees
    rounded = round(steps)
    if abs(steps - rounded) >= 1e-9:
        return None
    # {0.25, 0.5, 1.0, 2.0} are exact binary floats, so this removes hand-crafted drift.
    return origin + rounded * degrees


@router.get("/map/cell")
def map_cell(
    params: DashboardFilters,
    grid_south: Annotated[float, Query(ge=-90, lt=90)],
    grid_west: Annotated[float, Query(ge=-180, lt=180)],
    degrees: Annotated[float, Query(gt=0, le=2)],
    south: Annotated[float, Query(ge=-90, le=90)] = -90,
    west: Annotated[float, Query(ge=-180, le=180)] = -180,
    north: Annotated[float, Query(ge=-90, le=90)] = 90,
    east: Annotated[float, Query(ge=-180, le=180)] = 180,
):
    if degrees not in (0.25, 0.5, 1.0, 2.0):
        raise HTTPException(422, "Grid cell size must be 0.25, 0.5, 1, or 2 degrees.")
    if south >= north or west == east or (west == 180 and east == -180):
        raise HTTPException(422, "Provide a non-empty viewport.")
    snapped_south = _quantize_grid(grid_south, -90.0, float(degrees))
    snapped_west = _quantize_grid(grid_west, -180.0, float(degrees))
    if snapped_south is None or snapped_west is None:
        raise HTTPException(422, "Grid cell coordinates must align with the requested cell size.")
    if snapped_south + degrees > 90 or snapped_west + degrees > 180:
        raise HTTPException(422, "Grid cell lies outside coordinate bounds.")
    filters = params.window()
    if (filters.end - filters.start).total_seconds() > MAX_CELL_WINDOW_SECONDS:
        raise HTTPException(422, "Cell inspection supports windows up to 7 days.")
    bounds = (south, west, north, east)
    with get_connection() as connection, read_snapshot(connection):
        result = fetch_cell(connection, filters, bounds, snapped_south, snapped_west, float(degrees))
    for row in result["rows"]:
        row["event_time_utc"] = row["event_time_utc"].astimezone(timezone.utc)
        row["event_label"] = get_event_label(row["event_code"] or "")
        for actor in ("actor1", "actor2"):
            code = row.get(f"{actor}_country_code")
            row[f"{actor}_country_name"] = map_actor_country_code(code) if code else None
    return {
        "filters": filters,
        "bounds": {"south": south, "west": west, "north": north, "east": east},
        "grid_south": snapped_south,
        "grid_west": snapped_west,
        "cell_degrees": float(degrees),
        **result,
    }


@router.get("/freshness")
def freshness(max_age_minutes: Annotated[int, Query(ge=1, le=24 * 60)] = 60):
    with get_connection() as connection:
        result = fetch_freshness(connection)

    for field, value in result.items():
        if isinstance(value, datetime):
            result[field] = value.astimezone(timezone.utc)
    now = datetime.now(timezone.utc)
    export_time = result["latest_export_time_utc"]
    completed_at = result["latest_ingestion_completed_at_utc"]
    if export_time is None or completed_at is None:
        status = "no_successful_ingest"
    elif now - completed_at > timedelta(minutes=max_age_minutes):
        status = "ingestion_stale"
    elif now - export_time > timedelta(minutes=max_age_minutes):
        status = "source_stale"
    else:
        status = "healthy"
    return {**result, "status": status, "max_age_minutes": max_age_minutes, "checked_at_utc": now}
