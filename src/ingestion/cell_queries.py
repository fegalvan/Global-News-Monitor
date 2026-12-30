"""Counts and a small sample of the latest records in one visible map cell."""

from dataclasses import dataclass
from decimal import Decimal

from src.db import fetch_all, fetch_one
from src.ingestion.dashboard_queries import EventFilters, fetch_events

CELL_RECORD_LIMIT = 8


@dataclass(frozen=True)
class _SelectedEvents(EventFilters):
    """Reuse the dashboard's event projection for just the selected IDs."""

    event_ids: list[int]

    def where(self) -> tuple[str, tuple]:
        where, params = super().where()
        return f"{where} AND event_id = ANY(%s::bigint[])", (*params, self.event_ids)


def _add_titles(connection, rows: list[dict]) -> None:
    urls = sorted({row["source_url"] for row in rows if row["source_url"] and len(row["source_url"]) <= 4096})
    matches = fetch_all(connection, """
        SELECT m.url, m.title
        FROM unnest(%s::text[]) AS links(url)
        JOIN article_metadata m ON m.url_key = md5(links.url) AND m.url = links.url
    """, (urls,)) if urls else []
    titles = {match["url"]: match["title"] for match in matches}
    for row in rows:
        row["title"] = titles.get(row["source_url"])
        row["title_source"] = "gdelt_gkg" if row["title"] else None


def fetch_cell(
    connection, filters: EventFilters, bounds: tuple[float, float, float, float],
    grid_south: float, grid_west: float, degrees: float,
) -> dict:
    where, params = filters.where()
    south, west, north, east = bounds
    # The viewport includes its edges. Internal grid lines belong to the
    # cell to the north/east. The final cells also own +90 and +180.
    longitude_join = "OR" if west > east else "AND"
    grid_north, grid_east = grid_south + degrees, grid_west + degrees
    latitude_end = "<=" if grid_north == 90 else "<"
    longitude_end = "<=" if grid_east == 180 else "<"
    coordinates = (south, north, west, east, grid_south, grid_north, grid_west, grid_east)
    # Count and choose IDs in one scan. Only the chosen records need raw
    # context, and both queries run in the caller's read snapshot.
    result = fetch_one(connection, f"""
        WITH matched AS MATERIALIZED (
            SELECT event_id, event_time_utc, primary_category
            FROM normalized_events
            WHERE {where}
              AND latitude BETWEEN %s AND %s
              AND (longitude >= %s {longitude_join} longitude <= %s)
              AND latitude >= %s AND latitude {latitude_end} %s
              AND longitude >= %s AND longitude {longitude_end} %s
        ), categories AS (
            SELECT primary_category, count(*) AS count FROM matched GROUP BY primary_category
        )
        SELECT coalesce(json_agg(categories ORDER BY count DESC, primary_category), '[]') AS category_counts,
               ARRAY(SELECT event_id FROM matched ORDER BY event_time_utc DESC, event_id DESC LIMIT %s) AS event_ids
        FROM categories
    """, (*params, *(Decimal(str(value)) for value in coordinates), CELL_RECORD_LIMIT))
    ids = result["event_ids"]
    rows = []
    if ids:
        selected = _SelectedEvents(filters.start, filters.end, filters.country, filters.category, ids)
        rows = fetch_events(connection, selected, limit=CELL_RECORD_LIMIT, before=None)
        _add_titles(connection, rows)
    categories = result["category_counts"]
    return {
        "count": sum(category["count"] for category in categories),
        "category_counts": categories,
        "limit": CELL_RECORD_LIMIT,
        "rows": rows,
    }
