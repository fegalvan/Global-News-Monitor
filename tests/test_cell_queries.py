"""Mocked unit tests for src/ingestion/cell_queries.py — no database needed.

fetch_one, fetch_all and fetch_events are monkeypatched on the module, so
these tests pin the SQL shape (boundary operators, longitude join), the
parameter order, and the empty-cell / title-enrichment behaviour of fetch_cell.
"""

import re
from datetime import datetime, timezone
from decimal import Decimal

import pytest

from src.ingestion import cell_queries
from src.ingestion.cell_queries import (
    CELL_RECORD_LIMIT,
    _SelectedEvents,
    _add_titles,
    fetch_cell,
)
from src.ingestion.dashboard_queries import EventFilters

START = datetime(2026, 3, 15, tzinfo=timezone.utc)
END = datetime(2026, 3, 16, tzinfo=timezone.utc)


class Harness:
    """Records every mocked database call made while running fetch_cell."""

    def __init__(self):
        self.calls = []  # entries: (name, sql_or_filters, params_or_options)
        self.one_result = {"category_counts": [], "event_ids": []}
        self.all_rows = []
        self.event_rows = []

    def one(self, name="fetch_one", *, fragment=None):
        matches = [call for call in self.calls if call[0] == name]
        if fragment is not None:
            matches = [call for call in matches if fragment in _flat(call[1])]
        if len(matches) != 1:
            raise AssertionError(
                f"expected exactly one {name} call matching {fragment!r}, got {len(matches)}"
            )
        return matches[0]

    def sql(self, name="fetch_one", *, fragment=None):
        return self.one(name, fragment=fragment)[1]

    def params(self, name="fetch_one", *, fragment=None):
        return self.one(name, fragment=fragment)[2]

    def count(self, name):
        return sum(1 for call in self.calls if call[0] == name)

    def script(self, *, category_counts=(), event_ids=(), title_rows=(), event_rows=()):
        """Set the values the patched DB functions will return."""

        self.one_result = {
            "category_counts": [dict(row) for row in category_counts],
            "event_ids": list(event_ids),
        }
        self.all_rows = [dict(row) for row in title_rows]
        self.event_rows = [dict(row) for row in event_rows]


@pytest.fixture
def harness(monkeypatch):
    state = Harness()
    state.script()

    def fake_fetch_one(connection, query, params=None):
        state.calls.append(("fetch_one", query, tuple(params or ())))
        return dict(state.one_result)

    def fake_fetch_all(connection, query, params=None):
        state.calls.append(("fetch_all", query, tuple(params or ())))
        return [dict(row) for row in state.all_rows]

    def fake_fetch_events(connection, filters, *, limit, before):
        state.calls.append(("fetch_events", filters, {"limit": limit, "before": before}))
        return [dict(row) for row in state.event_rows]

    monkeypatch.setattr(cell_queries, "fetch_one", fake_fetch_one)
    monkeypatch.setattr(cell_queries, "fetch_all", fake_fetch_all)
    monkeypatch.setattr(cell_queries, "fetch_events", fake_fetch_events)
    return state


def run_cell(harness, filters=None, bounds=(-90.0, -180.0, 90.0, 180.0),
             grid_south=-90.0, grid_west=-180.0, degrees=2.0):
    return fetch_cell(
        object(),  # never touched by the patched DB layer
        filters or EventFilters(START, END, None, None),
        bounds, grid_south, grid_west, degrees,
    )


def _flat(sql: str) -> str:
    return re.sub(r"\s+", " ", sql)


def _operators(sql: str) -> tuple[str, str, str]:
    """Return (longitude join, latitude end, longitude end) operators in the cell SQL.

    The viewport longitude clause (`longitude >= %s <join> longitude <= %s`)
    is textually identical to the grid longitude clause when the join is AND,
    so the grid patterns run on a copy where the whole viewport longitude
    clause has been replaced with a marker. The viewport keeps BETWEEN for
    latitude, so the latitude grid pattern is already unambiguous.
    """

    text = _flat(sql)
    longitude_join = re.search(r"longitude >= %s (AND|OR) longitude <= %s", text).group(1)
    without_viewport = re.sub(
        r"longitude >= %s (?:AND|OR) longitude <= %s", "<viewport-longitude>", text, count=1)
    latitude_end = re.search(r"latitude >= %s AND latitude (<=|<) %s", without_viewport).group(1)
    longitude_end = re.search(r"longitude >= %s AND longitude (<=|<) %s", without_viewport).group(1)
    return longitude_join, latitude_end, longitude_end


# ---------------------------------------------------------------------------
# 1. Standard interior cell: AND join, strict < on north/east grid lines
# ---------------------------------------------------------------------------

def test_interior_cell_uses_and_join_and_strict_north_east_bounds(harness):
    harness.script(category_counts=[], event_ids=[])
    result = run_cell(harness, bounds=(10.0, 20.0, 30.0, 40.0),
                      grid_south=12.5, grid_west=22.5, degrees=2.5)
    join, lat_end, lon_end = _operators(harness.sql())
    assert join == "AND"
    assert lat_end == "<"
    assert lon_end == "<"
    assert "latitude BETWEEN %s AND %s" in _flat(harness.sql())
    assert result["rows"] == []


def test_cell_sql_parameter_order_and_decimal_coordinates(harness):
    run_cell(harness, bounds=(10.0, 20.0, 30.0, 40.0),
             grid_south=12.5, grid_west=22.5, degrees=2.5)
    params = harness.params()
    # EventFilters params first (start, end), then the eight coordinates,
    # then the record limit.
    assert params[0] is START and params[1] is END
    coordinates = params[2:10]
    assert all(isinstance(value, Decimal) for value in coordinates)
    assert [str(value) for value in coordinates] == [
        "10.0", "30.0",            # viewport south, north (BETWEEN)
        "20.0", "40.0",            # viewport west, east (join)
        "12.5", "15.0",            # grid south inclusive, grid north exclusive
        "22.5", "25.0",            # grid west inclusive, grid east exclusive
    ]
    assert params[10] == CELL_RECORD_LIMIT
    assert len(params) == 11


def test_filter_params_extend_the_coordinate_parameter_list(harness):
    filters = EventFilters(START, END, "USA", "conflict")
    run_cell(harness, filters=filters, grid_south=12.5, grid_west=22.5, degrees=2.5)
    params = harness.params()
    assert params[2] == "USA" and params[3] == "conflict"
    assert [str(value) for value in params[4:12]] == [
        "-90.0", "90.0", "-180.0", "180.0", "12.5", "15.0", "22.5", "25.0"]
    assert params[12] == CELL_RECORD_LIMIT
    assert "country_code = %s AND primary_category = %s" in _flat(harness.sql())


# ---------------------------------------------------------------------------
# 2. Anti-meridian wrap: west > east produces an OR longitude join
# ---------------------------------------------------------------------------

def test_wrapped_viewport_uses_or_longitude_join(harness):
    run_cell(harness, bounds=(30.0, 170.0, 40.0, -170.0),
             grid_south=32.0, grid_west=178.0, degrees=2.0)
    join, lat_end, lon_end = _operators(harness.sql())
    assert join == "OR"
    # The inner grid cell itself never wraps: the API caps grid_west at
    # 180 - degrees, so grid_east == 180 here takes the <= branch.
    assert lon_end == "<="
    assert lat_end == "<"
    params = harness.params()
    assert [str(value) for value in params[2:6]] == ["30.0", "40.0", "170.0", "-170.0"]  # viewport S,N,W,E
    assert [str(value) for value in params[8:10]] == ["178.0", "180.0"]  # grid west, grid east


def test_non_wrapped_viewport_never_uses_or_join(harness):
    run_cell(harness, bounds=(30.0, -170.0, 40.0, 170.0),
             grid_south=-40.0, grid_west=-60.0, degrees=1.0)
    assert _operators(harness.sql())[0] == "AND"


def test_grid_join_does_not_wrap_and_would_match_nothing_if_grid_west_gt_grid_east(harness):
    # Documented edge case: the inner `longitude >= %s AND longitude %s %s`
    # cell join has no OR variant. A wrapped grid cell (impossible through
    # the API's validation today) would silently match zero events.
    run_cell(harness, bounds=(30.0, 170.0, 40.0, -170.0),
             grid_south=32.0, grid_west=179.0, degrees=0.5)
    join, _, lon_end = _operators(harness.sql())
    assert join == "OR"   # only the viewport join wraps
    assert lon_end == "<"  # grid_east == 179.5 != 180, and the cell join has no OR variant:
    # a longitude in [-180, 170] (the wrapped half of the viewport) matches
    # `longitude >= 179.0 AND longitude < 179.5` = nothing.


# ---------------------------------------------------------------------------
# 3. Final cells own +90 and +180: <= on north pole / east edge
# ---------------------------------------------------------------------------

def test_north_pole_cell_uses_inclusive_latitude_end(harness):
    run_cell(harness, grid_south=88.0, grid_west=0.0, degrees=2.0)
    _, lat_end, lon_end = _operators(harness.sql())
    assert lat_end == "<="  # grid_south + degrees == 90
    assert lon_end == "<"


def test_east_edge_cell_uses_inclusive_longitude_end(harness):
    run_cell(harness, grid_south=0.0, grid_west=178.0, degrees=2.0)
    _, lat_end, lon_end = _operators(harness.sql())
    assert lon_end == "<="  # grid_west + degrees == 180
    assert lat_end == "<"


def test_corner_cell_uses_both_inclusive_ends(harness):
    run_cell(harness, grid_south=88.0, grid_west=178.0, degrees=2.0)
    join, lat_end, lon_end = _operators(harness.sql())
    assert (join, lat_end, lon_end) == ("AND", "<=", "<=")


def test_all_api_grid_cells_hit_the_boundary_exactly(harness):
    # Exhaustive check of the grid the API actually allows: origin -90/-180,
    # degrees in {0.25, 0.5, 1, 2}. `<=` must appear exactly on the final
    # cell of each axis (840 latitude cells + 750 longitude cells), so the
    # float sum `grid_south + degrees` never drifts off 90/180 in practice.
    expected_lat = 0
    expected_lon = 0
    total = 0
    for degrees in (0.25, 0.5, 1.0, 2.0):
        steps = int(180 / degrees)
        for k in range(steps):
            grid_south = -90 + k * degrees
            harness.calls.clear()
            run_cell(harness, grid_south=grid_south, grid_west=0.0, degrees=degrees)
            lat_end = _operators(harness.sql())[1]
            total += 1
            if k == steps - 1:
                assert lat_end == "<=", f"degrees={degrees} grid_south={grid_south}"
                expected_lat += 1
            else:
                assert lat_end == "<", f"degrees={degrees} grid_south={grid_south}"
        lon_steps = int(360 / degrees)
        for k in range(lon_steps):
            grid_west = -180 + k * degrees
            harness.calls.clear()
            run_cell(harness, grid_south=0.0, grid_west=grid_west, degrees=degrees)
            lon_end = _operators(harness.sql())[2]
            total += 1
            if k == lon_steps - 1:
                assert lon_end == "<=", f"degrees={degrees} grid_west={grid_west}"
                expected_lon += 1
            else:
                assert lon_end == "<", f"degrees={degrees} grid_west={grid_west}"
    assert (total, expected_lat, expected_lon) == (4050, 4, 4)


def test_float_rounding_can_miss_the_exact_boundary_for_unaligned_grids(harness):
    # API cell sizes (0.25, 0.5, 1, 2) are binary-exact; non-dyadic decimals
    # like 0.1 + 0.2 can drift in IEEE-754 floats.
    assert 0.1 + 0.2 != 0.3
    run_cell(harness, grid_south=89.75, grid_west=179.75, degrees=0.25)
    assert _operators(harness.sql())[1:] == ("<=", "<=")


# ---------------------------------------------------------------------------
# 4. Empty cell: no fetch_events, no title lookup, empty result shape
# ---------------------------------------------------------------------------

def test_empty_cell_skips_event_fetch_and_titles_and_returns_zero(harness):
    harness.script(category_counts=[], event_ids=[])
    result = run_cell(harness)
    assert result == {"count": 0, "category_counts": [], "limit": 8, "rows": []}
    assert harness.count("fetch_events") == 0
    assert harness.count("fetch_all") == 0


def test_categories_without_ids_still_skip_fetch_events(harness):
    harness.script(category_counts=[{"primary_category": "politics", "count": 2}],
                   event_ids=[])
    result = run_cell(harness, grid_south=0.0, grid_west=0.0, degrees=2.0)
    assert result["count"] == 2
    assert result["rows"] == []
    assert harness.count("fetch_events") == 0
    assert harness.count("fetch_all") == 0


# ---------------------------------------------------------------------------
# 6. count == sum(category_counts); limit == CELL_RECORD_LIMIT
# ---------------------------------------------------------------------------

def test_count_equals_sum_of_category_counts_and_limit_is_cell_record_limit(harness):
    counts = [{"primary_category": "conflict", "count": 7},
              {"primary_category": "politics", "count": 5},
              {"primary_category": "diplomacy", "count": 1}]
    harness.script(category_counts=counts, event_ids=[])
    result = run_cell(harness, grid_south=0.0, grid_west=0.0, degrees=2.0)
    assert result["count"] == sum(row["count"] for row in counts) == 13
    assert result["category_counts"] == counts
    assert result["limit"] == CELL_RECORD_LIMIT == 8


# ---------------------------------------------------------------------------
# 5. Non-empty cell: filters preserved in _SelectedEvents, titles enriched
# ---------------------------------------------------------------------------

def test_selected_events_reuse_filters_and_add_id_predicate():
    selected = _SelectedEvents(START, END, "USA", "conflict", [5, 6, 7])
    where, params = selected.where()
    assert where.endswith(" AND event_id = ANY(%s::bigint[])")
    assert where.startswith(
        "event_time_utc >= %s AND event_time_utc < %s AND country_code = %s AND primary_category = %s")
    assert params == (START, END, "USA", "conflict", [5, 6, 7])

    bare = _SelectedEvents(START, END, None, None, [1])
    where, params = bare.where()
    assert "country_code" not in where and "primary_category" not in where
    assert params == (START, END, [1])


def test_non_empty_cell_preserves_country_and_category_in_event_fetch(harness):
    filters = EventFilters(START, END, "FRA", "protest")
    harness.script(category_counts=[{"primary_category": "protest", "count": 3}],
                   event_ids=[101, 102])
    run_cell(harness, filters=filters, grid_south=0.0, grid_west=0.0, degrees=2.0)
    assert harness.count("fetch_events") == 1
    _, passed_filters, options = harness.one("fetch_events")
    assert isinstance(passed_filters, _SelectedEvents)
    assert (passed_filters.start, passed_filters.end) == (START, END)
    assert passed_filters.country == "FRA"
    assert passed_filters.category == "protest"
    assert passed_filters.event_ids == [101, 102]
    assert options == {"limit": CELL_RECORD_LIMIT, "before": None}
    where, params = passed_filters.where()
    assert "country_code = %s" in where and "primary_category = %s" in where
    assert params[-1] == [101, 102]


def test_titles_enriched_from_gkg_and_missing_titles_stay_none(harness):
    rows = [
        {"event_id": 1, "source_url": "https://a.example/x"},
        {"event_id": 2, "source_url": "https://b.example/y"},
        {"event_id": 3, "source_url": "https://c.example/z"},
    ]
    harness.script(
        category_counts=[{"primary_category": "crisis", "count": 3}],
        event_ids=[1, 2, 3],
        event_rows=rows,
        title_rows=[{"url": "https://a.example/x", "title": "Alpha headline"},
                    {"url": "https://c.example/z", "title": "Gamma headline"}],
    )
    result = run_cell(harness, grid_south=0.0, grid_west=0.0, degrees=2.0)
    assert [(row["title"], row["title_source"]) for row in result["rows"]] == [
        ("Alpha headline", "gdelt_gkg"),
        (None, None),
        ("Gamma headline", "gdelt_gkg"),
    ]
    urls = harness.params("fetch_all")[0]
    assert urls == sorted(["https://a.example/x", "https://b.example/y", "https://c.example/z"])


def test_title_lookup_skips_long_empty_and_none_urls_and_dedupes(harness):
    long_url = "https://a.example/" + "u" * 4100  # 4115 chars > 4096
    exactly_4096 = "https://b.example/" + "v" * (4096 - len("https://b.example/"))
    rows = [
        {"event_id": 1, "source_url": long_url},
        {"event_id": 2, "source_url": ""},
        {"event_id": 3, "source_url": None},
        {"event_id": 4, "source_url": exactly_4096},
        {"event_id": 5, "source_url": "https://c.example/w"},
        {"event_id": 6, "source_url": "https://c.example/w"},  # duplicate
    ]
    harness.script(
        category_counts=[{"primary_category": "conflict", "count": 6}],
        event_ids=[1, 2, 3, 4, 5, 6],
        event_rows=rows,
        title_rows=[{"url": exactly_4096, "title": "Exactly 4096"}],
    )
    result = run_cell(harness, grid_south=0.0, grid_west=0.0, degrees=2.0)
    urls = harness.params("fetch_all")[0]
    # Deduped, sorted, nothing >4096, no empty string, no None.
    assert urls == sorted([exactly_4096, "https://c.example/w"])
    by_id = {row["event_id"]: row for row in result["rows"]}
    assert (by_id[1]["title"], by_id[1]["title_source"]) == (None, None)  # >4096 never looked up
    assert (by_id[2]["title"], by_id[2]["title_source"]) == (None, None)  # empty string
    assert (by_id[3]["title"], by_id[3]["title_source"]) == (None, None)  # None
    assert (by_id[4]["title"], by_id[4]["title_source"]) == ("Exactly 4096", "gdelt_gkg")
    assert by_id[5]["title"] is None and by_id[6]["title"] is None  # looked up, no match


def test_add_titles_directly_short_circuits_without_usable_urls(monkeypatch):
    calls = []
    monkeypatch.setattr(cell_queries, "fetch_all",
                        lambda connection, query, params=None: calls.append((query, params)) or [])
    rows = [{"source_url": None}, {"source_url": ""},
            {"source_url": "https://x.example/" + "y" * 4100}]
    _add_titles(object(), rows)
    assert calls == []  # empty url list short-circuits the lookup
    assert rows == [
        {"source_url": None, "title": None, "title_source": None},
        {"source_url": "", "title": None, "title_source": None},
        {"source_url": "https://x.example/" + "y" * 4100, "title": None, "title_source": None},
    ]


def test_title_source_is_null_when_metadata_title_is_null(monkeypatch):
    # article_metadata can hold a NULL title; the row then reports no source.
    monkeypatch.setattr(cell_queries, "fetch_all",
                        lambda connection, query, params=None: [{"url": "https://a.example/x", "title": None}])
    rows = [{"source_url": "https://a.example/x"}]
    _add_titles(object(), rows)
    assert rows[0]["title"] is None
    assert rows[0]["title_source"] is None
