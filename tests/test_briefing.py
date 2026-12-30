"""HTTP boundary tests. The PostgreSQL fixture checks actual selection and counts."""

from contextlib import nullcontext
from datetime import datetime, timezone

from fastapi.testclient import TestClient
from psycopg import OperationalError
import pytest

from src.api.main import app
from src.ingestion.dashboard_queries import EventFilters


def test_briefing_reuses_coverage_shape_and_shared_filters(monkeypatch):
    calls = []
    monkeypatch.setattr("src.api.dashboard.get_connection", nullcontext)

    def fetch(connection, filters, domain, **options):
        calls.append((filters, domain, options))
        return {"titled_urls": 241, "has_more": True, "articles": [
            {"title": "Briefing headline", "event_code": "190"},
            {"title": "Second headline", "event_code": None},
        ]}

    monkeypatch.setattr("src.api.dashboard.fetch_source_coverage", fetch)
    with TestClient(app) as client:
        response = client.get("/briefing", params={
            "start": "2026-03-15T00:00:00Z", "end": "2026-03-15T06:00:00Z",
            "country": "usa", "category": "conflict", "domain": "ignored.org",
            "q": "ignored", "page": 3, "order": "varied",
        })
    assert response.status_code == 200
    start = datetime(2026, 3, 15, tzinfo=timezone.utc)
    assert calls == [(EventFilters(start, start.replace(hour=6), "USA", "conflict"), None, {"briefing": True})]
    body = response.json()
    assert body["filters"]["country"] == "USA"
    assert (body["titled_urls"], body["has_more"]) == (241, True)
    assert [article["event_label"] for article in body["articles"]] == [
        "Use conventional military force", "Unknown event"]


@pytest.mark.parametrize("params", [
    {"category": "rumours"}, {"country": "United States"},
    {"start": "2026-03-15T00:00:00Z", "end": "2026-04-20T00:00:00Z"},
    {"start": "2026-03-16T00:00:00Z", "end": "2026-03-15T00:00:00Z"},
])
def test_briefing_rejects_invalid_filters_before_querying(monkeypatch, params):
    monkeypatch.setattr("src.api.dashboard.get_connection", lambda: pytest.fail("unexpected connection"))
    with TestClient(app) as client:
        assert client.get("/briefing", params=params).status_code == 422


def test_briefing_include_geography_opt_in(monkeypatch):
    calls = []
    monkeypatch.setattr("src.api.dashboard.get_connection", nullcontext)

    def fetch(connection, filters, domain, **options):
        calls.append(options)
        return {"titled_urls": 1, "has_more": False, "articles": [
            {"title": "Briefing headline", "event_code": "190", "country_code": "CH"},
        ]}

    monkeypatch.setattr("src.api.dashboard.fetch_source_coverage", fetch)
    with TestClient(app) as client:
        response = client.get("/briefing", params={
            "start": "2026-03-15T00:00:00Z", "end": "2026-03-15T06:00:00Z",
            "include_geography": "true",
        })
    assert response.status_code == 200
    assert calls == [{"briefing": True, "include_geography": True}]
    assert response.json()["articles"][0]["country_code"] == "CH"


def test_map_cell_validates_grid_alignment_and_returns_records(monkeypatch):
    monkeypatch.setattr("src.api.dashboard.get_connection", nullcontext)
    monkeypatch.setattr("src.api.dashboard.read_snapshot", nullcontext)
    called = []

    def fake_fetch_cell(connection, filters, bounds, grid_south, grid_west, degrees):
        called.append((filters, bounds, grid_south, grid_west, degrees))
        return {
            "count": 3,
            "category_counts": [{"primary_category": "conflict", "count": 3}],
            "limit": 8,
            "rows": [{
                "event_id": 42,
                "event_time_utc": datetime(2026, 3, 15, 2, tzinfo=timezone.utc),
                "event_code": "190",
                "actor1_country_code": "USA",
                "actor2_country_code": None,
                "title": "Sample cell record",
                "title_source": "gdelt_gkg",
            }],
        }

    monkeypatch.setattr("src.api.dashboard.fetch_cell", fake_fetch_cell)
    with TestClient(app) as client:
        bad = client.get("/map/cell", params={"grid_south": 1.3, "grid_west": 2, "degrees": 2})
        assert bad.status_code == 422
        oob = client.get("/map/cell", params={"grid_south": 89, "grid_west": 0, "degrees": 2})
        assert oob.status_code == 422
        good = client.get("/map/cell", params={
            "start": "2026-03-15T00:00:00Z", "end": "2026-03-15T06:00:00Z",
            "grid_south": 30, "grid_west": 10, "degrees": 2, "country": "ch",
        })
    assert good.status_code == 200
    body = good.json()
    assert body["count"] == 3
    assert body["cell_degrees"] == 2.0
    assert body["rows"][0]["event_label"] == "Use conventional military force"
    assert body["rows"][0]["actor1_country_name"] == "United States"
    assert called[0][0].country == "CH"


def test_briefing_connection_error_does_not_expose_details(monkeypatch):
    def fail():
        raise OperationalError("internal connection details")

    monkeypatch.setattr("src.api.dashboard.get_connection", fail)
    with TestClient(app) as client:
        response = client.get("/briefing")
    assert response.status_code == 503
    assert response.json() == {"detail": "Database temporarily unavailable"}
