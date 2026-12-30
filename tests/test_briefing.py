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


def test_briefing_connection_error_does_not_expose_details(monkeypatch):
    def fail():
        raise OperationalError("internal connection details")

    monkeypatch.setattr("src.api.dashboard.get_connection", fail)
    with TestClient(app) as client:
        response = client.get("/briefing")
    assert response.status_code == 503
    assert response.json() == {"detail": "Database temporarily unavailable"}
