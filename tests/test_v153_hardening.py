"""Focused security & reliability regression tests added for v1.5.3."""

import importlib
import sys
from contextlib import contextmanager

from fastapi.testclient import TestClient

from src.api import dashboard, main


def test_quantize_grid_snaps_float_drift_and_rejects_unaligned():
    assert dashboard._quantize_grid(89.7499999999, -90.0, 0.25) == 89.75
    assert dashboard._quantize_grid(179.7499999999, -180.0, 0.25) == 179.75
    assert dashboard._quantize_grid(-89.9999999999, -90.0, 0.25) == -90.0
    assert dashboard._quantize_grid(10.123, -180.0, 0.25) is None


def test_map_cell_quantizes_coordinates_and_caps_window_at_7_days(monkeypatch):
    seen = {}

    @contextmanager
    def fake_conn():
        yield object()

    @contextmanager
    def fake_snap(conn):
        yield

    def fake_fetch(conn, filters, bounds, grid_south, grid_west, degrees):
        seen["grid_south"] = grid_south
        seen["grid_west"] = grid_west
        return {"count": 0, "category_counts": [], "limit": 8, "rows": []}

    monkeypatch.setattr(dashboard, "get_connection", fake_conn)
    monkeypatch.setattr(dashboard, "read_snapshot", fake_snap)
    monkeypatch.setattr(dashboard, "fetch_cell", fake_fetch)

    with TestClient(main.app) as client:
        ok = client.get(
            "/map/cell?start=2026-12-23T00:00:00Z&end=2026-12-30T00:00:00Z"
            "&grid_south=89.7499999999&grid_west=179.7499999999&degrees=0.25"
        )
        assert ok.status_code == 200
        assert ok.json()["grid_south"] == 89.75
        assert ok.json()["grid_west"] == 179.75
        assert seen == {"grid_south": 89.75, "grid_west": 179.75}

        too_wide = client.get(
            "/map/cell?start=2026-12-20T00:00:00Z&end=2026-12-30T00:00:00Z"
            "&grid_south=38&grid_west=-78&degrees=2"
        )
        assert too_wide.status_code == 422
        assert "7 days" in too_wide.json()["detail"]


def test_timed_routes_include_key_endpoints_and_emit_server_timing():
    required = {
        "/observations/earth-image/file", "/freshness", "/countries",
        "/health/ready", "/latest", "/stats", "/spikes", "/tension",
    }
    assert required.issubset(main.TIMED_ROUTES)
    with TestClient(main.app) as client:
        res = client.get("/countries")
        assert res.status_code == 200
        assert "app;dur=" in res.headers.get("server-timing", "")


def test_disable_docs_env_hides_swagger_and_redoc(monkeypatch):
    monkeypatch.setenv("GNM_DISABLE_DOCS", "true")
    reloaded = importlib.reload(main)
    try:
        with TestClient(reloaded.app) as client:
            assert client.get("/docs").status_code == 404
            assert client.get("/redoc").status_code == 404
            assert client.get("/openapi.json").status_code == 200
            assert client.get("/openapi.json").json()["info"]["version"] == "1.5.3"
    finally:
        monkeypatch.delenv("GNM_DISABLE_DOCS", raising=False)
        importlib.reload(sys.modules[main.__name__])
