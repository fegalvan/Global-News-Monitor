"""World Window parsing and bounded refresh tests. No database or public network."""

import asyncio
import json
from datetime import datetime, timedelta, timezone

import httpx
import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from src.api import observations as obs

NOW = datetime(2026, 12, 31, 21, tzinfo=timezone.utc)


@pytest.fixture(autouse=True)
def clock(monkeypatch):
    obs.clear_caches()
    times = [NOW]
    monkeypatch.setattr(obs, "utcnow", lambda: times[0])
    yield times
    obs.clear_caches()


@pytest.fixture
def client():
    app = FastAPI()
    app.include_router(obs.router)
    with TestClient(app) as browser:
        yield browser


def test_open_catalogue_uses_latest_valid_point_and_bounded_worldview():
    point = {"date": "2026-12-28T14:00:00+03:00", "type": "Point", "coordinates": [179, 90]}
    event = {"id": "EONET_100", "closed": None, "title": "A test",
             "categories": [{"title": "Storms"}],
             "link": "https://example.invalid", "geometry": [
                 point, dict(point, date="2026-12-29T00:00:00Z", coordinates=[181, 90]),
                 dict(point, date="2026-12-30T12:00:00", coordinates=[0, 0]),
                 dict(point, date="2026-12-27T14:00:00Z", coordinates=[0, 0]),
                 dict(point, date="2027-01-01T00:00:00Z"), dict(point, type="Polygon"),
             ]}
    payload = json.dumps({"events": [event, dict(event, id="EONET_101", closed="2026-12-29"),
                                    dict(event, id="EONET_102", geometry=[dict(point, coordinates=[None, 0])]),
                                    dict(event, id="EONET_103", geometry=[dict(point, date="2025-12-28T00:00:00Z")])]})
    assert obs._parse_events(payload.encode(), NOW).body["items"] == [{
        "id": "EONET_100", "category": "Storms", "title": "A test",
        "latitude": 90, "longitude": 179, "observed_at": "2026-12-28T11:00:00Z",
        "url": "https://worldview.earthdata.nasa.gov/?v=177.0000,88.5000,180.0000,90.0000&t=2026-12-28",
    }]


def test_alerts_reject_tests_and_expire_even_during_failure(monkeypatch, client, clock):
    notice = {"id": "urn:oid:2.49.0.1", "status": "Actual", "messageType": "Alert",
              "sent": "2026-12-31T15:59:00-05:00", "expires": "2027-01-01T00:00:00Z",
              "ends": "2026-12-31T21:02:00Z", "severity": "Extreme", "urgency": "Immediate",
              "event": "Flood Warning", "areaDesc": "Example County", "web": "https://example.invalid"}
    bad = [dict(notice, id=f"urn:oid:2.49.0.{index}", **change)
           for index, change in enumerate([{"status": "Test"}, {"severity": "Moderate"},
                                           {"urgency": "Expected"}, {"messageType": "Cancel"}], 2)]
    entries = [notice, dict(notice, id="../"), *bad]
    calls = []

    async def get(url, *, limit):
        assert url == obs.ALERTS_URL and limit == 1536 * 1024
        calls.append(url)
        if len(calls) > 1:
            raise obs.UpstreamError("down")
        return json.dumps({"features": [{"properties": obj} for obj in entries]}).encode()

    monkeypatch.setattr(obs, "_get", get)
    row, = client.get("/observations/alerts").json()["items"]
    assert row["url"] == "https://api.weather.gov/alerts/urn:oid:2.49.0.1"
    assert row["sent"] == "2026-12-31T20:59:00Z"
    clock[0] += timedelta(minutes=2)
    assert client.get("/observations/alerts").json()["items"] == []
    assert len(calls) == 1
    clock[0] += timedelta(minutes=5)
    response = client.get("/observations/alerts").json()
    assert response["items"] == [] and response["stale"]
    assert response["checked_at"] == obs.iso_z(NOW)


def test_launch_targets_keep_precision_and_refuse_upstream_links():
    launch = {"id": "c277ebf9-3ce3-49d6-b212-2f350a2b89ee", "name": "Vehicle | Mission",
              "status": {"name": "Tentative"}, "net_precision": {"name": "Month"},
              "net": "2027-01-07T12:00:00Z", "slug": "vehicle-mission",
              "url": "https://example.invalid", "image": {"url": "https://example.invalid"}}
    data = json.dumps({"results": [launch, dict(launch, slug="../outside"), dict(launch, net=None)]})
    row, = obs._parse_launches(data.encode(), NOW).body["items"]
    assert row["precision"] == "Month"
    assert row["status"] == "Tentative" and "image" not in row
    assert row["url"] == "https://spacelaunchnow.app/launch/vehicle-mission/"
    with pytest.raises(obs.UpstreamError):
        obs._parse_launches(b'{"results":[{}]}', NOW)


def test_failure_coalesces_concurrent_launch_requests_and_limits_cold_retries(monkeypatch):
    calls = []

    async def fail():
        calls.append(True)
        await asyncio.sleep(0.01)
        raise obs.UpstreamError("down")

    monkeypatch.setattr(obs, "_refresh_launches", fail)

    async def test_burst():
        replies = await asyncio.gather(*(obs.launches() for _ in range(12)), return_exceptions=True)
        assert all(r.status_code == 503 and int(r.headers["Retry-After"]) >= 899 for r in replies)
        assert len(calls) == 1

    asyncio.run(test_burst())


def test_geo_frame_version_pins_image_and_file_requests_do_not_fetch(client, monkeypatch, clock):
    calls = []

    async def fetch(url, *, limit):
        calls.append(url)
        assert url == "https://cdn.star.nesdis.noaa.gov/GOES19/ABI/FD/GEOCOLOR/678x678.jpg"
        assert limit == 768 * 1024
        if len(calls) == 2:
            return b"<html>error</html>", httpx.Headers({"content-type": "text/html"})
        return b"\xff\xd8\xffimage", httpx.Headers({"content-type": "image/jpeg",
                                                    "last-modified": "Thu, 31 Dec 2026 20:55:11 GMT"})

    monkeypatch.setattr(obs, "_fetch", fetch)
    assert client.get("/observations/goes/north").status_code == 422
    assert client.get("/observations/goes/east/file?v=x").status_code == 404
    assert not calls
    frame = client.get("/observations/goes/east").json()
    assert frame["published_at"] == "2026-12-31T20:55:11Z" and frame["checked_at"] != frame["published_at"]
    path = frame["image_url"].removeprefix("/api")
    response = client.get(path)
    assert response.content == b"\xff\xd8\xffimage"
    assert response.headers["x-content-type-options"] == "nosniff"
    assert response.headers["cache-control"] == "public, max-age=3600"
    assert client.get(path + "x").status_code == 404
    assert len(calls) == 1
    clock[0] += timedelta(minutes=31)
    assert client.get("/observations/goes/east").json()["stale"]
    assert client.get(path).content == response.content
    assert len(calls) == 2


@pytest.mark.parametrize("path", ["events", "alerts", "launches", "goes/west"])
def test_malformed_feed_fails_closed(monkeypatch, client, path):
    async def broken(url, *, limit):
        return b'{"surprise":true}', httpx.Headers()

    monkeypatch.setattr(obs, "_fetch", broken)
    response = client.get(f"/observations/{path}")
    assert response.status_code == 503 and int(response.headers["Retry-After"]) >= 299

