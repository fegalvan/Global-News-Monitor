"""Exercise observation routes without a database, network access or downloaded media."""

from datetime import datetime, timedelta, timezone

import httpx
import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from src.api import observations


NOW = datetime(2026, 12, 30, 21, tzinfo=timezone.utc)


@pytest.fixture(autouse=True)
def reset_cache():
    observations.clear_caches()
    yield
    observations.clear_caches()


class _RawStream(httpx.AsyncByteStream):
    def __init__(self, body: bytes):
        self._body = body

    async def __aiter__(self):
        for offset in range(0, len(self._body), 16384):
            yield self._body[offset:offset + 16384]


@pytest.fixture
def upstream(monkeypatch):
    requests = []
    replies = []

    async def serve(transport, request):
        requests.append(request)
        assert replies, "Unexpected upstream request"
        reply = replies.pop(0)
        if isinstance(reply, Exception):
            raise reply
        if isinstance(reply, httpx.Response):
            if reply.is_stream_consumed:
                return httpx.Response(
                    reply.status_code,
                    headers=reply.headers,
                    stream=_RawStream(reply.content),
                )
            return reply
        import json as _json
        return httpx.Response(
            200,
            headers={"content-type": "application/json"},
            stream=_RawStream(_json.dumps(reply).encode("utf-8")),
        )

    monkeypatch.setattr(httpx.AsyncHTTPTransport, "handle_async_request", serve)
    return requests, replies


@pytest.fixture
def clock(monkeypatch):
    now = [NOW]
    monkeypatch.setattr(observations, "utcnow", lambda: now[0])
    return now


@pytest.fixture
def client(clock, upstream):
    app = FastAPI()
    app.include_router(observations.router)
    with TestClient(app) as client:
        yield client


def test_weather_is_one_fixed_public_request_and_uses_observation_time(client, upstream):
    requests, replies = upstream
    replies.append([
        {"icaoId": "ZBAA", "temp": 0, "obsTime": 1798662600, "reportTime": "2026-12-30T21:00:00Z"},
        {"icaoId": "KJFK", "temp": 6.7, "obsTime": 1798663860, "name": "Untrusted airport name"},
    ])
    response = client.get("/observations/weather", headers={"Cookie": "client=example"})
    assert response.status_code == 200
    assert len(requests) == 1
    assert str(requests[0].url) == (
        "https://aviationweather.gov/api/site/metar?ids=KJFK,SBGR,EGLL,FAOR,RJTT,YSSY,ZBAA,VIDP&format=json"
    )
    assert requests[0].method == "GET"
    assert "authorization" not in requests[0].headers and "cookie" not in requests[0].headers
    data = response.json()
    assert data["checked_at"] == "2026-12-30T21:00:00Z"
    assert data["stale"] is False
    assert len(data["items"]) == 8
    assert data["items"][0] == {
        "icao": "KJFK", "city": "New York", "airport": "John F. Kennedy International",
        "temperature_c": 6.7, "observed_at": "2026-12-30T20:51:00Z",
    }
    assert data["items"][1]["temperature_c"] is None and data["items"][1]["observed_at"] is None
    assert data["items"][6]["temperature_c"] == 0
    assert data["items"][6]["observed_at"] == "2026-12-30T20:30:00Z"


def test_weather_caches_and_falls_back_to_stale_on_failure(client, clock, upstream):
    requests, replies = upstream
    replies.append([{"icaoId": "EGLL", "temp": 9.5, "obsTime": 1798663200}])
    assert client.get("/observations/weather").status_code == 200
    # Second request within TTL reuses cache.
    assert client.get("/observations/weather").status_code == 200
    assert len(requests) == 1
    # Advance past TTL and simulate upstream failure -> stale fallback.
    clock[0] = NOW + timedelta(minutes=20)
    replies.append(httpx.ConnectTimeout("timeout"))
    stale = client.get("/observations/weather")
    assert stale.status_code == 200
    assert stale.json()["stale"] is True
    assert stale.json()["items"][2]["temperature_c"] == 9.5


def test_weather_cold_failure_malformed_and_oversized_return_503(client, upstream):
    _, replies = upstream
    replies.append(httpx.Response(500, content=b"boom"))
    bad = client.get("/observations/weather")
    assert bad.status_code == 503
    assert "retry-after" in bad.headers
    observations.clear_caches()
    replies.append(httpx.Response(200, content=b"{not-json"))
    assert client.get("/observations/weather").status_code == 503
    observations.clear_caches()
    replies.append(httpx.Response(200, content=b"[" * (observations.MAX_WEATHER_BYTES + 10)))
    assert client.get("/observations/weather").status_code == 503


def test_weather_requests_identity_and_rejects_gzip_encoding(client, upstream):
    import gzip
    requests, replies = upstream
    replies.append(httpx.Response(
        200,
        stream=_RawStream(gzip.compress(b"[]")),
        headers={"content-encoding": "gzip"},
    ))
    response = client.get("/observations/weather")
    assert response.status_code == 503
    assert requests[0].headers.get("accept-encoding") == "identity"


def test_failure_cooldown_prevents_repeated_retries_and_serves_stale(client, clock, upstream, monkeypatch):
    mono = [100.0]
    monkeypatch.setattr(observations.time, "monotonic", lambda: mono[0])
    requests, replies = upstream

    # Cold failure triggers cooldown; second caller gets 503 + Retry-After without hitting upstream.
    replies.append(httpx.ConnectTimeout("timeout"))
    first = client.get("/observations/weather")
    assert first.status_code == 503 and int(first.headers["retry-after"]) > 0
    second = client.get("/observations/weather")
    assert second.status_code == 503 and int(second.headers["retry-after"]) > 0
    assert len(requests) == 1

    # After cooldown expires, upstream recovers.
    mono[0] += observations.FAILURE_COOLDOWN_SECONDS + 1
    replies.append([{"icaoId": "KJFK", "temp": 7.5, "obsTime": 1798663860}])
    assert client.get("/observations/weather").status_code == 200
    assert len(requests) == 2

    # Advance past TTL and fail once -> enters cooldown and serves stale without hammering upstream.
    clock[0] = NOW + timedelta(minutes=20)
    replies.append(httpx.Response(502, content=b"bad gateway"))
    stale1 = client.get("/observations/weather")
    stale2 = client.get("/observations/weather")
    assert stale1.status_code == 200 and stale1.json()["stale"] is True
    assert stale2.status_code == 200 and stale2.json()["stale"] is True
    assert len(requests) == 3


def test_refresh_enforces_total_deadline_timeout(client, monkeypatch):
    import asyncio

    async def slow():
        await asyncio.sleep(5)

    monkeypatch.setattr(observations, "TOTAL_REFRESH_TIMEOUT", 0.05)
    monkeypatch.setattr(observations, "_refresh_weather", slow)
    response = client.get("/observations/weather")
    assert response.status_code == 503
    assert "retry-after" in response.headers


def test_malformed_numbers_and_deep_json_do_not_crash():
    assert observations._number(10**400) is None
    assert observations._number(True) is None
    assert observations._number(0) == 0.0
    deep = b"[" * 50000 + b"]" * 50000
    with pytest.raises(observations.UpstreamError):
        observations._json(deep)


def test_earthquakes_sorts_caps_and_rejects_untrusted_urls(client, upstream):
    _, replies = upstream
    features = [
        {
            "id": f"eq-{i}",
            "properties": {
                "title": f"M 5.0 - Test {i}",
                "mag": 5.0,
                "place": f"Place {i}",
                "time": 1798660000000 + i * 1000,
                "updated": 1798660000000 + i * 1000,
                "status": "reviewed",
                "url": f"https://earthquake.usgs.gov/earthquakes/eventpage/eq-{i}",
            },
            "geometry": {"coordinates": [10.0, 20.0, 15.0]},
        }
        for i in range(30)
    ]
    features.append({
        "id": "evil",
        "properties": {
            "title": "Evil", "mag": 9.0, "place": "Nowhere", "time": 1799999999000,
            "url": "https://evil.example/phish",
        },
        "geometry": {"coordinates": [0.0, 0.0, 10.0]},
    })
    features.append({
        "id": "spoof",
        "properties": {
            "title": "Spoof", "mag": 9.0, "place": "Nowhere", "time": 1799999999000,
            "url": "https://earthquake.usgs.gov.evil.example/x",
        },
        "geometry": {"coordinates": [0.0, 0.0, 10.0]},
    })
    replies.append({"type": "FeatureCollection", "features": features})
    response = client.get("/observations/earthquakes")
    assert response.status_code == 200
    items = response.json()["items"]
    assert len(items) == 25
    assert items[0]["id"] == "eq-29"
    assert all(item["url"].startswith("https://earthquake.usgs.gov/") for item in items)


def test_earth_image_validates_id_uses_metadata_date_and_serves_jpeg_same_origin(client, upstream):
    requests, replies = upstream
    replies.append([
        {"image": "../../etc/passwd", "date": "2026-12-30 12:00:00"},
        {"image": "epic_1b_20261228005515", "date": "2026-12-28 00:50:27", "caption": "Sunlit Earth"},
    ])
    fake_jpeg = b"\xff\xd8\xff\xe0" + b"0" * 64
    replies.append(httpx.Response(200, content=fake_jpeg, headers={"content-type": "image/jpeg"}))
    meta = client.get("/observations/earth-image")
    assert meta.status_code == 200
    body = meta.json()
    assert body["image_id"] == "epic_1b_20261228005515"
    assert body["captured_at"] == "2026-12-28T00:50:27Z"
    assert body["image_url"] == "/api/observations/earth-image/file?v=epic_1b_20261228005515"
    assert str(requests[1].url) == (
        "https://epic.gsfc.nasa.gov/archive/natural/2026/12/28/thumbs/epic_1b_20261228005515.jpg"
    )
    img = client.get("/observations/earth-image/file")
    assert img.status_code == 200
    assert img.headers["content-type"] == "image/jpeg"
    assert img.headers["x-content-type-options"] == "nosniff"
    assert img.content == fake_jpeg


def test_earth_image_rejects_non_jpeg_and_redirects(client, upstream):
    _, replies = upstream
    replies.append([{"image": "epic_1b_20261228005515", "date": "2026-12-28 00:50:27"}])
    replies.append(httpx.Response(200, content=b"<html>not a jpeg</html>"))
    assert client.get("/observations/earth-image").status_code == 503

    observations.clear_caches()
    replies.append(httpx.Response(302, headers={"location": "https://other.example/x"}))
    assert client.get("/observations/earth-image").status_code == 503
