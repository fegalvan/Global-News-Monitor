"""Public observation feeds served from a small, bounded in-process cache.

The dashboard shows independent observations next to the news records:

* aviationweather.gov METAR observations for eight fixed airports.
* The USGS M4.5+ earthquakes (past day) GeoJSON feed.
* NASA EPIC's latest natural-color Earth metadata and thumbnail.
* CIRA/NOAA GOES GeoColor, EONET, NWS alerts and Launch Library 2 schedules.

Each feed is fetched by the API so a browser talks to one same-origin route
instead of contacting third-party hosts. All upstream targets are fixed here:
nothing the visitor sends can change where we go, and no client header,
cookie or authorization is forwarded. Responses are capped on the wire (identity encoding only, streamed raw bytes),
parsed defensively, bounded by an outer refresh deadline, and kept in memory
with a short TTL. When an upstream source fails or returns something we do not
trust, a short failure cooldown prevents repeated serial retries across
concurrent callers; the last accepted payload is served again with
``stale: true`` (stale-if-error), and only a cold failure returns HTTP 503 with
``Retry-After``.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import math
import re
import time
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from email.utils import parsedate_to_datetime
from typing import Any, Literal
from urllib.parse import urlparse

import httpx
from fastapi import APIRouter, HTTPException
from fastapi.responses import Response

router = APIRouter(prefix="/observations", tags=["observations"])
logger = logging.getLogger("uvicorn.error")

# Fixed upstream endpoints. They are never built from request input.
WEATHER_URL = (
    "https://aviationweather.gov/api/site/metar"
    "?ids=KJFK,SBGR,EGLL,FAOR,RJTT,YSSY,ZBAA,VIDP&format=json"
)
EARTHQUAKES_URL = "https://earthquake.usgs.gov/earthquakes/feed/v1.0/summary/4.5_day.geojson"
EPIC_METADATA_URL = "https://epic.gsfc.nasa.gov/api/natural"
EPIC_ARCHIVE_BASE = "https://epic.gsfc.nasa.gov/archive/natural"

WEATHER_SOURCE_URL = "https://aviationweather.gov/"
EARTHQUAKES_SOURCE_URL = "https://earthquake.usgs.gov/earthquakes/map/"
EPIC_SOURCE_URL = "https://epic.gsfc.nasa.gov/"
EPIC_CREDIT = "NASA EPIC Team \u00b7 NOAA DSCOVR"
EARTH_IMAGE_FILE_PATH = "/api/observations/earth-image/file"

REQUEST_TIMEOUT = 8.0
TOTAL_REFRESH_TIMEOUT = 12.0
FAILURE_COOLDOWN_SECONDS = 30.0
WEATHER_TTL = timedelta(minutes=15)
EARTHQUAKES_TTL = timedelta(minutes=5)
EARTH_IMAGE_TTL = timedelta(hours=6)

MAX_WEATHER_BYTES = 256 * 1024
MAX_EARTHQUAKE_BYTES = 512 * 1024
MAX_EPIC_JSON_BYTES = 256 * 1024
MAX_EPIC_IMAGE_BYTES = 512 * 1024

MAX_EARTHQUAKES = 25
MAX_ICAO_CHARS = 8
MAX_TEXT_CHARS = 400
JPEG_MAGIC = b"\xff\xd8\xff"
EPIC_IMAGE_PATTERN = re.compile(r"^epic_1b_[0-9]{14}$")
EPIC_DATE_PATTERN = re.compile(r"^(\d{4})-(\d{2})-(\d{2}) (\d{2}):(\d{2}):(\d{2})$")

# The airport labels are ours. The upstream payload only supplies measurements.
STATIONS: tuple[tuple[str, str, str], ...] = (
    ("KJFK", "New York", "John F. Kennedy International"),
    ("SBGR", "S\u00e3o Paulo", "Guarulhos International"),
    ("EGLL", "London", "Heathrow"),
    ("FAOR", "Johannesburg", "O.R. Tambo International"),
    ("RJTT", "Tokyo", "Haneda"),
    ("YSSY", "Sydney", "Kingsford Smith"),
    ("ZBAA", "Beijing", "Capital International"),
    ("VIDP", "Delhi", "Indira Gandhi International"),
)

UNAVAILABLE_WEATHER = "Airport observations are temporarily unavailable."
UNAVAILABLE_EARTHQUAKES = "Earthquake feed is temporarily unavailable."
UNAVAILABLE_EARTH_IMAGE = "NASA EPIC observation is temporarily unavailable."


class UpstreamError(Exception):
    """The upstream source failed, redirected, or returned unusable data."""


@dataclass
class CachedFeed:
    """Last accepted payload for one source, plus the EPIC thumbnail bytes."""

    body: dict
    checked_at: datetime
    image_id: str | None = None
    image_bytes: bytes | None = None


_CACHE: dict[str, CachedFeed] = {}
_FAILURE_UNTIL: dict[str, float] = {}
# An asyncio.Lock belongs to the event loop that first awaited it, so that loop
# is recorded beside it and the lock is rebuilt when the app runs on another loop.
_LOCKS: dict[str, tuple[asyncio.AbstractEventLoop, asyncio.Lock]] = {}


def utcnow() -> datetime:
    """Current time in UTC. Tests replace this so TTL behaviour is deterministic."""
    return datetime.now(timezone.utc)


def clear_caches() -> None:
    """Forget every cached payload, downloaded image, cooldown and source lock."""
    _CACHE.clear()
    _FAILURE_UNTIL.clear()
    _LOCKS.clear()


def _lock(name: str) -> asyncio.Lock:
    running = asyncio.get_running_loop()
    held = _LOCKS.get(name)
    if held is not None and held[0] is running:
        return held[1]
    lock = asyncio.Lock()
    _LOCKS[name] = (running, lock)
    return lock


def iso_z(value: datetime | None) -> str | None:
    """Format an aware datetime as an ISO 8601 timestamp with a literal Z."""
    if value is None:
        return None
    return value.astimezone(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def _epoch_to_utc(value: Any, *, unit_ms: bool = False) -> datetime | None:
    """Turn an upstream epoch number into an aware UTC datetime, or None."""
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    number = _number(value)
    if number is None:
        return None
    seconds = number / 1000 if unit_ms else number
    try:
        return datetime.fromtimestamp(seconds, timezone.utc)
    except (OverflowError, OSError, ValueError):
        return None


def _number(value: Any) -> float | None:
    """Accept a real JSON number only. A genuine 0 stays 0, it is not "missing"."""
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    try:
        number = float(value)
    except (OverflowError, TypeError, ValueError):
        return None
    return number if math.isfinite(number) else None


def _text(value: Any, *, limit: int = MAX_TEXT_CHARS) -> str | None:
    """Collapse whitespace and bound the length of any upstream label."""
    if not isinstance(value, str):
        return None
    cleaned = " ".join(value.split()).encode("utf8", "replace").decode("utf8")
    return cleaned[:limit] if cleaned else None


async def _read_capped(response: httpx.Response, limit: int) -> bytes:
    """Read at most ``limit`` wire bytes so a compressed bomb cannot expand in memory."""
    encoding = response.headers.get("content-encoding", "").strip().lower()
    if encoding and encoding != "identity":
        raise UpstreamError(f"declined unexpected content-encoding: {encoding[:32]}")
    declared = response.headers.get("content-length")
    if declared is not None:
        try:
            if int(declared) > limit:
                raise UpstreamError(f"declined a {declared}-byte body (limit {limit})")
        except ValueError:
            pass
    chunks: list[bytes] = []
    total = 0
    async for chunk in response.aiter_raw():
        total += len(chunk)
        if total > limit:
            raise UpstreamError(f"declined a {total}-byte body (limit {limit})")
        chunks.append(chunk)
    return b"".join(chunks)


async def _fetch(url: str, *, limit: int) -> tuple[bytes, httpx.Headers]:
    """One bounded GET with identity encoding and no client headers, cookies or credentials."""
    try:
        async with httpx.AsyncClient(
            follow_redirects=False,
            timeout=REQUEST_TIMEOUT,
            headers={"Accept-Encoding": "identity",
                     "User-Agent": "GlobalNewsMonitor/2.0 (https://github.com/fegalvan/Global-News-Monitor)"},
        ) as client:
            async with client.stream("GET", url) as response:
                if response.status_code != 200:
                    raise UpstreamError(f"upstream returned HTTP {response.status_code}")
                return await _read_capped(response, limit), response.headers
    except httpx.HTTPError as exc:
        raise UpstreamError(f"upstream request failed: {type(exc).__name__}") from exc


async def _get(url: str, *, limit: int) -> bytes:
    body, _ = await _fetch(url, limit=limit)
    return body


def _json(payload: bytes) -> Any:
    try:
        parsed = json.loads(payload)
    except (json.JSONDecodeError, UnicodeDecodeError, ValueError, RecursionError) as exc:
        raise UpstreamError("upstream returned malformed JSON") from exc
    if isinstance(parsed, dict) and parsed.get("error"):
        raise UpstreamError(f"upstream reported an error: {_text(parsed['error'], limit=200)}")
    return parsed


def _cooldown_remaining(name: str) -> int:
    until = _FAILURE_UNTIL.get(name, 0.0)
    remaining = until - time.monotonic()
    return math.ceil(remaining) if remaining > 0 else 0


def _unavailable(detail: str, retry_after: int) -> HTTPException:
    return HTTPException(
        status_code=503,
        detail=detail,
        headers={"Retry-After": str(max(1, retry_after))},
    )


async def _run_refresh(name: str, refresh) -> CachedFeed:
    start = time.monotonic()
    try:
        refreshed = await asyncio.wait_for(refresh(), timeout=TOTAL_REFRESH_TIMEOUT)
    except (UpstreamError, asyncio.TimeoutError) as exc:
        # A cold outage must also stay below Launch Library's anonymous quota.
        cooldown = {"launches": 900, "alerts": 300, "events": 300,
                    "goes-east": 600, "goes-west": 600}.get(name, FAILURE_COOLDOWN_SECONDS)
        _FAILURE_UNTIL[name] = time.monotonic() + cooldown
        elapsed_ms = (time.monotonic() - start) * 1000
        logger.warning(
            "observation_refresh feed=%s outcome=failed error=%s elapsed_ms=%.1f",
            name, type(exc).__name__, elapsed_ms,
        )
        raise UpstreamError(f"refresh failed: {type(exc).__name__}") from exc
    _FAILURE_UNTIL.pop(name, None)
    elapsed_ms = (time.monotonic() - start) * 1000
    logger.info("observation_refresh feed=%s outcome=fresh elapsed_ms=%.1f", name, elapsed_ms)
    return refreshed


async def _cached(name: str, ttl: timedelta, refresh, *, detail: str):
    """Serve cached feed while fresh; on error or active cooldown serve stale or 503."""
    feed = _CACHE.get(name)
    now = utcnow()
    if feed is not None and now - feed.checked_at < ttl:
        return feed.body
    wait_s = _cooldown_remaining(name)
    if wait_s > 0:
        logger.info("observation_refresh feed=%s outcome=cooldown retry_after_s=%d", name, wait_s)
        if feed is None:
            raise _unavailable(detail, wait_s)
        return {**feed.body, "stale": True}
    try:
        refreshed = await _run_refresh(name, refresh)
    except UpstreamError:
        if feed is None:
            raise _unavailable(detail, _cooldown_remaining(name))
        # Stale-if-error: keep the last good value visible, labelled.
        logger.info("observation_refresh feed=%s outcome=stale", name)
        return {**feed.body, "stale": True}
    _CACHE[name] = refreshed
    return refreshed.body


# --------------------------------------------------------------------------
# Airport weather
# --------------------------------------------------------------------------


def _parse_weather(payload: bytes, now: datetime) -> CachedFeed:
    records = _json(payload)
    if not isinstance(records, list):
        raise UpstreamError("weather feed is not a JSON array")

    observed: dict[str, tuple[float | None, datetime | None]] = {}
    for record in records:
        if not isinstance(record, dict):
            continue
        code = _text(record.get("icaoId"), limit=MAX_ICAO_CHARS)
        if not code or not re.fullmatch(r"[A-Z0-9]{3,8}", code.upper()):
            continue
        code = code.upper()
        if code in observed:
            continue
        # obsTime is the observation time. reportTime is when the report was
        # filed or last amended, so it is never used as the observation time.
        observed[code] = (_number(record.get("temp")), _epoch_to_utc(record.get("obsTime")))

    items = []
    for icao, city, airport in STATIONS:
        temperature, observed_at = observed.get(icao, (None, None))
        items.append(
            {
                "icao": icao,
                "city": city,
                "airport": airport,
                "temperature_c": temperature,
                "observed_at": iso_z(observed_at),
            }
        )
    body = {
        "checked_at": iso_z(now),
        "stale": False,
        "source_url": WEATHER_SOURCE_URL,
        "items": items,
    }
    return CachedFeed(body, now)


async def _refresh_weather() -> CachedFeed:
    payload = await _get(WEATHER_URL, limit=MAX_WEATHER_BYTES)
    return _parse_weather(payload, utcnow())


@router.get("/weather")
async def weather():
    """Latest METAR temperature for the eight labelled airports."""
    async with _lock("weather"):
        return await _cached("weather", WEATHER_TTL, _refresh_weather, detail=UNAVAILABLE_WEATHER)


# --------------------------------------------------------------------------
# Earthquakes
# --------------------------------------------------------------------------


def _parse_earthquakes(payload: bytes, now: datetime) -> CachedFeed:
    feed = _json(payload)
    if not isinstance(feed, dict):
        raise UpstreamError("earthquake feed is not a GeoJSON object")
    features = feed.get("features")
    if not isinstance(features, list):
        raise UpstreamError("earthquake feed has no features array")

    events: list[dict] = []
    for feature in features:
        if not isinstance(feature, dict):
            continue
        properties = feature.get("properties")
        if not isinstance(properties, dict):
            continue

        # Only link official USGS event pages, never an arbitrary URL.
        url = properties.get("url")
        if not isinstance(url, str):
            continue
        try:
            parsed_url = urlparse(url)
        except ValueError:
            continue
        if parsed_url.scheme != "https" or parsed_url.netloc != "earthquake.usgs.gov":
            continue

        event_id = _text(feature.get("id"))
        place = _text(properties.get("place"))
        title = _text(properties.get("title")) or place
        if not event_id or not place or not title:
            continue

        geometry = feature.get("geometry")
        position = geometry.get("coordinates") if isinstance(geometry, dict) else None
        if not isinstance(position, (list, tuple)) or len(position) < 3:
            continue
        longitude = _number(position[0])
        latitude = _number(position[1])
        depth_km = _number(position[2])
        if latitude is None or longitude is None:
            continue
        if not -90 <= latitude <= 90 or not -180 <= longitude <= 180:
            continue

        occurred = _epoch_to_utc(properties.get("time"), unit_ms=True)
        if occurred is None:
            continue
        events.append(
            {
                "id": event_id,
                "title": title,
                "magnitude": _number(properties.get("mag")),
                "place": place,
                "time_utc": iso_z(occurred),
                "updated_utc": iso_z(_epoch_to_utc(properties.get("updated"), unit_ms=True)),
                "status": _text(properties.get("status")) or "unreviewed",
                "latitude": latitude,
                "longitude": longitude,
                "depth_km": depth_km,
                "url": url,
                "_sort_time": occurred,
            }
        )

    newest_first = sorted(events, key=lambda event: event["_sort_time"], reverse=True)
    items = [{key: value for key, value in event.items() if key != "_sort_time"}
             for event in newest_first[:MAX_EARTHQUAKES]]
    body = {
        "checked_at": iso_z(now),
        "stale": False,
        "source_url": EARTHQUAKES_SOURCE_URL,
        "items": items,
    }
    return CachedFeed(body, now)


async def _refresh_earthquakes() -> CachedFeed:
    payload = await _get(EARTHQUAKES_URL, limit=MAX_EARTHQUAKE_BYTES)
    return _parse_earthquakes(payload, utcnow())


@router.get("/earthquakes")
async def earthquakes():
    """Up to 25 magnitude 4.5+ events from the past day, newest first."""
    async with _lock("earthquakes"):
        return await _cached(
            "earthquakes", EARTHQUAKES_TTL, _refresh_earthquakes, detail=UNAVAILABLE_EARTHQUAKES
        )


# --------------------------------------------------------------------------
# NASA EPIC Earth image
# --------------------------------------------------------------------------


def _latest_epic_entry(records: Any) -> tuple[datetime, str, str]:
    """Greatest valid date in the EPIC array, with its image id and caption."""
    if not isinstance(records, list) or not records:
        raise UpstreamError("EPIC feed is not a non-empty JSON array")

    latest: tuple[datetime, str, str] | None = None
    for record in records:
        if not isinstance(record, dict):
            continue
        image_id = record.get("image")
        # The archive path is built from the metadata date, and the file name
        # must be exactly the id this API will put into that path.
        if not isinstance(image_id, str) or not EPIC_IMAGE_PATTERN.fullmatch(image_id.strip()):
            continue
        raw_date = record.get("date")
        if not isinstance(raw_date, str):
            continue
        parts = EPIC_DATE_PATTERN.fullmatch(raw_date.strip())
        if parts is None:
            continue
        try:
            captured_at = datetime(*(int(part) for part in parts.groups()), tzinfo=timezone.utc)
        except ValueError:
            continue
        caption = _text(record.get("caption")) or "Sunlit hemisphere of Earth"
        if latest is None or captured_at > latest[0]:
            latest = (captured_at, image_id.strip(), caption)

    if latest is None:
        raise UpstreamError("EPIC feed has no valid image entry")
    return latest


def _epic_thumbnail_url(image_id: str, captured_at: datetime) -> str:
    year, month, day = captured_at.year, captured_at.month, captured_at.day
    return f"{EPIC_ARCHIVE_BASE}/{year:04d}/{month:02d}/{day:02d}/thumbs/{image_id}.jpg"


async def _download_epic_image(url: str) -> bytes:
    body = await _get(url, limit=MAX_EPIC_IMAGE_BYTES)
    if not body.startswith(JPEG_MAGIC):
        raise UpstreamError("EPIC thumbnail is not a JPEG")
    return body


async def _refresh_earth_image() -> CachedFeed:
    now = utcnow()
    captured_at, image_id, caption = _latest_epic_entry(_json(
        await _get(EPIC_METADATA_URL, limit=MAX_EPIC_JSON_BYTES)
    ))

    previous = _CACHE.get("earth-image")
    if previous is not None and previous.image_id == image_id and previous.image_bytes is not None:
        # Same capture as last time: reuse the bytes already in memory.
        image_bytes = previous.image_bytes
    else:
        image_bytes = await _download_epic_image(_epic_thumbnail_url(image_id, captured_at))

    body = {
        "checked_at": iso_z(now),
        "stale": False,
        "image_id": image_id,
        "captured_at": iso_z(captured_at),
        "caption": caption,
        "credit": EPIC_CREDIT,
        "source_url": EPIC_SOURCE_URL,
        "image_url": f"{EARTH_IMAGE_FILE_PATH}?v={image_id}",
    }
    return CachedFeed(body, now, image_id=image_id, image_bytes=image_bytes)


@router.get("/earth-image")
async def earth_image():
    """Metadata for the most recent sunlit Earth capture."""
    async with _lock("earth-image"):
        return await _cached(
            "earth-image", EARTH_IMAGE_TTL, _refresh_earth_image, detail=UNAVAILABLE_EARTH_IMAGE
        )


@router.get("/earth-image/file")
async def earth_image_file(v: str | None = None):
    """Serve the cached EPIC thumbnail from this origin, never a third-party URL."""
    feed = _CACHE.get("earth-image")
    if feed is None or feed.image_bytes is None:
        # Nothing cached yet: respect cooldown and refresh under the shared lock.
        async with _lock("earth-image"):
            feed = _CACHE.get("earth-image")
            if feed is None or feed.image_bytes is None:
                wait_s = _cooldown_remaining("earth-image")
                if wait_s > 0:
                    raise _unavailable(UNAVAILABLE_EARTH_IMAGE, wait_s)
                try:
                    feed = await _run_refresh("earth-image", _refresh_earth_image)
                except UpstreamError:
                    raise _unavailable(UNAVAILABLE_EARTH_IMAGE, int(FAILURE_COOLDOWN_SECONDS))
                _CACHE["earth-image"] = feed
    if feed.image_bytes is None or (v is not None and v != feed.image_id):
        raise _unavailable(UNAVAILABLE_EARTH_IMAGE, int(FAILURE_COOLDOWN_SECONDS))
    return Response(
        content=feed.image_bytes,
        media_type="image/jpeg",
        headers={
            "Cache-Control": "public, max-age=3600",
            "X-Content-Type-Options": "nosniff",
        },
    )


# Small catalogues. Never follow third-party URLs or pagination from the payload.
EONET_URL = "https://eonet.gsfc.nasa.gov/api/v3/events?status=open&days=30&limit=20"
ALERTS_URL = "https://api.weather.gov/alerts/active?severity=Extreme,Severe&urgency=Immediate&status=actual"
LAUNCHES_URL = "https://ll.thespacedevs.com/2.3.0/launches/upcoming/?limit=5&mode=list"


def _instant(value: Any) -> datetime | None:
    if not isinstance(value, str) or len(value) > 40:
        return None
    try:
        instant = datetime.fromisoformat(value)
        return instant.astimezone(timezone.utc) if instant.tzinfo is not None else None
    except (OverflowError, ValueError):
        return None


def _records(payload: bytes, key: str) -> list:
    feed = _json(payload)
    if not isinstance(feed, dict) or not isinstance(feed.get(key), list):
        raise UpstreamError("Missing observation list")
    return feed[key]


def _catalogue(items: list[dict], now: datetime, source: str) -> CachedFeed:
    return CachedFeed({"checked_at": iso_z(now), "stale": False, "source_url": source,
                       "items": items}, now)


def _worldview(lat: float, lon: float, observed: datetime) -> str:
    # Stay within the geographic coordinate bounds even at the antimeridian.
    box = (max(-180, lon - 2), max(-90, lat - 1.5), min(180, lon + 2), min(90, lat + 1.5))
    extent = ",".join(f"{edge:.4f}" for edge in box)
    return f"https://worldview.earthdata.nasa.gov/?v={extent}&t={observed.date()}"


def _parse_events(payload: bytes, now: datetime) -> CachedFeed:
    rows = _records(payload, "events")
    items = {}
    for row in rows[:20]:
        if not isinstance(row, dict) or row.get("closed") is not None:
            continue
        key = row.get("id")
        title = _text(row.get("title"), limit=160)
        categories = row.get("categories")
        geometry = row.get("geometry")
        if (not isinstance(key, str) or not re.fullmatch(r"EONET_[0-9]{1,12}", key)
                or not title or not isinstance(geometry, list)):
            continue
        category = None
        if isinstance(categories, list) and categories and isinstance(categories[0], dict):
            category = _text(categories[0].get("title"), limit=60)
        latest = None
        for point in geometry:
            if not isinstance(point, dict) or point.get("type") != "Point":
                continue
            xy = point.get("coordinates")
            when = _instant(point.get("date"))
            if not isinstance(xy, list) or len(xy) != 2 or when is None:
                continue
            lon, lat = map(_number, xy)
            if lat is None or lon is None or not (-90 <= lat <= 90 and -180 <= lon <= 180):
                continue
            if now - timedelta(days=30) <= when <= now and (latest is None or when > latest[0]):
                latest = (when, lat, lon)
        if latest:
            when, lat, lon = latest
            items[key] = {"id": key, "title": title, "category": category or "Natural event",
                          "latitude": lat, "longitude": lon, "observed_at": iso_z(when),
                          "url": _worldview(lat, lon, when)}
    return _catalogue(sorted(items.values(), key=lambda x: x["observed_at"], reverse=True),
                      now, "https://eonet.gsfc.nasa.gov/")


async def _refresh_events() -> CachedFeed:
    return _parse_events(await _get(EONET_URL, limit=512 * 1024), utcnow())


@router.get("/events")
async def events():
    """Most recent point per open event from the 30-day NASA EONET sample."""
    async with _lock("events"):
        return await _cached("events", timedelta(minutes=30), _refresh_events,
                             detail="NASA EONET is temporarily unavailable.")


def _parse_alerts(payload: bytes, now: datetime) -> CachedFeed:
    items = {}
    for feature in _records(payload, "features"):
        row = feature.get("properties") if isinstance(feature, dict) else None
        if not isinstance(row, dict) or row.get("status") != "Actual" or row.get("urgency") != "Immediate":
            continue
        key = row.get("id")
        if not isinstance(key, str) or not re.fullmatch(r"urn:oid:[A-Za-z0-9.:-]{1,180}", key):
            continue
        severity = row.get("severity")
        sent, expires, ends = (_instant(row.get(k)) for k in ("sent", "expires", "ends"))
        if ends and expires:
            expires = min(ends, expires)
        event = _text(row.get("event"), limit=120)
        area = _text(row.get("areaDesc"), limit=160)
        if (severity not in ("Extreme", "Severe") or row.get("messageType") not in ("Alert", "Update")
                or not event or not area or not sent or not expires or not sent <= now < expires):
            continue
        items[key] = {"id": key, "event": event, "area": area, "severity": severity,
                      "sent": iso_z(sent), "expires": iso_z(expires),
                      "url": f"https://api.weather.gov/alerts/{key}"}
    newest = sorted(items.values(), key=lambda x: x["sent"], reverse=True)
    return _catalogue(newest[:10], now, "https://www.weather.gov/")


async def _refresh_alerts() -> CachedFeed:
    return _parse_alerts(await _get(ALERTS_URL, limit=1536 * 1024), utcnow())


@router.get("/alerts")
async def alerts():
    """Sample of immediate, severe or extreme US NWS notices. Not a warning service."""
    async with _lock("alerts"):
        feed = await _cached("alerts", timedelta(minutes=5), _refresh_alerts,
                             detail="NWS alerts are temporarily unavailable.")
        now = iso_z(utcnow())
        return {**feed, "items": [item for item in feed["items"] if item["expires"] > now]}


def _parse_launches(payload: bytes, now: datetime) -> CachedFeed:
    rows = _records(payload, "results")
    items = {}
    for row in rows[:5]:
        if not isinstance(row, dict):
            continue
        key = row.get("id")
        slug = row.get("slug")
        name = _text(row.get("name"), limit=150)
        net = _instant(row.get("net"))
        if (not isinstance(key, str) or not re.fullmatch(r"[0-9a-f-]{36}", key)
                or not isinstance(slug, str) or not re.fullmatch(r"[a-z0-9-]{1,200}", slug)
                or not name or not net):
            continue
        status, precision = row.get("status"), row.get("net_precision")
        items[key] = {
            "id": key, "name": name, "net": iso_z(net),
            "status": (_text(status.get("name"), limit=50) if isinstance(status, dict) else None) or "Unknown",
            "precision": (_text(precision.get("name"), limit=40) if isinstance(precision, dict) else None) or "Unknown",
            "url": f"https://spacelaunchnow.app/launch/{slug}/",
        }
    if rows and not items:
        raise UpstreamError("No valid launch entries")
    return _catalogue(sorted(items.values(), key=lambda x: x["net"]), now, "https://thespacedevs.com/llapi")


async def _refresh_launches() -> CachedFeed:
    return _parse_launches(await _get(LAUNCHES_URL, limit=128 * 1024), utcnow())


@router.get("/launches")
async def launches():
    """The Space Devs Launch Library 2 schedule. NET is a target, not a confirmed launch."""
    async with _lock("launches"):
        return await _cached("launches", timedelta(minutes=30), _refresh_launches,
                             detail="Launch Library 2 is temporarily unavailable.")



# Unmodified full-disk GeoColor JPEGs. Last-Modified is publication time only.
_GOES = {"east": "19", "west": "18"}
Sector = Literal["east", "west"]


async def _refresh_satellite(sector: Sector) -> CachedFeed:
    number = _GOES[sector]
    url = f"https://cdn.star.nesdis.noaa.gov/GOES{number}/ABI/FD/GEOCOLOR/678x678.jpg"
    body, headers = await _fetch(url, limit=768 * 1024)
    if headers.get("content-type", "").split(";")[0] != "image/jpeg" or not body.startswith(JPEG_MAGIC):
        raise UpstreamError("Expected a GeoColor JPEG")
    now = utcnow()
    modified = None
    if headers.get("last-modified"):
        try:
            timestamp = parsedate_to_datetime(headers["last-modified"])
            if timestamp.tzinfo is not None and timestamp <= now:
                modified = iso_z(timestamp)
        except (ValueError, TypeError, OverflowError):
            pass
    version = hashlib.sha256(body).hexdigest()[:20]
    return CachedFeed({
        "checked_at": iso_z(now), "published_at": modified, "stale": False,
        "image_url": f"/api/observations/goes/{sector}/file?v={version}",
        "source_url": f"https://www.star.nesdis.noaa.gov/goes/fulldisk_band.php?band=GEOCOLOR&length=12&sat=G{number}",
    }, now, image_id=version, image_bytes=body)


@router.get("/goes/{sector}")
async def satellite(sector: Sector):
    name = f"goes-{sector}"
    async with _lock(name):
        return await _cached(name, timedelta(minutes=30), lambda: _refresh_satellite(sector),
                             detail="NOAA satellite imagery is temporarily unavailable.")


@router.get("/goes/{sector}/file")
async def satellite_file(sector: Sector, v: str):
    """Only serve the exact frame specified by the metadata. File requests never refetch."""
    frame = _CACHE.get(f"goes-{sector}")
    if not frame or not frame.image_bytes or frame.image_id != v:
        raise HTTPException(status_code=404, detail="Refresh the satellite panel for the latest frame.")
    return Response(frame.image_bytes, media_type="image/jpeg",
                    headers={"Cache-Control": "public, max-age=3600", "X-Content-Type-Options": "nosniff"})

