# Global News Monitor API

**How requests fit together.** When a reader changes a filter, React calls these endpoints through Caddy. FastAPI validates the shared filters, queries PostgreSQL, and returns JSON. The two collectors run independently of this request path. **Live Azure production runs `1.5.3`** (with `GNM_DISABLE_DOCS=true`, so `/docs` and `/redoc` return `404` while `/openapi.json` stays available). **This local candidate reports `2.0.0`**: it keeps every `1.5.3` endpoint and safeguard and adds `GET /shared-reporting`, `short_windows` on `/history`, `distinct_hosts` and `records_per_url` on `/coverage` and `/briefing`, optional GKG context fields (`gkg_slot`, `gkg_tone`, `gkg_themes`) on articles, and new cached World Window observation feeds (`/observations/events`, `/observations/alerts`, `/observations/launches`, `/observations/goes/{sector}`, and `/observations/goes/{sector}/file`). See the [technical walkthrough](TECHNICAL_WALKTHROUGH.md#from-an-export-to-a-dashboard-row) and [v2.0 validation](V2_VALIDATION.md).

The browser reads this FastAPI service through the same origin in production. Endpoint paths below are relative to FastAPI. The public site and local Vite proxy prefix them with `/api`.

## API Endpoints

- `GET /health`
  Basic liveness check.

- `GET /health/ready`
  Readiness check that validates database connectivity and whether a recent successful ingest exists.

- `GET /latest`
  Recent normalized events.

- `GET /stats`
  Aggregate quality and category statistics.

- `GET /spikes`
  Category/country spike candidates.

- `GET /tension`
  Legacy actor-pair counts for records with Goldstein scores at or below −5.

### Dashboard API contract

The API serves machine-coded GDELT event records. Treat CAMEO labels as
classification labels and source links as references to the reporting used by GDELT.

| Endpoint | Parameters | Response |
| --- | --- | --- |
| `GET /events` | Shared filters, `limit` (1–200, default 50), `before_time` and `before_id` | `filters`, `limit`, `rows`, `next_cursor` |
| `GET /analytics` | Shared filters, `bucket=hour\|day` (default `hour`), `include_map=false` to skip the legacy grid | `filters`, `bucket`, `summary`, `series`, `coverage`, `country_counts`, `country_counts_truncated`, `category_counts`, `map`, `checked_at_utc` |
| `GET /map` | Shared filters plus optional `south`, `west`, `north`, `east` | All matched coordinates in the viewport grouped into a bounded grid |
| `GET /map/cell` | Shared filters (max `7 days` in `v1.5.3`), `grid_south`, `grid_west`, `degrees` (`0.25`, `0.5`, `1`, or `2`), and viewport bounds | Total count, category counts, and up to 8 newest records in that cell (with GKG titles when retained) from one read snapshot (`grid_south`/`grid_west` quantized to grid in `v1.5.3`) |
| `GET /observations/weather` | None (fixed 8-airport NOAA METAR request, 15-min cache, 30s failure cooldown in `v1.5.3`) | `checked_at`, `stale`, `source_url`, and station temperatures with `obsTime` UTC (`503` + `Retry-After` on cold failure) |
| `GET /observations/earthquakes` | None (fixed USGS M4.5+ 24h GeoJSON feed, 5-min cache, 30s failure cooldown in `v1.5.3`) | `checked_at`, `stale`, `source_url`, and up to 25 newest events with official USGS links (`503` + `Retry-After` on cold failure) |
| `GET /observations/earth-image` | None (fixed NASA EPIC natural metadata, 6-h cache, 30s failure cooldown in `v1.5.3`) | `checked_at`, `stale`, `image_id`, metadata `captured_at` UTC, credit, and same-origin `image_url` (`?v={image_id}` in `v1.5.3`) |
| `GET /observations/earth-image/file` | Optional `v` (`image_id` check in `v2.0.0`) | Cached NASA EPIC JPEG thumbnail served same-origin with `Cache-Control: public, max-age=3600` and `nosniff` (`503` + `Retry-After` if cold or `v` mismatches) |
| `GET /observations/events` *(v2.0.0)* | None (NASA EONET v3 open events, 30-day sample, max 20, 30-min cache, 512 KiB cap, 300s failure cooldown) | `checked_at`, `stale`, `source_url`, and open natural event points with NASA Worldview links (`503` + `Retry-After` on cold failure) |
| `GET /observations/alerts` *(v2.0.0)* | None (US NWS active alerts, `Extreme`/`Severe` + `Immediate`, max 10, 5-min cache, 1,536 KiB cap, 300s cooldown) | `checked_at`, `stale`, `source_url`, and non-expired alert items filtered at read time (`503` + `Retry-After` on cold failure) |
| `GET /observations/launches` *(v2.0.0)* | None (Launch Library 2 upcoming, max 5, 30-min cache, 128 KiB cap, 900s cooldown for 15 req/hr quota) | `checked_at`, `stale`, `source_url`, and target `net` + `precision` (`503` + `Retry-After` on cold failure) |
| `GET /observations/goes/{sector}` *(v2.0.0)* | `sector`: `east` (GOES-19) or `west` (GOES-18); 30-min cache, 768 KiB JPEG cap, 600s cooldown | `checked_at`, `published_at` (`Last-Modified` or null), `stale`, `image_url` (`?v={sha256[:20]}`), and `source_url` |
| `GET /observations/goes/{sector}/file` *(v2.0.0)* | Required `v` matching cached frame ID (never refetches) | Cached NOAA/CIRA GeoColor 678×678 JPEG with `Cache-Control: public, max-age=3600` and `nosniff` (`404` on miss/mismatch) |
| `GET /shared-reporting` *(v2.0.0)* | Shared filters (global sample before applying `country`) | `inspected`, `truncated`, `since`, `broad_urls`, and up to 8 country `pairs` sharing exact URLs |
| `GET /countries` | None | Static catalogue of FIPS event geography codes |
| `GET /country-profile` | Shared filters with a required mapped `country`, `include_sources=false` to skip domain counts | Leading location names and, by default, source domains by record count |
| `GET /history` | Shared country and category filters and selected end | Coverage, `short_windows` (3h/6h, *v2.0.0*), matched 24h/7d comparisons, category changes, daily trend, and anomaly status |
| `GET /briefing` | Shared time, `country`, and `category` filters, optional `include_geography=true` (`domain`, `order`, `page`, `q` ignored) | Up to 240 titled URLs in descending order of latest record time (`country_code` omitted unless `include_geography=true`) |
| `GET /coverage` | Shared filters, optional source `domain`, `order=recent` (default) or `varied`, v1.3 optional `q` and `page` | Counts, up to eight leading domains, and up to 12 original links per page |
| `GET /health/monitor` | None | Scheduler heartbeat, freshness, and overdue export slots |
| `GET /freshness` | `max_age_minutes` (1–1440, default 60) | Source, ingestion, and event timestamps plus a status |
| `GET /spikes` | Shared filters optional, `hours` (1–720, default 24) | `rows` with resolved `filters`, or `hours` in the legacy form |
| `GET /tension` | Shared filters optional, `hours` (1–720, default 48) | `rows` with resolved `filters`, or `hours` in the legacy form |

The existing `/latest`, `/stats`, `/health`, and `/health/ready` routes retain
their response shapes.

Coverage articles also return nullable `title`, `language`,
and `title_source` (`gdelt_gkg`). In `v2.0.0`, the top-level response also adds
pre-filter `distinct_hosts` (distinct lowercased hostnames across valid URLs in
the inspected slice) and `records_per_url` (`linked_records / unique_urls`, or
`null` when `unique_urls` is `0`). Articles also include nullable GKG context
fields when `gkg_slot` matches `metadata_slot`: `gkg_slot` (source GKG archive
timestamp), `gkg_tone` (document tone from −100 to +100, measuring word balance
rather than event severity), and `gkg_themes` (up to four curated topic labels
in a fixed display order; `[]` when themes were readable with no selected tags,
`null` when missing or unreadable). See [GKG context notes](V2_GKG.md). The optional `q` searches available titles in
the ordinary inspected slice and selected domain, with at most 80 characters
and ten whitespace-delimited terms. Search uses PostgreSQL's simple tokenization
and requires all parsed terms. `search_matches` reports the number of matching
distinct URLs before the article display limit, and is null without a query.
`source_urls` and `titled_urls` describe the selected source domain, or the
whole inspected slice when no domain is selected. They are calculated before
headline search. The overall counts and domain breakdown still describe the
full inspected slice. A blank search behaves like ordinary coverage.

`page` defaults to 1 and accepts integers from 1 to 6. Each request starts
from the same bounded record slice. It ranks up to 72 candidate URLs and
returns the requested page of up to 12 links. `has_more` indicates another
page within that cap. Fix the time window and filters while browsing when
stable pages are important. A new export can move articles between pages in
a rolling window.

**Shared filters.** Pass `country` as a stored two- or three-letter GDELT
country code, matched case-insensitively on input. GDELT event geography uses
two-character FIPS codes. The API still accepts three-character inputs for
compatibility with older callers. The country catalogue supplies the codes
used by current ingestion. Pass `category` as
`conflict`, `protest`, `politics`, `diplomacy`, `economics`, `cyber`, or
`crisis`.

### Country name mapping

In v1.5.1, the API resolves legacy FIPS codes at read-time via `resolve_country_name()`. For example, `GV` resolves to "Guinea" (formerly "Equatorial Guinea" in some lookups) and `LO` resolves to "Slovakia" (formerly "Czechoslovakia"). Historical records are not rewritten, and raw codes remain untouched.

Use `start` (inclusive) and `end` (exclusive) as ISO 8601 timestamps
with a UTC offset. Windows span at most 30 days. The default end is the current
time and the default start is 24 hours before the end, or the `hours` window
specified for spikes and tension. An explicit start takes precedence over
`hours`. Use one explicit pair across all panels and pagination requests.
New response timestamps use UTC with `+00:00`. Occurrence dates use `YYYY-MM-DD`.

**Events.** Rows sort by `event_time_utc` descending, then `event_id` descending.
Send both values from `next_cursor` with the same filters to load the next page.
`next_cursor: null` marks the last page. The event timestamp comes from GDELT
`DATEADDED` when present. The existing normalization falls back to the
reported date at UTC midnight, then to the export time. The source occurrence
date is exposed separately in `event_date` and can be null. Coordinates are
decimal degrees with east-positive longitude. Both coordinates are null when
the record lacks a valid pair. These are the fields on an example row:

```json
{
  "event_id": 101, "global_event_id": null,
  "event_time_utc": "2026-11-23T23:45:00+00:00", "event_date": "2026-11-23",
  "event_code": "044", "original_event_code": "044", "event_label": "Meet at a third location",
  "actor1_name": null, "actor2_name": null,
  "country_code": "US", "country_name": "United States", "location_name": null,
  "latitude": null, "longitude": null,
  "primary_category": "diplomacy", "secondary_category": null,
  "category_confidence": 0.82, "goldstein_score": null,
  "source_url": null, "validation_flags": []
}
```

**Analytics.** Event counts use the same filtered rows. Buckets begin at UTC
hour or day boundaries. `coverage` reports expected and completed source slots
by export time and ignores country and category filters. The first and last
buckets may be partial. Missing values in `series` need the coverage check
described above before being displayed as zero. Country counts contain up to 250 codes,
including a null-code group if present. The map returns the 500 busiest
two-degree cells as latitude and longitude centroids. `omitted_events` counts
valid locations outside those returned cells. The feed provides exact
coordinates for event detail.

```json
{
  "filters": {"start": "2026-11-23T23:00:00+00:00", "end": "2026-11-24T00:00:00+00:00", "country": "US", "category": null},
  "bucket": "hour",
  "summary": {"total_events": 2, "geolocated_events": 1, "countries_with_events": 1},
  "series": [{"bucket_start": "2026-11-23T23:00:00+00:00", "count": 2}],
  "coverage": [{"bucket_start": "2026-11-23T23:00:00+00:00", "expected_exports": 4, "completed_exports": 4}],
  "country_counts": [{"country_code": "US", "country_name": "United States", "count": 2}],
  "country_counts_truncated": false,
  "category_counts": [{"primary_category": "diplomacy", "count": 2}],
  "map": {"cell_degrees": 2, "cells": [{"latitude": 39, "longitude": -77, "count": 1}], "omitted_events": 0}
}
```

**Freshness.** `latest_export_time_utc` is the greatest source timestamp on a
completed checkpoint. `latest_export_completed_at_utc` is when that same
checkpoint completed. `latest_ingestion_completed_at_utc` is the most recent
successful run that processed an export. Backfill can make the latter two
completion times differ. `latest_event_time_utc` is the latest normalized
event timestamp used by dashboard filters, and `latest_event_occurrence_date`
is the latest date reported in GDELT's `SQLDATE` field. These two maxima can
refer to different records. GDELT does not provide a time of day for `SQLDATE`.

```json
{
  "latest_export_time_utc": null, "latest_export_completed_at_utc": null,
  "latest_ingestion_completed_at_utc": null, "latest_event_time_utc": null,
  "latest_event_occurrence_date": null, "checked_at_utc": "2026-11-23T23:50:00+00:00",
  "max_age_minutes": 60, "status": "no_successful_ingest"
}
```

Statuses are `no_successful_ingest` when a completion or processed export is
missing, `ingestion_stale` when the last completion exceeds the threshold,
`source_stale` when completion is recent and the source export exceeds the
threshold, and `healthy` otherwise. Freshness reports these states with HTTP 200
when the database can be queried. The existing readiness route continues to
use ingestion completion age and returns HTTP 503 when it is unready.

**Coverage (`/coverage`).** `inspected_records` counts the latest 20,000 retained
records matching the filters at most, ordered by time and then event ID.
`truncated` indicates that another matching record exists, and
`earliest_inspected` gives the record time of the oldest inspected row.
`linked_records` counts inspected records with a usable URL. `unique_urls`
counts distinct trimmed stored URL strings. `domains` ranks up to eight
lowercased hostnames by unique links, with both `articles` and `records`
counts. `articles` lists up to 12 links. Each includes the original URL,
domain, record count, record time, GNM category, CAMEO code and label, actor names,
location name and precision, and `gdelt_id` when available. `order=varied`
applies source diversity and record detail to the newest 72 candidate URLs.
A `domain` narrows the link list and uses recent order. Totals and domain
counts describe the same inspected sample for either order. Historic links
only exist where the 17-day event detail is retained.

### Headline sample

`GET /briefing?start=2026-12-28T00:00:00Z&end=2026-12-29T00:00:00Z` accepts the same time, `country` and `category` filters as `/analytics`. The general time limits and validation rules apply. Omit `domain`, `order`, `page` and `q`. They have no effect here. Use `/coverage` to page through or search original links.

The JSON shape matches `/coverage`. The following distinctions matter.

- `inspected_records`, `linked_records`, `earliest_inspected`, `truncated`, `unique_urls`, `distinct_hosts` *(v2.0.0)*, `records_per_url` *(v2.0.0)*, `source_urls`, `titled_urls` and `domains` describe the full inspected slice of up to 20,000 matching records. `source_urls` equals `unique_urls` here. `search_matches` is null.
- `articles` contains the newest 240 distinct trimmed URLs with a title, or fewer if unavailable. Each URL is represented by its latest matching event, ordered by `event_time_utc` then `event_id`, both descending. The article fields have the same meaning as on `/coverage` (including nullable `gkg_slot`, `gkg_tone`, and `gkg_themes` in `v2.0.0`). The latest stored GKG title and context can change after the record arrived.
- `has_more` is true if more than 240 titled URLs qualified. It can be true when `truncated` is false. A successful response with an empty array can have records, links or both. A failed database request returns HTTP 503.
- The browser checks links before display. It uses only the usable headline sample for [matching and source concentration](TECHNICAL_WALKTHROUGH.md#reading-the-headlines-together).

### v2.0.0 candidate additions

Live Azure production stays on `1.5.3`. The local `2.0.0` candidate adds the following backwards-compatible fields and routes (all verified locally in [V2_VALIDATION.md](V2_VALIDATION.md)):

- **`GET /history` → `short_windows`:** array of two objects (`hours: 3` and `hours: 6`), each containing `{hours, comparison, anomaly}`. Both windows end at the last elapsed UTC hour at or before the selected `end` and compare against the same UTC hours one day earlier (using two adjacent 3-hour blocks per anchor in one SQL call covering 84 hours of summaries). Weekly anomaly scoring uses the prior 1–12 weeks at the same UTC weekday, hour, and duration with the existing gates (`>= 8` complete compatible weeks, median `>= 20`, score `>= 3.5`, excess `>= 20`, `>= 50%` over median). [Details and SQL checks](V2_SIGNALS.md).
- **`GET /shared-reporting`:** samples the newest **5,000** worldwide records for the selected time window and optional `category` (probing 5,001 to set `truncated`). It groups valid trimmed URLs by mapped FIPS event-location codes, drops URLs spanning more than **6** mapped codes (`broad_urls`), and filters pairs by `country` *after* grouping so the partner country is preserved. Returns `inspected`, `truncated`, `since` (oldest sampled record time or `null`), `broad_urls`, and up to 8 `pairs` ordered by `(-urls, codes)`. Each pair has `codes` (two-element list), `names`, `urls`, `hosts`, and up to 3 `examples` (`{url, host}`).
- **`GET /coverage` and `GET /briefing` ratios + GKG context:** top-level `distinct_hosts` and `records_per_url` describe the inspected pool before title, search, domain, sort, or page filters. Each article adds nullable `gkg_slot`, `gkg_tone`, and `gkg_themes` (masked to `null` whenever `gkg_slot != metadata_slot`).
- **World Window observation routes:** `/observations/events` (NASA EONET v3), `/observations/alerts` (US NWS active severe/extreme immediate notices), `/observations/launches` (The Space Devs Launch Library 2 upcoming targets), `/observations/goes/{sector}` (`east` / `west`), and `/observations/goes/{sector}/file?v=<token>`. All reuse fixed literal HTTPS URLs, `Accept-Encoding: identity`, no redirects, raw wire-byte caps, `12 s` refresh deadlines, per-feed cooldowns (`300 s` events/alerts, `600 s` GOES, `900 s` launches, `30 s` weather/quakes/EPIC), stale-if-error fallback, and cold HTTP `503` with `Retry-After`. The EPIC file route also accepts optional `v` matching `image_id`.

### v1.4 additions

The v1.3 fields and request parameters are unchanged. Each `/analytics` coverage bucket also returns `expired_exports`, the number of expected slots whose checkpoint is now expired. These slots are excluded from `completed_exports`. Subtract both counts from `expected_exports` to find the remaining missing or unfinished slots.

In `/history`, each comparison period and daily row adds `retained`, the number of matching records still available for detail queries. It may be smaller than `observed`, the historical total. Neither count guarantees a usable source URL.

Each comparison with non-null `absolute_change` adds `country_shares`. Its `previous_total` and `current_total` include all worldwide records for the requested category, including unknown locations. Each item in `rows` contains `country_code`, `country_name`, `previous`, `current`, `previous_retained`, `current_retained` and signed `change_points`. The array contains up to five mapped countries ordered by absolute percentage-point change, then code. A country filter restricts the rows before ranking. The array is empty if either worldwide total is below 20 or no eligible country has 20 records in either period. Incomplete or incompatible comparisons omit the object. [Example and calculation](TECHNICAL_WALKTHROUGH.md#when-a-count-rises-and-a-share-falls)

### Reporting history

The comparison windows end on a complete UTC-hour
boundary. `absolute_change` is null when either window lacks a completed
source export. `percent_change` also requires at least 20 records in the
previous period. When querying all categories, `category_changes` gives
current and previous counts and the signed difference by category. It is
empty if either window is incomplete and omitted for a single category.
If archived records still use the former category rules, `category_history_from`
gives the first comparable hour. `category_rules_changed` marks affected
comparisons. The overall record totals remain comparable, while category
differences and category anomaly scores require consistent rules. The daily
category series leaves earlier values as gaps.
See the [walkthrough](TECHNICAL_WALKTHROUGH.md#compare-equal-periods-and-gate-the-score-on-coverage)
for the baseline, missing values, and anomaly thresholds.

**Legacy indicators.** The API retains `/spikes` and `/tension` for
existing clients. The dashboard uses `/history` for coverage-gated comparisons and
reporting anomaly detection. The legacy spikes endpoint groups by country name and category. Each candidate has
at least 10 events in the selected window and a matching baseline. Its
`recent_count` is compared with `baseline_avg` and population standard
deviation over UTC days with recorded events in the 15-day lookback before
the window's end, excluding the selected window. `lift_ratio` divides recent
count by the daily mean, and `z_score` is null when baseline variance is zero.
Missing days are excluded from the baseline. Windows other than 24 hours
compare different durations, and windows of 15 days or more exhaust the
lookback. Prefer a 24-hour window for interpretation. A short collection history
can produce no candidates. The endpoint returns at most 50 rows.

Tension groups actor pairs and category for events with a Goldstein score of
-5 or below, and requires at least three qualifying events per group. The
legacy `avg_tone` and `worst_tone` fields contain average and minimum
Goldstein scores. The endpoint returns at most 50 rows. Filtered responses
represent scores and ratios as JSON numbers when present. Both indicators
describe patterns in coded media coverage. Coverage gaps, repeated reporting,
and classification errors can affect the results.

**Empty and error states.** A valid empty query returns HTTP 200 with empty rows
or arrays and zero summary counts. Invalid parameters return HTTP 422 with a
`detail` field. Treat HTTP 5xx and network failures as unavailable data and
retain the last successful response if the dashboard already has one.
