# Global News Monitor v2.0.0 Validation Report

Status: **Local release candidate verified on branch `release/v2.0.0` (not yet merged to `main`, tagged, published, or deployed to Azure).** Live Azure production remains healthy on **[v1.5.3](V1.5.3_VALIDATION.md#production-rollout)** (`0016_country_profile`). Explicit owner authorization is required before merging, publishing, migrating production, or deploying.

## Summary of Changes

1. **GKG 2.0 Context & Coverage Ratios ([V2_GKG.md](V2_GKG.md))**
   - Added additive migration [`0017_gkg_context.py`](../migrations/versions/0017_gkg_context.py) (three nullable columns on `article_metadata`: `gkg_slot`, `gkg_tone`, `gkg_theme_mask`, with `NOT VALID` range checks — no bulk backfill, no new index, no new role grant).
   - Extracted document tone (index 15, −100 to +100) and a 12-bit allowlisted theme mask (index 8, admitting `NATURAL_DISASTER` plus 10 explicit hazard variants, excluding ambiguous `NATURAL_DISASTER_ICE`) from the GKG zip already downloaded — **0 extra download bytes**.
   - Masked `gkg_slot`/`gkg_tone`/`gkg_theme_mask` in SQL whenever `gkg_slot != metadata_slot` so application rollback to an older worker cannot leak mismatched context.
   - Added pre-filter `distinct_hosts` and `records_per_url` (`linked_records / unique_urls`) to `/coverage` and `/briefing`.

2. **Short-Window Trends & Shared-Reporting Map Links ([V2_SIGNALS.md](V2_SIGNALS.md))**
   - Added matched 3-hour and 6-hour comparisons (`short_windows` on `GET /history`) with complete-export checks (`12`/`24` slots), `>= 20` baseline guards, and MAD scoring requiring `>= 8` comparable same-weekday weeks.
   - Added `GET /shared-reporting` (`src/ingestion/shared_reporting.py`), sampling the newest 5,000 worldwide records, excluding URLs spanning `> 6` mapped codes, forming unordered country pairs across identical URLs, and filtering by country *after* pairing.

3. **Story Timeline, Boilerplate Guards & Diversity ([V2_STORIES.md](V2_STORIES.md))**
   - Added `StoryGrowthTrack` inline SVG host-pickup timelines (`oldest -> newest`, distinguishing first-seen vs. repeat hostnames, using latest GDELT record time).
   - Added non-destructive single-host boilerplate guards (`single_host_cross_category` and `single_host_directory_template`), preserving all originals in `Latest` and `Source mix`.
   - Separated pre-filter pool metrics (`Pool hosts`, `Records / URL`) from displayed titled sample concentration (`Effective hosts`).

4. **Dynamic World Window (Replacing Static NASA Article Archive)**
   - Removed the 3 bundled static NASA Earth Observatory photos (`frontend/src/photos/*.jpg`).
   - Expanded `src/api/observations.py` with fixed-HTTPS, identity-encoded, streaming-capped, cooldown-protected feeds:
     - `GET /observations/goes/{sector}` + pinned `GET /observations/goes/{sector}/file?v=...` (NOAA/CIRA GOES-19 East & GOES-18 West GeoColor, `Cache-Control: public, max-age=3600`)
     - `GET /observations/events` (NASA EONET v3 natural events, overlaid on the map as `Natural events` with its own independent legend)
     - `GET /observations/alerts` (NOAA/NWS active US weather alerts)
     - `GET /observations/launches` (Launch Library 2 upcoming launches, linking `spacelaunchnow.app/launch/{slug}/`)
     - Existing `weather`, `earthquakes`, and `earth-image` preserved with `?v={image_id}` cache-busting.
   - Added **Watch at the source** links (`France 24`, `DW English`, `UN Web TV`, `NASA Live`, `Kilauea · USGS`, `Yellowstone · NPS`, `Finnish roads · Fintraffic`, `NASA events`, `SpaceX missions`, `FIRMS heat detections`, `Copernicus EMS`) — zero embeds, zero autoplay.

5. **Phase 3 Deferred (Not Integrated into v2.0.0)**
   - Advanced clustering (`pg_trgm`), cross-slot Mentions persistence, and offline-trained ML / decision-model mismatch scoring remain documented research for `v2.x` in [V2.0_OPPORTUNITIES.md](V2.0_OPPORTUNITIES.md).

## Local Verification Evidence (December 31, 2026)

| Check | Result |
| --- | --- |
| Python regression suite (`pytest -q` on disposable `gnm-v152-tests` `127.0.0.1:55582`, separate `gnm_test` & `gnm_migration_test`) | **209/209 passed** (`5.97 s`) |
| Frontend tests & build (`npm ci`, `npm test`, `tsc --noEmit && vite build`, `npm audit --audit-level=high`) | **48/48 passed** (`199 ms`), built in **`549 ms`**, **`0` high/critical npm vulnerabilities** |
| Migration `0017_gkg_context` on isolated 1.5M-row restore (`gnm-v20-op-restore`, `gnm_owner`) | Migrated `0016 → 0017` cleanly in **`1.24 s`** (`1,507,621` raw/normalized rows, `435,101` `article_metadata` rows); `gnm_api` read-only, `gnm_ingest` non-metadata-writer, `gnm_article` metadata-writer verified; `v1.5.3` (`8281`) ran cleanly alongside `v2.0.0` (`8280`) returning identical `history`, `briefing`, and `coverage` payloads |
| Local benchmark `v1.5.3` (`8281`) vs `v2.0.0` (`8280`), 13 interleaved runs | `history`: `143.4 → 147.3 ms` (`17.2 ms` CPU/req) · `briefing`: `204.8 → 209.3 ms` (`18.4 ms` CPU/req) · `coverage`: `164.8 → 166.2 ms` (`10.2 ms` CPU/req) · `shared-reporting`: **`69.5 ms`** (`76.9 ms` with `country=CH`). Peak cgroup RAM: **`72–82 MiB / 256 MiB`**, `8–12 PIDs` |
| Offline GKG 14-archive replay (`downloads/v13-feed-sample`) | `2,995/3,005` same-slot titles, `2,995` usable tones, `2,951` readable themes, `2,323` selected, `107` natural disasters; `0 B` extra download; negligible parse overhead (`+~0.07–0.13 s` across 14 archives) |
| Live Caddy + API smoke (`gnm-v20-web:v20-rc` on `127.0.0.1:8291`) | OpenAPI `2.0.0` (`no-store`, API CSP), `history` `short_windows` `[3, 6]`, `briefing` `distinct_hosts=1403` / `records_per_url=5.18`, `shared-reporting` top pair `['CU', 'US']` (`59` URLs, `43` hosts), all 7 observation feeds `200 stale=False`, pinned `GOES` (`419,595 B`) and `EPIC` (`6,641 B`) JPEGs returned **`Cache-Control: public, max-age=3600`** + `nosniff` |
| Local browser visual check (`1280×800`) | Header `Global News Monitor v2.0.0`, zero static archive photos, `Shared URLs` arcs + `Natural events` markers + independent legend rendered cleanly, World Window live `GOES-19 East` (`678×678`) + tabbed feeds + `Watch at the source`, Trends `3h` (`14,009 → 14,148`) & `6h` (`27,898 → 28,779`) matching direct SQL, zero horizontal overflow |
| `linux/amd64` candidate images | `gnm-v20-api:v20-rc` (`sha256:a894900a1000c6a2e2589bb76caa1630f56930806c7f4ab49b505980935ad826`, 269.89 MB) · `gnm-v20-web:v20-rc` (`sha256:6a615c93ce838dd5d02edbbc90a478b0fa532c06342cd2f3720979b296f1a102`, 175.56 MB) |
| Trivy `0.76.2` (`--scanners vuln,secret`, HIGH/CRITICAL) & Gitleaks `v8.30.0` | API: `54` unfixed Debian 13.8, **`0` fixable, `0` Python, `0` secrets**. Web: `1` unfixed Caddy `CVE-2026-116587`, **`0` fixable, `0` Alpine OS, `0` secrets**. Gitleaks working tree: `0` real secrets (1 false-positive doc word match on `headline key` in `docs/V2_STORIES.md:9`) |

## Local Candidate Screenshots

- [Desktop Map with Shared URLs, NASA EONET Natural Events, and Diversity Strip](dashboard-v20-map.png)
- [World Window with live GOES-19 East GeoColor, EONET events, and Watch at the Source](dashboard-v20-world-window.png)
- [Trends with 3-hour and 6-hour matched comparisons and country share shifts](dashboard-v20-trends.png)

## Known Limitations & Release Gates

- **Weekly short-window anomaly scores** require `8` complete same-weekday weeks; the 1.5M-row restore only spans `5` comparable weeks, so scores stay withheld until enough history accrues.
- **Pre-existing unfixed base advisories** (`54` Debian 13.8 + `1` Caddy `CVE-2026-116587`, identical to v1.5.1–v1.5.3).
- **Additive schema migration (`0017_gkg_context`)** must be rehearsed on a fresh production backup before Azure rollout; keep the migration in place for application rollbacks (older workers safely mask mismatched context via `gkg_slot != metadata_slot`).
- **Required owner authorization before release:** merge `release/v2.0.0` → `main`, tag & publish `v2.0.0`, take a fresh protected production backup, run `0017_gkg_context` on Azure PostgreSQL, deploy `gnm-v20-api` / `gnm-v20-web` (retaining `v1.5.3` rollback tags), and verify live headers + consecutive ingestion/enrichment cycles.
