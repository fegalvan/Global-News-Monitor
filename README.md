# Global News Monitor

Global News Monitor helps you see where events are being reported around the world, how reporting changes over time, and which articles you can follow to learn more. I built it as an independent project while studying CMDA at Virginia Tech. It was my first time building and deploying a live dashboard.

**[Open the live dashboard](https://global-news-monitor.northcentralus.cloudapp.azure.com/)** · **[Read the development story](docs/DEVELOPMENT_JOURNEY.md)**

The live dashboard runs **[v1.5.3](https://github.com/fegalvan/Global-News-Monitor/releases/tag/v1.5.3)** ([validation and rollout](docs/V1.5.3_VALIDATION.md#production-rollout)), a focused security and resilience maintenance release fixing Leaflet tooltip HTML handling, wire-byte response caps, upstream refresh deadlines and cooldowns, Caddy `Cache-Control` header precedence, API CSP and method limits, pinned Python dependencies, container resource limits, and a 7-day `/map/cell` window cap.

This working tree also contains the **local v2.0.0 candidate** (not yet deployed to Azure; migration `0017_gkg_context`). The release grew out of one distinction between the two GDELT datasets I read every 15 minutes:

> **GDELT Events tells us *what happened and where*, while GKG (Global Knowledge Graph) tells us *what the news is talking about and how it's being reported*.**

Events coding gives each record its actors, action, location and source link — that is what the map, counts and trends have always been built from. GKG is GDELT's companion dataset: it reads the article itself and supplies its title, topics and emotional tone. Through `v1.5.3` the dashboard kept only the title and language out of that file. The candidate puts the two views side by side:

- **GKG tone and theme flags** (`gkg_tone`, `gkg_themes` built from the `gkg_theme_mask` column, `gkg_slot`) parsed from the English GKG archive the headline worker already downloads. Tone is a −100 to +100 balance of positive and negative vocabulary in the article, not a measure of how severe a coded event was, and the allowlisted theme mask costs 0 extra download bytes ([method and local replay](docs/V2_GKG.md)).
- **Pre-filter coverage ratios** (`distinct_hosts`, `records_per_url`) on `/coverage` and `/briefing` so you can separate link duplication from outlet breadth before any filter is applied.
- **Short-window comparisons and shared reporting** — 3- and 6-hour same-hour comparisons plus weekly baselines in `/history` (`short_windows`), and a `Shared URLs` map overlay (`GET /shared-reporting`) connecting countries coded in the same article. Together they show whether a spike is broader coverage or the same links coded over and over ([signals and SQL timings](docs/V2_SIGNALS.md)).
- **Host-pickup timelines and boilerplate guards** in the Latest Batch Feed, keeping single-host templates out of grouped evidence without hiding any original link ([story timeline notes](docs/V2_STORIES.md)).
- **Expanded World Window** with live GOES-19/GOES-18 GeoColor views, DSCOVR EPIC, NASA EONET natural events (with map overlay), USGS M4.5+ earthquakes, NOAA airport weather, US NWS severe/extreme alerts, Launch Library 2 targets, and external watch links — all independent of GDELT's news counts.
- **Kept out of this release:** the Phase 3 related-coverage research (`pg_trgm` retrieval, clustering, offline-trained scoring) stayed on paper until I have fresh, untouched evaluation windows ([Phase 3 plan](docs/V2_PHASE3.md)).

See **[v2.0 validation](docs/V2_VALIDATION.md)** for candidate checks, **[v2.0 opportunities](docs/V2.0_OPPORTUNITIES.md)** for the earlier research note, and the **[development journey](docs/DEVELOPMENT_JOURNEY.md#putting-together-the-v200-local-candidate)** for why each piece ended up in or out of the release.

## What you can explore

- Use the **Global Activity Map** (switch between event grid cells, country totals, proportional symbols, or independent USGS M4.5+ quakes, or jump by region) or country selector to see where event records are concentrated. Clicking a grid square opens its cell breakdown and newest eight records.
- Use **Latest Batch Feed** to scan the newest 240 titled links next to the map, compare matching headlines across hostnames within 30 minutes, interleave tied record times across sites, and inspect hostname concentration in the sample.
- Use **Trends** to compare equal periods. An available comparison shows how each category contributed to the difference and lets you open coverage for the period you want to inspect.
- Open **Coverage** to explore original GDELT links by country, category, and time. Switch between varied sources and most recent links, and open each record’s coded details. **Records** shows the underlying entries individually.

![Live Global News Monitor v1.5.3 dashboard on Azure showing China selected](docs/dashboard-v153-live.png)

*Live v1.5.3 screenshot on Azure (December 31, 2026, 16:38 UTC): hardened security/caching headers, DOM-safe map tooltips, and pinned dependencies.*

The GDELT Project identifies events in news coverage using automated coding. Its records reflect which sources it collects and how those sources report. The same article can produce several records, and differences in record counts say more about reporting patterns than the severity of what happened. GNM reads two GDELT datasets: **Events**, which says what happened and where, and the **Global Knowledge Graph (GKG)**, which reads the article itself and says what it is talking about and with what tone. [GDELT Events codebook](https://data.gdeltproject.org/documentation/GDELT-Event_Codebook-V2.0.pdf) · [GKG 2.1 codebook](https://data.gdeltproject.org/documentation/GDELT-Global_Knowledge_Graph_Codebook-V2.1.pdf)

## How it works

Every 15 minutes a Python scheduler collects GDELT's Events exports, cleans the records and writes them to PostgreSQL with PostGIS. FastAPI queries that database when the dashboard requests data. Caddy serves the React frontend and forwards API requests over the same HTTPS address.

I kept the same Azure setup for v1.4 and v1.5. The database already had the hourly counts and article titles I needed, so FastAPI reads them directly without another scheduled job.

![Azure setup for v1.3 through v1.5 with four containers on one VM and PostgreSQL on a separate managed server](docs/architecture-v13.svg)

I run the application on an Azure Ubuntu VM (IaaS) and use a separate managed Azure PostgreSQL server (PaaS). Four Compose services run on the VM. FastAPI, the Events scheduler, and the independent headline worker share one backend image. Caddy serves the compiled React frontend from a second image. PostgreSQL retains 17 days of event detail and 90 days of hourly history. [Technical walkthrough](docs/TECHNICAL_WALKTHROUGH.md) · [Local Docker setup](docs/LOCAL_DEVELOPMENT.md#local-docker-rehearsal)

## Project notes

| If you want to see… | Start here |
| --- | --- |
| How the project grew from a Python script to a live dashboard | [Development journey](docs/DEVELOPMENT_JOURNEY.md) |
| How the data, map, and comparisons work | [Technical walkthrough](docs/TECHNICAL_WALKTHROUGH.md) |
| How to run and test the project yourself | [Local setup](docs/LOCAL_DEVELOPMENT.md) |
| Request parameters and response shapes | [API reference](docs/API_REFERENCE.md) |
| Azure setup, roles, monitoring, backups, and recovery | [Deployment guide](docs/DEPLOYMENT.md) |
| What was verified at each release | [v1.1](docs/V1.1_VALIDATION.md) · [v1.2 production](docs/V1.2_PRODUCTION_VALIDATION.md) · [v1.3 local](docs/V1.3_VALIDATION.md) · [v1.3 Linux](docs/V1.3_LINUX_VALIDATION.md) · [v1.3 production](docs/V1.3_PRODUCTION_VALIDATION.md) · [v1.4](docs/V1.4_VALIDATION.md#production-rollout) · [v1.5.0](docs/V1.5_VALIDATION.md#production-rollout) · [v1.5.1](docs/V1.5.1_VALIDATION.md#production-rollout) · [v1.5.2](docs/V1.5.2_VALIDATION.md#production-rollout) · [v1.5.3](docs/V1.5.3_VALIDATION.md#production-rollout) · [v2.0 candidate](docs/V2_VALIDATION.md) |
| v2.0 design & measurement notes | [GKG context](docs/V2_GKG.md) · [Short windows & shared reporting](docs/V2_SIGNALS.md) · [Story timeline & guards](docs/V2_STORIES.md) · [Phase 3 research plan](docs/V2_PHASE3.md) · [v2.0 ideas](docs/V2.0_OPPORTUNITIES.md) |
| How I investigated source quality and headlines | [News relevance audit](docs/NEWS_RELEVANCE_AUDIT.md) · [Feed research](docs/V1.3_FEED_RESEARCH.md) · [Related coverage](docs/V1.3_RELATED_FOLLOWUP.md) |
| Production health and security maintenance | [December 2 audit](docs/2026-12-02_PRODUCTION_HEALTH_AUDIT.md) · [Security and maintenance](docs/SECURITY.md) |
